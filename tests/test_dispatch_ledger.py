"""Tests for dispatch_ledger: concurrent multi-ship claims, critical-window
duration adjudication, same-order idempotency, and gale linkage marking."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from wind_turbine_index.cli import execute_dispatch_demo_flow
from wind_turbine_index.core import WindRulesetConfig, WindSqliteVault, WindVaultException
from wind_turbine_index.crew_window_matcher import CrewWindowMatcherService
from wind_turbine_index.dispatch_ledger import (
    ACTIVE_ORDER_STATUSES,
    DECISION_ADMIT_COMPRESSED,
    DECISION_ADMIT_FULL,
    DECISION_REJECT_FULL_REQUIRED,
    DECISION_REJECT_HARD_FLOOR,
    AdmissionPolicy,
    DispatchLedgerService,
    DispatchOrderRequest,
    OUTCOME_ALL_OCCUPIED,
    OUTCOME_BLOCKED_WINDOW,
    OUTCOME_DISPATCHED,
    OUTCOME_IDEMPOTENT_REPLAY,
    evaluate_window_admission,
)
from wind_turbine_index.gust_tombstone_mgr import GustTombstoneMgrService
from wind_turbine_index.server import spawn_wind_server
from wind_turbine_index.storm_revoke_engine import GaleRevokeCommand, StormRevokeEngineService
from wind_turbine_index.wind_snapshot_router import WindSnapshotRouterService
from wind_turbine_index import OffshoreWindCoordinator

PROJECT_ROOT = Path(__file__).resolve().parents[1]
CUTOFF = 1766000000


def _ruleset() -> WindRulesetConfig:
    return WindRulesetConfig(
        ruleset_name="dispatch-test",
        mw_rating_tiers=(4.0, 6.0, 8.0, 11.0, 15.0),
        max_safe_wave_m=2.4,
        max_safe_wind_ms=14.5,
        softmax_beta=1.15,
        eviction_ratio_trigger=0.2,
        utility_coefficients={"wave_margin": 0.38, "window_span": 0.34, "mw_priority": 0.28},
    )


def _seed_dispatch_coord(tmp: str) -> tuple[OffshoreWindCoordinator, dict, object]:
    coord = OffshoreWindCoordinator(
        vault_db_path=Path(tmp) / "dispatch.db",
        epoch_dir=Path(tmp) / "epochs",
        rules_path=PROJECT_ROOT / "configs" / "wind_schedule_rules.json",
    )
    doc = coord.read_sample("dispatch_demo.json")
    _, promo, _ = coord.ingest_and_promote(
        raw_slots=doc["slots"],
        bulletin_cutoff_ts=int(doc["bulletin_cutoff_ts"]),
        epoch_label="test-dispatch-ep1",
        valid_from=int(doc["bulletin_cutoff_ts"]),
        valid_until=int(doc["bulletin_cutoff_ts"]) + 28800,
    )
    return coord, doc, promo


def _concurrency_order(index: int) -> dict:
    return {
        "order_id": f"T-CONC-{index:02d}",
        "req_id": f"T-REQ-CONC-{index:02d}",
        "vessel_id": f"T-VES-CONC-{index:02d}",
        "substation_cluster": "SUB-CENTRAL",
        "min_mw_rating": 8.0,
        "vessel_max_draft_m": 4.5,
        "observed_wave_m": 1.5,
        "dispatch_ts": 1766003600,
        "required_capabilities": [],
    }


class TestWindowAdmissionBoundary(unittest.TestCase):
    def setUp(self) -> None:
        self.policy = AdmissionPolicy.from_config({})

    def test_full_plan_admitted_with_slack(self) -> None:
        verdict = evaluate_window_admission(20000, self.policy)
        self.assertEqual(verdict.decision_code, DECISION_ADMIT_FULL)
        self.assertTrue(verdict.admitted)
        self.assertEqual(verdict.allocated_plan, verdict.requested_plan)
        self.assertEqual(verdict.full_required_s, 9600)
        self.assertEqual(verdict.schedule_slack_s, 20000 - 9600)
        self.assertEqual(verdict.compression, ())

    def test_critical_band_compresses_work_and_buffer(self) -> None:
        # remaining 8800: cut 800 -> buffer 600->300 (cut 300), work 5400->4900 (cut 500)
        verdict = evaluate_window_admission(8800, self.policy)
        self.assertEqual(verdict.decision_code, DECISION_ADMIT_COMPRESSED)
        self.assertTrue(verdict.admitted)
        self.assertEqual(verdict.allocated_plan.total_s, 8800)
        components = {step.component: step for step in verdict.compression}
        self.assertEqual(components["safety_buffer_s"].allocated_s, 300)
        self.assertEqual(components["work_s"].allocated_s, 4900)
        self.assertIn("WORK_DURATION_COMPRESSED", verdict.risk_flags)
        self.assertIn("SAFETY_BUFFER_REDUCED", verdict.risk_flags)
        # Compressed work never crosses the configured floor ratio.
        self.assertGreaterEqual(
            verdict.allocated_plan.work_s, self.policy.work_floor_s
        )

    def test_hard_floor_is_inclusive_boundary(self) -> None:
        floor = self.policy.hard_floor_s
        self.assertEqual(floor, 5340)
        verdict = evaluate_window_admission(floor, self.policy)
        self.assertEqual(verdict.decision_code, DECISION_ADMIT_COMPRESSED)
        self.assertEqual(verdict.boundary_headroom_s, 0)
        self.assertEqual(verdict.allocated_plan.transit_s, self.policy.min_transit_s)
        self.assertEqual(verdict.allocated_plan.work_s, self.policy.work_floor_s)
        self.assertEqual(verdict.allocated_plan.evacuation_s, self.policy.min_evac_s)
        self.assertEqual(
            verdict.allocated_plan.safety_buffer_s, self.policy.min_safety_buffer_s
        )

    def test_one_second_below_floor_is_blocked(self) -> None:
        verdict = evaluate_window_admission(self.policy.hard_floor_s - 1, self.policy)
        self.assertEqual(verdict.decision_code, DECISION_REJECT_HARD_FLOOR)
        self.assertFalse(verdict.admitted)
        self.assertIsNone(verdict.allocated_plan)
        self.assertTrue(any("STRANDING_RISK" in line for line in verdict.basis))

    def test_require_full_duration_rejects_critical_band(self) -> None:
        verdict = evaluate_window_admission(8800, self.policy, require_full_duration=True)
        self.assertEqual(verdict.decision_code, DECISION_REJECT_FULL_REQUIRED)
        self.assertFalse(verdict.admitted)

    def test_policy_overrides_and_validation(self) -> None:
        policy = AdmissionPolicy.from_config(
            {"work_duration_s": 3600, "work_compress_floor_ratio": 0.5},
            {"transit_duration_s": 1200},
        )
        self.assertEqual(policy.work_duration_s, 3600)
        self.assertEqual(policy.work_floor_s, 1800)
        self.assertEqual(policy.transit_duration_s, 1200)
        with self.assertRaises(ValueError):
            AdmissionPolicy(work_compress_floor_ratio=1.5)
        with self.assertRaises(ValueError):
            AdmissionPolicy(min_transit_s=99999, transit_duration_s=100)


class TestDispatchLedgerConcurrencyAndBoundary(unittest.TestCase):
    def test_full_dispatch_persists_order_with_basis(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            coord, _, _ = _seed_dispatch_coord(tmp)
            doc = coord.read_sample("dispatch_demo.json")
            north = next(o for o in doc["orders"] if o["order_id"] == "ORD-DISP-001")
            outcome = coord.create_dispatch_order(north)
            self.assertEqual(outcome.outcome_code, OUTCOME_DISPATCHED)
            self.assertFalse(outcome.idempotent_replay)
            self.assertEqual(outcome.selected.turbine_id, "WTG-N01")
            self.assertEqual(outcome.verdict.decision_code, DECISION_ADMIT_FULL)
            self.assertIsNotNone(outcome.order)
            self.assertEqual(outcome.order.status, "DISPATCHED")
            self.assertEqual(outcome.order.turbine_id, "WTG-N01")
            self.assertTrue(any("MATCH_RANK" in line for line in outcome.basis))
            self.assertTrue(any("RULE_ADMIT_FULL" in line for line in outcome.basis))
            stored = coord.get_dispatch_order("ORD-DISP-001")
            self.assertIsNotNone(stored)
            self.assertEqual(stored.turbine_id, "WTG-N01")
            self.assertEqual(len(stored.ranking), 1)  # jackup_crane narrows NORTH to N01

    def test_same_order_retry_replays_without_re_occupying(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            coord, _, _ = _seed_dispatch_coord(tmp)
            order = _concurrency_order(99)
            first = coord.create_dispatch_order(order)
            self.assertEqual(first.outcome_code, OUTCOME_DISPATCHED)
            turbine = first.selected.turbine_id
            second = coord.create_dispatch_order(dict(order))
            self.assertEqual(second.outcome_code, OUTCOME_IDEMPOTENT_REPLAY)
            self.assertTrue(second.idempotent_replay)
            self.assertEqual(second.selected.turbine_id, turbine)
            rows = [o for o in coord.list_dispatch_orders() if o.order_id == "T-CONC-99"]
            self.assertEqual(len(rows), 1)
            claims = coord.dispatch_ledger_svc.active_claims()
            self.assertEqual(claims[turbine], "T-CONC-99")
            # A third retry through the service facade returns the same record.
            again = coord.dispatch_ledger_svc.get_order("T-CONC-99")
            self.assertEqual(again.turbine_id, turbine)

    def test_same_order_id_different_payload_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            coord, _, _ = _seed_dispatch_coord(tmp)
            coord.create_dispatch_order(_concurrency_order(98))
            changed = dict(_concurrency_order(98))
            changed["vessel_id"] = "VES-DIFFERENT"
            with self.assertRaises(WindVaultException) as ctx:
                coord.create_dispatch_order(changed)
            self.assertEqual(ctx.exception.err_code, "IDEMPOTENCY_KEY_CONFLICT")

    def test_16_concurrent_crews_never_double_dispatch_turbine(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            coord, _, _ = _seed_dispatch_coord(tmp)
            orders = [_concurrency_order(i) for i in range(16)]
            with ThreadPoolExecutor(max_workers=16) as pool:
                outcomes = list(pool.map(coord.create_dispatch_order, orders))

            dispatched = [o for o in outcomes if o.outcome_code == OUTCOME_DISPATCHED]
            rejected = [o for o in outcomes if o.outcome_code != OUTCOME_DISPATCHED]
            claimed_turbines = [o.selected.turbine_id for o in dispatched]

            # SUB-CENTRAL has exactly three duration/MW-feasible turbines.
            self.assertEqual(sorted(claimed_turbines), ["WTG-C01", "WTG-C02", "WTG-C03"])
            self.assertEqual(len(dispatched), 3)
            self.assertEqual(len(set(claimed_turbines)), 3)
            self.assertEqual(len(rejected), 13)
            self.assertTrue(all(o.outcome_code == OUTCOME_ALL_OCCUPIED for o in rejected))
            # Every collision attempt was logged against a concrete holder.
            for out in rejected:
                collision_attempts = [a for a in out.attempts if a.claim_outcome == "CLAIM_COLLISION"]
                self.assertTrue(collision_attempts)

            # Persisted active claims contain exactly one order per turbine.
            active = [o for o in coord.list_dispatch_orders() if o.status in ACTIVE_ORDER_STATUSES]
            counts: dict[str, int] = {}
            for order in active:
                counts[order.turbine_id] = counts.get(order.turbine_id, 0) + 1
            self.assertTrue(all(count == 1 for count in counts.values()))
            self.assertEqual(set(counts), {"WTG-C01", "WTG-C02", "WTG-C03"})

            # Hard DB backstop: the partial unique index rejects duplicate active claims.
            dupes = coord.vault.run_readonly(
                lambda db: db.execute(
                    "SELECT turbine_id, COUNT(*) FROM dispatch_orders "
                    "WHERE status IN ('RESERVED','DISPATCHED','IN_TRANSIT') "
                    "GROUP BY turbine_id HAVING COUNT(*) > 1"
                ).fetchall()
            )
            self.assertEqual(dupes, [])

    def test_critical_compressed_boundary_and_below_floor_block(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            coord, doc, _ = _seed_dispatch_coord(tmp)
            crit = next(o for o in doc["orders"] if o["order_id"] == "ORD-DISP-CRIT")
            edge = next(o for o in doc["orders"] if o["order_id"] == "ORD-DISP-EDGE")
            block = next(o for o in doc["orders"] if o["order_id"] == "ORD-DISP-BLOCK")

            crit_out = coord.create_dispatch_order(crit)
            self.assertEqual(crit_out.outcome_code, OUTCOME_DISPATCHED)
            self.assertEqual(crit_out.selected.turbine_id, "WTG-S01")
            self.assertEqual(crit_out.verdict.decision_code, DECISION_ADMIT_COMPRESSED)
            self.assertIn("WORK_DURATION_COMPRESSED", crit_out.verdict.risk_flags)

            edge_out = coord.create_dispatch_order(edge)
            self.assertEqual(edge_out.outcome_code, OUTCOME_DISPATCHED)
            self.assertEqual(edge_out.selected.turbine_id, "WTG-W01")
            self.assertEqual(edge_out.verdict.decision_code, DECISION_ADMIT_COMPRESSED)
            self.assertEqual(edge_out.verdict.remaining_s, edge_out.verdict.hard_floor_s)

            block_out = coord.create_dispatch_order(block)
            self.assertEqual(block_out.outcome_code, OUTCOME_BLOCKED_WINDOW)
            self.assertIsNone(block_out.selected)
            self.assertEqual(block_out.order.status, "BLOCKED")
            self.assertEqual(
                block_out.attempts[0].admission_code, DECISION_REJECT_HARD_FLOOR
            )
            # The blocked order never held a claim; W01 remains held by EDGE.
            claims = coord.dispatch_ledger_svc.active_claims()
            self.assertEqual(claims["WTG-W01"], "ORD-DISP-EDGE")
            self.assertNotIn(None, claims)

    def test_gale_revoke_links_in_transit_orders_and_retry_replays(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            coord, doc, promo = _seed_dispatch_coord(tmp)
            north = next(o for o in doc["orders"] if o["order_id"] == "ORD-DISP-001")
            north_out = coord.create_dispatch_order(north)
            self.assertEqual(north_out.selected.turbine_id, "WTG-N01")
            coord.transition_dispatch_order("ORD-DISP-001", "in_transit", 1766004000)

            # Three sequential CENTRAL crews take C01/C02/C03 via rank+claim skip.
            central_ids = []
            for i in range(3):
                order = _concurrency_order(i)
                order["order_id"] = f"LINK-C-{i}"
                order["vessel_id"] = f"LINK-V-{i}"
                out = coord.create_dispatch_order(order)
                self.assertEqual(out.outcome_code, OUTCOME_DISPATCHED)
                central_ids.append(out.order.order_id)

            gale = doc["gale"]
            manifest = coord.revoke_storm_alert(
                alert_id=gale["alert_id"],
                alert_reason=gale["alert_reason"],
                target_clusters=list(gale["target_clusters"]),
                gust_threshold_ms=float(gale["gust_threshold_ms"]),
                issued_ts=int(gale["issued_ts"]),
                expected_lock_version=promo.lock_version,
                valid_from=int(gale["issued_ts"]),
                valid_until=CUTOFF + 28800,
            )
            linkage = coord.last_gale_linkage
            self.assertIsNotNone(linkage)
            self.assertEqual(linkage.marked_count, 4)
            self.assertEqual(
                set(linkage.affected_order_ids), {"ORD-DISP-001", *central_ids}
            )
            self.assertEqual(list(linkage.in_transit_order_ids), ["ORD-DISP-001"])
            self.assertIn("WTG-N01", manifest.revoked_turbines)
            self.assertIn("WTG-C02", manifest.revoked_turbines)

            # All marked orders are GALE_REVOKED and their claims released.
            self.assertEqual(
                coord.get_dispatch_order("ORD-DISP-001").status, "GALE_REVOKED"
            )
            for oid in central_ids:
                self.assertEqual(coord.get_dispatch_order(oid).status, "GALE_REVOKED")
            claims = coord.dispatch_ledger_svc.active_claims()
            self.assertNotIn("WTG-N01", claims)
            for tid in ("WTG-C01", "WTG-C02", "WTG-C03"):
                self.assertNotIn(tid, claims)

            # Same-order retry after the gale replays the marked record, no re-claim.
            retry = coord.create_dispatch_order(north)
            self.assertEqual(retry.outcome_code, OUTCOME_IDEMPOTENT_REPLAY)
            self.assertTrue(retry.idempotent_replay)
            self.assertEqual(retry.order.status, "GALE_REVOKED")
            self.assertEqual(retry.order.manifest_id, manifest.manifest_id)
            self.assertEqual(retry.order.alert_id, gale["alert_id"])
            self.assertEqual(
                len([o for o in coord.list_dispatch_orders() if o.order_id == "ORD-DISP-001"]),
                1,
            )
            self.assertEqual(len(coord.list_dispatch_linkages()), 1)

    def test_lifecycle_completion_releases_turbine_claim(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            coord, _, _ = _seed_dispatch_coord(tmp)
            out = coord.create_dispatch_order(_concurrency_order(77))
            turbine = out.selected.turbine_id
            self.assertIn(turbine, coord.dispatch_ledger_svc.active_claims())
            done = coord.transition_dispatch_order("T-CONC-77", "complete", 1766010000)
            self.assertEqual(done.status, "COMPLETED")
            self.assertNotIn(turbine, coord.dispatch_ledger_svc.active_claims())
            with self.assertRaises(WindVaultException) as ctx:
                coord.transition_dispatch_order("T-CONC-77", "in_transit", 1766010001)
            self.assertEqual(ctx.exception.err_code, "DISPATCH_ORDER_STATE_INVALID")


class TestDispatchDemoFlow(unittest.TestCase):
    def test_execute_dispatch_demo_flow_all_invariants(self) -> None:
        result = execute_dispatch_demo_flow()
        self.assertEqual(result["scenario"], "dispatch-demo")
        self.assertTrue(all(result["invariant_checks"].values()), result["invariant_checks"])
        self.assertEqual(
            sorted(x["turbine_id"] for x in result["concurrency"]["dispatched"]),
            ["WTG-C01", "WTG-C02", "WTG-C03"],
        )
        self.assertEqual(result["concurrency"]["rejected_count"], 5)
        self.assertEqual(result["gale_linkage"]["marked_count"], 4)
        self.assertEqual(
            result["gale_linkage"]["in_transit_order_ids"], ["ORD-DISP-001"]
        )
        self.assertEqual(
            [o["turbine_id"] for o in result["active_orders_after_linkage"]],
            ["WTG-E01", "WTG-S01", "WTG-W01"],
        )

    def test_cli_dispatch_demo_subprocess(self) -> None:
        proc = subprocess.run(
            [sys.executable, "-m", "wind_turbine_index.cli", "dispatch-demo"],
            cwd=str(PROJECT_ROOT),
            env={**os.environ, "PYTHONPATH": str(PROJECT_ROOT / "src")},
            capture_output=True,
            text=True,
            timeout=120,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        data = json.loads(proc.stdout)
        self.assertEqual(data["scenario"], "dispatch-demo")
        self.assertTrue(all(data["invariant_checks"].values()))


class TestStormEngineDispatchLinkageWiring(unittest.TestCase):
    def test_storm_engine_marks_ledger_orders_directly(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            vault = WindSqliteVault(Path(tmp) / "storm-dispatch.db")
            rules = _ruleset()
            router = WindSnapshotRouterService(vault=vault, ruleset=rules, epoch_dir=Path(tmp) / "ep")
            evict = GustTombstoneMgrService(vault=vault, ruleset=rules)
            matcher = CrewWindowMatcherService(ruleset=rules)
            ledger = DispatchLedgerService(vault=vault, matcher=matcher, ruleset=rules)
            storm = StormRevokeEngineService(
                vault=vault, router=router, eviction_mgr=evict, dispatch_ledger=ledger
            )

            from wind_turbine_index.blade_inverted_seg.contracts import (
                BladeInvertedSegment,
                TurbineSlotPosting,
            )

            t1 = TurbineSlotPosting("WTG-A04", "SUB-NORTH", "V236", 15.0, 2, 4.0, 2.1, 9.8,
                                    1000, 6000, ("crane",), 1)
            t2 = TurbineSlotPosting("WTG-A09", "SUB-NORTH", "SG11", 11.0, 2, 3.5, 1.9, 12.2,
                                    1000, 6000, ("ctv",), 2)
            seg = BladeInvertedSegment(
                "seg-0", "ep-1", "h0",
                {"WTG-A04": t1, "WTG-A09": t2},
                {"SUB-NORTH": ("WTG-A04", "WTG-A09")},
                {2: ("WTG-A04", "WTG-A09")},
                {"crane": ("WTG-A04",), "ctv": ("WTG-A09",)},
                frozenset(), 26.0, "chk0",
            )
            p1 = router.promote_snapshot("ep-1", seg, [], 1000, 8000, 1000)

            order_req = DispatchOrderRequest(
                order_id="O-LINK-1",
                req_id="R-LINK-1",
                vessel_id="VES-LINK-1",
                substation_cluster="SUB-NORTH",
                min_mw_rating=10.0,
                vessel_max_draft_m=4.5,
                observed_wave_m=1.5,
                dispatch_ts=2000,
                required_capabilities=("crane",),
                transit_duration_s=600,
                work_duration_s=1800,
                evacuation_duration_s=600,
                safety_buffer_s=300,
                min_transit_s=300,
                min_evac_s=300,
                min_safety_buffer_s=100,
                work_compress_floor_ratio=0.5,
            )
            outcome = ledger.assign_crew(seg, order_req)
            self.assertEqual(outcome.outcome_code, OUTCOME_DISPATCHED)
            self.assertEqual(outcome.selected.turbine_id, "WTG-A04")

            _, manifest = storm.revoke_on_gale_warning(
                seg,
                GaleRevokeCommand("GALE-LINK", "SQUALL", ("SUB-NORTH",), 9.0, 1500,
                                  p1.lock_version),
                valid_from=1500,
                valid_until=8000,
            )
            linkage = storm.last_gale_linkage
            self.assertIsNotNone(linkage)
            self.assertEqual(linkage.manifest_id, manifest.manifest_id)
            self.assertEqual(linkage.affected_order_ids, ("O-LINK-1",))
            self.assertEqual(ledger.get_order("O-LINK-1").status, "GALE_REVOKED")


class TestDispatchHttpRoutes(unittest.TestCase):
    def _call(self, port: int, method: str, path: str, payload: dict | None = None):
        raw = json.dumps(payload).encode("utf-8") if payload is not None else None
        headers = {"Content-Type": "application/json"} if payload is not None else {}
        req = urllib.request.Request(
            f"http://127.0.0.1:{port}{path}", data=raw, headers=headers, method=method
        )
        try:
            with urllib.request.urlopen(req, timeout=5) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as err:
            return err.code, json.loads(err.read().decode("utf-8"))

    def test_http_dispatch_retry_list_transition_and_gale_linkage(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            srv = spawn_wind_server(
                bind="127.0.0.1", port=0,
                vault_db_path=Path(tmp) / "http-dispatch.db",
                epoch_dir=Path(tmp) / "epochs",
            )
            port = srv.server_address[1]
            thread = threading.Thread(target=srv.serve_forever, daemon=True)
            thread.start()
            try:
                doc = OffshoreWindCoordinator.read_sample("dispatch_demo.json")
                st, promo = self._call(port, "POST", "/wind/epoch/promote", {
                    "slots": doc["slots"],
                    "bulletin_cutoff_ts": doc["bulletin_cutoff_ts"],
                    "epoch_label": "http-dispatch-ep",
                })
                self.assertEqual(st, 200, promo)
                self.assertEqual(promo["lock_version"], 1)

                order = {
                    "order_id": "ORD-HTTP-001",
                    "req_id": "REQ-HTTP-001",
                    "vessel_id": "VES-HTTP-001",
                    "substation_cluster": "SUB-NORTH",
                    "min_mw_rating": 10.0,
                    "vessel_max_draft_m": 4.5,
                    "observed_wave_m": 1.5,
                    "dispatch_ts": 1766003600,
                    "required_capabilities": ["jackup_crane"],
                }
                st, first = self._call(port, "POST", "/wind/dispatch/orders", order)
                self.assertEqual(st, 200, first)
                self.assertEqual(first["assignment"]["outcome_code"], "DISPATCHED")
                self.assertEqual(first["assignment"]["selected_turbine_id"], "WTG-N01")

                st, retry = self._call(port, "POST", "/wind/dispatch/orders", dict(order))
                self.assertEqual(st, 200, retry)
                self.assertEqual(retry["assignment"]["outcome_code"], "IDEMPOTENT_REPLAY")
                self.assertTrue(retry["assignment"]["idempotent_replay"])

                st, listed = self._call(port, "GET", "/wind/dispatch/orders")
                self.assertEqual(st, 200)
                self.assertIn("ORD-HTTP-001", {o["order_id"] for o in listed["orders"]})

                st, transitioned = self._call(
                    port, "POST", "/wind/dispatch/transitions",
                    {"order_id": "ORD-HTTP-001", "action": "in_transit", "ts": 1766004000},
                )
                self.assertEqual(st, 200, transitioned)
                self.assertEqual(transitioned["order"]["status"], "IN_TRANSIT")

                gale = doc["gale"]
                st, rev = self._call(port, "POST", "/wind/gale/revoke", {
                    "alert_id": "HTTP-DISP-GALE",
                    "alert_reason": gale["alert_reason"],
                    "target_clusters": ["SUB-NORTH"],
                    "gust_threshold_ms": 8.5,
                    "issued_ts": 1766016000,
                    "expected_lock_version": 1,
                    "valid_from": 1766016000,
                    "valid_until": 1766028800,
                })
                self.assertEqual(st, 200, rev)
                linkage = rev["dispatch_linkage"]
                self.assertIsNotNone(linkage)
                self.assertEqual(linkage["affected_order_ids"], ["ORD-HTTP-001"])
                self.assertEqual(linkage["in_transit_order_ids"], ["ORD-HTTP-001"])

                st, links = self._call(port, "GET", "/wind/dispatch/linkages")
                self.assertEqual(st, 200)
                self.assertEqual(len(links["linkages"]), 1)

                st, marked = self._call(
                    port, "GET", "/wind/dispatch/orders?status=GALE_REVOKED"
                )
                self.assertEqual(st, 200)
                self.assertEqual(
                    [o["order_id"] for o in marked["orders"]], ["ORD-HTTP-001"]
                )

                st, missing = self._call(
                    port, "POST", "/wind/dispatch/transitions",
                    {"order_id": "NO-SUCH-ORDER", "action": "complete", "ts": 1},
                )
                self.assertEqual(st, 404)
                self.assertEqual(missing["code"], "DISPATCH_ORDER_NOT_FOUND")
            finally:
                srv.shutdown()
                srv.server_close()


if __name__ == "__main__":
    unittest.main()
