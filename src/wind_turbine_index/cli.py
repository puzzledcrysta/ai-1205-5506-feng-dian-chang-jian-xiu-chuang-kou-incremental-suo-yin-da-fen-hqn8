"""CLI entrypoint for offshore wind turbine maintenance window index."""

from __future__ import annotations

import argparse
import json
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

from wind_turbine_index import OffshoreWindCoordinator
from wind_turbine_index.core import WindVaultException
from wind_turbine_index.dispatch_ledger import ACTIVE_ORDER_STATUSES
from wind_turbine_index.crew_window_matcher import CrewDispatchRequest


def _open_coordinator(
    vault_path: str | None,
    epoch_dir: str | None,
) -> tuple[OffshoreWindCoordinator, tempfile.TemporaryDirectory[str] | None]:
    if vault_path is not None:
        return OffshoreWindCoordinator(vault_db_path=vault_path, epoch_dir=epoch_dir), None
    tmp = tempfile.TemporaryDirectory(prefix="wind_idx_cli_")
    root = Path(tmp.name)
    return OffshoreWindCoordinator(vault_db_path=root / "wind.db", epoch_dir=root / "epochs"), tmp


def execute_demo_flow(vault_path: str | None = None, epoch_dir: str | None = None) -> dict[str, Any]:
    coord, tmp = _open_coordinator(vault_path, epoch_dir)
    try:
        feed_doc = coord.read_sample("offshore_slot_feed.json")
        req_doc = coord.read_sample("crew_vessel_requests.json")
        gale_doc = coord.read_sample("gale_warning_events.json")

        cutoff = int(feed_doc["bulletin_cutoff_ts"])
        feed_rep, promo1, _ = coord.ingest_and_promote(
            raw_slots=feed_doc["slots"],
            bulletin_cutoff_ts=cutoff,
            epoch_label="north-sea-ep1",
            valid_from=cutoff,
            valid_until=cutoff + 28800,
        )
        out_ep1 = coord.dispatch_crews(req_doc["requests"], enable_cache=True)
        out_ep1_cached = coord.dispatch_crews(req_doc["requests"], enable_cache=True)

        reqs = [
            CrewDispatchRequest(
                req_id=r["req_id"],
                substation_cluster=r["substation_cluster"],
                min_mw_rating=float(r["min_mw_rating"]),
                vessel_max_draft_m=float(r["vessel_max_draft_m"]),
                observed_wave_m=float(r["observed_wave_m"]),
                dispatch_ts=int(r["dispatch_ts"]),
                required_capabilities=tuple(r.get("required_capabilities", ())),
                expected_turbines=tuple(r.get("expected_turbines", ())),
            )
            for r in req_doc["requests"]
        ]
        eval_ep1 = coord.matcher_svc.evaluate_outcomes(out_ep1, reqs, k=5)

        warn = gale_doc["warnings"][0]
        manifest = coord.revoke_storm_alert(
            alert_id=warn["alert_id"],
            alert_reason=warn["alert_reason"],
            target_clusters=warn["target_clusters"],
            gust_threshold_ms=float(warn["gust_threshold_ms"]),
            issued_ts=int(warn["issued_ts"]),
            expected_lock_version=promo1.lock_version,
            valid_from=int(warn["issued_ts"]),
            valid_until=cutoff + 28800,
        )
        out_ep2 = coord.dispatch_crews(req_doc["requests"], enable_cache=True)
        parity = coord.run_parity_check(out_ep2, checked_ts=int(warn["issued_ts"]) + 30)

        return {
            "scenario": "demo",
            "valid_slot_count": len(feed_rep.valid_events),
            "revoked_from_feed": list(feed_rep.revoked_turbines),
            "epoch1": promo1.epoch.as_dict(),
            "ep1_cache_hit": all(o.served_from_cache for o in out_ep1_cached),
            "ep1_metrics": {
                "recall_at_k": eval_ep1.recall_at_k,
                "ndcg_at_k": eval_ep1.ndcg_at_k,
                "mrr": eval_ep1.mrr,
                "diag_status": eval_ep1.diag_status,
            },
            "storm_manifest": manifest.as_dict(),
            "ep2_cache_rebuilt": all(not o.served_from_cache for o in out_ep2),
            "ep2_north_candidates": [c.turbine_id for c in out_ep2[0].candidates],
            "parity": parity.as_dict(),
        }
    finally:
        if tmp is not None:
            tmp.cleanup()


def execute_degraded_flow(vault_path: str | None = None, epoch_dir: str | None = None) -> dict[str, Any]:
    coord, tmp = _open_coordinator(vault_path, epoch_dir)
    try:
        feed_doc = coord.read_sample("offshore_slot_feed.json")
        req_doc = coord.read_sample("crew_vessel_requests.json")
        gale_doc = coord.read_sample("gale_warning_events.json")

        cutoff = int(feed_doc["bulletin_cutoff_ts"])
        leak_probe = gale_doc["warnings"][0]["future_forecast_probe"]
        mixed_slots = list(feed_doc["slots"]) + [leak_probe]

        feed_rep, promo, _ = coord.ingest_and_promote(
            raw_slots=mixed_slots,
            bulletin_cutoff_ts=cutoff,
            epoch_label="degraded-ep1",
            valid_from=cutoff,
            valid_until=cutoff + 28800,
            raise_on_leakage=False,
        )

        lock_conflict_caught = False
        lock_conflict_code = ""
        try:
            coord.revoke_storm_alert(
                alert_id="STALE-LOCK",
                alert_reason="STALE_PROBE",
                target_clusters=["SUB-NORTH"],
                gust_threshold_ms=5.0,
                issued_ts=cutoff + 120,
                expected_lock_version=0,
                valid_from=cutoff + 120,
                valid_until=cutoff + 28800,
            )
        except WindVaultException as err:
            lock_conflict_caught = True
            lock_conflict_code = err.err_code

        unreachable = [r for r in req_doc["requests"] if r["req_id"] == "CREW-UNREACHABLE"]
        empty_outcomes = coord.dispatch_crews(unreachable, enable_cache=False)
        empty_eval = coord.matcher_svc.evaluate_outcomes(
            empty_outcomes,
            [
                CrewDispatchRequest(
                    req_id="CREW-UNREACHABLE",
                    substation_cluster="SUB-WEST",
                    min_mw_rating=12.0,
                    vessel_max_draft_m=2.0,
                    observed_wave_m=3.1,
                    dispatch_ts=cutoff + 5200,
                    expected_turbines=(),
                )
            ],
        )

        return {
            "scenario": "degraded",
            "rejected_slots": [
                {"event_seq": n.event_seq, "turbine_id": n.turbine_id, "fault_code": n.fault_code}
                for n in feed_rep.rejected_notices
            ],
            "active_epoch": promo.epoch.as_dict(),
            "lock_conflict_caught": lock_conflict_caught,
            "lock_conflict_code": lock_conflict_code,
            "empty_outcome_code": empty_outcomes[0].outcome_code,
            "empty_eval_status": empty_eval.diag_status,
        }
    finally:
        if tmp is not None:
            tmp.cleanup()


def execute_dispatch_demo_flow(vault_path: str | None = None, epoch_dir: str | None = None) -> dict[str, Any]:
    """Multi-ship concurrent dispatch + critical-window adjudication + gale linkage demo."""
    coord, tmp = _open_coordinator(vault_path, epoch_dir)
    try:
        doc = coord.read_sample("dispatch_demo.json")
        cutoff = int(doc["bulletin_cutoff_ts"])
        feed_rep, promo1, _ = coord.ingest_and_promote(
            raw_slots=doc["slots"],
            bulletin_cutoff_ts=cutoff,
            epoch_label="dispatch-demo-ep1",
            valid_from=cutoff,
            valid_until=cutoff + 28800,
        )

        orders = list(doc["orders"])
        phase_docs: dict[str, list[dict[str, Any]]] = {}
        for order_doc in orders:
            phase_docs.setdefault(str(order_doc.get("phase", "main")), []).append(order_doc)

        # 1) Eight ship groups concurrently match the same SUB-CENTRAL pool of
        #    three turbines; atomic claims must yield exactly three distinct ships.
        conc_docs = phase_docs["concurrency"]
        with ThreadPoolExecutor(max_workers=len(conc_docs)) as pool:
            conc_outcomes = list(pool.map(coord.create_dispatch_order, conc_docs))
        conc_dispatched = [
            {
                "order_id": out.order.order_id,
                "vessel_id": out.order.vessel_id,
                "turbine_id": out.selected.turbine_id,
                "admission_code": out.verdict.decision_code if out.verdict else None,
                "rank_position": out.selected.position if out.selected else None,
            }
            for out in conc_outcomes
            if out.outcome_code == "DISPATCHED"
        ]
        conc_rejected = [
            {
                "order_id": out.order.order_id if out.order else None,
                "outcome_code": out.outcome_code,
                "attempts": [a.as_dict() for a in out.attempts],
            }
            for out in conc_outcomes
            if out.outcome_code != "DISPATCHED"
        ]

        # 2) Sequential showcase orders: full admission, compressed critical band,
        #    exact hard-floor boundary, and below-floor block.
        main_outcomes: dict[str, dict[str, Any]] = {}
        main_first: dict[str, Any] = {}
        for order_doc in phase_docs.get("main", []):
            out = coord.create_dispatch_order(order_doc)
            main_first[order_doc["order_id"]] = out
            main_outcomes[order_doc["order_id"]] = out.as_dict()
            if order_doc.get("advance") == "in_transit":
                coord.transition_dispatch_order(
                    order_doc["order_id"],
                    "in_transit",
                    int(order_doc.get("advance_ts", order_doc["dispatch_ts"])),
                )

        critical_out = coord.create_dispatch_order(phase_docs["critical"][0])
        boundary_out = coord.create_dispatch_order(phase_docs["boundary"][0])
        block_out = coord.create_dispatch_order(phase_docs["block"][0])

        # 3) Same-order retry of ORD-DISP-001 must replay and not re-occupy.
        north_doc = next(o for o in phase_docs["main"] if o["order_id"] == "ORD-DISP-001")
        retry_before_gale = coord.create_dispatch_order(north_doc)

        # 4) Gale revoke takes effect -> linkage-marks affected active orders.
        gale = doc["gale"]
        manifest = coord.revoke_storm_alert(
            alert_id=str(gale["alert_id"]),
            alert_reason=str(gale["alert_reason"]),
            target_clusters=list(gale["target_clusters"]),
            gust_threshold_ms=float(gale["gust_threshold_ms"]),
            issued_ts=int(gale["issued_ts"]),
            expected_lock_version=promo1.lock_version,
            valid_from=int(gale["issued_ts"]),
            valid_until=cutoff + 28800,
        )
        linkage = coord.last_gale_linkage

        # 5) Retry the gale-affected order: stored GALE_REVOKED record replays.
        retry_after_gale = coord.create_dispatch_order(north_doc)

        all_orders = coord.list_dispatch_orders()
        active_orders = [o for o in all_orders if o.status in ACTIVE_ORDER_STATUSES]
        turbine_claim_counts: dict[str, int] = {}
        for order in active_orders:
            if order.turbine_id:
                turbine_claim_counts[order.turbine_id] = turbine_claim_counts.get(order.turbine_id, 0) + 1

        conc_winner_ids = {item["order_id"] for item in conc_dispatched}
        expected_linked = {"ORD-DISP-001"} | conc_winner_ids
        linked_ids = set(linkage.affected_order_ids if linkage else ())

        checks = {
            "concurrency_exactly_three_distinct_claims": sorted(
                item["turbine_id"] for item in conc_dispatched
            ) == ["WTG-C01", "WTG-C02", "WTG-C03"],
            "concurrency_no_double_dispatch": all(count == 1 for count in turbine_claim_counts.values())
            and len(conc_dispatched) == len({item["turbine_id"] for item in conc_dispatched}),
            "retry_before_gale_is_replay": (
                retry_before_gale.idempotent_replay
                and retry_before_gale.order is not None
                and retry_before_gale.order.turbine_id == "WTG-N01"
            ),
            "critical_compressed_admitted": (
                critical_out.outcome_code == "DISPATCHED"
                and critical_out.verdict is not None
                and critical_out.verdict.decision_code == "ADMIT_COMPRESSED"
            ),
            "boundary_exact_floor_admitted": (
                boundary_out.outcome_code == "DISPATCHED"
                and boundary_out.verdict is not None
                and boundary_out.verdict.remaining_s == boundary_out.verdict.hard_floor_s
                and boundary_out.verdict.decision_code == "ADMIT_COMPRESSED"
            ),
            "below_floor_blocked": (
                block_out.outcome_code == "BLOCKED_WINDOW_DURATION"
                and block_out.order is not None
                and block_out.order.status == "BLOCKED"
                and block_out.selected is None
            ),
            "gale_linkage_marks_all_affected": linked_ids == expected_linked,
            "gale_linkage_marks_in_transit_order": (
                linkage is not None and list(linkage.in_transit_order_ids) == ["ORD-DISP-001"]
            ),
            "retry_after_gale_replays_revoked": (
                retry_after_gale.idempotent_replay
                and retry_after_gale.order is not None
                and retry_after_gale.order.status == "GALE_REVOKED"
                and retry_after_gale.order.manifest_id == manifest.manifest_id
            ),
            "active_claims_after_linkage": sorted(
                o.turbine_id for o in active_orders if o.turbine_id
            ) == ["WTG-E01", "WTG-S01", "WTG-W01"],
        }
        failed = [name for name, ok in checks.items() if not ok]
        if failed:
            raise AssertionError(f"dispatch demo invariant checks failed: {failed}")

        return {
            "scenario": "dispatch-demo",
            "valid_slot_count": len(feed_rep.valid_events),
            "epoch1": promo1.epoch.as_dict(),
            "concurrency": {
                "threads": len(conc_docs),
                "dispatched": conc_dispatched,
                "rejected_count": len(conc_rejected),
                "rejected": conc_rejected,
                "distinct_claimed_turbines": sorted(
                    {item["turbine_id"] for item in conc_dispatched}
                ),
            },
            "main_dispatches": main_outcomes,
            "retry_before_gale": retry_before_gale.as_dict(),
            "critical_window": critical_out.as_dict(),
            "boundary_window": boundary_out.as_dict(),
            "blocked_window": block_out.as_dict(),
            "gale_manifest": manifest.as_dict(),
            "gale_linkage": linkage.as_dict() if linkage else None,
            "retry_after_gale": retry_after_gale.as_dict(),
            "active_orders_after_linkage": [o.as_dict() for o in active_orders],
            "turbine_claim_counts": turbine_claim_counts,
            "linkage_history": coord.list_dispatch_linkages(),
            "invariant_checks": checks,
        }
    finally:
        if tmp is not None:
            tmp.cleanup()


def entrypoint(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="wind-turbine-index", description="Offshore wind window index CLI")
    parser.add_argument("--vault", default=None, help="Path to SQLite WAL vault file")
    parser.add_argument("--epoch-dir", default=None, help="Directory for atomic epoch JSON manifests")
    sub = parser.add_subparsers(dest="subcmd", required=True)

    sub.add_parser("demo", help="Execute full offshore window index, storm revoke, and parity demo")
    sub.add_parser("degraded", help="Execute degraded forecast leakage, stale lock, and empty-match checks")
    sub.add_parser(
        "dispatch-demo",
        help="Execute concurrent multi-ship dispatch, critical-window adjudication, retry idempotency, and gale linkage",
    )

    p_feed = sub.add_parser("feed-slots", help="Feed offshore maintenance slots JSON")
    p_feed.add_argument("--slots-file", required=True)

    p_adv = sub.add_parser("advance-epoch", help="Ingest slots and promote a snapshot epoch")
    p_adv.add_argument("--slots-file", required=True)
    p_adv.add_argument("--label", required=True)

    p_match = sub.add_parser("match-crews", help="Match a crew dispatch request against sample or custom slots")
    p_match.add_argument("--slots-file", required=True)
    p_match.add_argument("--cluster", required=True)
    p_match.add_argument("--min-mw", type=float, default=6.0)
    p_match.add_argument("--draft", type=float, default=4.5)
    p_match.add_argument("--wave", type=float, default=1.5)
    p_match.add_argument("--ts", type=int, default=1766005200)

    p_rev = sub.add_parser("revoke-gale", help="Trigger gale revocation on an existing or seeded vault")
    p_rev.add_argument("--alert-id", required=True)
    p_rev.add_argument("--clusters", required=True)
    p_rev.add_argument("--gust-ms", type=float, required=True)
    p_rev.add_argument("--lock-version", type=int, required=True)
    p_rev.add_argument("--issued-ts", type=int, required=True)

    args = parser.parse_args(argv)
    if args.subcmd == "demo":
        out = execute_demo_flow(args.vault, args.epoch_dir)
    elif args.subcmd == "degraded":
        out = execute_degraded_flow(args.vault, args.epoch_dir)
    elif args.subcmd == "dispatch-demo":
        out = execute_dispatch_demo_flow(args.vault, args.epoch_dir)
    elif args.subcmd == "feed-slots":
        coord, tmp = _open_coordinator(args.vault, args.epoch_dir)
        try:
            doc = json.loads(Path(args.slots_file).read_text(encoding="utf-8"))
            rep = coord.feed_svc.ingest_raw_feed(doc["slots"], bulletin_cutoff_ts=int(doc["bulletin_cutoff_ts"]))
            out = {
                "valid_events": len(rep.valid_events),
                "revoked_turbines": list(rep.revoked_turbines),
                "feed_fingerprint": rep.feed_fingerprint,
            }
        finally:
            if tmp is not None:
                tmp.cleanup()
    elif args.subcmd == "advance-epoch":
        coord, tmp = _open_coordinator(args.vault, args.epoch_dir)
        try:
            doc = json.loads(Path(args.slots_file).read_text(encoding="utf-8"))
            cutoff = int(doc["bulletin_cutoff_ts"])
            _, promo, evict = coord.ingest_and_promote(
                doc["slots"], cutoff, args.label, cutoff, cutoff + 28800
            )
            out = {
                "epoch": promo.epoch.as_dict(),
                "lock_version": promo.lock_version,
                "evicted": list(evict.evicted_turbines),
            }
        finally:
            if tmp is not None:
                tmp.cleanup()
    elif args.subcmd == "match-crews":
        coord, tmp = _open_coordinator(args.vault, args.epoch_dir)
        try:
            doc = json.loads(Path(args.slots_file).read_text(encoding="utf-8"))
            cutoff = int(doc["bulletin_cutoff_ts"])
            coord.ingest_and_promote(doc["slots"], cutoff, "cli-match-ep", cutoff, cutoff + 28800)
            outcomes = coord.dispatch_crews(
                [
                    {
                        "req_id": "CLI-CREW-1",
                        "substation_cluster": args.cluster,
                        "min_mw_rating": args.min_mw,
                        "vessel_max_draft_m": args.draft,
                        "observed_wave_m": args.wave,
                        "dispatch_ts": args.ts,
                    }
                ]
            )
            out = outcomes[0].as_dict()
        finally:
            if tmp is not None:
                tmp.cleanup()
    else:
        coord, tmp = _open_coordinator(args.vault, args.epoch_dir)
        try:
            doc = coord.read_sample("offshore_slot_feed.json")
            cutoff = int(doc["bulletin_cutoff_ts"])
            if coord.router_svc.active_head() is None:
                coord.ingest_and_promote(doc["slots"], cutoff, "cli-seed-ep", cutoff, cutoff + 28800)
            manifest = coord.revoke_storm_alert(
                alert_id=args.alert_id,
                alert_reason="CLI_GALE_REVOKE",
                target_clusters=[c.strip() for c in args.clusters.split(",") if c.strip()],
                gust_threshold_ms=args.gust_ms,
                issued_ts=args.issued_ts,
                expected_lock_version=args.lock_version,
                valid_from=args.issued_ts,
                valid_until=cutoff + 28800,
            )
            out = {
                "manifest": manifest.as_dict(),
                "dispatch_linkage": (
                    coord.last_gale_linkage.as_dict() if coord.last_gale_linkage is not None else None
                ),
            }
        finally:
            if tmp is not None:
                tmp.cleanup()

    print(json.dumps(out, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(entrypoint())
