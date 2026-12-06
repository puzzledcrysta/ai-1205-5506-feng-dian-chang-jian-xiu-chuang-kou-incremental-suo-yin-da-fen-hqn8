"""Public facade for concurrent-safe crew dispatch orders.

Pipeline per order:

1. Resolve the idempotency key ``order_id``: a stored order is replayed
   verbatim (same turbine, no second claim); a reused key with a different
   payload is rejected as ``IDEMPOTENCY_KEY_CONFLICT``.
2. Run the existing utility ranking / online-softmax matcher against the
   active snapshot segment (batch-invariant, snapshot-hash cached).
3. For each ranked turbine in priority order, adjudicate the near-close
   window duration boundary (transit + work + evacuation + buffer).
4. Atomically claim the first admissible, unclaimed turbine inside a SQLite
   ``BEGIN IMMEDIATE`` transaction guarded by a partial unique index on
   active orders per turbine. Concurrent crews either win distinct turbines
   or skip a collided candidate; the same turbine can never be double-dispatched.
5. Persist the order with the full arithmetic basis and attempt log so the
   dispatch result and its rationale are auditable.

A gale revocation calls :meth:`link_gale_revocation` to mark every active
(in-transit / dispatched / reserved) order targeting a revoked turbine as
``GALE_REVOKED`` with alert/manifest linkage.
"""

from __future__ import annotations

import json
from typing import Any

from wind_turbine_index.blade_inverted_seg.contracts import BladeInvertedSegment
from wind_turbine_index.core import (
    WindRulesetConfig,
    WindSqliteVault,
    WindVaultException,
    hash_canonical_object,
    load_wind_ruleset,
)
from wind_turbine_index.crew_window_matcher.contracts import MatchedTurbineSlot
from wind_turbine_index.crew_window_matcher.service import CrewWindowMatcherService
from wind_turbine_index.dispatch_ledger.admission import (
    AdmissionPolicy,
    WindowAdmissionVerdict,
    evaluate_window_admission,
)
from wind_turbine_index.dispatch_ledger.contracts import (
    ACTIVE_ORDER_STATUSES,
    CLAIM_CLAIMED,
    CLAIM_COLLISION,
    CLAIM_WINDOW_REJECTED,
    ORDER_BLOCKED,
    ORDER_DISPATCHED,
    OUTCOME_ALL_OCCUPIED,
    OUTCOME_BLOCKED_WINDOW,
    OUTCOME_DISPATCHED,
    OUTCOME_IDEMPOTENT_REPLAY,
    OUTCOME_NO_SAFE_WINDOW,
    CandidateAttempt,
    DispatchAssignmentOutcome,
    DispatchOrderRecord,
    DispatchOrderRequest,
    GaleLinkageReport,
)


def parse_dispatch_order_request(raw: dict[str, Any]) -> DispatchOrderRequest:
    """Parse an HTTP/CLI/JSON order document into a frozen request contract."""

    req_id = str(raw["req_id"])

    def _opt_int(key: str) -> int | None:
        value = raw.get(key)
        return int(value) if value is not None else None

    def _opt_float(key: str) -> float | None:
        value = raw.get(key)
        return float(value) if value is not None else None

    allow_compressed = raw.get("allow_compressed")
    return DispatchOrderRequest(
        order_id=str(raw.get("order_id") or f"ORD-{req_id}"),
        req_id=req_id,
        vessel_id=str(raw.get("vessel_id") or f"VES-{req_id}"),
        substation_cluster=str(raw["substation_cluster"]),
        min_mw_rating=float(raw["min_mw_rating"]),
        vessel_max_draft_m=float(raw["vessel_max_draft_m"]),
        observed_wave_m=float(raw["observed_wave_m"]),
        dispatch_ts=int(raw["dispatch_ts"]),
        required_capabilities=tuple(raw.get("required_capabilities", ()) or ()),
        transit_duration_s=_opt_int("transit_duration_s"),
        work_duration_s=_opt_int("work_duration_s"),
        evacuation_duration_s=_opt_int("evacuation_duration_s"),
        safety_buffer_s=_opt_int("safety_buffer_s"),
        min_transit_s=_opt_int("min_transit_s"),
        min_evac_s=_opt_int("min_evac_s"),
        min_safety_buffer_s=_opt_int("min_safety_buffer_s"),
        work_compress_floor_ratio=_opt_float("work_compress_floor_ratio"),
        allow_compressed=(None if allow_compressed is None else bool(allow_compressed)),
        require_full_duration=bool(raw.get("require_full_duration", False)),
        priority=int(raw.get("priority", 0)),
    )


def request_fingerprint(req: DispatchOrderRequest) -> str:
    """Deterministic fingerprint of the normalized dispatch intent (idempotency guard)."""
    return hash_canonical_object(
        {
            "order_id": req.order_id,
            "req_id": req.req_id,
            "vessel_id": req.vessel_id,
            "substation_cluster": req.substation_cluster.strip().upper(),
            "min_mw_rating": req.min_mw_rating,
            "vessel_max_draft_m": req.vessel_max_draft_m,
            "observed_wave_m": req.observed_wave_m,
            "dispatch_ts": req.dispatch_ts,
            "required_capabilities": sorted(req.required_capabilities),
            "timing": [
                req.transit_duration_s,
                req.work_duration_s,
                req.evacuation_duration_s,
                req.safety_buffer_s,
                req.min_transit_s,
                req.min_evac_s,
                req.min_safety_buffer_s,
                req.work_compress_floor_ratio,
            ],
            "allow_compressed": req.allow_compressed,
            "require_full_duration": req.require_full_duration,
            "priority": req.priority,
        }
    )


def build_admission_policy(ruleset: WindRulesetConfig, req: DispatchOrderRequest) -> AdmissionPolicy:
    return AdmissionPolicy.from_config(ruleset.dispatch_admission or {}, req.timing_overrides())


def record_from_row(row: dict[str, Any]) -> DispatchOrderRecord:
    """Reconstruct a frozen order record from a vault row (JSON columns decoded)."""
    ranking = tuple(MatchedTurbineSlot(**item) for item in json.loads(row.get("ranking_json") or "[]"))
    attempts = tuple(CandidateAttempt(**item) for item in json.loads(row.get("attempts_json") or "[]"))
    verdict_doc = json.loads(row.get("verdict_json") or "{}")
    return DispatchOrderRecord(
        order_id=str(row["order_id"]),
        req_id=str(row["req_id"]),
        vessel_id=str(row["vessel_id"]),
        turbine_id=row.get("turbine_id"),
        substation_cluster=str(row["substation_cluster"]),
        snapshot_hash=str(row.get("snapshot_hash") or ""),
        epoch_label=str(row.get("epoch_label") or ""),
        status=str(row["status"]),
        outcome_code=str(row["outcome_code"]),
        admission_code=str(row.get("admission_code") or ""),
        request_fingerprint=str(row.get("request_fingerprint") or ""),
        utility_score=float(row.get("utility_score") or 0.0),
        dispatch_prob=float(row.get("dispatch_prob") or 0.0),
        rank_position=int(row.get("rank_position") or 0),
        dispatch_ts=int(row["dispatch_ts"]),
        window_start=int(row.get("window_start") or 0),
        window_end=int(row.get("window_end") or 0),
        remaining_s=int(row.get("remaining_s") or 0),
        full_required_s=int(row.get("full_required_s") or 0),
        hard_floor_s=int(row.get("hard_floor_s") or 0),
        plan=json.loads(row.get("plan_json") or "{}"),
        verdict=verdict_doc,
        ranking=ranking,
        attempts=attempts,
        basis=tuple(json.loads(row.get("basis_json") or "[]")),
        risk_flags=tuple(json.loads(row.get("risk_flags_json") or "[]")),
        alert_id=row.get("alert_id"),
        manifest_id=row.get("manifest_id"),
        revoke_reason=row.get("revoke_reason"),
        linked_ts=row.get("linked_ts"),
        created_ts=int(row["created_ts"]),
        updated_ts=int(row["updated_ts"]),
    )


def make_linkage_id(alert_id: str, manifest_id: str, issued_ts: int) -> str:
    tag = hash_canonical_object(
        {"alert_id": alert_id, "manifest_id": manifest_id, "ts": issued_ts}
    )[:10]
    return f"LNK-{manifest_id}-{tag}"


class DispatchLedgerService:
    """Concurrent-safe dispatch order ledger with admission adjudication and gale linkage."""

    def __init__(
        self,
        vault: WindSqliteVault,
        matcher: CrewWindowMatcherService | None = None,
        ruleset: WindRulesetConfig | None = None,
    ) -> None:
        self._vault = vault
        self._rules = ruleset or load_wind_ruleset()
        self._matcher = matcher or CrewWindowMatcherService(ruleset=self._rules)
        self.last_gale_linkage: GaleLinkageReport | None = None

    # ------------------------------------------------------------------
    # Queries
    # ------------------------------------------------------------------

    def get_order(self, order_id: str) -> DispatchOrderRecord | None:
        row = self._vault.get_dispatch_order(order_id)
        return record_from_row(row) if row is not None else None

    def list_orders(self, status: str | None = None) -> list[DispatchOrderRecord]:
        return [record_from_row(row) for row in self._vault.list_dispatch_orders(status=status)]

    def list_linkages(self) -> list[dict[str, Any]]:
        return self._vault.list_gale_linkages()

    def active_claims(self) -> dict[str, str]:
        """Map turbine_id -> order_id for every currently active claim."""
        return {
            str(o.turbine_id): o.order_id
            for o in self.list_orders()
            if o.status in ACTIVE_ORDER_STATUSES and o.turbine_id
        }

    # ------------------------------------------------------------------
    # Core dispatch
    # ------------------------------------------------------------------

    def assign_crew(
        self,
        segment: BladeInvertedSegment,
        req: DispatchOrderRequest,
        *,
        enable_cache: bool = True,
    ) -> DispatchAssignmentOutcome:
        """Match-rank, adjudicate window duration, and atomically claim one turbine."""
        fingerprint = request_fingerprint(req)

        existing = self._vault.get_dispatch_order(req.order_id)
        if existing is not None:
            if existing.get("request_fingerprint") and existing["request_fingerprint"] != fingerprint:
                raise WindVaultException(
                    "IDEMPOTENCY_KEY_CONFLICT",
                    f"order_id={req.order_id} reused with a different dispatch payload",
                )
            return self._outcome_from_row(existing, idempotent_replay=True)

        policy = build_admission_policy(self._rules, req)
        match = self._matcher.match_single(
            segment, req.to_crew_request(), enable_cache=enable_cache
        )
        ranking: tuple[MatchedTurbineSlot, ...] = tuple(match.candidates)

        attempts: list[CandidateAttempt] = []
        for cand in ranking:
            remaining_s = cand.window_end - req.dispatch_ts
            verdict = evaluate_window_admission(
                remaining_s, policy, require_full_duration=req.require_full_duration
            )

            if not verdict.admitted:
                attempts.append(
                    CandidateAttempt(
                        turbine_id=cand.turbine_id,
                        rank_position=cand.position,
                        utility_score=cand.utility_score,
                        admission_code=verdict.decision_code,
                        claim_outcome=CLAIM_WINDOW_REJECTED,
                        reason=verdict.basis[-1] if verdict.basis else verdict.decision_code,
                    )
                )
                continue

            claimed_attempt = CandidateAttempt(
                turbine_id=cand.turbine_id,
                rank_position=cand.position,
                utility_score=cand.utility_score,
                admission_code=verdict.decision_code,
                claim_outcome=CLAIM_CLAIMED,
                reason="atomic claim acquired (BEGIN IMMEDIATE + active-turbine partial unique index)",
            )
            row = self._build_order_row(
                req=req,
                fingerprint=fingerprint,
                cand=cand,
                match=match,
                verdict=verdict,
                attempts=tuple(attempts) + (claimed_attempt,),
                ranking=ranking,
                status=ORDER_DISPATCHED,
                outcome_code=OUTCOME_DISPATCHED,
                admission_code=verdict.decision_code,
                created_ts=req.dispatch_ts,
            )
            action, saved = self._vault.insert_dispatch_order_checked(row, ACTIVE_ORDER_STATUSES)

            if action == "replay":
                if saved.get("request_fingerprint") and saved["request_fingerprint"] != fingerprint:
                    raise WindVaultException(
                        "IDEMPOTENCY_KEY_CONFLICT",
                        f"order_id={req.order_id} raced with a different dispatch payload",
                    )
                return self._outcome_from_row(saved, idempotent_replay=True)

            if action == "collision":
                clash_id = saved.get("clash_order_id") or saved.get("order_id")
                attempts.append(
                    CandidateAttempt(
                        turbine_id=cand.turbine_id,
                        rank_position=cand.position,
                        utility_score=cand.utility_score,
                        admission_code=verdict.decision_code,
                        claim_outcome=CLAIM_COLLISION,
                        reason=f"turbine already held by active order {clash_id}; skip to next ranked candidate",
                    )
                )
                continue

            record = record_from_row(saved)
            basis = self._dispatch_basis(match, cand, verdict, tuple(attempts) + (claimed_attempt,))
            return DispatchAssignmentOutcome(
                outcome_code=OUTCOME_DISPATCHED,
                order=record,
                snapshot_hash=match.snapshot_hash,
                epoch_label=match.epoch_label,
                candidates=ranking,
                selected=cand,
                verdict=verdict,
                attempts=tuple(attempts) + (claimed_attempt,),
                idempotent_replay=False,
                basis=basis,
            )

        return self._persist_terminal_outcome(
            req=req,
            fingerprint=fingerprint,
            match=match,
            ranking=ranking,
            attempts=tuple(attempts),
        )

    def assign_batch(
        self,
        segment: BladeInvertedSegment,
        requests: list[DispatchOrderRequest],
        *,
        enable_cache: bool = True,
    ) -> list[DispatchAssignmentOutcome]:
        """Assign a batch of orders; every claim is independently atomic and collision-safe."""
        return [self.assign_crew(segment, req, enable_cache=enable_cache) for req in requests]

    # ------------------------------------------------------------------
    # Lifecycle transitions
    # ------------------------------------------------------------------

    def mark_in_transit(self, order_id: str, ts: int) -> DispatchOrderRecord:
        order = self.get_order(order_id)
        if order is None:
            raise WindVaultException("DISPATCH_ORDER_NOT_FOUND", f"order_id={order_id} missing")
        if order.status not in ACTIVE_ORDER_STATUSES:
            raise WindVaultException(
                "DISPATCH_ORDER_STATE_INVALID",
                f"order_id={order_id} status={order.status} cannot move to IN_TRANSIT",
            )
        row = self._vault.update_dispatch_order_status(order_id, "IN_TRANSIT", ts)
        assert row is not None
        return record_from_row(row)

    def complete_order(self, order_id: str, ts: int) -> DispatchOrderRecord:
        return self._transition_terminal(order_id, "COMPLETED", ts)

    def cancel_order(self, order_id: str, ts: int) -> DispatchOrderRecord:
        return self._transition_terminal(order_id, "CANCELLED", ts)

    def _transition_terminal(self, order_id: str, status: str, ts: int) -> DispatchOrderRecord:
        order = self.get_order(order_id)
        if order is None:
            raise WindVaultException("DISPATCH_ORDER_NOT_FOUND", f"order_id={order_id} missing")
        if order.status not in ACTIVE_ORDER_STATUSES:
            raise WindVaultException(
                "DISPATCH_ORDER_STATE_INVALID",
                f"order_id={order_id} status={order.status} is terminal",
            )
        row = self._vault.update_dispatch_order_status(order_id, status, ts)
        assert row is not None
        return record_from_row(row)

    # ------------------------------------------------------------------
    # Gale linkage
    # ------------------------------------------------------------------

    def link_gale_revocation(
        self,
        *,
        alert_id: str,
        manifest_id: str,
        revoked_turbines: tuple[str, ...] | list[str],
        reason: str,
        issued_ts: int,
    ) -> GaleLinkageReport:
        """Link a生效 gale revoke to all active dispatch orders on revoked turbines."""
        linkage_id = make_linkage_id(alert_id, manifest_id, issued_ts)
        data = self._vault.link_gale_affected_orders(
            linkage_id=linkage_id,
            alert_id=alert_id,
            manifest_id=manifest_id,
            revoked_turbines=revoked_turbines,
            reason=reason,
            issued_ts=issued_ts,
            active_statuses=ACTIVE_ORDER_STATUSES,
        )
        affected = tuple(data["affected_order_ids"])
        in_transit = tuple(data["in_transit_order_ids"])
        revoked = tuple(data["revoked_turbines"])
        basis = [
            f"GALE_LINKAGE alert={alert_id} manifest={manifest_id} issued_ts={issued_ts}",
            f"REVOKED_TURBINES={list(revoked)}",
            f"MARKED_ACTIVE_ORDERS={list(affected)} (in_transit={list(in_transit)})",
            "LINKAGE_RULE: active orders (RESERVED/DISPATCHED/IN_TRANSIT) targeting revoked "
            "turbines are marked GALE_REVOKED and release the turbine claim; same order_id "
            "retries replay the marked record without re-occupying the turbine",
        ]
        report = GaleLinkageReport(
            linkage_id=linkage_id,
            alert_id=alert_id,
            manifest_id=manifest_id,
            revoked_turbines=revoked,
            affected_order_ids=affected,
            in_transit_order_ids=in_transit,
            marked_count=int(data["marked_count"]),
            issued_ts=issued_ts,
            basis=tuple(basis),
        )
        self.last_gale_linkage = report
        return report

    # ------------------------------------------------------------------
    # Internals
    # ------------------------------------------------------------------

    def _build_order_row(
        self,
        *,
        req: DispatchOrderRequest,
        fingerprint: str,
        cand: MatchedTurbineSlot,
        match: Any,
        verdict: WindowAdmissionVerdict,
        attempts: tuple[CandidateAttempt, ...],
        ranking: tuple[MatchedTurbineSlot, ...],
        status: str,
        outcome_code: str,
        admission_code: str,
        created_ts: int,
    ) -> dict[str, Any]:
        return {
            "order_id": req.order_id,
            "req_id": req.req_id,
            "vessel_id": req.vessel_id,
            "turbine_id": cand.turbine_id,
            "substation_cluster": req.substation_cluster.strip().upper(),
            "snapshot_hash": match.snapshot_hash,
            "epoch_label": match.epoch_label,
            "status": status,
            "outcome_code": outcome_code,
            "admission_code": admission_code,
            "request_fingerprint": fingerprint,
            "utility_score": cand.utility_score,
            "dispatch_prob": cand.dispatch_prob,
            "rank_position": cand.position,
            "dispatch_ts": req.dispatch_ts,
            "window_start": cand.window_start,
            "window_end": cand.window_end,
            "remaining_s": verdict.remaining_s,
            "full_required_s": verdict.full_required_s,
            "hard_floor_s": verdict.hard_floor_s,
            "plan_json": json.dumps(
                verdict.allocated_plan.as_dict() if verdict.allocated_plan else verdict.requested_plan.as_dict(),
                ensure_ascii=False,
            ),
            "verdict_json": json.dumps(verdict.as_dict(), ensure_ascii=False, sort_keys=True),
            "ranking_json": json.dumps([c.as_dict() for c in ranking], ensure_ascii=False),
            "attempts_json": json.dumps([a.as_dict() for a in attempts], ensure_ascii=False),
            "basis_json": json.dumps(
                list(self._dispatch_basis(match, cand, verdict, attempts)), ensure_ascii=False
            ),
            "risk_flags_json": json.dumps(list(verdict.risk_flags), ensure_ascii=False),
            "alert_id": None,
            "manifest_id": None,
            "revoke_reason": None,
            "linked_ts": None,
            "created_ts": created_ts,
            "updated_ts": created_ts,
        }

    def _persist_terminal_outcome(
        self,
        *,
        req: DispatchOrderRequest,
        fingerprint: str,
        match: Any,
        ranking: tuple[MatchedTurbineSlot, ...],
        attempts: tuple[CandidateAttempt, ...],
    ) -> DispatchAssignmentOutcome:
        if not ranking:
            code = OUTCOME_NO_SAFE_WINDOW
            admission_code = ""
            basis = (
                "NO_SAFE_WINDOW: matcher returned zero feasible turbines "
                "(cluster/MW tier/draft/wave/half-open window/capability filters)",
                "No dispatch order or turbine claim was created; retry with adjusted "
                "vessel/wave/dispatch parameters or wait for a new snapshot epoch.",
            )
        elif all(a.claim_outcome == CLAIM_WINDOW_REJECTED for a in attempts):
            code = OUTCOME_BLOCKED_WINDOW
            admission_code = attempts[0].admission_code if attempts else ""
            basis = tuple(
                f"candidate {a.turbine_id} rank {a.rank_position}: {a.admission_code} - {a.reason}"
                for a in attempts
            ) + (
                "SYSTEM_BOUNDARY_BLOCK: no ranked turbine has a remaining window long enough "
                "for transit+work+evacuation within the admission policy; the order is held "
                "blocked rather than compressing below the safety floor (crew-stranding guard).",
            )
        else:
            code = OUTCOME_ALL_OCCUPIED
            admission_code = next(
                (a.admission_code for a in attempts if a.claim_outcome == CLAIM_COLLISION), ""
            )
            basis = tuple(
                f"candidate {a.turbine_id} rank {a.rank_position}: {a.claim_outcome} - {a.reason}"
                for a in attempts
            ) + (
                "CONCURRENCY_GUARD: every duration-admissible candidate is already held by an "
                "active dispatch order; no turbine was double-dispatched. Retry after an order "
                "completes/cancels or after the next snapshot epoch.",
            )

        row = {
            "order_id": req.order_id,
            "req_id": req.req_id,
            "vessel_id": req.vessel_id,
            "turbine_id": None,
            "substation_cluster": req.substation_cluster.strip().upper(),
            "snapshot_hash": match.snapshot_hash,
            "epoch_label": match.epoch_label,
            "status": ORDER_BLOCKED,
            "outcome_code": code,
            "admission_code": admission_code,
            "request_fingerprint": fingerprint,
            "utility_score": 0.0,
            "dispatch_prob": 0.0,
            "rank_position": 0,
            "dispatch_ts": req.dispatch_ts,
            "window_start": 0,
            "window_end": 0,
            "remaining_s": 0,
            "full_required_s": 0,
            "hard_floor_s": 0,
            "plan_json": "{}",
            "verdict_json": "{}",
            "ranking_json": json.dumps([c.as_dict() for c in ranking], ensure_ascii=False),
            "attempts_json": json.dumps([a.as_dict() for a in attempts], ensure_ascii=False),
            "basis_json": json.dumps(list(basis), ensure_ascii=False),
            "risk_flags_json": "[]",
            "alert_id": None,
            "manifest_id": None,
            "revoke_reason": None,
            "linked_ts": None,
            "created_ts": req.dispatch_ts,
            "updated_ts": req.dispatch_ts,
        }
        action, saved = self._vault.insert_dispatch_order_if_absent(row)
        if action == "exists":
            return self._outcome_from_row(saved, idempotent_replay=True)
        record = record_from_row(saved)
        return DispatchAssignmentOutcome(
            outcome_code=code,
            order=record,
            snapshot_hash=match.snapshot_hash,
            epoch_label=match.epoch_label,
            candidates=ranking,
            selected=None,
            verdict=None,
            attempts=attempts,
            idempotent_replay=False,
            basis=basis,
        )

    @staticmethod
    def _dispatch_basis(
        match: Any,
        cand: MatchedTurbineSlot,
        verdict: WindowAdmissionVerdict,
        attempts: tuple[CandidateAttempt, ...],
    ) -> tuple[str, ...]:
        basis = [
            f"MATCH_RANK: selected rank #{cand.position} {cand.turbine_id} "
            f"blade={cand.blade_model} mw={cand.mw_rating} utility={cand.utility_score} "
            f"dispatch_prob={cand.dispatch_prob} (snapshot={match.snapshot_hash}, "
            f"epoch={match.epoch_label})",
            f"FILTERS: cluster match + half-open window [start={cand.window_start}, "
            f"end={cand.window_end}); wave_limit_m={cand.wave_limit_m}; "
            "draft/MW/capability filters applied by inverted-segment search",
        ]
        basis.extend(verdict.basis)
        basis.append(
            "CLAIM: atomic SQLite claim on turbine with partial unique index over active orders; "
            "concurrent crews cannot hold the same turbine"
        )
        if len(attempts) > 1:
            basis.append(
                "SKIPPED_CANDIDATES: "
                + "; ".join(
                    f"{a.turbine_id}({a.claim_outcome})"
                    for a in attempts[:-1]
                )
            )
        return tuple(basis)

    def _outcome_from_row(self, row: dict[str, Any], *, idempotent_replay: bool) -> DispatchAssignmentOutcome:
        record = record_from_row(row)
        verdict_doc = row.get("verdict_json") or "{}"
        verdict = WindowAdmissionVerdict.from_dict(json.loads(verdict_doc)) if verdict_doc != "{}" else None
        selected = next(
            (c for c in record.ranking if c.turbine_id == record.turbine_id),
            None,
        )
        code = OUTCOME_IDEMPOTENT_REPLAY if idempotent_replay else record.outcome_code
        return DispatchAssignmentOutcome(
            outcome_code=code,
            order=record,
            snapshot_hash=record.snapshot_hash,
            epoch_label=record.epoch_label,
            candidates=record.ranking,
            selected=selected,
            verdict=verdict,
            attempts=record.attempts,
            idempotent_replay=idempotent_replay,
            basis=record.basis,
        )
