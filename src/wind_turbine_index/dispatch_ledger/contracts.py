"""Data contracts for concurrent crew dispatch orders and gale linkage marks."""

from __future__ import annotations

import dataclasses
from typing import Any

from wind_turbine_index.crew_window_matcher.contracts import CrewDispatchRequest, MatchedTurbineSlot
from wind_turbine_index.dispatch_ledger.admission import WindowAdmissionVerdict

# Dispatch order lifecycle states
ORDER_RESERVED = "RESERVED"
ORDER_DISPATCHED = "DISPATCHED"
ORDER_IN_TRANSIT = "IN_TRANSIT"
ORDER_COMPLETED = "COMPLETED"
ORDER_CANCELLED = "CANCELLED"
ORDER_GALE_REVOKED = "GALE_REVOKED"
ORDER_BLOCKED = "BLOCKED"

# Statuses that hold an active turbine claim (partial unique index guard)
ACTIVE_ORDER_STATUSES: tuple[str, ...] = (
    ORDER_RESERVED,
    ORDER_DISPATCHED,
    ORDER_IN_TRANSIT,
)

# Assignment outcome codes
OUTCOME_DISPATCHED = "DISPATCHED"
OUTCOME_IDEMPOTENT_REPLAY = "IDEMPOTENT_REPLAY"
OUTCOME_NO_SAFE_WINDOW = "NO_SAFE_WINDOW"
OUTCOME_BLOCKED_WINDOW = "BLOCKED_WINDOW_DURATION"
OUTCOME_ALL_OCCUPIED = "ALL_TURBINES_OCCUPIED"

# Per-candidate claim/attempt outcomes
CLAIM_CLAIMED = "CLAIMED"
CLAIM_COLLISION = "CLAIM_COLLISION"
CLAIM_WINDOW_REJECTED = "WINDOW_REJECTED"
CLAIM_NOT_RANKED = "NOT_RANKED"


@dataclasses.dataclass(frozen=True)
class DispatchOrderRequest:
    """One crew/vessel dispatch intent. ``order_id`` is the idempotency key."""

    order_id: str
    req_id: str
    vessel_id: str
    substation_cluster: str
    min_mw_rating: float
    vessel_max_draft_m: float
    observed_wave_m: float
    dispatch_ts: int
    required_capabilities: tuple[str, ...] = ()
    # Optional per-order timing overrides (seconds); None -> ruleset policy
    transit_duration_s: int | None = None
    work_duration_s: int | None = None
    evacuation_duration_s: int | None = None
    safety_buffer_s: int | None = None
    min_transit_s: int | None = None
    min_evac_s: int | None = None
    min_safety_buffer_s: int | None = None
    work_compress_floor_ratio: float | None = None
    # None -> ruleset ``allow_compressed_admission``; True/False overrides
    allow_compressed: bool | None = None
    require_full_duration: bool = False
    priority: int = 0

    def to_crew_request(self) -> CrewDispatchRequest:
        return CrewDispatchRequest(
            req_id=self.req_id,
            substation_cluster=self.substation_cluster,
            min_mw_rating=self.min_mw_rating,
            vessel_max_draft_m=self.vessel_max_draft_m,
            observed_wave_m=self.observed_wave_m,
            dispatch_ts=self.dispatch_ts,
            required_capabilities=tuple(self.required_capabilities),
        )

    def timing_overrides(self) -> dict[str, Any]:
        overrides: dict[str, Any] = {}
        for field in (
            "transit_duration_s",
            "work_duration_s",
            "evacuation_duration_s",
            "safety_buffer_s",
            "min_transit_s",
            "min_evac_s",
            "min_safety_buffer_s",
            "work_compress_floor_ratio",
        ):
            value = getattr(self, field)
            if value is not None:
                overrides[field] = value
        if self.allow_compressed is not None:
            overrides["allow_compressed_admission"] = self.allow_compressed
        return overrides


@dataclasses.dataclass(frozen=True)
class CandidateAttempt:
    """One ranked candidate's admission + atomic claim result."""

    turbine_id: str
    rank_position: int
    utility_score: float
    admission_code: str
    claim_outcome: str
    reason: str

    def as_dict(self) -> dict[str, Any]:
        return {
            "turbine_id": self.turbine_id,
            "rank_position": self.rank_position,
            "utility_score": self.utility_score,
            "admission_code": self.admission_code,
            "claim_outcome": self.claim_outcome,
            "reason": self.reason,
        }


@dataclasses.dataclass(frozen=True)
class DispatchOrderRecord:
    """Persisted dispatch order (派船单) with its adjudication basis."""

    order_id: str
    req_id: str
    vessel_id: str
    turbine_id: str | None
    substation_cluster: str
    snapshot_hash: str
    epoch_label: str
    status: str
    outcome_code: str
    admission_code: str
    request_fingerprint: str
    utility_score: float
    dispatch_prob: float
    rank_position: int
    dispatch_ts: int
    window_start: int
    window_end: int
    remaining_s: int
    full_required_s: int
    hard_floor_s: int
    plan: dict[str, Any]
    verdict: dict[str, Any]
    ranking: tuple[MatchedTurbineSlot, ...]
    attempts: tuple[CandidateAttempt, ...]
    basis: tuple[str, ...]
    risk_flags: tuple[str, ...]
    alert_id: str | None
    manifest_id: str | None
    revoke_reason: str | None
    linked_ts: int | None
    created_ts: int
    updated_ts: int

    def as_dict(self) -> dict[str, Any]:
        return {
            "order_id": self.order_id,
            "req_id": self.req_id,
            "vessel_id": self.vessel_id,
            "turbine_id": self.turbine_id,
            "substation_cluster": self.substation_cluster,
            "snapshot_hash": self.snapshot_hash,
            "epoch_label": self.epoch_label,
            "status": self.status,
            "outcome_code": self.outcome_code,
            "admission_code": self.admission_code,
            "utility_score": self.utility_score,
            "dispatch_prob": self.dispatch_prob,
            "rank_position": self.rank_position,
            "dispatch_ts": self.dispatch_ts,
            "window_start": self.window_start,
            "window_end": self.window_end,
            "remaining_s": self.remaining_s,
            "full_required_s": self.full_required_s,
            "hard_floor_s": self.hard_floor_s,
            "plan": self.plan,
            "verdict": self.verdict,
            "ranking": [c.as_dict() for c in self.ranking],
            "attempts": [a.as_dict() for a in self.attempts],
            "basis": list(self.basis),
            "risk_flags": list(self.risk_flags),
            "alert_id": self.alert_id,
            "manifest_id": self.manifest_id,
            "revoke_reason": self.revoke_reason,
            "linked_ts": self.linked_ts,
            "created_ts": self.created_ts,
            "updated_ts": self.updated_ts,
        }


@dataclasses.dataclass(frozen=True)
class DispatchAssignmentOutcome:
    """Result of match-sort -> window adjudication -> atomic claim for one order."""

    outcome_code: str
    order: DispatchOrderRecord | None
    snapshot_hash: str
    epoch_label: str
    candidates: tuple[MatchedTurbineSlot, ...]
    selected: MatchedTurbineSlot | None
    verdict: WindowAdmissionVerdict | None
    attempts: tuple[CandidateAttempt, ...]
    idempotent_replay: bool
    basis: tuple[str, ...]

    def as_dict(self) -> dict[str, Any]:
        return {
            "outcome_code": self.outcome_code,
            "idempotent_replay": self.idempotent_replay,
            "snapshot_hash": self.snapshot_hash,
            "epoch_label": self.epoch_label,
            "selected_turbine_id": self.selected.turbine_id if self.selected else None,
            "verdict": self.verdict.as_dict() if self.verdict is not None else None,
            "attempts": [a.as_dict() for a in self.attempts],
            "candidates": [c.as_dict() for c in self.candidates],
            "order": self.order.as_dict() if self.order is not None else None,
            "basis": list(self.basis),
        }


@dataclasses.dataclass(frozen=True)
class GaleLinkageReport:
    """Linkage result marking in-transit/active dispatch orders after a gale revoke."""

    linkage_id: str
    alert_id: str
    manifest_id: str
    revoked_turbines: tuple[str, ...]
    affected_order_ids: tuple[str, ...]
    in_transit_order_ids: tuple[str, ...]
    marked_count: int
    issued_ts: int
    basis: tuple[str, ...]

    def as_dict(self) -> dict[str, Any]:
        return {
            "linkage_id": self.linkage_id,
            "alert_id": self.alert_id,
            "manifest_id": self.manifest_id,
            "revoked_turbines": list(self.revoked_turbines),
            "affected_order_ids": list(self.affected_order_ids),
            "in_transit_order_ids": list(self.in_transit_order_ids),
            "marked_count": self.marked_count,
            "issued_ts": self.issued_ts,
            "basis": list(self.basis),
        }
