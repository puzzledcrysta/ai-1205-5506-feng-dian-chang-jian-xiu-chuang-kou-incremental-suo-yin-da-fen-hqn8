"""Critical near-close window duration adjudication for vessel dispatch.

The full offshore process is ``航渡 (transit outbound) -> 检修作业 (work)
-> 撤离 (evacuation/return)`` plus a safety buffer.  When the remaining
half-open window cannot cover the full plan the system itself rules the
admission boundary:

* ``remaining >= full_required``            -> ``ADMIT_FULL`` (plan untouched);
* ``hard_floor <= remaining < full_required`` -> ``ADMIT_COMPRESSED`` with a
  deterministic least-compression allocation that never crosses the
  irreducible transit/evacuation/work-compression floors;
* ``remaining < hard_floor``                -> ``REJECT_BELOW_HARD_FLOOR``
  (direct block: even the minimum safe process cannot finish, preventing
  crew stranding at sea);
* a caller demanding the uncompressed plan in the critical band gets
  ``REJECT_FULL_PLAN_REQUIRED``.

The hard floor is an *inclusive* boundary: equality is admitted with the
maximally compressed, still-safe schedule.
"""

from __future__ import annotations

import dataclasses
import math
from typing import Any

# Decision codes
DECISION_ADMIT_FULL = "ADMIT_FULL"
DECISION_ADMIT_COMPRESSED = "ADMIT_COMPRESSED"
DECISION_REJECT_HARD_FLOOR = "REJECT_WINDOW_BELOW_HARD_FLOOR"
DECISION_REJECT_FULL_REQUIRED = "REJECT_FULL_PLAN_REQUIRED"
DECISION_REJECT_POLICY_DISABLED = "REJECT_COMPRESSION_POLICY_DISABLED"

ADMITTED_CODES = frozenset({DECISION_ADMIT_FULL, DECISION_ADMIT_COMPRESSED})

# Risk flags attached to compressed allocations
RISK_BUFFER_REDUCED = "SAFETY_BUFFER_REDUCED"
RISK_WORK_COMPRESSED = "WORK_DURATION_COMPRESSED"
RISK_TRANSIT_COMPRESSED = "TRANSIT_DURATION_COMPRESSED"
RISK_EVAC_COMPRESSED = "EVACUATION_DURATION_COMPRESSED"

_COMPONENT_RISK = {
    "safety_buffer_s": RISK_BUFFER_REDUCED,
    "work_s": RISK_WORK_COMPRESSED,
    "transit_s": RISK_TRANSIT_COMPRESSED,
    "evacuation_s": RISK_EVAC_COMPRESSED,
}


@dataclasses.dataclass(frozen=True)
class WindowTimingPlan:
    """Sequential timing budget (seconds) for the transit-work-evacuate flow."""

    transit_s: int
    work_s: int
    evacuation_s: int
    safety_buffer_s: int

    @property
    def total_s(self) -> int:
        return int(self.transit_s + self.work_s + self.evacuation_s + self.safety_buffer_s)

    def as_dict(self) -> dict[str, int]:
        return {
            "transit_duration_s": int(self.transit_s),
            "work_duration_s": int(self.work_s),
            "evacuation_duration_s": int(self.evacuation_s),
            "safety_buffer_s": int(self.safety_buffer_s),
            "total_required_s": self.total_s,
        }

    @classmethod
    def from_dict(cls, doc: dict[str, Any]) -> "WindowTimingPlan":
        return cls(
            transit_s=int(doc["transit_duration_s"]),
            work_s=int(doc["work_duration_s"]),
            evacuation_s=int(doc["evacuation_duration_s"]),
            safety_buffer_s=int(doc["safety_buffer_s"]),
        )


@dataclasses.dataclass(frozen=True)
class CompressionStep:
    """One deterministic compression applied while fitting a critical window."""

    component: str
    requested_s: int
    allocated_s: int
    floor_s: int
    cut_s: int

    def as_dict(self) -> dict[str, Any]:
        return {
            "component": self.component,
            "requested_s": int(self.requested_s),
            "allocated_s": int(self.allocated_s),
            "floor_s": int(self.floor_s),
            "cut_s": int(self.cut_s),
        }


@dataclasses.dataclass(frozen=True)
class AdmissionPolicy:
    """Configurable critical-window boundary (all durations in seconds)."""

    transit_duration_s: int = 1800          # planned outbound transit (30 min)
    work_duration_s: int = 5400             # planned repair work (90 min)
    evacuation_duration_s: int = 1800       # planned evacuation/return (30 min)
    safety_buffer_s: int = 600              # contingency buffer (10 min)
    min_transit_s: int = 900                # irreducible sailing floor (15 min)
    min_evac_s: int = 900                   # irreducible evacuation floor (15 min)
    min_safety_buffer_s: int = 300          # minimum retained contingency (5 min)
    work_compress_floor_ratio: float = 0.6  # repair may shrink to 60% of plan
    allow_compressed_admission: bool = True

    def __post_init__(self) -> None:
        if self.transit_duration_s <= 0 or self.work_duration_s <= 0:
            raise ValueError("planned durations must be positive")
        if not 0.0 < self.work_compress_floor_ratio <= 1.0:
            raise ValueError("work_compress_floor_ratio must be in (0, 1]")
        if self.min_transit_s > self.transit_duration_s:
            raise ValueError("min_transit_s cannot exceed planned transit")
        if self.min_evac_s > self.evacuation_duration_s:
            raise ValueError("min_evac_s cannot exceed planned evacuation")
        if self.min_safety_buffer_s > self.safety_buffer_s:
            raise ValueError("min_safety_buffer_s cannot exceed planned buffer")
        floor_work = self.work_floor_s
        if floor_work > self.work_duration_s:
            raise ValueError("compressed work floor cannot exceed planned work")

    @property
    def work_floor_s(self) -> int:
        return int(math.floor(self.work_duration_s * self.work_compress_floor_ratio + 1e-9))

    @property
    def requested_plan(self) -> WindowTimingPlan:
        return WindowTimingPlan(
            transit_s=self.transit_duration_s,
            work_s=self.work_duration_s,
            evacuation_s=self.evacuation_duration_s,
            safety_buffer_s=self.safety_buffer_s,
        )

    @property
    def hard_floor_plan(self) -> WindowTimingPlan:
        return WindowTimingPlan(
            transit_s=self.min_transit_s,
            work_s=self.work_floor_s,
            evacuation_s=self.min_evac_s,
            safety_buffer_s=self.min_safety_buffer_s,
        )

    @property
    def full_required_s(self) -> int:
        return self.requested_plan.total_s

    @property
    def hard_floor_s(self) -> int:
        return self.hard_floor_plan.total_s

    @classmethod
    def from_config(cls, config: dict[str, Any] | None, overrides: dict[str, Any] | None = None) -> "AdmissionPolicy":
        """Build a policy from the ruleset ``dispatch_admission`` block plus per-request overrides."""
        known = {f.name for f in dataclasses.fields(cls)}
        merged: dict[str, Any] = {}
        for source in (config or {}, overrides or {}):
            for key, value in source.items():
                if key in known and value is not None:
                    merged[key] = value
        coerced: dict[str, Any] = {}
        int_fields = {
            "transit_duration_s", "work_duration_s", "evacuation_duration_s",
            "safety_buffer_s", "min_transit_s", "min_evac_s", "min_safety_buffer_s",
        }
        for key, value in merged.items():
            if key in int_fields:
                coerced[key] = int(value)
            elif key == "work_compress_floor_ratio":
                coerced[key] = float(value)
            elif key == "allow_compressed_admission":
                coerced[key] = bool(value)
            else:
                coerced[key] = value
        return cls(**coerced)


@dataclasses.dataclass(frozen=True)
class WindowAdmissionVerdict:
    """System adjudication of whether a crew order may enter a closing window."""

    decision_code: str
    admitted: bool
    remaining_s: int
    full_required_s: int
    hard_floor_s: int
    requested_plan: WindowTimingPlan
    allocated_plan: WindowTimingPlan | None
    compression: tuple[CompressionStep, ...]
    risk_flags: tuple[str, ...]
    boundary_headroom_s: int
    schedule_slack_s: int
    basis: tuple[str, ...]

    @property
    def compressed(self) -> bool:
        return self.decision_code == DECISION_ADMIT_COMPRESSED

    def as_dict(self) -> dict[str, Any]:
        return {
            "decision_code": self.decision_code,
            "admitted": self.admitted,
            "remaining_window_s": int(self.remaining_s),
            "full_required_s": int(self.full_required_s),
            "hard_floor_s": int(self.hard_floor_s),
            "boundary_rule": "HARD_FLOOR_INCLUSIVE",
            "boundary_headroom_s": int(self.boundary_headroom_s),
            "schedule_slack_s": int(self.schedule_slack_s),
            "requested_plan": self.requested_plan.as_dict(),
            "allocated_plan": self.allocated_plan.as_dict() if self.allocated_plan else None,
            "compression": [step.as_dict() for step in self.compression],
            "risk_flags": list(self.risk_flags),
            "basis": list(self.basis),
        }

    @classmethod
    def from_dict(cls, doc: dict[str, Any]) -> "WindowAdmissionVerdict":
        return cls(
            decision_code=str(doc["decision_code"]),
            admitted=bool(doc["admitted"]),
            remaining_s=int(doc["remaining_window_s"]),
            full_required_s=int(doc["full_required_s"]),
            hard_floor_s=int(doc["hard_floor_s"]),
            requested_plan=WindowTimingPlan.from_dict(doc["requested_plan"]),
            allocated_plan=(
                WindowTimingPlan.from_dict(doc["allocated_plan"])
                if doc.get("allocated_plan") else None
            ),
            compression=tuple(
                CompressionStep(
                    component=str(s["component"]),
                    requested_s=int(s["requested_s"]),
                    allocated_s=int(s["allocated_s"]),
                    floor_s=int(s["floor_s"]),
                    cut_s=int(s["cut_s"]),
                )
                for s in doc.get("compression", ())
            ),
            risk_flags=tuple(doc.get("risk_flags", ())),
            boundary_headroom_s=int(doc.get("boundary_headroom_s", 0)),
            schedule_slack_s=int(doc.get("schedule_slack_s", 0)),
            basis=tuple(doc.get("basis", ())),
        )


def evaluate_window_admission(
    remaining_s: int,
    policy: AdmissionPolicy,
    *,
    require_full_duration: bool = False,
) -> WindowAdmissionVerdict:
    """Adjudicate the critical-window boundary for one candidate turbine slot.

    ``remaining_s = window_end - dispatch_ts`` under the half-open window
    contract ``[window_start, window_end)``.
    """
    remaining = int(remaining_s)
    requested = policy.requested_plan
    full_required = requested.total_s
    hard_floor = policy.hard_floor_s
    headroom = remaining - hard_floor

    basis: list[str] = [
        f"REMAINING_WINDOW_S={remaining} (window_end - dispatch_ts, half-open [start,end))",
        f"FULL_PROCESS_REQUIRED_S={full_required} "
        f"(transit {requested.transit_s}+work {requested.work_s}"
        f"+evac {requested.evacuation_s}+buffer {requested.safety_buffer_s})",
        f"HARD_FLOOR_S={hard_floor} "
        f"(min_transit {policy.min_transit_s}+work_floor {policy.work_floor_s}"
        f"+min_evac {policy.min_evac_s}+min_buffer {policy.min_safety_buffer_s})",
    ]

    if require_full_duration and remaining < full_required:
        basis.append(
            f"RULE_FULL_DURATION_REQUIRED: caller demands uncompressed plan; "
            f"shortfall_vs_full_s={full_required - remaining}"
        )
        return WindowAdmissionVerdict(
            decision_code=DECISION_REJECT_FULL_REQUIRED,
            admitted=False,
            remaining_s=remaining,
            full_required_s=full_required,
            hard_floor_s=hard_floor,
            requested_plan=requested,
            allocated_plan=None,
            compression=(),
            risk_flags=(),
            boundary_headroom_s=headroom,
            schedule_slack_s=0,
            basis=tuple(basis),
        )

    if remaining >= full_required:
        basis.append(
            f"RULE_ADMIT_FULL: remaining_s={remaining} >= full_required_s={full_required}; "
            "complete transit-work-evacuation with planned buffer"
        )
        return WindowAdmissionVerdict(
            decision_code=DECISION_ADMIT_FULL,
            admitted=True,
            remaining_s=remaining,
            full_required_s=full_required,
            hard_floor_s=hard_floor,
            requested_plan=requested,
            allocated_plan=requested,
            compression=(),
            risk_flags=(),
            boundary_headroom_s=headroom,
            schedule_slack_s=remaining - full_required,
            basis=tuple(basis),
        )

    # Critical band: full plan does not fit. The system owns the boundary.
    if not policy.allow_compressed_admission:
        basis.append(
            "RULE_COMPRESSION_DISABLED: ruleset sets allow_compressed_admission=false; "
            "critical short window is blocked"
        )
        return WindowAdmissionVerdict(
            decision_code=DECISION_REJECT_POLICY_DISABLED,
            admitted=False,
            remaining_s=remaining,
            full_required_s=full_required,
            hard_floor_s=hard_floor,
            requested_plan=requested,
            allocated_plan=None,
            compression=(),
            risk_flags=(),
            boundary_headroom_s=headroom,
            schedule_slack_s=0,
            basis=tuple(basis),
        )

    if remaining < hard_floor:
        basis.append(
            f"RULE_HARD_FLOOR_BLOCK (boundary inclusive at {hard_floor}s): "
            f"remaining_s={remaining} < hard_floor_s={hard_floor}; "
            f"shortfall_vs_floor_s={hard_floor - remaining}"
        )
        basis.append(
            "STRANDING_RISK: even the irreducible outbound transit and evacuation legs "
            "plus minimum repair cannot finish before window_end; direct block prevents "
            "crew stranded at sea and rejects the emergency short window"
        )
        return WindowAdmissionVerdict(
            decision_code=DECISION_REJECT_HARD_FLOOR,
            admitted=False,
            remaining_s=remaining,
            full_required_s=full_required,
            hard_floor_s=hard_floor,
            requested_plan=requested,
            allocated_plan=None,
            compression=(),
            risk_flags=(),
            boundary_headroom_s=headroom,
            schedule_slack_s=0,
            basis=tuple(basis),
        )

    # Critical band admissible: allocate the least-compressed safe schedule by
    # consuming the shortfall in safety-priority order: buffer slack first,
    # then bounded work compression, then irreducible leg floors.
    alloc = {
        "transit_s": requested.transit_s,
        "work_s": requested.work_s,
        "evacuation_s": requested.evacuation_s,
        "safety_buffer_s": requested.safety_buffer_s,
    }
    floors = {
        "safety_buffer_s": policy.min_safety_buffer_s,
        "work_s": policy.work_floor_s,
        "transit_s": policy.min_transit_s,
        "evacuation_s": policy.min_evac_s,
    }
    shortfall = full_required - remaining
    steps: list[CompressionStep] = []
    for component in ("safety_buffer_s", "work_s", "transit_s", "evacuation_s"):
        if shortfall <= 0:
            break
        room = alloc[component] - floors[component]
        cut = min(shortfall, max(0, room))
        if cut <= 0:
            continue
        requested_value = alloc[component]
        alloc[component] -= cut
        shortfall -= cut
        steps.append(
            CompressionStep(
                component=component,
                requested_s=requested_value,
                allocated_s=alloc[component],
                floor_s=floors[component],
                cut_s=cut,
            )
        )

    allocated = WindowTimingPlan(
        transit_s=alloc["transit_s"],
        work_s=alloc["work_s"],
        evacuation_s=alloc["evacuation_s"],
        safety_buffer_s=alloc["safety_buffer_s"],
    )
    risk_flags: list[str] = []
    for step in steps:
        flag = _COMPONENT_RISK.get(step.component)
        if flag and flag not in risk_flags:
            risk_flags.append(flag)
    work_step = next((s for s in steps if s.component == "work_s"), None)
    if work_step is not None and requested.work_s > 0:
        risk_flags.append(
            f"WORK_COMPRESSION_RATIO={allocated.work_s / requested.work_s:.3f}"
            f" (floor_ratio={policy.work_compress_floor_ratio:.2f})"
        )

    basis.append(
        f"RULE_CRITICAL_BAND_ADMIT: hard_floor_s={hard_floor} <= remaining_s={remaining} "
        f"< full_required_s={full_required}; system adjudicates compressed admission at the "
        "inclusive hard boundary"
    )
    for step in steps:
        basis.append(
            f"COMPRESSION {step.component}: {step.requested_s}s -> {step.allocated_s}s "
            f"(floor {step.floor_s}s, cut {step.cut_s}s)"
        )
    if risk_flags:
        basis.append("SAFETY_FLAGS: " + ", ".join(risk_flags))
    basis.append(
        f"BOUNDARY_HEADROOM_S={headroom} (remaining above absolute floor); "
        f"allocated_total_s={allocated.total_s} <= remaining_s={remaining}"
    )

    return WindowAdmissionVerdict(
        decision_code=DECISION_ADMIT_COMPRESSED,
        admitted=True,
        remaining_s=remaining,
        full_required_s=full_required,
        hard_floor_s=hard_floor,
        requested_plan=requested,
        allocated_plan=allocated,
        compression=tuple(steps),
        risk_flags=tuple(risk_flags),
        boundary_headroom_s=headroom,
        schedule_slack_s=remaining - allocated.total_s,
        basis=tuple(basis),
    )
