"""The replication summary of one validation cell: attempted, tested and eligible counts, and the conditional rate.

The replication rule gives each cell a conditional rejection rate over simulated replicates, stated as conditional on the one
observed record. Under the reuse qualification `descriptive`, a cell's replicates carry no decision, so its eligible
count is zero and it publishes its attempted and tested counts and no rate. A qualified cell counts as eligible only
the tested replicates whose result carries a decision under the route's rule: a nominal tau result is tested and never
eligible. The rate is the rejection count over the eligible count, and a binomial interval is attached only when the
replicate design states that the eligible replicates are conditionally independent given the observed record and share
one conditional rejection probability.
"""

from __future__ import annotations

import math
from collections.abc import Iterable, Mapping
from dataclasses import dataclass

from scipy import stats

RATE_INTERVAL_LEVEL = 0.95
RATE_INTERVAL_METHOD = "wilson"

NO_REPLICATE_ATTEMPTED = "no replicate was attempted"
NO_REPLICATE_TESTED = "no replicate was tested"
DESCRIPTIVE_REASON = "no replicate carries a decision under reuse qualification 'descriptive'"
NO_ELIGIBLE_REASON = "no tested replicate carries a decision"
REJECT = "reject"
TESTED = "tested"
NOT_TESTED = "not tested"
MATCHED = "matched"
NOMINAL = "nominal"
DESCRIPTIVE = "descriptive"


class ReplicationError(ValueError):
    """A replicate, design or summary this module refuses."""


@dataclass(frozen=True)
class ReplicateDesign:
    """What one replicate is, and whether its eligible replicates support a binomial interval."""

    description: str
    conditional_independence: bool
    one_rejection_probability: bool

    def __post_init__(self) -> None:
        if not isinstance(self.description, str) or not self.description.strip():
            raise ReplicationError(
                f"replicate design description is {self.description!r}: one replicate is stated in non-empty text"
            )
        for name in ("conditional_independence", "one_rejection_probability"):
            value = getattr(self, name)
            if not isinstance(value, bool):
                raise ReplicationError(f"replicate design {name} is {value!r}: it is a boolean")

    def to_document(self) -> dict[str, object]:
        """Return the design as the record's `replicate_design` object."""
        return {
            "description": self.description,
            "conditional_independence": self.conditional_independence,
            "one_rejection_probability": self.one_rejection_probability,
        }


@dataclass(frozen=True)
class ReplicateOutcome:
    """One replicate's result: whether it was tested, whether it rejected, and its calibration."""

    status: str
    rejected: bool | None = None
    calibration: str | None = None

    def __post_init__(self) -> None:
        if self.status not in (TESTED, NOT_TESTED):
            raise ReplicationError(f"replicate status is {self.status!r}: it is {TESTED!r} or {NOT_TESTED!r}")
        if self.rejected is not None and not isinstance(self.rejected, bool):
            raise ReplicationError(f"replicate rejected is {self.rejected!r}: it is a boolean or None")
        if self.rejected is not None and self.status != TESTED:
            raise ReplicationError(
                f"a replicate with status {self.status!r} carries rejected {self.rejected!r}: only a tested "
                "replicate carries a decision"
            )
        if self.calibration not in (None, MATCHED, NOMINAL):
            raise ReplicationError(
                f"replicate calibration is {self.calibration!r}: it is {MATCHED!r}, {NOMINAL!r} or None"
            )


def outcome_from_tau_result(result: object) -> ReplicateOutcome:
    """Return the `ReplicateOutcome` of one `TauTestResult` or tau result mapping, without copies."""
    if isinstance(result, Mapping):
        status = result.get("status")
        calibration = result.get("calibration")
        decision = result.get("result", result.get("decision"))
    else:
        status = getattr(result, "status", None)
        calibration = getattr(result, "calibration", None)
        decision = getattr(result, "result", None)
    rejected = decision == REJECT if decision is not None else None
    if status == TESTED and calibration == NOMINAL:
        # A nominal tau result is tested, publishes descriptive evidence and carries no decision.
        rejected = None
    return ReplicateOutcome(status=str(status), rejected=rejected, calibration=calibration)


def _eligible(outcome: ReplicateOutcome, reuse_qualification: str) -> bool:
    """Whether a tested replicate carries a decision under `reuse_qualification`."""
    if reuse_qualification == DESCRIPTIVE:
        return False
    if outcome.status != TESTED or outcome.rejected is None:
        return False
    return outcome.calibration != NOMINAL


def _binomial_interval(successes: int, trials: int, level: float = RATE_INTERVAL_LEVEL) -> tuple[float, float]:
    """The two-sided `level` binomial interval of `successes` out of `trials` (Wilson score)."""
    if trials <= 0:
        raise ReplicationError(f"a binomial interval needs a positive trial count and was given {trials}")
    if not 0.0 < level < 1.0:
        raise ReplicationError(f"interval level is {level!r}: it lies strictly between 0 and 1")
    if successes < 0 or successes > trials:
        raise ReplicationError(f"successes {successes} is outside 0..{trials}")
    found = stats.binomtest(successes, trials).proportion_ci(confidence_level=level, method=RATE_INTERVAL_METHOD)
    return float(found.low), float(found.high)


def summarize_replicates(
    outcomes: Iterable[ReplicateOutcome],
    *,
    replicate_design: ReplicateDesign,
    reuse_qualification: str = DESCRIPTIVE,
    target: str = "conditional rejection rate given the observed record",
    precision: str = "binomial interval at the eligible count where the replicate design admits one",
) -> dict[str, object]:
    """Return the record's `replication_summary` object for `outcomes`.

    The attempted count is every outcome, the tested count those with status `tested`, and the eligible count those
    tested replicates carrying a decision under the reuse qualification. At an eligible count of zero the summary
    states the reason and carries no `rejection_count`, no `rate` and no `rate_interval`. At an eligible count above
    zero it carries `rejection_count` and `rate`, and a binomial interval only when the design states conditional
    independence and one rejection probability.
    """
    listed = list(outcomes)
    for index, outcome in enumerate(listed):
        if not isinstance(outcome, ReplicateOutcome):
            raise ReplicationError(f"replicate {index} is {outcome!r}: each replicate is a ReplicateOutcome")
    if not isinstance(replicate_design, ReplicateDesign):
        raise ReplicationError(f"replicate design is {replicate_design!r}: it is a ReplicateDesign")
    if not isinstance(reuse_qualification, str) or not reuse_qualification.strip():
        raise ReplicationError(f"reuse qualification is {reuse_qualification!r}: it is non-empty text")
    for name, value in (("target", target), ("precision", precision)):
        if not isinstance(value, str) or not value.strip():
            raise ReplicationError(f"replication summary {name} is {value!r}: it is non-empty text")
    attempted = len(listed)
    tested = sum(1 for outcome in listed if outcome.status == TESTED)
    eligible = [outcome for outcome in listed if _eligible(outcome, reuse_qualification)]
    summary: dict[str, object] = {
        "attempted": attempted,
        "tested": tested,
        "eligible": len(eligible),
        "replicate_design": replicate_design.to_document(),
        "target": target,
        "precision": precision,
    }
    if not eligible:
        if attempted == 0:
            reason = NO_REPLICATE_ATTEMPTED
        elif tested == 0:
            reason = NO_REPLICATE_TESTED
        elif reuse_qualification == DESCRIPTIVE:
            reason = DESCRIPTIVE_REASON
        else:
            reason = NO_ELIGIBLE_REASON
        summary["reason"] = reason
        return summary
    rejections = sum(1 for outcome in eligible if outcome.rejected)
    rate = rejections / len(eligible)
    if not math.isfinite(rate):
        raise ReplicationError(f"rejection rate {rate!r} is not finite")
    summary["rejection_count"] = rejections
    summary["rate"] = rate
    if replicate_design.conditional_independence and replicate_design.one_rejection_probability:
        lower, upper = _binomial_interval(rejections, len(eligible))
        summary["rate_interval"] = [lower, upper]
    return summary


__all__ = [
    "DESCRIPTIVE",
    "DESCRIPTIVE_REASON",
    "MATCHED",
    "NOMINAL",
    "NO_ELIGIBLE_REASON",
    "NO_REPLICATE_ATTEMPTED",
    "NO_REPLICATE_TESTED",
    "NOT_TESTED",
    "RATE_INTERVAL_LEVEL",
    "RATE_INTERVAL_METHOD",
    "REJECT",
    "TESTED",
    "ReplicateDesign",
    "ReplicateOutcome",
    "ReplicationError",
    "outcome_from_tau_result",
    "summarize_replicates",
]
