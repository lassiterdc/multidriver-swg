"""The interactive-decision-support system: its closed judgement table and the decision views built from it.

`judgements` holds the frozen `Judgement` rows, the `Candidate` and `ComparisonUnit` records, the `CandidateAdapter`
Protocol and `resolve_adapter`; it and the page engine use only the standard library. `statistic_evidence` imports numpy
and scipy, and `figures` imports matplotlib; `THIRD_PARTY_PACKAGES` declares those three distributions.
"""

from multidriver_swg.interactive_decision_support.judgements import (
    JUDGEMENTS,
    Candidate,
    CandidateAdapter,
    ComparisonUnit,
    Judgement,
    resolve_adapter,
)

THIRD_PARTY_PACKAGES: tuple[str, ...] = ("matplotlib", "numpy", "scipy")

__all__ = [
    "JUDGEMENTS",
    "Candidate",
    "CandidateAdapter",
    "ComparisonUnit",
    "Judgement",
    "THIRD_PARTY_PACKAGES",
    "resolve_adapter",
]
