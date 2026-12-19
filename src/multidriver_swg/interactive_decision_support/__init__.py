"""The interactive-decision-support system: its closed judgement table and the decision views built from it.

`judgements` holds the frozen `Judgement` rows, the `Candidate` and `ComparisonUnit` records, the `CandidateAdapter`
Protocol and `resolve_adapter`. This package declares no third-party imports: the table and its interface use only
the standard library.
"""

from multidriver_swg.interactive_decision_support.judgements import (
    JUDGEMENTS,
    Candidate,
    CandidateAdapter,
    ComparisonUnit,
    Judgement,
    resolve_adapter,
)

THIRD_PARTY_PACKAGES: tuple[str, ...] = ()

__all__ = [
    "JUDGEMENTS",
    "Candidate",
    "CandidateAdapter",
    "ComparisonUnit",
    "Judgement",
    "THIRD_PARTY_PACKAGES",
    "resolve_adapter",
]
