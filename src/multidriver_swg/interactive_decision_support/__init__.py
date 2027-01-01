"""The interactive-decision-support system: its closed judgement table and the decision views built from it.

`judgements` holds the frozen `Judgement` rows, the `Candidate` and `ComparisonUnit` records, the `CandidateAdapter`
Protocol and `resolve_adapter`; it and the page engine use only the standard library. `statistic_evidence` imports numpy
and scipy, `figures` imports matplotlib, and `apply` imports tomlkit; `THIRD_PARTY_PACKAGES` declares those four
distributions.
"""

from multidriver_swg.interactive_decision_support.judgements import (
    JUDGEMENTS,
    Candidate,
    CandidateAdapter,
    ComparisonUnit,
    Judgement,
    resolve_adapter,
)

THIRD_PARTY_PACKAGES: tuple[str, ...] = ("matplotlib", "numpy", "scipy", "tomlkit")

__all__ = [
    "JUDGEMENTS",
    "Candidate",
    "CandidateAdapter",
    "ComparisonUnit",
    "Judgement",
    "THIRD_PARTY_PACKAGES",
    "resolve_adapter",
]
