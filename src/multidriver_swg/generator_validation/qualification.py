"""How a comparison that reuses the observed record qualifies for a decision, and each kind's eligibility.

The reuse qualification of a comparison is the methodological decision `generator-validation.reuse-qualification`,
selected by the `reuse_qualification` key of the run-level `[generator_validation]` table. Its only registered route
is `descriptive`, whose `qualify(kind, cell, surfaces, generator)` interface returns `None` for every cell: no
reference is taken, and the comparison is published as descriptive. A later route that qualifies a cell returns a
reference meeting the matched conditions instead, leaving every consumer and every other route unchanged.

Each comparison kind states once, in the record, the comparison population, the independent replication unit, the
exposure a count is taken over, the reuse of the observed record and the null calibration its p-value claims; under
the `descriptive` route every comparison whose simulated side reuses the observed record is marked descriptive and
publishes no p-value, no level and no decision.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from types import MappingProxyType

# The comparison kinds, named once for the eligibility statements and the record's rows.
STATISTIC_DISTRIBUTION = "statistic_distribution"
PAIR_DISTRIBUTION = "pair_distribution"
YEARLY_COUNTS = "yearly_counts"
SYNTHESIZED_SERIES = "synthesized_series"

COMPARISON_KINDS: tuple[str, ...] = (
    STATISTIC_DISTRIBUTION,
    PAIR_DISTRIBUTION,
    YEARLY_COUNTS,
    SYNTHESIZED_SERIES,
)

# The interface a reuse-qualification route implements: `qualify(kind, cell, surfaces, generator) -> reference or
# none`. `descriptive` returns none; a qualifying route returns a reference meeting the matched conditions.
QualifyRoute = Callable[[str, object, object, object], object | None]


class QualificationError(ValueError):
    """A comparison kind or eligibility statement this module refuses."""


@dataclass(frozen=True)
class EligibilityStatement:
    """One comparison kind's eligibility statement, as the design states it.

    `population` is which simulated set is compared against which observed set; `replication_unit` is the
    independent replication unit; `exposure` is what a count is taken over; `reuse` is how the simulated side
    reuses the observed record through fitting, model selection or donation; `null_calibration` is the null
    calibration its p-value claims; and `descriptive` marks a comparison whose simulated side reuses the observed
    record and so publishes no p-value, no level and no decision.
    """

    comparison_kind: str
    population: str
    replication_unit: str
    exposure: str
    reuse: str
    null_calibration: str
    descriptive: bool = True

    def __post_init__(self) -> None:
        """Refuse an unknown kind, an empty statement field or a non-boolean descriptive mark."""
        if self.comparison_kind not in COMPARISON_KINDS:
            raise QualificationError(
                f"comparison kind {self.comparison_kind!r} is not one of {', '.join(COMPARISON_KINDS)}"
            )
        for name in ("population", "replication_unit", "exposure", "reuse", "null_calibration"):
            value = getattr(self, name)
            if not isinstance(value, str) or not value.strip():
                raise QualificationError(
                    f"eligibility statement for {self.comparison_kind!r} carries {name} {value!r}: it is non-empty text"
                )
        if not isinstance(self.descriptive, bool):
            raise QualificationError(
                f"eligibility statement for {self.comparison_kind!r} carries descriptive {self.descriptive!r}: "
                "it is a boolean"
            )

    def to_document(self) -> dict[str, object]:
        """Return the statement as the JSON object the record carries under its comparison kind."""
        return {
            "population": self.population,
            "replication_unit": self.replication_unit,
            "exposure": self.exposure,
            "reuse": self.reuse,
            "null_calibration": self.null_calibration,
            "descriptive": self.descriptive,
        }


_DESCRIPTIVE_CALIBRATION = "none claimed: the simulated side reuses the observed record and is descriptive"

ELIGIBILITY_STATEMENTS: Mapping[str, EligibilityStatement] = MappingProxyType(
    {
        STATISTIC_DISTRIBUTION: EligibilityStatement(
            comparison_kind=STATISTIC_DISTRIBUTION,
            population=(
                "each event class's simulated values of one modelled statistic against the observed record's "
                "values of the same statistic and class"
            ),
            replication_unit="one simulated sample of the observed record's length",
            exposure="the observed record length",
            reuse="fitting: the marginal and joint fits reuse the observed record",
            null_calibration=_DESCRIPTIVE_CALIBRATION,
        ),
        PAIR_DISTRIBUTION: EligibilityStatement(
            comparison_kind=PAIR_DISTRIBUTION,
            population=(
                "each event class's simulated values of one pair of modelled statistics against the observed "
                "record's values of the same pair and class"
            ),
            replication_unit="one simulated sample of the observed record's length",
            exposure="the observed record length",
            reuse="fitting: the marginal and joint fits reuse the observed record",
            null_calibration=_DESCRIPTIVE_CALIBRATION,
        ),
        YEARLY_COUNTS: EligibilityStatement(
            comparison_kind=YEARLY_COUNTS,
            population="each event class's simulated yearly counts against the observed occurrence record",
            replication_unit="one record year",
            exposure="the record length in years",
            reuse="count route: the count route resamples record years",
            null_calibration=_DESCRIPTIVE_CALIBRATION,
        ),
        SYNTHESIZED_SERIES: EligibilityStatement(
            comparison_kind=SYNTHESIZED_SERIES,
            population=(
                "each event class's assigned synthesized events against their donors and against the observed record"
            ),
            replication_unit="one synthesized event",
            exposure="the simulated record length",
            reuse="donation: synthesis by historical event rescaling and shifting reuses observed events as donors",
            null_calibration=_DESCRIPTIVE_CALIBRATION,
        ),
    }
)


def eligibility_statement(comparison_kind: str) -> EligibilityStatement:
    """Return the eligibility statement of `comparison_kind`, refusing an unknown kind naming it and the known kinds."""
    try:
        return ELIGIBILITY_STATEMENTS[comparison_kind]
    except KeyError as error:
        raise QualificationError(
            f"comparison kind {comparison_kind!r} has no eligibility statement: the kinds are "
            f"{', '.join(COMPARISON_KINDS)}"
        ) from error


def eligibility_document() -> dict[str, dict[str, object]]:
    """Return every comparison kind's eligibility statement as the record's `comparison_kinds` object."""
    return {kind: statement.to_document() for kind, statement in ELIGIBILITY_STATEMENTS.items()}


def descriptive_qualify(
    kind: str,
    cell: object,
    surfaces: object,
    generator: object,
) -> None:
    """Return `None` for every cell, leaving it descriptive and taking no reference from the generator.

    This is the `qualify(kind, cell, surfaces, generator) -> reference or none` interface of the `descriptive`
    route. It draws nothing, so it does not read `surfaces` or `generator`.
    """
    return None


__all__ = [
    "COMPARISON_KINDS",
    "ELIGIBILITY_STATEMENTS",
    "PAIR_DISTRIBUTION",
    "STATISTIC_DISTRIBUTION",
    "SYNTHESIZED_SERIES",
    "YEARLY_COUNTS",
    "EligibilityStatement",
    "QualificationError",
    "QualifyRoute",
    "descriptive_qualify",
    "eligibility_document",
    "eligibility_statement",
]
