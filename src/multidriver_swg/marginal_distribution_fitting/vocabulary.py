"""The closed vocabulary of distribution-family spellings, and the translation of the twelve legacy final names.

A fit identifier's third component names the distribution family (`FitIdentifier.distribution_family`), and the legacy
grid crossed each three-parameter family with a second axis the identifier has no component for: the location fixed at
the sample minimum, or left free (`_b4_selecting_marginals.py:75`, `__ref_ams_functions.py:150-153`). A fixed location
is an estimation setting, not a transformation, so the identifier design gives it a place in the family component: a distinct family
spelling, the legacy family token followed by `_fixed_loc`, so `weibull_min_fixed_loc` and `weibull_min` are two
families. This module holds every spelling in one closed table, and nothing else in the system spells a family.

WHAT THE TABLE GUARANTEES. One spelling denotes one estimator, an estimator being a distribution together with a location
policy; `build_vocabulary` refuses a table in which two spellings denote one, and the module's own table is built through
it, so an edit that duplicates an estimator fails when the module is imported rather than when a fit is selected. The
table offers no fixed-location spelling for `gamma` or `lognorm`, because their fit with the location at the sample
minimum raises `FitDataError` under the pinned scipy, and none for the two-parameter families, because the legacy grid
skipped the combination (`_b4_selecting_marginals.py:148-149`).

WHAT A CONSUMER MAY NOT DO. It does not read the location policy by splitting a spelling on `_fixed_loc`; it asks
`family_entry`, which answers from the table. A spelling the table does not offer is refused by `family_entry`, so a
selection that names one is refused by the side that reads it and never mapped to a near spelling.

THE TWELVE LEGACY NAMES. `legacy_fit_identifier` translates one legacy final name (`<statistic>_cvm-<p>_<chain>_dist-<family>
[_fixed_loc]`) into a `FitIdentifier`: the family token and the `_fixed_loc` suffix carry over unchanged, the embedded
goodness-of-fit value is dropped, and the class is the one of the list that held the name, which the caller supplies. The
module holds no list of chosen names and writes no selection.

Not established: that a spelling's distribution fits any given sample, or that a transformation chain named by a legacy
name is one a chain map can invert; those are the candidate-fitting rule's and the chain maps' questions.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from enum import Enum
from types import MappingProxyType

from multidriver_swg.combined_event_identification.pairing import EventType
from multidriver_swg.run_configuration.selection_artifact import FitIdentifier


class VocabularyError(ValueError):
    """A family spelling, a vocabulary table or a legacy name the vocabulary cannot honour."""


class LocationPolicy(Enum):
    """Where a family's location parameter comes from when the family is fitted."""

    FREE = "free"
    FIXED_AT_SAMPLE_MINIMUM = "fixed_at_sample_minimum"


FIXED_LOC_SUFFIX = "_fixed_loc"


@dataclass(frozen=True)
class FamilySpelling:
    """One row of the vocabulary: a spelling, the `scipy.stats` family it names, and how its location is estimated.

    `symmetric_about_location` marks a family whose density is symmetric about its `loc`, the only kind an upper-bound
    reflection maps to a family of the same form (`loc` becomes `U - loc`). It is a property of the distribution, so a
    family's free and fixed-location spellings agree on it.
    """

    spelling: str
    distribution: str
    location_policy: LocationPolicy
    symmetric_about_location: bool

    @property
    def estimator(self) -> tuple[str, LocationPolicy]:
        """What two spellings must not share: the distribution and the way its location is estimated."""
        return (self.distribution, self.location_policy)


def build_vocabulary(entries: Iterable[FamilySpelling]) -> Mapping[str, FamilySpelling]:
    """Return the closed table of `entries` keyed by spelling, refusing a table that breaks the vocabulary rules.

    Refused, each naming the spellings involved: a repeated spelling; two spellings that denote one estimator; a
    fixed-location spelling for `gamma` or `lognorm`; a spelling that is not its distribution's name (free location) or
    that name followed by `_fixed_loc` (location fixed at the sample minimum), because a spelling any other way would
    leave a consumer no rule that maps it to its distribution but the table itself.
    """
    table: dict[str, FamilySpelling] = {}
    by_estimator: dict[tuple[str, LocationPolicy], str] = {}
    for entry in entries:
        if entry.spelling in table:
            raise VocabularyError(f"family spelling {entry.spelling!r} appears twice in the vocabulary")
        expected = entry.distribution + (
            FIXED_LOC_SUFFIX if entry.location_policy is LocationPolicy.FIXED_AT_SAMPLE_MINIMUM else ""
        )
        if entry.spelling != expected:
            raise VocabularyError(
                f"family spelling {entry.spelling!r} for distribution {entry.distribution!r} with location policy "
                f"{entry.location_policy.value!r} is not {expected!r}: a spelling is the legacy family token, followed "
                f"by {FIXED_LOC_SUFFIX!r} when the location is fixed at the sample minimum"
            )
        if entry.distribution in _NO_FIXED_LOCATION and entry.location_policy is LocationPolicy.FIXED_AT_SAMPLE_MINIMUM:
            raise VocabularyError(
                f"family spelling {entry.spelling!r} offers a fixed location for {entry.distribution!r}, whose fit with "
                "the location at the sample minimum raises FitDataError under the pinned scipy"
            )
        earlier = by_estimator.get(entry.estimator)
        if earlier is not None:
            raise VocabularyError(
                f"family spellings {earlier!r} and {entry.spelling!r} denote one estimator "
                f"({entry.distribution!r} with location policy {entry.location_policy.value!r}): one estimator has "
                "one spelling"
            )
        by_estimator[entry.estimator] = entry.spelling
        table[entry.spelling] = entry
    return MappingProxyType(table)


# The two three-parameter families whose fixed-location fit raises `FitDataError` under the pinned scipy.
_NO_FIXED_LOCATION = frozenset({"gamma", "lognorm"})

# The thirteen families of the legacy grid (`_b4_selecting_marginals.py:70-71`), by their `scipy.stats` names, with the
# number of parameters the legacy fit passed and whether the density is symmetric about its location.
_LEGACY_FAMILIES: tuple[tuple[str, int, bool], ...] = (
    ("genextreme", 3, False),
    ("weibull_min", 3, False),
    ("weibull_max", 3, False),
    ("gumbel_r", 2, False),
    ("gumbel_l", 2, False),
    ("norm", 2, True),
    ("lognorm", 3, False),
    ("t", 3, True),
    ("genpareto", 3, False),
    ("chi", 3, False),
    ("gamma", 3, False),
    ("pearson3", 3, False),
    ("exponpow", 3, False),
)


def _rows() -> Iterable[FamilySpelling]:
    """The table's rows: every family with a free location, and a fixed-location twin where the legacy grid offered one."""
    for distribution, n_params, symmetric in _LEGACY_FAMILIES:
        yield FamilySpelling(distribution, distribution, LocationPolicy.FREE, symmetric)
        if n_params == 3 and distribution not in _NO_FIXED_LOCATION:
            yield FamilySpelling(
                distribution + FIXED_LOC_SUFFIX, distribution, LocationPolicy.FIXED_AT_SAMPLE_MINIMUM, symmetric
            )


FAMILY_VOCABULARY: Mapping[str, FamilySpelling] = build_vocabulary(_rows())


def family_entry(spelling: str) -> FamilySpelling:
    """Return the vocabulary row for `spelling`, refusing a spelling the table does not offer."""
    try:
        return FAMILY_VOCABULARY[spelling]
    except KeyError:
        raise VocabularyError(
            f"family spelling {spelling!r} is not in the vocabulary; the vocabulary offers "
            f"{', '.join(sorted(FAMILY_VOCABULARY))}"
        ) from None


# The spellings the toolkit's test fixtures use for the two fixed-location fits they carry
# (`tests/lifts/marginal_distribution_fitting.py:409-410`), reconciled with the legacy suffix: the legacy family token
# comes first, `_fixed_loc` after it, so the fixture's `weibull_fixed_loc` is the vocabulary's `weibull_min_fixed_loc`
# and its `genextreme_fixed_loc` already is the vocabulary's spelling.
FIXTURE_SPELLING_RECONCILIATION: Mapping[str, str] = MappingProxyType(
    {
        "weibull_fixed_loc": "weibull_min_fixed_loc",
        "genextreme_fixed_loc": "genextreme_fixed_loc",
    }
)


def reconcile_fixture_spelling(spelling: str) -> str:
    """Return the vocabulary spelling of a fixture spelling, refusing one the reconciliation does not name."""
    try:
        reconciled = FIXTURE_SPELLING_RECONCILIATION[spelling]
    except KeyError:
        raise VocabularyError(
            f"fixture spelling {spelling!r} is not one the reconciliation names; it names "
            f"{', '.join(sorted(FIXTURE_SPELLING_RECONCILIATION))}"
        ) from None
    family_entry(reconciled)
    return reconciled


# The chain steps the four legacy name markers stand for, in the order the legacy transformation applies them
# (`transform_data_for_fitting`: upper-bound reflection, shift, standardization, Box-Cox) and the order the legacy name
# lists them (`_utils.py:1096-1110`).
STEP_REFLECT = "reflect"
STEP_SHIFT = "shift"
STEP_STANDARDIZE = "standardize"
STEP_BOXCOX = "boxcox"
STEP_IDENTITY = "identity"

_LEGACY_STEP_MARKERS: Mapping[str, str] = MappingProxyType(
    {"ub": STEP_REFLECT, "shift": STEP_SHIFT, "nrmlz": STEP_STANDARDIZE, "bxcx": STEP_BOXCOX}
)

# The event class of each list the legacy final selection holds (`_b4_selecting_marginals.py:272,284,296`), keyed by the
# event-table key the legacy cell iterates, to the class names the toolkit's event set uses.
LEGACY_EVENT_KEY_CLASS: Mapping[str, str] = MappingProxyType(
    {
        "surge_events": EventType.SURGE.value,
        "rain_events": EventType.RAIN.value,
        "compound_events": EventType.COMBINED.value,  # legacy event-table key (DQ-1)
    }
)

_LEGACY_NAME = re.compile(
    r"(?P<statistic>.+?)_cvm-(?P<p_value>[0-9.]+)_(?P<chain>notrns|trns_(?P<count>[0-9]+)(?P<markers>(?:_[a-z]+)*))"
    r"_dist-(?P<family>.+)"
)


def legacy_fit_identifier(legacy_name: str, event_class: str) -> FitIdentifier:
    """Translate one legacy final name into the fit identifier it replays as.

    `legacy_name` has the form `_utils.py:1178-1180` writes: `<statistic>_cvm-<p>_<chain>_dist-<family>` with
    `_fixed_loc` after the family when the location was fixed. The family token and the suffix are kept unchanged, the
    goodness-of-fit value is dropped, and `event_class` (the class of the list that held the name; see
    `LEGACY_EVENT_KEY_CLASS`) is the identifier's first component. The chain is `('identity',)` for `notrns`, and
    otherwise the steps of the name's markers in the order the name lists them, whose number must equal the name's own
    count.

    Raises `VocabularyError` for a name of another form, a marker the legacy name does not use, a count that does not
    match the markers, or a family spelling the vocabulary does not offer.
    """
    match = _LEGACY_NAME.fullmatch(legacy_name)
    if match is None:
        raise VocabularyError(
            f"legacy name {legacy_name!r} is not of the form "
            "'<statistic>_cvm-<p>_<notrns|trns_<n>_<markers>>_dist-<family>[_fixed_loc]'"
        )
    if match["chain"] == "notrns":
        chain: tuple[str, ...] = (STEP_IDENTITY,)
    else:
        markers = match["markers"].split("_")[1:]
        unknown = [marker for marker in markers if marker not in _LEGACY_STEP_MARKERS]
        if unknown:
            raise VocabularyError(
                f"legacy name {legacy_name!r} carries transformation marker(s) {unknown!r}; the legacy name uses "
                f"{', '.join(_LEGACY_STEP_MARKERS)}"
            )
        if int(match["count"]) != len(markers):
            raise VocabularyError(
                f"legacy name {legacy_name!r} counts {match['count']} transformations but lists {len(markers)}"
            )
        chain = tuple(_LEGACY_STEP_MARKERS[marker] for marker in markers)
    family_entry(match["family"])
    return FitIdentifier(
        event_class=event_class,
        statistic=match["statistic"],
        distribution_family=match["family"],
        transformation_chain=chain,
    )
