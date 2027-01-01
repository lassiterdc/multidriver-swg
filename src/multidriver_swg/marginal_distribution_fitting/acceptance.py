"""The acceptance rule: one accepted fit per modelled statistic, judged against the criterion, and the copula input built from them.

The rule READS the run's selection through the run-configuration loader, the candidate fit record the candidate-fitting
rule wrote, and the event set. It resolves ONE accepted fit for each modelled statistic of each event class the
selection names, judges it, and writes `accepted_marginals.json` and `copula_input.json`. It draws no random number,
refits no family and substitutes no candidate for one that fails.

MODELLED STATISTICS. A class the selection names is modelled on every statistic the candidate record holds for it, in
the record's order, which is the event set's: no artifact states a narrower set, and the legacy code took the same
statistics (`dic_event_stats[which_event_key]`, `_utils.py:1224`). A selection that names no fit models no class, so
both outputs hold no class.

MATCHING IS BY COMPONENT. A selected fit covers a statistic only when its `event_class` and `statistic` components
equal the class and the statistic, never by testing whether one name is part of the other (`match_selection`). The
refusals, each naming the class, the statistic and the reason, and every one reported together before anything is
written:

- `uncovered`: a modelled statistic that no selected fit names;
- `doubly-covered`: a statistic that two selected fits name;
- `unknown`: a selected fit whose class, statistic or identifier the record does not hold;
- `failed-fit` and `refused-chain`: a selected fit the record lists as one that failed to fit or whose chain was
  refused before fitting, with the record's own reason;
- `m_out`: a fit whose `m_out` exceeds the selection's bound `copula_input.m_out_bound(n)`, n the fit sample size;
- `no-p-value`: a fit the record carries no calibrated p-value for (the finalist restriction left it uncalibrated, or
  the record's route is the legacy screen);
- `p-value`: a fit whose calibrated p-value is below the lower of the two thresholds the record carries beside it.

A refused run writes neither output.

THE CRITERION is the calibrated p-value part together with the `m_out` part. The p-value passes at or above the lower of
the record's two `pvalue_thresholds`, which the rule reads from the record beside each p and never from the run's
configuration. The p-value tests the selected candidate and does not calibrate the choice among candidates, so the
threshold a run sets is a refusal rate and not an evidence level: `refusal_rate` states, beside the lowest threshold,
the probability that a run of m modelled statistics all fitted by their true models is refused, `1 - (1 - a)^m`, which
holds only if the m tests are independent and calibrated.

THE TAIL EVIDENCE. Each accepted fit carries the quantiles of its truncated family at the probabilities `1 - 0.1/n` and
`1 - 0.01/n`, computed by `ChainMap.inverse`. They are written as evidence and no pass level is tested on them.

THE FIT is rebuilt from the record's `family`, `parameters`, `chain`, `chain_constants` and `bound`, so the rule evaluates
the maps `chain_maps` publishes on exactly the fit the candidate-fitting rule fitted; a fit whose rebuilt `m_out`
disagrees with the record's is refused as an inconsistent record.

THE COPULA INPUT of each modelled class is built by the registered pair `copula-input-values`, on the side the run
selects, from the class's accepted fits and the event set. Its route value is the selection's.

LAG SUPPORTS. A third output, `lag_supports.json`, holds for each entry of the selection's `lag_supports` table the
sample of the entry's class and statistic and, only where the entry names a fit, that fit (`lag_supports`). The entry's
statistic must be one the event set declares as a lag with all five declarations; the fit is accepted once across its
roles (the one the selection names for the statistic's modelled marginal, else one judged here against the same
criterion), and is written only where the reader's `scipy.stats` family form reproduces its accepted law. A key whose
class, statistic or fit the event set or the record lacks, or whose fit cannot be written, is refused naming the key.

THE PRE-REFACTOR SIDES. `legacy_substring_match` and `legacy_coverage_warning` hold the legacy behaviours the
component matching and the refusals replace (`_utils.py:1225` and `:1233-1238`), as the pre-refactor sides of the pairs
`component-matching` (current side `match_selection`) and `coverage-refusals` (current side `coverage_refusals`). The
rule runs the current sides; the legacy ones are held for the comparison the pair records.

Not established: that a selected fit describes its statistic beyond the criterion, that the statistics the event set
publishes for a class are the ones the user means to model, or that the two thresholds are suitable levels.
"""

from __future__ import annotations

import json
import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from scipy import stats

from multidriver_swg.dispatch import SideSelection, function_for, side_for
from multidriver_swg.marginal_distribution_fitting.candidate_fitting import CANDIDATE_RECORD_FORMAT
from multidriver_swg.marginal_distribution_fitting.chain_maps import (
    COPULA_INPUT_PAIR,
    BoxCox,
    Chain,
    ChainMap,
    ChainMapsError,
    Reflect,
    Shift,
    Standardize,
    refuse_rank_on_pre_refactor_side,
    require_m_out_within,
)
from multidriver_swg.marginal_distribution_fitting.copula_input import CopulaInput, CopulaInputError
from multidriver_swg.marginal_distribution_fitting.lag_supports import (
    LagSupportWriteError,
    check_written_family,
    empty_container,
    fit_entry,
    missing_declarations,
    read_lag_declarations,
    rewrite_family,
    sample_entry,
    sample_identity,
)
from multidriver_swg.marginal_distribution_fitting.modelled_statistics import write_modelled_statistics
from multidriver_swg.marginal_distribution_fitting.vocabulary import (
    STEP_BOXCOX,
    STEP_IDENTITY,
    STEP_REFLECT,
    STEP_SHIFT,
    STEP_STANDARDIZE,
    VocabularyError,
    family_entry,
)
from multidriver_swg.pairs import PRE_REFACTOR, pair_side
from multidriver_swg.run_configuration.selection_artifact import (
    CopulaInput as SelectionCopulaInput,
)
from multidriver_swg.run_configuration.selection_artifact import (
    FitIdentifier,
    LagSupportRequest,
    SelectionArtifact,
    SelectionArtifactError,
    load_selection,
)

ACCEPTED_RECORD_FORMAT = "accepted-marginals:1"
COPULA_INPUT_FORMAT = "copula-input:1"
TAIL_EXCEEDANCES_PER_N = (0.1, 0.01)
CHOICE_NOT_CALIBRATED_STATEMENT = (
    "the p-value tests the selected candidate; the choice among candidates is not calibrated, so the threshold is a "
    "refusal rate and not an evidence level"
)
LEGACY_WARNING = (
    "Warning: not all marginals identified during event statistic correlation analysis have been modeled.\n"
    "Non-modeled variables: {unmodelled}\nModeled variables: {modelled}"
)

UNSELECTED = "uncovered"
DOUBLY_COVERED = "doubly-covered"
UNKNOWN = "unknown"
FAILED_FIT = "failed-fit"
REFUSED_CHAIN = "refused-chain"
M_OUT = "m_out"
NO_P_VALUE = "no-p-value"
P_VALUE = "p-value"
INCONSISTENT_RECORD = "inconsistent-record"
COPULA_INPUT_REFUSAL = "copula-input"
LAG_SUPPORT = "lag-support"


@dataclass(frozen=True)
class Refusal:
    """One reason the selection cannot be accepted: its kind, the class and statistic, the fit it names (or `None`) and the reason."""

    kind: str
    event_class: str
    statistic: str | None
    fit_identifier: str | None
    reason: str

    def __str__(self) -> str:
        """The refusal as a line naming the class, the statistic, the fit and the reason."""
        parts = [f"class {self.event_class!r}"]
        if self.statistic is not None:
            parts.append(f"statistic {self.statistic!r}")
        if self.fit_identifier is not None:
            parts.append(f"fit {self.fit_identifier}")
        return f"{' '.join(parts)} [{self.kind}]: {self.reason}"


class AcceptanceError(ValueError):
    """A selection, record or event set the rule cannot accept, naming every refusal in its message; `refusals` holds them."""

    def __init__(self, message: str, refusals: Sequence[Refusal] = ()) -> None:
        """Keep the refusals beside the message that lists them."""
        super().__init__(message)
        self.refusals = tuple(refusals)


@dataclass(frozen=True)
class AcceptedFit:
    """One accepted fit: the record's fit, the map rebuilt from it and the evidence the criterion read."""

    event_class: str
    statistic: str
    identifier: FitIdentifier
    chain_map: ChainMap
    sample_size: int
    p_value: float
    thresholds: tuple[float, ...]
    m_out_bound: float
    candidate: Mapping[str, Any]

    @property
    def lower_threshold(self) -> float:
        """The lower of the two p-value thresholds the record carries beside the p-value."""
        return min(self.thresholds)

    def tail_quantiles(self) -> list[dict[str, float]]:
        """The truncated family's quantiles at `1 - 0.1/n` and `1 - 0.01/n`, written as evidence and tested against nothing."""
        levels = [1.0 - exceedance / self.sample_size for exceedance in TAIL_EXCEEDANCES_PER_N]
        values = self.chain_map.inverse(levels)
        return [
            {"exceedance_per_n": exceedance, "probability": level, "value": float(value)}
            for exceedance, level, value in zip(TAIL_EXCEEDANCES_PER_N, levels, values, strict=True)
        ]

    def to_document(self) -> dict[str, Any]:
        """The fit as the entry `accepted_marginals.json` carries for its statistic."""
        chain_map = self.chain_map
        return {
            "fit_identifier": str(self.identifier),
            "family": self.candidate["family"],
            "chain": list(self.identifier.transformation_chain),
            "parameters": list(self.candidate["parameters"]),
            "chain_constants": dict(self.candidate["chain_constants"]),
            "bound_source": self.candidate.get("bound_source"),
            "bound": self.candidate.get("bound"),
            "sample_size": self.sample_size,
            "interval": [chain_map.interval.lower, chain_map.interval.upper],
            "real_interval": [chain_map.real_interval.lower, chain_map.real_interval.upper],
            "m_out": chain_map.m_out,
            "m_out_bound": self.m_out_bound,
            "p_value": self.p_value,
            "pvalue_thresholds": list(self.thresholds),
            "pvalue_threshold_applied": self.lower_threshold,
            "tail_quantiles": self.tail_quantiles(),
        }


@dataclass(frozen=True)
class Acceptance:
    """The three documents the rule writes, built before any is written."""

    accepted: dict[str, Any]
    copula_input: dict[str, Any]
    lag_supports: dict[str, Any] = field(default_factory=empty_container)


# ---------------------------------------------------------------------------------------------------------------
# The pre-refactor sides: the legacy substring match and the legacy warning
# ---------------------------------------------------------------------------------------------------------------


@pair_side(pair="marginal-distribution-fitting.component-matching", side="pre_refactor")
def legacy_substring_match(selected_names: Sequence[str], event_class: str, statistic: str) -> list[str]:
    """Return the selected names the legacy code matched to `statistic`: those it is a substring of (`_utils.py:1225`, `:1250`).

    A statistic whose name is part of another's matches the other's fit. `event_class` is not read: the legacy code
    matched within one class's list.
    """
    return [name for name in selected_names if statistic in name]


@pair_side(pair="marginal-distribution-fitting.coverage-refusals", side="pre_refactor")
def legacy_coverage_warning(event_class: str, statistics: Sequence[str], selected_names: Sequence[str]) -> str | None:
    """Return the warning the legacy code printed when a statistic had no selected fit, or `None` when every statistic matched.

    The legacy code printed this and still wrote the distributions and fitted-values tables (`_utils.py:1233-1238`); it
    raised nothing, and checked neither a doubly covered statistic nor a selected fit that fails.
    """
    accounted = sorted(
        statistic
        for name in selected_names
        for statistic in statistics
        if legacy_substring_match([name], event_class, statistic)
    )
    unmodelled = [statistic for statistic in sorted(statistics) if statistic not in accounted]
    if not unmodelled:
        return None
    return LEGACY_WARNING.format(unmodelled=unmodelled, modelled=accounted)


# ---------------------------------------------------------------------------------------------------------------
# Matching and the criterion
# ---------------------------------------------------------------------------------------------------------------


@pair_side(pair="marginal-distribution-fitting.component-matching", side="current")
def match_selection(fits: Sequence[FitIdentifier], event_class: str, statistic: str) -> list[FitIdentifier]:
    """Return the selected fits whose class and statistic components equal `event_class` and `statistic`, in selection order.

    Equality of components only: a statistic whose name is part of another's is never matched to the other's fit.
    """
    return [fit for fit in fits if fit.event_class == event_class and fit.statistic == statistic]


@pair_side(pair="marginal-distribution-fitting.coverage-refusals", side="current")
def coverage_refusals(event_class: str, statistics: Sequence[str], fits: Sequence[FitIdentifier]) -> list[Refusal]:
    """Return a refusal for each statistic no selected fit names and each that two or more name, naming the class and the statistic."""
    refusals: list[Refusal] = []
    for statistic in statistics:
        matched = match_selection(fits, event_class, statistic)
        if not matched:
            refusals.append(
                Refusal(UNSELECTED, event_class, statistic, None, "no selected fit names this modelled statistic")
            )
        elif len(matched) > 1:
            refusals.append(
                Refusal(
                    DOUBLY_COVERED,
                    event_class,
                    statistic,
                    None,
                    f"{len(matched)} selected fits name it: {', '.join(str(fit) for fit in matched)}",
                )
            )
    return refusals


def rebuild_chain_map(candidate: Mapping[str, Any]) -> ChainMap:
    """Rebuild the `ChainMap` of a record's candidate from its family, parameters, chain, chain constants and bound.

    The chain's steps are rebuilt in the identifier's order: a reflection about the bound, a shift by minus the bound, a
    standardization and a Box-Cox power with the constants the record states. Raises `AcceptanceError` for a candidate
    whose steps need a bound or constant the record does not state.
    """
    constants = candidate["chain_constants"]
    bound = candidate.get("bound")
    steps: list[Reflect | Shift | Standardize | BoxCox] = []
    for marker in candidate["chain"]:
        if marker == STEP_IDENTITY:
            continue
        if marker in (STEP_REFLECT, STEP_SHIFT):
            if bound is None:
                raise AcceptanceError(f"the {marker} step needs a bound and the record states none")
            steps.append(Reflect(bound) if marker == STEP_REFLECT else Shift(-bound))
        elif marker == STEP_STANDARDIZE:
            steps.append(Standardize(constants["mean"], constants["std"]))
        elif marker == STEP_BOXCOX:
            steps.append(BoxCox(constants["boxcox_exponent"], constants["boxcox_shift"]))
        else:
            raise AcceptanceError(f"the chain step {marker!r} is not one the maps carry")
    distribution = getattr(stats, family_entry(candidate["family"]).distribution)(*candidate["parameters"])
    chain: Chain = tuple(steps)
    return ChainMap(distribution, chain)


def _statistic_entry(record: Mapping[str, Any], event_class: str, statistic: str) -> Mapping[str, Any]:
    """The record's entry for one statistic of one class."""
    return record["classes"][event_class]["statistics"][statistic]


def _candidate_named(entry: Mapping[str, Any], identifier: str) -> Mapping[str, Any] | None:
    """The record's candidate with this fit identifier, or `None`."""
    return next((candidate for candidate in entry["candidates"] if candidate["fit_identifier"] == identifier), None)


def _unfit(fit: FitIdentifier, entry: Mapping[str, Any]) -> Refusal:
    """The refusal for a selected fit the record holds no candidate for: it failed, its chain was refused, or it is unknown."""
    identifier = str(fit)
    chain = list(fit.transformation_chain)
    for failure in entry.get("failed_fits", ()):
        if failure.get("fit_identifier") == identifier:
            return Refusal(
                FAILED_FIT, fit.event_class, fit.statistic, identifier, f"it failed to fit: {failure['problem']}"
            )
    for refused in entry.get("refused_chains", ()):
        if refused.get("chain") == chain:
            return Refusal(
                REFUSED_CHAIN, fit.event_class, fit.statistic, identifier, f"its chain was refused: {refused['reason']}"
            )
    return Refusal(UNKNOWN, fit.event_class, fit.statistic, identifier, "the candidate fit record holds no such fit")


def _judge(
    fit: FitIdentifier, entry: Mapping[str, Any], selection: SelectionArtifact, *, lag_only: bool = False
) -> tuple[AcceptedFit | None, list[Refusal]]:
    """Judge one selected fit against the criterion, returning the accepted fit or every refusal it earns.

    `lag_only` is a fit named only as a lag-support fit, outside the modelled marginals. Where the selection carries no
    `copula_input` table it has no `m_out` bound to read, and none is needed: the lag writer refuses a fit whose
    real-space support is truncated, which is the only way `m_out` can be non-zero for a written fit.
    """
    identifier = str(fit)
    candidate = _candidate_named(entry, identifier)
    if candidate is None:
        return None, [_unfit(fit, entry)]

    def refuse(kind: str, reason: str) -> Refusal:
        return Refusal(kind, fit.event_class, fit.statistic, identifier, reason)

    try:
        chain_map = rebuild_chain_map(candidate)
    except (AcceptanceError, ChainMapsError, VocabularyError, KeyError, TypeError, ValueError) as error:
        return None, [refuse(FAILED_FIT, f"the record's fit cannot be rebuilt: {error}")]
    record_m_out = candidate.get("m_out")
    if record_m_out is None or not math.isclose(chain_map.m_out, record_m_out, rel_tol=1e-9, abs_tol=1e-12):
        return None, [
            refuse(
                INCONSISTENT_RECORD,
                f"the record states m_out {record_m_out!r} and the map rebuilt from its parameters gives {chain_map.m_out!r}",
            )
        ]
    sample_size = candidate["sample_size"]
    if lag_only and selection.copula_input is None:
        bound = math.inf
    else:
        bound = _copula_input(selection).m_out_bound(sample_size)
    refusals: list[Refusal] = []
    try:
        require_m_out_within(identifier, chain_map.m_out, bound)
    except ChainMapsError as error:
        refusals.append(refuse(M_OUT, str(error)))
    calibration = candidate.get("calibration")
    p_value = calibration.get("p_value") if isinstance(calibration, dict) else None
    thresholds = tuple(calibration.get("pvalue_thresholds") or ()) if isinstance(calibration, dict) else ()
    if p_value is None:
        refusals.append(refuse(NO_P_VALUE, "the record carries no calibrated p-value for it"))
    elif not thresholds:
        refusals.append(refuse(INCONSISTENT_RECORD, "the record carries a p-value and no thresholds beside it"))
    elif p_value < min(thresholds):
        refusals.append(
            refuse(P_VALUE, f"its calibrated p-value {p_value} is below the lower threshold {min(thresholds)}")
        )
    if refusals:
        return None, refusals
    assert p_value is not None
    return AcceptedFit(
        fit.event_class, fit.statistic, fit, chain_map, sample_size, p_value, thresholds, bound, candidate
    ), []


def _copula_input(selection: SelectionArtifact) -> SelectionCopulaInput:
    """The selection's `copula_input` table, which a document that selects marginals always carries."""
    if selection.copula_input is None:
        raise AcceptanceError("the selection document carries no copula_input table")
    return selection.copula_input


# ---------------------------------------------------------------------------------------------------------------
# The inputs
# ---------------------------------------------------------------------------------------------------------------


def read_candidate_record(path: str | Path) -> Mapping[str, Any]:
    """Read the candidate fit record at `path`, refusing a file that is not that record."""
    try:
        document = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise AcceptanceError(f"candidate fit record {str(path)!r} cannot be read as JSON: {error}") from error
    if not isinstance(document, dict) or document.get("format") != CANDIDATE_RECORD_FORMAT:
        raise AcceptanceError(f"candidate fit record {str(path)!r} is not a {CANDIDATE_RECORD_FORMAT!r} document")
    if not isinstance(document.get("classes"), dict):
        raise AcceptanceError(f"candidate fit record {str(path)!r} holds no 'classes' table")
    return document


@dataclass(frozen=True)
class EventRecord:
    """One event of the event set, in the form the copula input reads: its identifier, its class and each statistic's value or absence."""

    identifier: str
    event_class: str
    values: Mapping[str, float | None]


def read_events(path: str | Path) -> tuple[EventRecord, ...]:
    """The events of the event set at `path` in file order, read through the shared event-set reader."""
    # Imported at call time: the package __init__ reaches dependence_modelling, so a module-level import is a cycle.
    from multidriver_swg.combined_event_identification import event_set

    try:
        document = event_set.read_event_set(path)
    except event_set.EventSetError as error:
        raise AcceptanceError(str(error)) from error
    return tuple(EventRecord(event.identifier, event.event_class, dict(event.statistics)) for event in document.events)


# ---------------------------------------------------------------------------------------------------------------
# The rule
# ---------------------------------------------------------------------------------------------------------------


def _modelled_classes(fits: Sequence[FitIdentifier]) -> list[str]:
    """The event classes the selected fits name, in selection order."""
    return list(dict.fromkeys(fit.event_class for fit in fits))


def _resolve_class(
    event_class: str, record: Mapping[str, Any], selection: SelectionArtifact
) -> tuple[dict[str, AcceptedFit], list[Refusal]]:
    """Resolve one accepted fit for each modelled statistic of `event_class`, and every refusal on the way.

    When the selection's `statistics` table names the statistics of this class, that list is the coverage set, in
    the candidate record's order: a named statistic the record lacks is refused, a selected fit naming a statistic
    outside the list is refused, and the accepted document holds only the named statistics.  A class the selection
    names no statistics for keeps every statistic the record holds, as before.
    """
    chosen = [fit for fit in selection.fits if fit.event_class == event_class]
    class_entry = record["classes"].get(event_class)
    if class_entry is None:
        return {}, [
            Refusal(UNKNOWN, event_class, fit.statistic, str(fit), "the candidate fit record holds no such event class")
            for fit in chosen
        ]
    record_statistics = list(class_entry["statistics"])
    named = selection.statistics(event_class)
    refusals: list[Refusal] = []
    if named is None:
        statistics = record_statistics
    else:
        named_set = set(named)
        statistics = [name for name in record_statistics if name in named_set]
        refusals.extend(
            Refusal(UNKNOWN, event_class, name, None, "the candidate fit record holds no such statistic")
            for name in named
            if name not in record_statistics
        )
    statistic_refusal = (
        "the candidate fit record holds no such statistic"
        if named is None
        else "the selection's statistics table names no such modelled statistic"
    )
    refusals.extend(
        Refusal(UNKNOWN, event_class, fit.statistic, str(fit), statistic_refusal)
        for fit in chosen
        if fit.statistic not in statistics
    )
    accepted: dict[str, AcceptedFit] = {}
    refusals += coverage_refusals(event_class, statistics, selection.fits)
    for statistic in statistics:
        matched = match_selection(selection.fits, event_class, statistic)
        if len(matched) == 1:
            fit, fit_refusals = _judge(matched[0], _statistic_entry(record, event_class, statistic), selection)
            refusals += fit_refusals
            if fit is not None:
                accepted[statistic] = fit
    return accepted, refusals


def _copula_table(
    event_class: str,
    fits: Mapping[str, AcceptedFit],
    events: Sequence[EventRecord],
    selection: SelectionArtifact,
    side_selection: SideSelection,
) -> CopulaInput:
    """The class's copula input from its accepted fits, by the side of the copula-input pair the run selects."""
    route = _copula_input(selection).copula_input_values
    statistics = tuple(fits)
    maps = {statistic: fit.chain_map for statistic, fit in fits.items()}
    function = function_for(COPULA_INPUT_PAIR, side_selection)
    if side_for(COPULA_INPUT_PAIR, side_selection) == PRE_REFACTOR:
        refuse_rank_on_pre_refactor_side(side_selection, route)
        return function(events, event_class, statistics, maps)  # type: ignore[return-value]
    return function(events, event_class, statistics, route, maps)  # type: ignore[return-value]


def _lag_support(
    request: LagSupportRequest,
    selection: SelectionArtifact,
    record: Mapping[str, Any],
    events: Sequence[EventRecord],
    accepted: Mapping[str, Mapping[str, AcceptedFit]],
    declarations: Mapping[str, Mapping[str, Mapping[str, Any]]],
) -> tuple[dict[str, Any] | None, dict[str, Any] | None, list[Refusal]]:
    """One lag key's `samples` entry, its `fits` entry where the request names a fit, and every refusal it earns."""
    event_class, statistic = request.event_class, request.statistic
    requested = None if request.fit_identifier is None else str(request.fit_identifier)

    def refuse(reason: str, kind: str = LAG_SUPPORT) -> Refusal:
        return Refusal(kind, event_class, statistic, requested, f"lag key {request.key!r}: {reason}")

    of_class = [event for event in events if event.event_class == event_class]
    if not of_class:
        return None, None, [refuse("the event set holds no event of this class")]
    if not any(statistic in event.values for event in of_class):
        return None, None, [refuse("no event of the class lists this statistic")]
    declared = declarations.get(event_class, {}).get(statistic)
    missing = missing_declarations(declared)
    if missing:
        return (
            None,
            None,
            [refuse(f"the event set does not declare the statistic as a lag: it lacks {', '.join(missing)}")],
        )
    assert declared is not None
    rows = [
        (event.identifier, float(event.values[statistic]))
        for event in of_class
        if event.values.get(statistic) is not None
    ]
    if not rows:
        return None, None, [refuse("no event of the class holds a value of this statistic")]
    identity = sample_identity(event_class, statistic, rows)
    sample = sample_entry(request.key, identity, [value for _, value in rows], declared)
    if request.fit_identifier is None:
        return sample, None, []

    chosen = match_selection(selection.fits, event_class, statistic)
    if chosen:
        if chosen[0] != request.fit_identifier:
            return (
                None,
                None,
                [
                    refuse(
                        f"the selection names {chosen[0]} for the statistic's modelled marginal and {requested} for its "
                        "lag support, and one statistic of one class has one accepted fit"
                    )
                ],
            )
        if statistic not in accepted.get(event_class, {}):
            return None, None, []  # the class's own refusals are reported
        fit = accepted[event_class][statistic]
    else:
        entry = record["classes"].get(event_class, {}).get("statistics", {}).get(statistic)
        if entry is None:
            return None, None, [refuse("the candidate fit record holds no fit of this class and statistic", UNKNOWN)]
        try:
            judged, judged_refusals = _judge(request.fit_identifier, entry, selection, lag_only=True)
        except AcceptanceError as error:
            return None, None, [refuse(str(error), INCONSISTENT_RECORD)]
        if judged is None:
            return (
                None,
                None,
                [
                    Refusal(
                        item.kind,
                        item.event_class,
                        item.statistic,
                        item.fit_identifier,
                        f"lag key {request.key!r}: {item.reason}",
                    )
                    for item in judged_refusals
                ],
            )
        fit = judged
    if fit.sample_size != len(rows):
        return (
            None,
            None,
            [
                refuse(
                    f"the fit was fitted to {fit.sample_size} events and the lag sample holds {len(rows)}: its sample is "
                    "not the lag sample",
                    INCONSISTENT_RECORD,
                )
            ],
        )
    spelling = family_entry(fit.candidate["family"])
    parameters = fit.candidate["parameters"]
    chain = list(fit.identifier.transformation_chain)
    try:
        written = rewrite_family(fit.chain_map, spelling.distribution, parameters, spelling.symmetric_about_location)
        check_written_family(fit.chain_map, spelling.distribution, parameters, written)
    except LagSupportWriteError as error:
        failing = "" if error.step is None else f" [failing step or check: {error.step}]"
        return (
            None,
            None,
            [
                refuse(
                    f"the fit {requested} with the chain {chain} cannot be written as a lag-support fit{failing}: {error}"
                )
            ],
        )
    assert requested is not None
    return sample, fit_entry(request.key, requested, identity, written, declared), []


def _lag_supports(
    selection: SelectionArtifact,
    record: Mapping[str, Any],
    events: Sequence[EventRecord],
    accepted: Mapping[str, Mapping[str, AcceptedFit]],
    declarations: Mapping[str, Mapping[str, Mapping[str, Any]]],
) -> tuple[dict[str, Any], list[Refusal]]:
    """The lag-support container of every entry of the selection's `lag_supports` table, and every refusal, in table order."""
    container = empty_container()
    refusals: list[Refusal] = []
    for request in selection.lag_supports:
        sample, fit, request_refusals = _lag_support(request, selection, record, events, accepted, declarations)
        refusals += request_refusals
        if sample is not None:
            container["samples"].append(sample)
        if fit is not None:
            container["fits"].append(fit)
    return container, refusals


def _refusal_rate(accepted: Mapping[str, Mapping[str, AcceptedFit]]) -> dict[str, Any] | None:
    """The refusal probability at the lowest threshold applied, stated beside it, or `None` where no statistic is modelled."""
    fits = [fit for by_statistic in accepted.values() for fit in by_statistic.values()]
    if not fits:
        return None
    threshold = min(fit.lower_threshold for fit in fits)
    return {
        "threshold": threshold,
        "modelled_statistics": len(fits),
        "refusal_probability": 1.0 - (1.0 - threshold) ** len(fits),
        "assumption": (
            "[INFERENCE] the probability that a run of m modelled statistics all fitted by their true models is "
            "refused at this threshold, 1 - (1 - a)^m, holds only if the m tests are independent and calibrated"
        ),
    }


def accept_marginals(
    selection: SelectionArtifact | None,
    record: Mapping[str, Any],
    events: Sequence[EventRecord],
    side_selection: SideSelection,
    lag_declarations: Mapping[str, Mapping[str, Mapping[str, Any]]] | None = None,
) -> Acceptance:
    """Resolve and judge every modelled statistic of every class `selection` names, and build the three documents.

    A selection that names no fit (`None` or an empty one) models no class and gives documents with none. A selection
    that names no lag key gives the empty lag-support container. `lag_declarations` is the event set's declaration
    table (`read_lag_declarations`); `None` declares nothing. Every refusal of every class and of every lag key is
    collected before any is raised, in one `AcceptanceError`, so a refused run names all its gaps at once and writes
    nothing.
    """
    accepted: dict[str, dict[str, AcceptedFit]] = {}
    refusals: list[Refusal] = []
    tables: dict[str, CopulaInput] = {}
    lag_supports = empty_container()
    if selection is not None:
        for event_class in _modelled_classes(selection.fits):
            class_fits, class_refusals = _resolve_class(event_class, record, selection)
            refusals += class_refusals
            if not class_refusals:
                accepted[event_class] = class_fits
        lag_supports, lag_refusals = _lag_supports(selection, record, events, accepted, lag_declarations or {})
        refusals += lag_refusals
        if not refusals:
            for event_class, class_fits in accepted.items():
                try:
                    tables[event_class] = _copula_table(event_class, class_fits, events, selection, side_selection)
                except (CopulaInputError, ChainMapsError) as error:
                    refusals.append(Refusal(COPULA_INPUT_REFUSAL, event_class, None, None, str(error)))
    if refusals:
        raise AcceptanceError(
            f"the selection cannot be accepted ({len(refusals)} refusals):\n" + "\n".join(f"- {r}" for r in refusals),
            refusals,
        )
    route = None if selection is None else selection.copula_input
    document = {
        "format": ACCEPTED_RECORD_FORMAT,
        "copula_input_values": None if route is None else route.copula_input_values,
        "m_out_bound_per_n": None if route is None else route.m_out_bound_per_n,
        "criterion": {
            "p_value": "the calibrated p-value is at or above the lower of the two thresholds the candidate fit record carries beside it",
            "range_check": "m_out is at or below m_out_bound_per_n / n, n the fit sample size",
            "tail_quantiles": "written as evidence and not tested",
            "choice": CHOICE_NOT_CALIBRATED_STATEMENT,
        },
        "refusal_rate": _refusal_rate(accepted),
        "classes": {
            event_class: {"accepted": {statistic: fit.to_document() for statistic, fit in class_fits.items()}}
            for event_class, class_fits in accepted.items()
        },
    }
    copula = {
        "format": COPULA_INPUT_FORMAT,
        "classes": {event_class: table.to_document() for event_class, table in tables.items()},
    }
    return Acceptance(document, copula, lag_supports)


def _plain(value: Any) -> Any:
    """`value` in the form the outputs write: infinities as the strings `"inf"` and `"-inf"`, containers recursed."""
    if isinstance(value, float) and math.isinf(value):
        return "inf" if value > 0 else "-inf"
    if isinstance(value, dict):
        return {key: _plain(item) for key, item in value.items()}
    if isinstance(value, list | tuple):
        return [_plain(item) for item in value]
    return value


def modelled_statistics(acceptance: Acceptance) -> dict[str, list[str]]:
    """The modelled-statistics table `acceptance` states: each event class's accepted statistic names, in order.

    The table is `modelled_statistics.json`: one entry per event class the accepted document covers, with the
    statistic names in the order the accepted document states them (`accepted_marginals.json` `classes` table).
    `write_acceptance` writes it through `write_modelled_statistics` when it is handed a path for it.
    """
    classes = acceptance.accepted["classes"]
    return {event_class: list(entry["accepted"]) for event_class, entry in classes.items()}


def write_acceptance(
    acceptance: Acceptance,
    accepted_path: str | Path,
    copula_input_path: str | Path,
    lag_supports_path: str | Path | None = None,
    modelled_statistics_path: str | Path | None = None,
) -> None:
    """Write the documents, `accepted_marginals.json` and `copula_input.json` and, where a path is given, `lag_supports.json` and `modelled_statistics.json`, with no NaN or infinity in them."""
    outputs = [(acceptance.accepted, accepted_path), (acceptance.copula_input, copula_input_path)]
    if lag_supports_path is not None:
        outputs.append((acceptance.lag_supports, lag_supports_path))
    for document, path in outputs:
        Path(path).write_text(json.dumps(_plain(document), indent=2, allow_nan=False) + "\n", encoding="utf-8")
    if modelled_statistics_path is not None:
        write_modelled_statistics(modelled_statistics(acceptance), modelled_statistics_path)


def run_acceptance(
    candidate_record_path: str | Path,
    event_set_path: str | Path,
    selection_path: str | Path | None,
    side_selection: SideSelection,
    accepted_path: str | Path,
    copula_input_path: str | Path,
    lag_supports_path: str | Path | None = None,
    modelled_statistics_path: str | Path | None = None,
) -> Acceptance:
    """Run the rule over its three inputs and write its outputs, or raise `AcceptanceError` and write none.

    `selection_path` is the run's recorded selection, read through the run-configuration loader; `None` is a run that
    records none and models nothing. `lag_supports_path` is where the third output goes; a caller that passes none
    builds the lag supports and writes no file for them. `modelled_statistics_path` is where the class-to-statistics
    table goes; a caller that passes none writes no file for it.
    """
    record = read_candidate_record(candidate_record_path)
    events = read_events(event_set_path)
    try:
        lag_declarations = read_lag_declarations(event_set_path)
    except LagSupportWriteError as error:
        raise AcceptanceError(str(error)) from error
    try:
        selection = None if selection_path is None else load_selection(selection_path)
    except SelectionArtifactError as error:
        raise AcceptanceError(f"the selection document {str(selection_path)!r} cannot be read: {error}") from error
    acceptance = accept_marginals(selection, record, events, side_selection, lag_declarations)
    write_acceptance(
        acceptance,
        accepted_path,
        copula_input_path,
        lag_supports_path,
        modelled_statistics_path,
    )
    return acceptance
