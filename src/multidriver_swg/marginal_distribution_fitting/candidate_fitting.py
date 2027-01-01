"""The candidate-fitting rule: every candidate of the grid fitted to every statistic of every class the event set publishes.

The rule READS the event set and the run's `[marginal_distribution_fitting]` table, never a selection: the modelled
statistics are a selection's question and the acceptance rule restricts to them later. It fits each statistic of each
event class to every candidate, keys the candidate by its fit identifier (`class.statistic.family.chain`, the toolkit's
`FitIdentifier`), attaches the metrics of the route `fit-metric-set` and the p-value of the route
`gof-pvalue-calibration`, and writes `candidate_marginals.json`. No goodness-of-fit value is part of a key.

THE GRID. A candidate is a family spelling of the closed vocabulary (`vocabulary.FAMILY_VOCABULARY`, a fixed location
being a distinct spelling) crossed with a chain kind: no transformation, a shift to the lower bound, a reflection about
the upper bound, each with and without a fitted Box-Cox power (`CHAIN_KINDS`). The legacy grid's standardization is not
offered, as in the legacy first pass.

THE SAMPLES. A statistic is fitted to every event of its class whose `statistics` entry holds a value for it; a listed
null and an unlisted statistic are both missing. Each candidate and each statistic publishes the sample size.

THE BOUNDS. A shifted or reflected candidate reads one bound for its class and statistic, through the registered pair
`marginal-distribution-fitting.fit-bounds`. The pre-refactor side, `sample_minimum_bound`, reads sample minima as the
legacy cell does (`_b4_selecting_marginals.py:31-32` and `:105-134`): the lower bound is the minimum of the class's own
sample, except that a combined event's rain window depth and surge peak read the minimum of that statistic in the rain
and the surge class; the upper bound, which the legacy cell offered only for the other driver's thresholded statistic, is
the minimum of that statistic in the other single-driver class. The current side, `guaranteed_bound`, reads
the number the event set publishes under `guaranteed_lower_bounds[class][statistic]`, and refuses before fitting,
naming the class and the statistic, when the event set publishes no such table, none for the class and statistic, or a
bound the sample violates (a shift needs every value at or above it, a reflection every value at or below it). A refused
chain kind is listed under `refused_chains`, not fitted. Each fitted candidate records `bound_source`
(`sample-minimum` or `guaranteed-bound`) and the bound; a candidate with no shift or reflection records neither.

THE CALIBRATION. Each candidate has its own calibrated p-value; the record states, once per statistic, that the choice
among candidates is not calibrated and publishes no p-value for a winner or for the search. A candidate's replicates are
drawn from its own generator, keyed by the run's random key extended with the candidate's digest
(`SeedKeyring.object_generator`), so its p-value is the same whether one candidate or all ran. Where the table's
`calibration_finalists` is set, only the k candidates of lowest real-space BIC of a statistic are calibrated and the
record states it. Beside each p the record writes the two `pvalue_thresholds` the acceptance rule judges it against.

THE EVENT SET read here is `{"events": [{"id", "class", "statistics": {name: value or null}}]}`, the document
`dependence_modelling/census.py` reads, read through the shared reader `combined_event_identification/event_set.py`
(schema 1), with two optional tables beside `events`: `guaranteed_lower_bounds` and `quantizers`, each keyed by event
class and then statistic; a quantizer is `{"step", "origin", "rounding"}` with the last two optional. A zero-byte or
unreadable file is refused, as is a document with no `events` list, an event with no id or class, or a duplicate id;
the reader's refusal is re-raised as `CandidateFittingError`.

THE SINGLE-SAMPLE FIT FUNCTION, `fit_single_sample`, takes one sample, one family spelling and one chain and returns
the fitted family and the chain's constants. It draws no random number and takes no seed, generator or stream. The
legacy fit function (`__ref_ams_functions.py:111-214`) is `legacy_fit_row`: it returns the row the legacy metrics and
screens are read from, as the pre-refactor side of the two routes that read it.

Not established: that a candidate fits its sample, or that any bound is the true bound of the statistic.
"""

from __future__ import annotations

import json
import math
import warnings
from collections.abc import Callable, Hashable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import numpy as np
from scipy import stats

from multidriver_swg.dispatch import SideSelection, function_for, side_for
from multidriver_swg.event_occurrence_modelling.observed_occurrence import (
    EventYears,
    ResamplingError,
    replicate_rows,
)
from multidriver_swg.marginal_distribution_fitting.chain_maps import (
    Chain,
    ChainMap,
    ChainMapsError,
    Shift,
    fit_chain,
    legacy_inverse,
)
from multidriver_swg.marginal_distribution_fitting.fit_metrics import (
    LEGACY_SCALES,
    FitMetrics,
    LegacyMetrics,
    legacy_metrics,
    real_space_metrics,
    select_metric_set,
)
from multidriver_swg.marginal_distribution_fitting.gof_calibration import (
    LEGACY_SCREEN_ROUTE,
    PARAMETRIC_BOOTSTRAP_ROUTE,
    Quantizer,
    calibrate_pvalue,
    legacy_screen_pvalues,
)
from multidriver_swg.marginal_distribution_fitting.vocabulary import (
    FAMILY_VOCABULARY,
    STEP_BOXCOX,
    STEP_IDENTITY,
    STEP_REFLECT,
    STEP_SHIFT,
    STEP_STANDARDIZE,
    FamilySpelling,
    LocationPolicy,
    family_entry,
)
from multidriver_swg.pairs import pair_side
from multidriver_swg.run_configuration.main_configuration import MarginalDistributionFittingConfiguration
from multidriver_swg.run_configuration.seed_propagation import SeedKeyring
from multidriver_swg.run_configuration.selection_artifact import FitIdentifier
from multidriver_swg.workers import map_units

CANDIDATE_RECORD_FORMAT = "candidate-marginals:1"
FIT_BOUNDS_PAIR = "marginal-distribution-fitting.fit-bounds"
SAMPLE_MINIMUM = "sample-minimum"
GUARANTEED_BOUND = "guaranteed-bound"
LOWER = "lower"
UPPER = "upper"
CHOICE_NOT_CALIBRATED = (
    "The choice among this statistic's candidates is not calibrated: each candidate carries its own calibrated "
    "p-value, which tests that one candidate, and the record publishes no p-value for a winner or for the search."
)
FINALISTS_SCOPE = "finalists"
ALL_CANDIDATES_SCOPE = "all-candidates"


class CandidateFittingError(ValueError):
    """An event set, table or sample the rule cannot fit, named in the message."""


class CandidateFitError(CandidateFittingError):
    """One candidate that cannot be fitted to its sample, named in the message."""


class CandidateBoundError(CandidateFittingError):
    """A shifted or reflected candidate whose bound cannot be read, naming the event class and the statistic."""


# ---------------------------------------------------------------------------------------------------------------
# The grid
# ---------------------------------------------------------------------------------------------------------------


@dataclass(frozen=True)
class ChainKind:
    """One chain of the grid: which bound it reads (`LOWER` for a shift, `UPPER` for a reflection, `None` for none) and whether it fits a Box-Cox power."""

    bound: str | None
    boxcox: bool


CHAIN_KINDS: tuple[ChainKind, ...] = (
    ChainKind(None, False),
    ChainKind(None, True),
    ChainKind(LOWER, False),
    ChainKind(LOWER, True),
    ChainKind(UPPER, False),
    ChainKind(UPPER, True),
)


@dataclass(frozen=True)
class ChainSpec:
    """The inputs of one transformation chain: the bound-derived constants, and the flags of the steps fitted to the sample.

    `upper_bound` reflects the sample about it, `shift` is added after it (0 for none), `standardize` and `boxcox`
    fit their constants to what reaches them. `steps` is the chain as the fit identifier spells it, in the legacy order.
    """

    upper_bound: float | None = None
    shift: float = 0.0
    standardize: bool = False
    boxcox: bool = False

    @property
    def steps(self) -> tuple[str, ...]:
        """The identifier's chain: the markers of the steps applied, or `('identity',)` for none."""
        steps = (
            *((STEP_REFLECT,) if self.upper_bound is not None else ()),
            *((STEP_SHIFT,) if self.shift != 0.0 else ()),
            *((STEP_STANDARDIZE,) if self.standardize else ()),
            *((STEP_BOXCOX,) if self.boxcox else ()),
        )
        return steps or (STEP_IDENTITY,)


# ---------------------------------------------------------------------------------------------------------------
# The single-sample fit function
# ---------------------------------------------------------------------------------------------------------------


@dataclass(frozen=True)
class SingleSampleFit:
    """One fit: the `ChainMap` of the family and chain, the family's parameters in `scipy.stats` order and the chain's fitted constants."""

    chain_map: ChainMap
    family: str
    chain: ChainSpec
    parameters: tuple[float, ...]
    constants: Mapping[str, float]


def _sample_values(values: Any, label: str = "the fit sample") -> np.ndarray:
    """Return `values` as a one-dimensional array of at least two finite numbers, refusing anything else."""
    sample = np.asarray(values, dtype=float)
    if sample.ndim != 1 or sample.size < 2:
        raise CandidateFitError(f"{label} has shape {sample.shape}: it is one-dimensional with at least 2 values")
    if not np.all(np.isfinite(sample)):
        raise CandidateFitError(f"{label} holds a value that is not a finite number")
    return sample


def _distribution(entry: FamilySpelling) -> Any:
    """The `scipy.stats` distribution a vocabulary row names."""
    return getattr(stats, entry.distribution)


def _chain_and_transformed(sample: np.ndarray, chain: ChainSpec) -> tuple[Chain, np.ndarray]:
    """The chain applied to `sample` in the legacy order, without a shift of 0, and the transformed values."""
    steps, transformed = fit_chain(
        sample, upper_bound=chain.upper_bound, shift=chain.shift, standardize=chain.standardize, boxcox=chain.boxcox
    )
    return tuple(step for step in steps if not (isinstance(step, Shift) and step.amount == 0.0)), transformed


def _estimate(entry: FamilySpelling, transformed: np.ndarray) -> tuple[float, ...]:
    """The family's maximum-likelihood parameters of `transformed`, the location fixed at its minimum for a fixed-location spelling."""
    distribution = _distribution(entry)
    if entry.location_policy is LocationPolicy.FIXED_AT_SAMPLE_MINIMUM:
        fitted = distribution.fit(transformed, floc=float(np.min(transformed)))
    else:
        fitted = distribution.fit(transformed)
    parameters = tuple(float(value) for value in fitted)
    if not all(math.isfinite(value) for value in parameters) or not parameters[-1] > 0.0:
        raise CandidateFitError(
            f"the {entry.spelling} fit states parameters {parameters}: they are finite with a positive scale"
        )
    return parameters


def fit_single_sample(sample: Any, family: str, chain: ChainSpec) -> SingleSampleFit:
    """Fit one family spelling to one sample through one chain, and return the fit and the chain's constants.

    Deterministic: it draws no random number and takes no seed, generator or stream, so two calls on one input return
    identical values. The location policy is the family spelling's (`vocabulary.family_entry`). Raises
    `CandidateFitError` for a sample, a transformation or an estimation that cannot be carried out, and a family
    spelling the vocabulary does not offer raises `VocabularyError`.
    """
    entry = family_entry(family)
    values = _sample_values(sample)
    try:
        with warnings.catch_warnings(), np.errstate(all="ignore"):
            warnings.simplefilter("ignore")
            steps, transformed = _chain_and_transformed(values, chain)
            if not np.all(np.isfinite(transformed)):
                raise CandidateFitError("the chain maps a value outside its domain")
            parameters = _estimate(entry, transformed)
            chain_map = ChainMap(_distribution(entry)(*parameters), steps)
    except CandidateFitError:
        raise
    except (ChainMapsError, ValueError, ArithmeticError, RuntimeError, np.linalg.LinAlgError) as error:
        raise CandidateFitError(f"the {family} fit of the {'+'.join(chain.steps)} chain failed: {error}") from error
    return SingleSampleFit(chain_map, family, chain, parameters, dict(chain_map.fitted_constants()))


def refit_function(family: str, chain: ChainSpec) -> Callable[..., ChainMap | None]:
    """Return the deterministic refit the calibration receives: a real-space sample in, the fitted `ChainMap` out, `None` for a fit that fails.

    The refit also takes a replicate year list (DR-9): `refit(values, years=..., event_years=...)`, with `event_years`
    the `EventYears` of `values` (the record year of each value, and every record year of the record). The sample it
    fits is then the concatenation, once per occurrence of each listed year, of that year's values, so a year drawn
    twice contributes its values twice and a year without a value contributes none; the list is never reduced to a
    membership filter. A year list that names a year the record does not hold is refused with `ResamplingError`, and a
    replicate sample that cannot be fitted still gives `None`.
    """

    def refit(
        values: np.ndarray, years: Sequence[Hashable] | None = None, event_years: EventYears | None = None
    ) -> ChainMap | None:
        if years is not None or event_years is not None:
            if years is None or event_years is None:
                raise ResamplingError("a refit on a year list takes the year list and the event years together")
            sample = np.asarray(values)
            values = sample[replicate_rows(sample.shape[0] if sample.ndim else 0, event_years, years)]
        try:
            return fit_single_sample(values, family, chain).chain_map
        except CandidateFitError:
            return None

    return refit


# ---------------------------------------------------------------------------------------------------------------
# The legacy fit function, the pre-refactor side of the two routes that read its row
# ---------------------------------------------------------------------------------------------------------------


def legacy_fit_row(sample: Any, family: str, chain: ChainSpec) -> dict[str, float] | None:
    """Return the legacy fit function's row for `sample`, or `None` where the legacy function returns no fit.

    This is `__ref_ams_functions.py:111-214`: the sample sorted, transformed in the legacy order, fitted, and scored on
    the transformed sample with a product of densities (`aic`), on the fitted quantiles at the Gringorten plotting
    positions back-transformed without a domain check (`msdi`, `madi`), and with the uncalibrated `scipy.stats` tests
    (`cvm_pval`, `ks_pval`). `None` is returned where the legacy function returns none: a bound applied to a family
    with no finite lower support, and a fixed location that is not the family's lower support.
    """
    entry = family_entry(family)
    real = np.sort(_sample_values(sample))
    distribution = _distribution(entry)
    try:
        with warnings.catch_warnings(), np.errstate(all="ignore"):
            warnings.simplefilter("ignore")
            steps, transformed = _chain_and_transformed(real, chain)
            parameters = _estimate(entry, transformed)
            frozen = distribution(*parameters)
            lower, _upper = frozen.support()
            bound_applied = chain.upper_bound is not None or chain.shift != 0.0
            if bound_applied and np.isinf(lower):
                return None
            if entry.location_policy is LocationPolicy.FIXED_AT_SAMPLE_MINIMUM and float(np.min(transformed)) != lower:
                return None
            positions = stats.mstats.plotting_positions(transformed, 0.44, 0.44)
            fitted = np.asarray(distribution.ppf(positions, *parameters), dtype=float)
            fitted_real = legacy_inverse(frozen, steps, positions)
            n_params = int(distribution.numargs) + 2
            log_likelihood = float(np.log(np.prod(distribution.pdf(transformed, *parameters))))
            return {
                "aic": 2 * n_params - 2 * log_likelihood,
                "msdi": float(np.sum(((real - fitted_real) / real) ** 2) / real.size),
                "madi": float(np.sum(np.abs((real - fitted_real) / real)) / real.size),
                "n_params": n_params,
                "cvm_pval": float(stats.cramervonmises(transformed, distribution.name, args=parameters).pvalue),
                "ks_pval": float(stats.ks_2samp(transformed, fitted).pvalue),
            }
    except CandidateFitError:
        return None
    except (ChainMapsError, ValueError, ArithmeticError, RuntimeError) as error:
        raise CandidateFitError(f"the legacy fit of {family} failed: {error}") from error


# ---------------------------------------------------------------------------------------------------------------
# The bounds: the pair `fit-bounds`
# ---------------------------------------------------------------------------------------------------------------


@dataclass(frozen=True)
class Bound:
    """The value a shifted or reflected candidate reads and where it came from (`SAMPLE_MINIMUM` or `GUARANTEED_BOUND`)."""

    value: float
    source: str


@pair_side(pair="marginal-distribution-fitting.fit-bounds", side="pre_refactor")
def sample_minimum_bound(
    samples: Mapping[str, Mapping[str, np.ndarray]],
    event_class: str,
    statistic: str,
    guaranteed_bounds: Mapping[str, Mapping[str, float]] | None,
    direction: str,
) -> Bound:
    """Return the legacy bound, the smallest value of a class sample.

    `guaranteed_bounds` is ignored, because the legacy cell read the samples. The legacy cell took each driver's threshold
    as the smallest value of its thresholded statistic among that driver's own events: the surge class's `peak` and the
    rain class's `window_depth_<d>`. A combined event's `surge_peak` and `rain_window_depth_<d>` are shifted by those
    thresholds, and every other lower bound is the minimum of the class's own sample. A rain event's `surge_peak` and a
    surge event's `rain_window_depth_<d>` reflect about them, and every other class and statistic has no upper bound and
    is refused. A threshold whose class holds no value is refused.
    """
    where = f"class {event_class!r} statistic {statistic!r}"
    driver: tuple[str, str] | None = None
    if statistic == "surge_peak":
        driver = ("surge", "peak")
    elif statistic.startswith("rain_window_depth_"):
        driver = ("rain", statistic.removeprefix("rain_"))
    if direction == LOWER:
        if event_class != "combined" or driver is None:
            return Bound(float(np.min(samples[event_class][statistic])), SAMPLE_MINIMUM)
    elif driver is None or {event_class, driver[0]} != {"rain", "surge"}:
        raise CandidateBoundError(
            f"{where}: the pre-refactor side offers an upper bound only for the other driver's thresholded statistic "
            "of a rain or a surge event"
        )
    driver_class, driver_statistic = driver
    values = samples.get(driver_class, {}).get(driver_statistic)
    if values is None or values.size == 0:
        raise CandidateBoundError(
            f"{where}: the {direction} bound is the smallest {driver_statistic!r} of the {driver_class!r} events, and "
            "the event set holds none"
        )
    return Bound(float(np.min(values)), SAMPLE_MINIMUM)


@pair_side(pair="marginal-distribution-fitting.fit-bounds", side="current")
def guaranteed_bound(
    samples: Mapping[str, Mapping[str, np.ndarray]],
    event_class: str,
    statistic: str,
    guaranteed_bounds: Mapping[str, Mapping[str, float]] | None,
    direction: str,
) -> Bound:
    """Return the bound the event set guarantees for the class and statistic, refusing before any fit when it cannot be read.

    Refused, naming the class and the statistic: an event set that publishes no `guaranteed_lower_bounds` table, one
    that publishes none for this class and statistic, and a bound the sample violates (a value below a lower bound or
    above an upper one).
    """
    where = f"class {event_class!r} statistic {statistic!r}"
    sample = samples[event_class][statistic]
    if guaranteed_bounds is None:
        raise CandidateBoundError(
            f"{where}: the event set publishes no guaranteed bounds, so no shifted or reflected fit is read"
        )
    value = guaranteed_bounds.get(event_class, {}).get(statistic)
    if value is None:
        raise CandidateBoundError(f"{where}: the event set publishes no guaranteed bound for this class and statistic")
    violated = float(np.min(sample)) < value if direction == LOWER else float(np.max(sample)) > value
    if violated:
        raise CandidateBoundError(
            f"{where}: the sample reaches {float(np.min(sample) if direction == LOWER else np.max(sample))!r}, which "
            f"violates the guaranteed {direction} bound {value!r} the event set publishes"
        )
    return Bound(float(value), GUARANTEED_BOUND)


def _chain_spec(kind: ChainKind, bound: Bound | None) -> ChainSpec:
    """The chain spec of `kind` with the constants `bound` gives it."""
    if kind.bound == LOWER:
        assert bound is not None
        return ChainSpec(shift=-bound.value, boxcox=kind.boxcox)
    if kind.bound == UPPER:
        assert bound is not None
        return ChainSpec(upper_bound=bound.value, boxcox=kind.boxcox)
    return ChainSpec(boxcox=kind.boxcox)


# ---------------------------------------------------------------------------------------------------------------
# The event set
# ---------------------------------------------------------------------------------------------------------------


@dataclass(frozen=True)
class EventSet:
    """The part of the event set this rule reads, in file order.

    `samples` maps each class to its statistics, each statistic to the values of the events of the class that hold one
    (a listed null, a NaN and an unlisted statistic are missing). `events` is the number of events of each class.
    """

    samples: Mapping[str, Mapping[str, np.ndarray]]
    events: Mapping[str, int]
    guaranteed_lower_bounds: Mapping[str, Mapping[str, float]] | None
    quantizers: Mapping[str, Mapping[str, Quantizer]]


def _number(value: object, where: str) -> float:
    """`value` as a finite float, refusing a boolean, a string and a non-finite number."""
    if isinstance(value, bool) or not isinstance(value, int | float) or not math.isfinite(value):
        raise CandidateFittingError(f"{where} is {value!r}: it is a finite number")
    return float(value)


def _class_statistic_table(
    raw: object, key: str, convert: Callable[[object, str], Any]
) -> dict[str, dict[str, Any]] | None:
    """The optional table `key` of the event set, keyed by class then statistic, with each entry converted; `None` when absent."""
    if raw is None:
        return None
    if not isinstance(raw, Mapping):
        raise CandidateFittingError(f"event_set {key!r} is {raw!r}: it maps each event class to its statistics")
    table: dict[str, dict[str, Any]] = {}
    for event_class, statistics in raw.items():
        if not isinstance(statistics, Mapping):
            raise CandidateFittingError(
                f"event_set {key!r} class {event_class!r} is {statistics!r}: it maps each statistic to a value"
            )
        table[event_class] = {
            name: convert(value, f"event_set {key!r} class {event_class!r} statistic {name!r}")
            for name, value in statistics.items()
        }
    return table


def _quantizer(value: object, where: str) -> Quantizer:
    """A `Quantizer` of the event set's `{"step", "origin", "rounding"}` object."""
    if not isinstance(value, dict) or "step" not in value or not set(value) <= {"step", "origin", "rounding"}:
        raise CandidateFittingError(
            f"{where} is {value!r}: it is an object with 'step' and optionally 'origin' and 'rounding'"
        )
    return Quantizer(value["step"], value.get("origin", 0.0), value.get("rounding", "nearest"))


def read_event_set(path: str | Path) -> EventSet:
    """Read the event set at `path` through the shared event-set reader, refusing a zero-byte or malformed file."""
    # Imported at call time: the package __init__ reaches dependence_modelling, so a module-level import is a cycle.
    from multidriver_swg.combined_event_identification import event_set

    try:
        document = event_set.read_event_set(path)
    except event_set.EventSetError as error:
        raise CandidateFittingError(str(error)) from error
    values: dict[str, dict[str, list[float]]] = {}
    counts: dict[str, int] = {}
    for event in document.events:
        counts[event.event_class] = counts.get(event.event_class, 0) + 1
        by_statistic = values.setdefault(event.event_class, {})
        for name, value in event.statistics.items():
            held = by_statistic.setdefault(name, [])
            if value is not None:
                held.append(float(value))
    samples = {
        event_class: {name: np.asarray(held, dtype=float) for name, held in by_statistic.items()}
        for event_class, by_statistic in values.items()
    }
    quantizers = _class_statistic_table(document.quantizers, "quantizers", _quantizer) or {}
    bounds = _class_statistic_table(document.guaranteed_lower_bounds, "guaranteed_lower_bounds", _number)
    return EventSet(samples, counts, bounds or None, quantizers)


# ---------------------------------------------------------------------------------------------------------------
# The record
# ---------------------------------------------------------------------------------------------------------------


def _json(value: Any) -> Any:
    """`value` in the form the record writes: NaN as null, infinities as the strings `"inf"` and `"-inf"`, containers recursed."""
    if isinstance(value, np.generic):
        value = value.item()
    if isinstance(value, float):
        if math.isnan(value):
            return None
        if math.isinf(value):
            return "inf" if value > 0 else "-inf"
        return value
    if isinstance(value, Mapping):
        return {str(key): _json(item) for key, item in value.items()}
    if isinstance(value, np.ndarray | tuple | list):
        return [_json(item) for item in value]
    return value


def _metrics_document(metrics: FitMetrics | LegacyMetrics | None) -> dict[str, Any] | None:
    """The metrics of one candidate in the record's form, `None` where the legacy function returned no row."""
    if metrics is None:
        return None
    if isinstance(metrics, LegacyMetrics):
        return _json(
            {
                "route": metrics.route,
                "metrics": {
                    name: {"value": metric.value, "scale": metric.scale} for name, metric in metrics.metrics.items()
                },
            }
        )
    return _json(
        {
            "route": metrics.route,
            "n": metrics.n,
            "log_likelihood": metrics.log_likelihood,
            "family_parameters": metrics.family_parameters,
            "chain_constants": metrics.chain_constants,
            "k": metrics.k,
            "aic": metrics.aic,
            "bic": metrics.bic,
            "undefined_reason": metrics.undefined_reason,
            "screens": {
                name: {"statistic": screen.statistic, "label": screen.label} for name, screen in metrics.screens.items()
            },
            "l_moments": {
                "sample": metrics.l_moments.sample,
                "sample_standard_error": metrics.l_moments.sample_standard_error,
                "implied": metrics.l_moments.implied,
            },
        }
    )


@dataclass
class _Candidate:
    """One fitted candidate before its calibration."""

    identifier: FitIdentifier
    fit: SingleSampleFit
    spec: ChainSpec
    bound: Bound | None
    metrics: FitMetrics | LegacyMetrics | None
    bic: float | None
    document: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class _CandidateWork:
    """One candidate distribution to fit: one event class, one statistic and one family over one chain."""

    event_class: str
    statistic: str
    sample: np.ndarray
    family: str
    spec: ChainSpec
    bound: Bound | None
    metric_route: str


@dataclass(frozen=True)
class _CalibrationWork:
    """One candidate to calibrate, with its own generator and the key the generator's extension is read from."""

    candidate: _Candidate
    sample: np.ndarray
    quantizer: Quantizer | None
    table: MarginalDistributionFittingConfiguration
    generator: np.random.Generator | None
    origin_key: tuple[Any, ...] | None


def _candidate_works(
    sample: np.ndarray,
    event_class: str,
    statistic: str,
    events: EventSet,
    bound_function: Callable[..., Bound],
    metric_route: str,
) -> tuple[list[_CandidateWork], list[dict[str, Any]]]:
    """The candidate distributions of one statistic's grid and the chains their bounds refuse."""
    works: list[_CandidateWork] = []
    refused: list[dict[str, Any]] = []
    for kind in CHAIN_KINDS:
        bound: Bound | None = None
        if kind.bound is not None:
            try:
                bound = bound_function(
                    events.samples, event_class, statistic, events.guaranteed_lower_bounds, kind.bound
                )
            except CandidateBoundError as error:
                refused.append({"chain": list(_chain_spec(kind, Bound(1.0, "")).steps), "reason": str(error)})
                continue
        spec = _chain_spec(kind, bound)
        if kind.bound == LOWER and spec.shift == 0.0:
            # A lower bound of 0 shifts nothing, and the identifier spells a chain without a shift step, so this
            # chain is the unshifted one already fitted under the same identifier.
            refused.append(
                {
                    "chain": list(spec.steps),
                    "reason": "the guaranteed lower bound is 0, so the shift is 0 and the chain is the unshifted one",
                }
            )
            continue
        for family in FAMILY_VOCABULARY:
            works.append(_CandidateWork(event_class, statistic, sample, family, spec, bound, metric_route))
    return works, refused


def _fit_candidate(work: _CandidateWork) -> _Candidate | dict[str, Any]:
    """Fit one candidate distribution and return its fitted candidate, or the failed fit's record."""
    identifier = FitIdentifier(work.event_class, work.statistic, work.family, work.spec.steps)
    try:
        fit = fit_single_sample(work.sample, work.family, work.spec)
    except CandidateFitError as error:
        return {"fit_identifier": str(identifier), "problem": str(error)}
    fixed = family_entry(work.family).location_policy is LocationPolicy.FIXED_AT_SAMPLE_MINIMUM
    real_space = real_space_metrics(fit.chain_map, work.sample, fixed_location=fixed)
    if work.metric_route == LEGACY_SCALES:
        try:
            row = legacy_fit_row(work.sample, work.family, work.spec)
        except CandidateFitError:
            row = None
        metrics: FitMetrics | LegacyMetrics | None = None if row is None else legacy_metrics(row)
    else:
        metrics = real_space
    return _Candidate(identifier, fit, work.spec, work.bound, metrics, real_space.bic)


def _calibration(work: _CalibrationWork) -> dict[str, Any]:
    """The p-value block of one candidate under the table's route, with the thresholds beside it."""
    candidate = work.candidate
    table = work.table
    thresholds = list(table.pvalue_thresholds)
    if table.gof_pvalue_calibration == LEGACY_SCREEN_ROUTE:
        row = legacy_fit_row(work.sample, candidate.fit.family, candidate.spec)
        if row is None:
            return {"route": LEGACY_SCREEN_ROUTE, "p_values": None, "pvalue_thresholds": thresholds}
        return _json(
            {"route": LEGACY_SCREEN_ROUTE, "p_values": legacy_screen_pvalues(row), "pvalue_thresholds": thresholds}
        )
    assert work.generator is not None and work.origin_key is not None
    calibrated = calibrate_pvalue(
        candidate.fit.chain_map,
        work.sample,
        refit_function(candidate.fit.family, candidate.spec),
        work.generator,
        work.origin_key,
        replicates=table.bootstrap_replicates,
        quantizer=work.quantizer,
    )
    return _json({"route": PARAMETRIC_BOOTSTRAP_ROUTE, **calibrated.to_document(), "pvalue_thresholds": thresholds})


def _candidate_document(candidate: _Candidate, sample_size: int, calibration: dict[str, Any] | None) -> dict[str, Any]:
    """One candidate in the record's form."""
    chain_map = candidate.fit.chain_map
    return {
        "fit_identifier": str(candidate.identifier),
        "family": candidate.fit.family,
        "chain": list(candidate.identifier.transformation_chain),
        "location_policy": family_entry(candidate.fit.family).location_policy.value,
        "sample_size": sample_size,
        "bound_source": None if candidate.bound is None else candidate.bound.source,
        "bound": None if candidate.bound is None else candidate.bound.value,
        "parameters": _json(candidate.fit.parameters),
        "chain_constants": _json(candidate.fit.constants),
        "interval": _json([chain_map.interval.lower, chain_map.interval.upper]),
        "real_interval": _json([chain_map.real_interval.lower, chain_map.real_interval.upper]),
        "m_out": _json(chain_map.m_out),
        "metrics": _metrics_document(candidate.metrics),
        "calibration": calibration,
    }


@dataclass
class _StatisticPlan:
    """One statistic's block of the record while its candidates are fitted and calibrated."""

    event_class: str
    statistic: str
    sample: np.ndarray
    quantizer: Quantizer | None
    size: int
    refused: list[dict[str, Any]]
    works: list[_CandidateWork]
    candidates: list[_Candidate] = field(default_factory=list)
    failed: list[dict[str, Any]] = field(default_factory=list)
    chosen: list[_Candidate] = field(default_factory=list)
    documents: list[dict[str, Any]] = field(default_factory=list)


def fit_candidates(
    event_set_path: str | Path,
    table: MarginalDistributionFittingConfiguration,
    side_selection: SideSelection,
    keyring: SeedKeyring,
    *,
    cpus: int = 1,
) -> dict[str, Any]:
    """Return the candidate fit record of the event set at `event_set_path` under the run's table, side selection and keyring.

    Every statistic of every class the event set publishes is fitted to every candidate of the grid. The unit of work
    is one event type, statistic and candidate distribution; `map_units` fits and calibrates them over `cpus` workers
    and the results are joined in the record's order. The generators of the calibrations are built from `keyring` in
    the caller's process before any unit runs, so the caller reads `keyring.origin()` for what was drawn.
    """
    events = read_event_set(event_set_path)
    select_metric_set(table.fit_metric_set)
    if table.gof_pvalue_calibration not in (LEGACY_SCREEN_ROUTE, PARAMETRIC_BOOTSTRAP_ROUTE):
        raise CandidateFittingError(
            f"gof_pvalue_calibration is {table.gof_pvalue_calibration!r}: it is a registered route"
        )
    bound_function = function_for(FIT_BOUNDS_PAIR, side_selection)
    plans: list[_StatisticPlan] = []
    all_works: list[_CandidateWork] = []
    for event_class, by_statistic in events.samples.items():
        for statistic, sample in by_statistic.items():
            size = int(sample.size)
            if size == 0:
                plans.append(_StatisticPlan(event_class, statistic, sample, None, 0, [], []))
                continue
            quantizer = events.quantizers.get(event_class, {}).get(statistic)
            works, refused = _candidate_works(
                sample,
                event_class,
                statistic,
                events,
                bound_function,
                table.fit_metric_set,  # type: ignore[arg-type]
            )
            plans.append(_StatisticPlan(event_class, statistic, sample, quantizer, size, refused, works))
            all_works.extend(works)
    fitted = map_units(_fit_candidate, all_works, cpus)
    position = 0
    for plan in plans:
        for _ in plan.works:
            result = fitted[position]
            position += 1
            if isinstance(result, _Candidate):
                plan.candidates.append(result)
            else:
                assert isinstance(result, dict)
                plan.failed.append(result)
        plan.chosen = _calibrated(plan.candidates, table.calibration_finalists)
    calibration_plans: list[tuple[_StatisticPlan, list[int | None]]] = []
    calibration_works: list[_CalibrationWork] = []
    parametric = table.gof_pvalue_calibration == PARAMETRIC_BOOTSTRAP_ROUTE
    for plan in plans:
        chosen_identities = {id(candidate) for candidate in plan.chosen}
        positions: list[int | None] = []
        for candidate in plan.candidates:
            if id(candidate) not in chosen_identities:
                positions.append(None)
                continue
            if parametric:
                identifier = str(candidate.identifier)
                generator = keyring.object_generator(identifier)
                positions.append(len(calibration_works))
                calibration_works.append(
                    _CalibrationWork(candidate, plan.sample, plan.quantizer, table, generator, None)
                )
            else:
                positions.append(len(calibration_works))
                calibration_works.append(_CalibrationWork(candidate, plan.sample, plan.quantizer, table, None, None))
        calibration_plans.append((plan, positions))
    calibrated: list[dict[str, Any]] = []
    if calibration_works:
        origin = keyring.origin() if parametric else None
        origin_key = None if origin is None else (origin.run_seed, *origin.spawn_key)
        if origin_key is not None:
            digests = dict(origin.extensions)  # type: ignore[union-attr]
            calibration_works = [
                _CalibrationWork(
                    work.candidate,
                    work.sample,
                    work.quantizer,
                    work.table,
                    work.generator,
                    (*origin_key, digests[str(work.candidate.identifier)]),
                )
                for work in calibration_works
            ]
        calibrated = map_units(_calibration, calibration_works, cpus)
    for plan, positions in calibration_plans:
        plan.documents = [
            _candidate_document(
                candidate,
                plan.size,
                None if position is None else calibrated[position],
            )
            for candidate, position in zip(plan.candidates, positions, strict=True)
        ]
    classes: dict[str, Any] = {
        event_class: {"events": events.events[event_class], "statistics": {}} for event_class in events.samples
    }
    for plan in plans:
        statistics = classes[plan.event_class]["statistics"]
        if plan.size == 0:
            statistics[plan.statistic] = {
                "sample_size": 0,
                "choice_calibrated": CHOICE_NOT_CALIBRATED,
                "calibration_scope": ALL_CANDIDATES_SCOPE,
                "candidates": [],
                "refused_chains": [],
                "failed_fits": [],
                "note": "no event of the class holds a value for this statistic, so nothing is fitted",
            }
            continue
        statistics[plan.statistic] = {
            "sample_size": plan.size,
            "choice_calibrated": CHOICE_NOT_CALIBRATED,
            "calibration_scope": ALL_CANDIDATES_SCOPE if table.calibration_finalists is None else FINALISTS_SCOPE,
            **({} if table.calibration_finalists is None else {"calibration_finalists": table.calibration_finalists}),
            "candidates": plan.documents,
            "refused_chains": plan.refused,
            "failed_fits": plan.failed,
        }
    return {
        "format": CANDIDATE_RECORD_FORMAT,
        "routes": {
            "fit_metric_set": table.fit_metric_set,
            "gof_pvalue_calibration": table.gof_pvalue_calibration,
            "fit_bounds_side": side_for(FIT_BOUNDS_PAIR, side_selection),
        },
        "bootstrap_replicates": table.bootstrap_replicates,
        "pvalue_thresholds": list(table.pvalue_thresholds),
        "classes": classes,
    }


def _calibrated(candidates: Sequence[_Candidate], finalists: int | None) -> list[_Candidate]:
    """The candidates to calibrate: all of them, or the `finalists` of lowest real-space BIC, a candidate with no BIC last."""
    if finalists is None:
        return list(candidates)
    ranked = sorted(
        candidates, key=lambda candidate: (candidate.bic is None, candidate.bic if candidate.bic is not None else 0.0)
    )
    return ranked[:finalists]


def write_candidate_record(path: str | Path, document: Mapping[str, Any]) -> None:
    """Write `document` as `candidate_marginals.json`, with no NaN or infinity in it."""
    Path(path).write_text(json.dumps(document, indent=2, allow_nan=False) + "\n", encoding="utf-8")
