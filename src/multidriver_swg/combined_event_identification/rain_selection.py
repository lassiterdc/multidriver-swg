"""The rain selection: the one entry point a run selects rain events through, and the pair the legacy selection forms.

`select_rain_events` takes the rain series, the configuration, the product the series was delivered from and a side
selection, and returns a `Selection`: the method's `SelectionResult` unchanged, the events the configured exclusions keep,
and the report holding each event's measure and every exclusion with its reason. It looks the method up in `RAIN_METHODS`
— the closed set of the rain methods, filled at import — and refuses a name the registry does not hold, and a
configuration that names none, with `UnknownMethodError`. Before any method runs it refuses a duration that is not a whole
number of the series' steps with `DurationStepError`, because a window of part a step is no stretch of the record.

Each side of the rain pair is `single_duration` or `legacy_single_duration`, both taking `(series, definition,
parameters, *, product)` and returning a `SelectionResult`. Which of them a run calls is `dispatch.function_for`'s choice
over the side selection, so a run that asked for the pre-refactor side never silently runs the current one.

The stop rule is one tagged value. `Threshold` selects on the depth of the configured threshold-duration window reaching
that value, which is the current side's one branch; `TargetCount` keeps the number of largest events a rate states per
year, which only the pre-refactor side offers. A side that does not offer the rule it was given raises
`UnofferedStopRuleError`, naming the rule and the side.

`LEGACY_RAIN` holds the two values the pre-refactor side reads that no configuration states, because they are the
reproduction instance's constants and not a run's choices: the 48-hour maximum stream length the legacy selection cut a
long event to, and the filling of a missing depth with zero before events were found. `legacy_single_duration` is the
legacy function's text moved here with its two process exits removed, its prints dropped and its tables left to the
registration that rebuilds them from the result; its own docstring states each departure.

`multi_duration_return_period` is the variable's second current method and the one the design calls the multi-duration
method: it has no pre-refactor side, so a run that asks for one is refused by name rather than run under the current code.
Its candidate set is every independent event whose own total depth reaches the configured floor, its criterion is an
`any_of` over one fitted pair per duration of interest, and its result publishes the `RateRecord` of the refits it was
handed: the realized selected-event rate of the first refit, the band of the rate across them all, the candidate events
per year, the configured statistics and levels, and the events each statistic selects beyond those the one-step statistic
selects. The levels arrive as `LevelMap`s from the caller, beside the covered-day calendar the years of record are counted
on, because this system fits no distribution: a run that has no fits cannot select with this method, and says so with the
input it did not state rather than with a level this system invented.

`candidate_rain_events` exposes the candidate phase of the method the configuration names: it looks the method up in
`RAIN_METHODS`, refuses a method whose registration states no candidate callable with `NoCandidatePhaseError` naming it,
and returns the method's `CandidateSet` — the floor-gated independent events, each with its span and statistic vector,
beside the floor — with no level map or calendar read. The candidate construction is one function shared with
`_multi_duration_selection`, so the candidate phase and the final selection build the same independent events from the
same definition.
"""

from __future__ import annotations

import math
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from functools import reduce
from typing import cast

import numpy as np
import pandas as pd

from multidriver_swg.combined_event_identification.configuration import (
    RAIN,
    ConfigurationError,
    EventDefinitionConfiguration,
    VariableDefinition,
    _register_table_reader,
)
from multidriver_swg.combined_event_identification.criterion import (
    CALENDAR,
    CONFIGURED,
    LEVEL_MAPS,
    AllOf,
    AnyOf,
    Candidate,
    CandidateSet,
    MethodRegistry,
    NoCandidatePhaseError,
    NoPreRefactorSideError,
    Pair,
    ReturnPeriodParameters,
    SelectionResult,
    UnknownMethodError,
    UnofferedStopRuleError,
    candidate_labels,
    check_floor,
    durations_of,
    keep,
    level_at,
    rate_record,
    refits,
    register_method,
    with_peak,
)
from multidriver_swg.combined_event_identification.independence import Event, independent_events
from multidriver_swg.combined_event_identification.missing_data import (
    MissingDataReport,
    Selection,
    apply_exclusions,
    event_identifier,
    missing_measure,
)
from multidriver_swg.combined_event_identification.statistics import (
    WINDOW_DEPTH,
    EventStatistics,
    StatisticKey,
    event_statistics,
    require_whole_steps,
)
from multidriver_swg.dispatch import SideSelection, function_for
from multidriver_swg.pairs import PRE_REFACTOR, pair_side

__all__ = [
    "LEGACY_RAIN",
    "RAIN_METHODS",
    "SingleDurationParameters",
    "TargetCount",
    "Threshold",
    "candidate_rain_events",
    "legacy_single_duration",
    "select_rain_events",
    "single_duration",
]

PAIR = "combined-event-identification.rain-single-duration"

# The two method names of the rain pair's sides. The current side is also the name a configuration states, so the key a
# run writes and the name the registry holds are one word.
SINGLE_DURATION = "single_duration"
LEGACY_SINGLE_DURATION = "legacy_single_duration"

MEAN = "mean"

# The multi-duration method's name in the registry and in a configuration's `rain.method` key, which is one word for
# both, and it is the name a refusal quotes when a run asks the method for a pre-refactor side it does not have.
MULTI_DURATION_RETURN_PERIOD = "multi_duration_return_period"

# The one input an entry point supplies itself, which is the parameter object the configuration read for the method.
PARAMETERS = "parameters"

# The two inputs the multi-duration method names beside its parameters are the criterion module's `CALENDAR` and
# `LEVEL_MAPS`, imported above: the covered-day calendar of the product, which its rates are counted over, and the level
# maps the fits arrive as, which its criterion is resolved from.

# The closed key set of the multi-duration method's table. Every key is required but the two per-statistic mappings,
# whose absence the parameter object states: a statistic with no source is refused by the type that holds the keys.
_MULTI_DURATION_KEYS = ("candidate_floor", "durations", "return_period", "return_periods", "threshold_sources")


@dataclass(frozen=True)
class Threshold:
    """A stop rule that selects on a value the window's depth must reach: millimetres of rain over the window."""

    value: float

    def __post_init__(self) -> None:
        """Refuse a threshold that is not a finite number, which no depth ever reaches or every depth does."""
        object.__setattr__(self, "value", _finite(self.value, "the threshold's value"))


@dataclass(frozen=True)
class TargetCount:
    """A stop rule that keeps a number of the largest events proportional to the record's years: events per year."""

    events_per_year: float

    def __post_init__(self) -> None:
        """Refuse a rate that is not a positive finite number, which selects nothing or an unbounded set."""
        object.__setattr__(self, "events_per_year", _positive(self.events_per_year, "the target count's rate"))


@dataclass(frozen=True)
class SingleDurationParameters:
    """The parameters of the `single_duration` method: the window's threshold duration, and its one stop rule.

    `threshold_duration` is the duration of the window each event's depth is read over, and `stop_rule` is a `Threshold`
    of that depth or a `TargetCount` of events per year. Both rules are stated here because the pre-refactor side offers
    both; the current side refuses the count with `UnofferedStopRuleError` when it runs, so a configuration that states
    it is readable and the refusal names the side that cannot honour it.
    """

    threshold_duration: pd.Timedelta
    stop_rule: Threshold | TargetCount

    def __post_init__(self) -> None:
        """Refuse a threshold duration that is not a positive duration, and a rule of any other type."""
        if not isinstance(self.threshold_duration, pd.Timedelta) or pd.isna(self.threshold_duration):
            raise ConfigurationError(
                f"the threshold duration {self.threshold_duration!r} is not a pandas.Timedelta: it is the window each "
                "event's depth is read over"
            )
        if self.threshold_duration <= pd.Timedelta(0):
            raise ConfigurationError(
                f"the threshold duration {self.threshold_duration!r} is not positive: a window of no length reads no "
                "depth"
            )
        if not isinstance(self.stop_rule, Threshold | TargetCount):
            raise ConfigurationError(
                f"the stop rule {self.stop_rule!r} is a {type(self.stop_rule).__name__}: a rain method stops on a "
                "Threshold of the window's depth or on a TargetCount of events per year"
            )

    @classmethod
    def read(cls, table: Mapping[str, object], *, path: str) -> SingleDurationParameters:
        """Read one method table into the parameters it states, naming the key's dotted path at every refusal.

        `table` is the `rain.methods.single_duration` table and `path` its dotted path. Both keys of the stop rule are
        read at once, so the refusal can state which of the two a run must state, and that it states exactly one.
        """
        if not isinstance(table, Mapping):
            raise ConfigurationError(
                f"key {path!r} is {table!r}: it is a table of the method's parameters, and a value of another kind "
                "carries none of them"
            )
        _refuse_keys_outside(table, ("target_events_per_year", "threshold", "threshold_duration"), path)
        duration = _duration(_value_at(table, "threshold_duration", path), f"{path}.threshold_duration")
        stated = [key for key in ("threshold", "target_events_per_year") if key in table]
        if not stated:
            raise ConfigurationError(
                f"neither key {path + '.threshold'!r} nor key {path + '.target_events_per_year'!r} is stated: a rain "
                "method stops on one of them, and a run that states neither states no rule to stop on"
            )
        if len(stated) > 1:
            both = " and ".join(repr(f"{path}.{key}") for key in stated)
            raise ConfigurationError(
                f"keys {both} are both stated: a rain method stops on one rule, and a run that states both leaves the "
                "selection it means ambiguous"
            )
        key = stated[0]
        value = _value_at(table, key, path)
        rule: Threshold | TargetCount
        if key == "threshold":
            rule = Threshold(_finite(value, f"{path}.threshold"))
        else:
            rule = TargetCount(_positive(value, f"{path}.target_events_per_year"))
        return cls(threshold_duration=duration, stop_rule=rule)

    def statistics_keys(self) -> tuple[StatisticKey, ...]:
        """The statistic the method reads: the depth of the threshold-duration window over each event."""
        return (StatisticKey(WINDOW_DEPTH, self.threshold_duration),)


def _read_return_period_table(table: Mapping[str, object], *, path: str) -> ReturnPeriodParameters:
    """Read one method table into the shared return-period parameters it states, naming every refusal by its key path.

    The type those keys make is the criterion module's, stated once for every variable's multi-duration method, and it
    states no reader of its own: this module names the keys of that method's table, so it reads them and registers the
    reader for that type at import, which is how `read_configuration` reads the table into the object the method's own
    registration declares. A statistic is written in the text form `StatisticKey.parse` reads, so a per-statistic return
    period or threshold source naming a duration the method does not model is refused by the parameters themselves,
    naming the statistic and the durations they do model.
    """
    if not isinstance(table, Mapping):
        raise ConfigurationError(
            f"key {path!r} is {table!r}: it is a table of the method's parameters, and a value of another kind carries "
            "none of them"
        )
    _refuse_keys_outside(table, _MULTI_DURATION_KEYS, path)
    return ReturnPeriodParameters(
        durations=_durations_at(_value_at(table, "durations", path), f"{path}.durations"),
        return_period=_positive(_value_at(table, "return_period", path), f"{path}.return_period"),
        threshold_sources=cast("Mapping[StatisticKey, str]", _statistic_table(table, "threshold_sources", path)),
        candidate_floor=_positive(_value_at(table, "candidate_floor", path), f"{path}.candidate_floor"),
        return_periods=cast("Mapping[StatisticKey, float]", _statistic_table(table, "return_periods", path)),
    )


_register_table_reader(ReturnPeriodParameters, _read_return_period_table)


@dataclass(frozen=True)
class _LegacyRain:
    """The two values the pre-refactor side reads which no configuration states, because they reproduce an instance.

    `max_stream_length` is the longest event the legacy selection kept before cutting it to the window of that length
    holding the most rain, and `assign_zero_to_missing` is whether a step the record holds no depth for was read as no
    rain before events were found.
    """

    max_stream_length: pd.Timedelta
    assign_zero_to_missing: bool


LEGACY_RAIN = _LegacyRain(max_stream_length=pd.Timedelta(48, "hours"), assign_zero_to_missing=True)

# The rain methods, filled at import by the decorators of this module. A registry holds one variable's methods, so a
# surge method is registered in `surge_selection.SURGE_METHODS` and never here.
RAIN_METHODS = MethodRegistry()


def select_rain_events(
    series: pd.Series,
    configuration: EventDefinitionConfiguration,
    product: str,
    side: SideSelection,
    **inputs: object,
) -> Selection:
    """Select the rain events of `series` by the method `configuration` names, on the side `side` selects.

    `series` is the rain record as its adaptor delivers it, indexed by its naive UTC stamps in millimetres per hour, and
    `product` names the delivered product the values came from, which the identifiers of the selected events state.
    `configuration` is the run's event definition and its rain method, and `side` chooses which registered side of the
    method's pair runs. `inputs` are the extra values the method names, which the entry passes on unchanged; a name the
    method does not state is refused rather than dropped, because an input a selection never reads is a decision its
    writer believes is live.

    A method with a pair is run through the pair's chosen side, which returns the whole result. A method with no pair
    runs here: the entry reads the statistics the method declares, and `peak`, over the independent events, hands the
    vectors with the inputs the method names to the registered function to resolve the criterion, keeps the events the
    criterion selects, and returns the result. `parameters` is the one input the entry supplies itself, and a method
    states it among the inputs it names to receive it, so a method that reads nothing but its vectors is called with
    nothing else. A method with no pair asked for its pre-refactor side raises `NoPreRefactorSideError`. Every event the
    result states is then measured over the span its separation widens, and the configuration's exclusions decide which
    of them the selection keeps.

    A method whose parameters are the shared return-period parameters is selected differently in one respect and
    publishes one figure more: its candidates are the independent events whose own total depth reaches its candidate
    floor, and its result holds the `RateRecord` it publishes over the refits and the calendar stated beside it. The
    other inputs a caller states are the method's own, so a method that names the level maps and the calendar is read on
    them and a run that states neither is refused by the first of them.
    """
    if not isinstance(configuration, EventDefinitionConfiguration):
        raise ValueError(
            f"configuration {configuration!r} is a {type(configuration).__name__}: a rain selection reads the "
            "event-definition configuration its method is named in"
        )
    name = _method_name(configuration)
    method = RAIN_METHODS.method(name)
    parameters = _parameters_of(configuration, name)
    if PARAMETERS in inputs:
        raise ValueError(
            f"input {PARAMETERS!r} is stated by the caller and the entry supplies it from the configuration: the "
            "parameters a method reads are the run's, so a caller's would be dropped on the pair path and obeyed on the "
            "no-pair path, and one name with two answers is the confusion a refusal removes"
        )
    undeclared = sorted(set(inputs) - set(method.inputs))
    if undeclared:
        closed = ", ".join(repr(declared) for declared in method.inputs) or "none"
        raise ValueError(
            f"input(s) {', '.join(repr(declared) for declared in undeclared)} are stated and method {name!r} names none "
            f"of them: the inputs it reads are {closed}"
        )

    definition = configuration.rain
    step = _series_step(series)
    declared_inputs = set(method.inputs)
    supplied: dict[str, object] = {PARAMETERS: parameters, **inputs}
    named = {input_name: value for input_name, value in supplied.items() if input_name in declared_inputs}
    require_whole_steps(durations_of(method.statistics(parameters)), step)

    if method.pair is None:
        if side.default_side == PRE_REFACTOR:
            raise NoPreRefactorSideError(
                f"method {name!r} has no pre-refactor side: it has no legacy function to reproduce, so the run's "
                "pre-refactor side names a method this variable offers no legacy form of"
            )
        if isinstance(parameters, ReturnPeriodParameters):
            result = _multi_duration_selection(
                series,
                definition,
                parameters,
                product=product,
                name=name,
                criterion=method.function,
                inputs=named,
            )
        else:
            result = _current_selection(
                series,
                definition,
                parameters,
                product=product,
                name=name,
                declared=method.statistics(parameters),
                criterion=method.function,
                inputs=named,
            )
    else:
        function = function_for(method.pair, side)
        # A side takes the parameter object positionally, so `parameters` is not forwarded beside it: the side hands it
        # to its own criterion, which is where the no-pair path supplies it.
        forwarded = {input_name: value for input_name, value in named.items() if input_name != PARAMETERS}
        result = function(series, definition, parameters, product=product, **forwarded)

    return _publish(result, series, definition, configuration, product)


def candidate_rain_events(
    series: pd.Series,
    configuration: EventDefinitionConfiguration,
) -> CandidateSet:
    """The candidate set of `series` by the rain method `configuration` names, read with no fits.

    `series` is the rain record as its adaptor delivers it, indexed by its naive UTC stamps in millimetres per hour, and
    `configuration` names the rain method and holds the variable definition the candidate phase reads. The method is
    looked up in `RAIN_METHODS`; a name the registry does not hold is refused by `UnknownMethodError`, and a method whose
    registration states no candidate callable is refused with `NoCandidatePhaseError` naming the method, because only a
    method with a candidate phase publishes a candidate set before its fits exist. Every duration the method reads must
    be a whole number of the series' steps, which is refused before the candidate callable runs, and no level map or
    calendar is read.
    """
    if not isinstance(configuration, EventDefinitionConfiguration):
        raise ValueError(
            f"configuration {configuration!r} is a {type(configuration).__name__}: a rain candidate set reads the "
            "event-definition configuration its method is named in"
        )
    name = _method_name(configuration)
    method = RAIN_METHODS.method(name)
    candidates = method.candidates
    if candidates is None:
        raise NoCandidatePhaseError(
            f"method {name!r} has no candidate phase: a candidate set is published only for a method whose registration "
            "states one, and this method selects its events directly from the record"
        )
    parameters = _parameters_of(configuration, name)
    step = _series_step(series)
    require_whole_steps(durations_of(method.statistics(parameters)), step)
    found = candidates(series, configuration.rain, parameters)
    if not isinstance(found, CandidateSet):
        raise ValueError(
            f"method {name!r} resolves its candidate phase to {found!r}, a {type(found).__name__}: a candidate callable "
            "returns a CandidateSet"
        )
    return found


def _current_selection(
    series: pd.Series,
    definition: VariableDefinition,
    parameters: object,
    *,
    product: str,
    name: str,
    declared: tuple[StatisticKey, ...],
    criterion: Callable[..., object],
    inputs: Mapping[str, object],
) -> SelectionResult:
    """Run one current method over `series`: its declared statistics and `peak`, its criterion, and the kept events.

    `declared` is the statistics the method reads, whose durations are what the windows are read over, and `peak` is
    added because every method is given the largest single step of each event beside the statistics it declares. The
    criterion is the registered function, called with the candidate labels, their vectors and `inputs`, and the events
    are the candidates whose vector selects, in time order. The result's statistics state the kept events alone, because
    the result's events and its statistics are one event set read twice.

    The windows are read on each step's DEPTH, not on the reading: `series` is the record as its adaptor delivers it, in
    millimetres per hour, while a window statistic totals the values it is read over, so a window over the readings
    would state 10.0 for a half-hour step of 10 mm/h where that step's depth is 5 mm. The conversion is the one the
    legacy selection made before it looked for events, and it leaves an hourly record unchanged.
    """
    spans = independent_events(series, definition)
    step = _series_step(series)
    durations = durations_of(declared) or (step,)
    read = event_statistics(_depths(series, step), spans, durations, variable=RAIN, aggregation=MEAN)
    keys = with_peak(declared)
    statistics = _narrow(read, keys, read.events)
    vectors = {label: statistics.vector(label) for label in statistics.events}
    resolved = criterion(statistics.events, vectors, **inputs)
    if not isinstance(resolved, Pair | AnyOf | AllOf):
        raise ValueError(
            f"the criterion {resolved!r} is a {type(resolved).__name__}: a registered method resolves to a Pair, an "
            "AnyOf or an AllOf, and a value of another kind states no test"
        )
    kept = keep(statistics.events, vectors, resolved)
    by_label = dict(zip(statistics.events, spans, strict=True))
    rows = tuple(
        (event_identifier(RAIN, product, by_label[label].start), by_label[label].start, by_label[label].end)
        for label in kept
    )
    return SelectionResult(
        method=name,
        parameters=parameters,
        separation=definition.separation,
        events=rows,
        statistics=_narrow(statistics, keys, kept),
        criterion=resolved,
    )


@pair_side(pair="combined-event-identification.rain-single-duration", side="current")
def single_duration(
    series: pd.Series,
    definition: VariableDefinition,
    parameters: object,
    *,
    product: str,
    **inputs: object,
) -> SelectionResult:
    """The current side of the rain pair: every independent event whose threshold-duration window reaches the threshold.

    The events are the independent events of the definition, so the independence rule decides what an event is and this
    side decides only which events are kept. An event is kept when the depth of the threshold-duration window over it
    reaches the threshold the parameters state, which is one pair and no other test: there is no loop that recomputes
    the record after removing what it kept, so no kept event lies below the threshold and no removal step exists to
    reach one. A `TargetCount` is refused with `UnofferedStopRuleError`, because keeping a number of the largest events
    per year is the pre-refactor side's rule and not a filter on one event at a time.
    """
    if not isinstance(parameters, SingleDurationParameters):
        raise ValueError(
            f"parameters {parameters!r} are a {type(parameters).__name__}: this side reads the parameters its "
            "registration declares"
        )
    _require_current_rule(parameters)
    return _current_selection(
        series,
        definition,
        parameters,
        product=product,
        name=SINGLE_DURATION,
        declared=_single_duration_statistics(parameters),
        criterion=_single_duration,
        inputs={PARAMETERS: parameters, **inputs},
    )


@pair_side(pair="combined-event-identification.rain-single-duration", side="pre_refactor")
def legacy_single_duration(
    series: pd.Series,
    definition: VariableDefinition,
    parameters: object,
    *,
    product: str,
    **inputs: object,
) -> SelectionResult:
    """The pre-refactor side of the rain pair: the legacy selection's events, as the legacy text found them.

    `series` is the legacy function's own argument, one product's rain in millimetres per hour on the record's stamps.
    `definition` is not read, because the legacy text states its own boundary rule — a zero gap of the threshold
    duration's rolling sum, with a greedy removal of what each earlier event covered — and it is named here because both
    sides of a pair take one argument list. `parameters` states the threshold duration, which the legacy function read
    from its minimum inter-event time, and its one stop rule; `product` is the legacy function's data-source text, which
    the identifiers of its events carry.

    The events are in the order the legacy loop found them, which is the largest first, and each spans its first to its
    last step holding rain, the instant that step ends included. The result's statistics state the threshold-duration
    window's depth over each event, read on the record, and its criterion is that pair against the threshold the run
    resolved: the configured threshold for a threshold run, and for a target-count run the largest rolling sum the loop
    last reached, which is the level it stopped at. `covered_years` and `realized_rate` are the record's years and the
    events per year the legacy function published.

    The departures from the legacy text are these and no other. Its first process exit, which demanded a threshold
    duration the text already reads from its minimum inter-event time, and its second, which refused both stop rules at
    once, are gone: one rule is what the parameters state. Its prints and its benchmark readings are dropped, because a
    library prints nothing. Every statement that recorded a column of the summary or the time-series table is dropped,
    because those tables are rebuilt from this result and the series by the registration that reproduces the legacy
    cell, and a recording left here would be a second statement of them.
    """
    if not isinstance(series, pd.Series):
        raise ValueError(
            f"the series is a {type(series).__name__}: the legacy selection reads one product's rain indexed by its "
            "stamps"
        )
    if not isinstance(parameters, SingleDurationParameters):
        raise ValueError(
            f"parameters {parameters!r} are a {type(parameters).__name__}: this side reads the parameters its "
            "registration declares"
        )
    del definition, inputs
    min_interevent_time = parameters.threshold_duration
    max_strm_len = LEGACY_RAIN.max_stream_length
    assign_0_to_missing = LEGACY_RAIN.assign_zero_to_missing
    str_data_source = product
    threshold: float | None
    target_events_per_year: float | None
    if isinstance(parameters.stop_rule, Threshold):
        threshold, target_events_per_year = parameters.stop_rule.value, None
    else:
        threshold, target_events_per_year = None, parameters.stop_rule.events_per_year

    # process rainfall data, and create a timeseries with depths in mm (converting from mm/hr to mm)
    s_rainfall_mm_per_hr = series.rename_axis("date_time")
    rain_tstep = pd.Series(s_rainfall_mm_per_hr.index.diff()).mode().iloc[0]
    tstep_min = rain_tstep / np.timedelta64(1, "h") * 60
    s_rainfall_mm = s_rainfall_mm_per_hr * (tstep_min / 60)
    lst_rain_event_starts: list[pd.Timestamp] = []
    lst_rain_event_ends: list[pd.Timestamp] = []
    event_id = 1
    event_selection_ongoing = True
    threshold_mm: float | None = None

    new_idx = pd.date_range(s_rainfall_mm.index.min(), s_rainfall_mm.index.max(), freq=rain_tstep)
    s_rainfall_mm = s_rainfall_mm.reindex(new_idx)
    if s_rainfall_mm.isna().sum() > 0 and assign_0_to_missing:
        s_rainfall_mm = s_rainfall_mm.fillna(0)

    # perform event selection finding n largest events per year
    s_rainfall_mm_events_removed = s_rainfall_mm.copy()

    while event_selection_ongoing:
        # compute the rolling sum over the inter-event time to find possible event end times
        rolling_sum_period_h = int(min_interevent_time / np.timedelta64(1, "h"))
        min_periods = int(rolling_sum_period_h / (rain_tstep / np.timedelta64(1, "h")))
        s_rain_rollingsum_mm = (
            s_rainfall_mm_events_removed.rolling(f"{rolling_sum_period_h}h", min_periods=min_periods, closed="left")
            .sum()
            .dropna()
        )
        s_event_gaps = s_rain_rollingsum_mm[s_rain_rollingsum_mm == 0]

        # pick the largest event
        threshold_mm = float(s_rain_rollingsum_mm.max())
        end_most_intense_period_end = s_rain_rollingsum_mm.idxmax()
        # find the nearest period before and after this intense period with zero rainfall
        rain_event_start = s_event_gaps[(s_event_gaps.index <= end_most_intense_period_end)].index.max()
        rain_event_end = (
            s_event_gaps[(s_event_gaps.index >= end_most_intense_period_end)].index.min() - min_interevent_time
        )
        s_rainfall_mm_subset = s_rainfall_mm.loc[rain_event_start - rain_tstep : rain_event_end + rain_tstep]
        # remove preceding and trailing zeros
        idx_w_rain = s_rainfall_mm_subset[s_rainfall_mm_subset > 0].index
        rain_event_start = idx_w_rain.min()
        rain_event_end = idx_w_rain.max()
        s_rainfall_mm_subset = s_rainfall_mm_subset.loc[rain_event_start:rain_event_end]
        if (rain_event_end - rain_event_start) > max_strm_len:
            # keep the maximum stream length holding the largest rainfall
            rolling_sum_period_h = int(max_strm_len / np.timedelta64(1, "h"))
            min_periods = int(rolling_sum_period_h / (rain_tstep / np.timedelta64(1, "h")))
            s_rain_rollingsum_mm = (
                s_rainfall_mm_subset.rolling(f"{rolling_sum_period_h}h", min_periods=min_periods, closed="left")
                .sum()
                .dropna()
            )
            rain_event_end = s_rain_rollingsum_mm[s_rain_rollingsum_mm == s_rain_rollingsum_mm.max()].index.max()
            rain_event_start = rain_event_end - max_strm_len
            s_rainfall_mm_subset = s_rainfall_mm.loc[rain_event_start:rain_event_end]
            # remove preceding and trailing zeros
            idx_w_rain = s_rainfall_mm_subset[s_rainfall_mm_subset > 0].index
            rain_event_start = idx_w_rain.min()
            rain_event_end = idx_w_rain.max()
        lst_rain_event_starts.append(rain_event_start)
        lst_rain_event_ends.append(rain_event_end)
        event_id += 1
        # remove the event from the record
        event_index = (s_rainfall_mm_events_removed.index >= rain_event_start) & (
            s_rainfall_mm_events_removed.index <= rain_event_end
        )
        s_rainfall_mm_events_removed[event_index] = 0
        # end the loop when the threshold or the target count says so
        if threshold is not None and s_rain_rollingsum_mm.max() < threshold:
            event_selection_ongoing = False
            break
        if target_events_per_year is not None:
            tot_events = (len(pd.Series(s_rainfall_mm_per_hr.index.date).unique()) / 365.25) * target_events_per_year
            if event_id < round(tot_events) + 1:
                event_selection_ongoing = True
            else:
                break

    n_events = len(lst_rain_event_starts)
    n_years = len(pd.Series(s_rainfall_mm_per_hr.index.date).unique()) / 365.25
    event_return_rate_n_per_year = n_events / n_years
    resolved_threshold = threshold if threshold is not None else threshold_mm
    if resolved_threshold is None:
        raise ValueError(
            "the legacy selection states no threshold: it found no event whose rolling sum it could compare, so no level "
            "it stopped at can be named"
        )

    step = _series_step(s_rainfall_mm_per_hr)
    spans = tuple(
        Event(start=start, end=end + step)
        for start, end in zip(lst_rain_event_starts, lst_rain_event_ends, strict=True)
    )
    statistics = event_statistics(series, spans, (min_interevent_time,), variable=RAIN, aggregation=MEAN)
    return SelectionResult(
        method=LEGACY_SINGLE_DURATION,
        parameters=parameters,
        separation=min_interevent_time,
        events=tuple((event_identifier(RAIN, str_data_source, event.start), event.start, event.end) for event in spans),
        statistics=statistics,
        criterion=Pair(StatisticKey(WINDOW_DEPTH, min_interevent_time), float(resolved_threshold), CONFIGURED),
        covered_years=n_years,
        realized_rate=event_return_rate_n_per_year,
    )


def _single_duration_statistics(parameters: object) -> tuple[StatisticKey, ...]:
    """The statistic the `single_duration` method reads, as its registration states it."""
    if not isinstance(parameters, SingleDurationParameters):
        raise ValueError(
            f"parameters {parameters!r} are a {type(parameters).__name__}: the method reads the parameters its "
            "registration declares"
        )
    return parameters.statistics_keys()


@register_method(
    RAIN_METHODS,
    name=SINGLE_DURATION,
    parameters=SingleDurationParameters,
    statistics=_single_duration_statistics,
    pair=PAIR,
    inputs=(PARAMETERS,),
)
def _single_duration(candidates: Sequence[object], vectors: Mapping[object, object], *, parameters: object) -> Pair:
    """The criterion a threshold-duration run resolves to: one pair of the window's depth against the threshold.

    `candidates` and `vectors` are what the entry read, and this method's criterion is the same pair for every
    candidate, so neither is consulted: the test is which of them the vector reaches, which `keep` makes. A
    `TargetCount` is refused, because the criterion this method states is a threshold and a count states no value.
    """
    del candidates, vectors
    if not isinstance(parameters, SingleDurationParameters):
        raise ValueError(
            f"parameters {parameters!r} are a {type(parameters).__name__}: the method reads the parameters its "
            "registration declares"
        )
    rule = _require_current_rule(parameters)
    return Pair(StatisticKey(WINDOW_DEPTH, parameters.threshold_duration), rule.value, CONFIGURED)


def _require_current_rule(parameters: SingleDurationParameters) -> Threshold:
    """The threshold `parameters` state, refusing a stop rule the current side does not offer.

    The refusal names the rule and the side, because a run that asked for a count has to be told that the current side
    offers a threshold and that the count it means is the pre-refactor side's rule.
    """
    rule = parameters.stop_rule
    if isinstance(rule, Threshold):
        return rule
    raise UnofferedStopRuleError(
        f"stop rule {type(rule).__name__} is not offered by the current rain side, which selects on the threshold its "
        "parameters state: the largest events per year is the pre-refactor side's rule, so a run that wants it selects "
        "that side"
    )


def _multi_duration_statistics(parameters: object) -> tuple[StatisticKey, ...]:
    """The statistics the multi-duration method reads, as its registration states them: a trailing mean per duration."""
    if not isinstance(parameters, ReturnPeriodParameters):
        raise ValueError(
            f"parameters {parameters!r} are a {type(parameters).__name__}: the method reads the return-period parameters "
            "its registration declares"
        )
    return parameters.statistic_keys()


def _multi_duration_candidates(
    series: pd.Series,
    definition: VariableDefinition,
    parameters: object,
) -> CandidateSet:
    """The candidate set of the multi-duration method: its floor-gated independent events, with no level map read."""
    if not isinstance(parameters, ReturnPeriodParameters):
        raise ValueError(
            f"parameters {parameters!r} are a {type(parameters).__name__}: the method reads the return-period parameters "
            "its registration declares"
        )
    if not isinstance(definition, VariableDefinition):
        raise ValueError(
            f"definition {definition!r} is a {type(definition).__name__}: the candidate phase reads the event definition "
            "of the series it is handed"
        )
    if definition.variable != RAIN:
        raise ConfigurationError(
            f"definition {definition!r} states variable {definition.variable!r}: a rain candidate phase reads the rain "
            "definition"
        )
    _, _, found = _rain_candidates(series, definition, parameters)
    return found


@register_method(
    RAIN_METHODS,
    name=MULTI_DURATION_RETURN_PERIOD,
    parameters=ReturnPeriodParameters,
    statistics=_multi_duration_statistics,
    candidates=_multi_duration_candidates,
    inputs=(PARAMETERS, CALENDAR, LEVEL_MAPS),
)
def _multi_duration(
    candidates: Sequence[object],
    vectors: Mapping[object, object],
    *,
    parameters: object,
    calendar: object = None,
    level_maps: object = None,
) -> AnyOf:
    """The criterion the multi-duration method resolves to: one fitted pair per duration of interest, under `any_of`.

    `candidates` and `vectors` are what the entry read, and the criterion is the same for every candidate, so neither is
    consulted: `keep` is what reads the vectors against it. `calendar` is not read here either, because the entry counts
    the rate record's years over it; it is named because the method declares it, and a declared input the entry forwards
    is an argument list both statements share.

    Every refit handed in is checked against the candidate floor before any level is used, because a floor at or above a
    level censors the selection and the refusal names the statistic and the quantity the comparison is made in. The pairs
    are then resolved from the first refit, which is the one the run selects with and the one the realized rate is
    counted under; each pair's source is the source the parameters name for that statistic, so a configuration and a
    criterion never disagree about where a threshold came from.
    """
    del candidates, vectors, calendar
    if not isinstance(parameters, ReturnPeriodParameters):
        raise ValueError(
            f"parameters {parameters!r} are a {type(parameters).__name__}: the method reads the return-period parameters "
            "its registration declares"
        )
    maps = refits(level_maps)
    for level_map in maps:
        check_floor(level_map.levels, variable=RAIN, floor=parameters.candidate_floor)
    first = maps[0]
    return AnyOf(
        tuple(
            Pair(key, level_at(first, key), parameters.threshold_source_for(key)) for key in parameters.statistic_keys()
        )
    )


def _rain_candidates(
    series: pd.Series,
    definition: VariableDefinition,
    parameters: ReturnPeriodParameters,
) -> tuple[EventStatistics, tuple[StatisticKey, ...], CandidateSet]:
    """The independent events of `series`, their statistics, and the floor-gated candidate set of the method.

    The candidate phase and the final selection both call this function, so both read the independent events from the
    same definition and gate the same labels on each event's own total depth against the configured floor. The mapping
    from each candidate's span to its statistic vector is the one both phases use: the candidate set states each
    candidate's span and vector, and the selection keeps the subset of those labels the resolved criterion selects.
    """
    declared = parameters.statistic_keys()
    step = _series_step(series)
    spans = independent_events(series, definition)
    durations = durations_of(declared) or (step,)
    depths = _depths(series, step)
    read = event_statistics(series, spans, durations, variable=RAIN, aggregation=MEAN)
    keys = with_peak(declared)
    statistics = _narrow(read, keys, read.events)
    vectors = {label: statistics.vector(label) for label in statistics.events}
    spans_by_label = dict(zip(statistics.events, spans, strict=True))
    labels = candidate_labels(parameters, statistics.events, _candidate_measures(depths, spans, step))
    candidates = tuple(Candidate(span=spans_by_label[label], vector=vectors[label]) for label in labels)
    return statistics, keys, CandidateSet(candidates=candidates, floor=parameters.candidate_floor)


def _multi_duration_selection(
    series: pd.Series,
    definition: VariableDefinition,
    parameters: ReturnPeriodParameters,
    *,
    product: str,
    name: str,
    criterion: Callable[..., object],
    inputs: Mapping[str, object],
) -> SelectionResult:
    """Run one multi-duration method over `series`: its floor-gated candidates, its criterion and the rate it realized.

    This is the shape of a current method — the declared statistics and `peak` read over the independent events, the
    registered criterion resolved from them, and the events it keeps in time order — selected over a candidate set the
    candidate floor gates, and published with a `RateRecord` over the refits and the calendar the caller states. It is
    stated apart from the single-duration path because that path is the current side of the rain pair, which the
    divergence record fingerprints through every function it reaches: a second method's way of selecting runs beside
    that side rather than through it, so a change to this method's shape cannot move the record of the pair.

    The statistics are read on the record's own readings, not on the depth of each step, because a trailing mean is a
    rate: the statistics module states it as the window's total over the window's steps, which is millimetres per hour
    on a record delivered in millimetres per hour and half that where the same weather is written at half-hourly steps.
    A level is a rate too — the floor check turns it into a depth by multiplying it by its duration's hours — so the two
    are compared in one unit whatever step the record is written at, and a level that keeps an event at an hourly step
    keeps it at a half-hourly one. The candidate floor stays a depth, so the gate below reads the steps' depths: an
    event's own total depth is the quantity a rain floor is stated in.
    """
    statistics, keys, candidate_set = _rain_candidates(series, definition, parameters)
    labels = tuple(candidate.span.start for candidate in candidate_set.candidates)
    vectors = {candidate.span.start: candidate.vector for candidate in candidate_set.candidates}
    resolved = criterion(labels, vectors, **inputs)
    if not isinstance(resolved, Pair | AnyOf | AllOf):
        raise ValueError(
            f"the criterion {resolved!r} is a {type(resolved).__name__}: a registered method resolves to a Pair, an "
            "AnyOf or an AllOf, and a value of another kind states no test"
        )
    kept = keep(labels, vectors, resolved)
    record, years = rate_record(parameters, vectors=vectors, candidates=labels, inputs=inputs)
    by_label = {candidate.span.start: candidate.span for candidate in candidate_set.candidates}
    rows = tuple(
        (event_identifier(RAIN, product, by_label[label].start), by_label[label].start, by_label[label].end)
        for label in kept
    )
    return SelectionResult(
        method=name,
        parameters=parameters,
        separation=definition.separation,
        events=rows,
        statistics=_narrow(statistics, keys, kept),
        criterion=resolved,
        covered_years=years,
        realized_rate=record.realized_rate,
        rate_record=record,
    )


def _candidate_measures(depths: pd.Series, spans: Sequence[Event], step: pd.Timedelta) -> tuple[float, ...]:
    """Each event's own total depth, which is the quantity a rain candidate floor is stated in.

    The gate itself is the criterion module's, shared with the surge selection; what differs by variable is the figure
    it is handed, and for rain that figure is a depth in millimetres summed over the event's own steps.
    """
    return tuple(_total_depth(depths, span, step) for span in spans)


def _total_depth(depths: pd.Series, span: Event, step: pd.Timedelta) -> float:
    """The depth `span` holds over its own steps, which is the quantity a candidate floor is stated in.

    The span's last step ends at its end instant, so the slice stops one step short of it. A step the record holds no
    reading for contributes nothing, because a depth is read only where a reading is.
    """
    return float(depths.loc[span.start : span.end - step].sum())


def _publish(
    result: SelectionResult,
    series: pd.Series,
    definition: VariableDefinition,
    configuration: EventDefinitionConfiguration,
    product: str,
) -> Selection:
    """Measure every event `result` states, apply the configuration's exclusions, and return the selection.

    The measure of an event is read on `series` at the record's own step over the span the event's separation widens,
    which is the quantity the configured percent-missing threshold compares with; the exclusions then read that
    threshold and the listed identifiers of this selection's own `(rain, product)` scope, and account for every event
    the result states.
    """
    step = _series_step(series)
    measures = {
        identifier: missing_measure(series, step, start, end, definition.separation)
        for identifier, start, end in result.events
    }
    kept, exclusions = apply_exclusions(result.events, measures, result.statistics, configuration, RAIN, product)
    return Selection(result=result, kept=kept, report=MissingDataReport(measures=measures, exclusions=exclusions))


def _method_name(configuration: EventDefinitionConfiguration) -> str:
    """The rain method `configuration` names, refusing a configuration that names none."""
    name = configuration.rain_method
    if name is None:
        raise UnknownMethodError(
            "the configuration names no rain method: a run selects through the name its `rain.method` key states, and a "
            "configuration that states none leaves no method to look up"
        )
    return name


def _parameters_of(configuration: EventDefinitionConfiguration, name: str) -> object:
    """The parameter object `configuration` read for the rain method `name`, refusing a table it does not hold."""
    try:
        return configuration.rain_method_parameters[name]
    except KeyError as error:
        raise ConfigurationError(
            f"the configuration holds no table for the rain method {name!r}: its parameters are read from the "
            f"`rain.methods.{name}` table, and the tables it holds are "
            f"{', '.join(repr(held) for held in configuration.rain_method_parameters) or 'none'}"
        ) from error


def _narrow(statistics: EventStatistics, keys: Sequence[StatisticKey], events: Sequence[object]) -> EventStatistics:
    """`statistics` cut to `events` and to `keys`, in that order, refusing a key the statistics do not state."""
    held = set(statistics.keys)
    absent = [str(key) for key in keys if key not in held]
    if absent:
        raise ValueError(
            f"statistic(s) {', '.join(absent)} are declared and the statistics read do not state them: the reader "
            f"computes {', '.join(str(key) for key in statistics.keys) or 'none'}"
        )
    ordered = tuple(keys)
    records = {(event, key): statistics.statistic(event, key) for event in events for key in ordered}
    return EventStatistics(
        variable=statistics.variable,
        aggregation=statistics.aggregation,
        keys=ordered,
        events=tuple(events),
        records=records,
    )


def _depths(series: pd.Series, step: pd.Timedelta) -> pd.Series:
    """`series` as the depth of each step, in millimetres, from a record in millimetres per hour.

    The conversion is the legacy selection's own: the step's minutes as the record states them, divided by sixty. A step
    the record holds no reading for stays missing, because a depth is read only where a reading is, and an hourly record
    is multiplied by one and left as it was.
    """
    minutes = step / np.timedelta64(1, "h") * 60
    return series * (minutes / 60)


def _series_step(series: pd.Series) -> pd.Timedelta:
    """The step `series` is written at: the greatest common divisor of the gaps between consecutive stamps.

    The step is what a duration must be a whole number of, and what the measure of an event's span is counted in, so it
    is read from the record itself rather than from any declaration beside it.
    """
    if not isinstance(series, pd.Series):
        raise ValueError(
            f"the series is a {type(series).__name__}: the selection reads one variable's values indexed by their stamps"
        )
    index = series.index
    if not isinstance(index, pd.DatetimeIndex):
        raise ValueError(
            f"the index is a {type(index).__name__}, not a pandas.DatetimeIndex: an event is bounded by the instants its "
            "steps carry, and an index of another kind states none of them"
        )
    if not index.is_unique or not index.is_monotonic_increasing:
        raise ValueError("the index is not unique and increasing, so the steps it states are in no order to be read")
    if len(index) < 2:
        raise ValueError(
            "the series holds fewer than two stamps, so it states no step: no duration is a whole number of a step that "
            "does not exist"
        )
    gaps = [int(gap) for gap in (index[1:] - index[:-1]).asi8]
    if any(gap <= 0 for gap in gaps):
        raise ValueError("the index is not unique and increasing, so the steps it states are in no order to be read")
    return pd.Timedelta(reduce(math.gcd, gaps), unit="ns")


def _refuse_keys_outside(table: Mapping[str, object], names: tuple[str, ...], path: str) -> None:
    """Refuse a key of `table` that is not one of `names`, naming the key's dotted path and the closed set."""
    closed = ", ".join(repr(name) for name in names)
    for key in table:
        if key not in names:
            raise ConfigurationError(
                f"key {f'{path}.{key}'!r} is outside the closed key set ({closed}): a key this reader does not name is a "
                "setting its writer believes is live while no rule of this system reads it"
            )


def _value_at(table: Mapping[str, object], key: str, path: str) -> object:
    """Return the value `table` carries at `key`, refusing its absence by the key's dotted path."""
    if key not in table:
        raise ConfigurationError(
            f"key {f'{path}.{key}'!r} is absent: every parameter of a method is stated, because none of them has a "
            "default and an absent one is a decision the run cannot make"
        )
    return table[key]


def _duration(value: object, path: str) -> pd.Timedelta:
    """Return `value` as the positive duration it spells, refusing text `pandas.Timedelta` does not parse."""
    if not isinstance(value, str):
        raise ConfigurationError(
            f"key {path!r} is {value!r}: a duration is text `pandas.Timedelta` parses, such as '12h', and a value of "
            "another kind states none"
        )
    try:
        duration = pd.Timedelta(value)
    except ValueError as error:
        raise ConfigurationError(
            f"key {path!r} is {value!r}: `pandas.Timedelta` does not parse it, so it states no duration"
        ) from error
    if pd.isna(duration) or duration <= pd.Timedelta(0):
        raise ConfigurationError(f"key {path!r} is {value!r}: a duration is positive, and zero or less names no window")
    return duration


def _durations_at(value: object, path: str) -> tuple[pd.Timedelta, ...]:
    """Return `value` as the durations it lists, each text `pandas.Timedelta` parses, refusing another kind of value."""
    if isinstance(value, str | bytes) or not isinstance(value, Sequence):
        raise ConfigurationError(
            f"key {path!r} is {value!r}: it is a list of the durations of interest, each text such as '1h' or '24h', and "
            "a value of another kind lists none"
        )
    return tuple(_duration(entry, f"{path}[{index}]") for index, entry in enumerate(value))


def _statistic_table(table: Mapping[str, object], key: str, path: str) -> dict[StatisticKey, object]:
    """Return the per-statistic table `table` carries at `key`, each key read as a statistic, absent as an empty one.

    The keys are the text form `StatisticKey.parse` reads, so a statistic the method does not model is refused by the
    parameter object itself, naming it and the durations the method does read; the values are left to that object too,
    because a return period is a number of years and a source is one of the admitted words, each refused there.
    """
    if key not in table:
        return {}
    value = table[key]
    if not isinstance(value, Mapping):
        raise ConfigurationError(
            f"key {f'{path}.{key}'!r} is {value!r}: it maps a statistic to that statistic's value, and a value of another "
            "kind states none"
        )
    return {StatisticKey.parse(name): stated for name, stated in value.items()}


def _finite(value: object, name: str) -> float:
    """Return `value` as the finite number it is, refusing text, a boolean, a NaN and either infinity."""
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise ConfigurationError(f"{name} is {value!r}: it is a number, and a value of another kind states none")
    number = float(value)
    if math.isnan(number) or math.isinf(number):
        raise ConfigurationError(f"{name} is {value!r}: it is a finite number, and no comparison states one otherwise")
    return number


def _positive(value: object, name: str) -> float:
    """Return `value` as the positive finite number it is, refusing zero and less, which select nothing."""
    number = _finite(value, name)
    if number <= 0:
        raise ConfigurationError(f"{name} is {value!r}: it is positive, and zero or less selects nothing")
    return number
