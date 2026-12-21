"""The surge selection: the one entry point a run selects surge events through, and the pair the legacy selection forms.

`select_surge_events` takes the surge series, the configuration, the product the series was delivered from and a side
selection, and returns a `Selection`: the method's `SelectionResult` unchanged, the events the configured exclusions keep,
and the report holding each event's measure and every exclusion with its reason. It looks the method up in
`SURGE_METHODS` — the closed set of the surge methods, filled at import — and refuses a name the registry does not hold,
and a configuration that names none, with `UnknownMethodError`.

Each side of the surge pair is `peak_kernel` or `legacy_peak_selection`, both taking `(series, definition, parameters, *,
product)` and returning a `SelectionResult`. Which of them a run calls is `dispatch.function_for`'s choice over the side
selection, so a run that asked for the pre-refactor side never silently runs the current one.

The stop rule is one tagged value and it decides which method ran. `PeakThreshold` selects on a level the event's peak
must reach, which is what `peak_threshold` states; `AnnualCount` keeps the largest peaks in the number the record's
covered years state, which is what `annual_rate` states. The two peak methods ARE their stop rules, so a run that names
one of them and states the other's rule is refused rather than run under the rule it did not name. The covered years of
an annual count are counted from the covered-day calendar the run supplies, because which days a product covers is the
observed record's statement and not the series' row count.

`multi_duration_return_period` is the variable's third surge method, the multi-duration return-period method: it states
durations and a candidate floor and no stop rule, and it has no pre-refactor side, so a run that asks for one is refused
by name rather than run under the current code. Its candidate set is every independent event whose own peak reaches the
configured floor, its criterion is an `any_of` over one fitted pair per duration of interest, and its result publishes the
`RateRecord` of the refits it was handed.

`LEGACY_SURGE` holds the two values the pre-refactor side reads that no configuration states, because they are the
reproduction instance's constants and not a run's choices: the 2 ft level that bounded an event, and the 48-hour longest
event the legacy selection kept. `legacy_peak_selection` is the legacy function's text moved here, its tables left to the
registration that rebuilds them from the result and its series; its own docstring states each departure.

`surge_histogram_figure` draws the peaks of the selected events as the legacy chart drew them, and `surge_selection_report`
computes the arrival rate the legacy report cell computed and draws the two figures it drew. Both return what they draw
rather than writing a file, because a library writes no chart and a caller that wants the file saves the figure.

`candidate_surge_events` exposes the candidate phase of the method the configuration names: it looks the method up in
`SURGE_METHODS`, refuses a method whose registration states no candidate callable with `NoCandidatePhaseError` naming it,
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

import numpy as np
import pandas as pd
from matplotlib.figure import Figure

from multidriver_swg.combined_event_identification.configuration import (
    SURGE,
    ConfigurationError,
    EventDefinitionConfiguration,
    VariableDefinition,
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
    PEAK,
    EventStatistics,
    StatisticKey,
    annual_events_figure,
    event_statistics,
    require_whole_steps,
)
from multidriver_swg.dispatch import SideSelection, function_for
from multidriver_swg.pairs import PRE_REFACTOR, pair_side

__all__ = [
    "LEGACY_SURGE",
    "SURGE_METHODS",
    "AnnualCount",
    "PeakKernelParameters",
    "PeakThreshold",
    "candidate_surge_events",
    "legacy_peak_selection",
    "peak_kernel",
    "select_surge_events",
    "surge_histogram_figure",
    "surge_selection_report",
]

PAIR = "combined-event-identification.surge-peak-kernel"

# The two method names of the surge pair's sides, and the name the pre-refactor side answers to. A method's name IS the
# stop rule its parameters state, so a configuration's `surge.method` key and the rule its table states are one word.
PEAK_THRESHOLD = "peak_threshold"
ANNUAL_RATE = "annual_rate"
LEGACY_PEAK_SELECTION = "legacy_peak_selection"

# The multi-duration method's name in the registry and in a configuration's `surge.method` key, which is one word for
# both, and it is the name a refusal quotes when a run asks the method for a pre-refactor side it does not have.
MULTI_DURATION_RETURN_PERIOD = "multi_duration_return_period"

MEAN = "mean"

# The one input an entry point supplies itself, and the one a caller supplies for a rule that counts covered years.
PARAMETERS = "parameters"

# The second input the multi-duration method names beside its parameters is the criterion module's `CALENDAR`, and the
# third is its `LEVEL_MAPS`, both imported above: the covered-day calendar the rates are counted over and the refits the
# method's criterion is resolved from, the fits arriving as values rather than being read for a threshold this system
# does not model.

# The days a year of record is counted in, which is the divisor the legacy selection and the covered-day calendar share.
DAYS_PER_YEAR = 365.25

# The peak's statistic, which is the one key a surge selection reads.
PEAK_KEY = StatisticKey(PEAK)


@dataclass(frozen=True)
class PeakThreshold:
    """A stop rule that selects on a level the event's peak must reach: feet of surge."""

    value: float

    def __post_init__(self) -> None:
        """Refuse a threshold that is not a finite number, which no peak ever reaches or every peak does."""
        object.__setattr__(self, "value", _finite(self.value, "the peak threshold's value"))


@dataclass(frozen=True)
class AnnualCount:
    """A stop rule that keeps the largest peaks in the number the record's covered years state: events per year.

    `events_per_year` is the rate the run states, and `calendar` is the covered-day calendar those years are counted
    from: a `pandas.Series` of booleans indexed by day, whose covered days over 365.25 are the years of record. The
    calendar is not a configuration value, because which days a delivered product covers is read from the product and not
    chosen by a run, so a reader of the configuration states the rate alone and `with_calendar` attaches the calendar a
    selection supplies. A rule with no calendar counts nothing and says so, rather than reading the series' row count as
    a record length.
    """

    events_per_year: float
    calendar: pd.Series | None = None

    def __post_init__(self) -> None:
        """Refuse a rate that is not a positive finite number, and a calendar that is not a covered-day calendar."""
        object.__setattr__(self, "events_per_year", _positive(self.events_per_year, "the annual count's rate"))
        if self.calendar is not None:
            object.__setattr__(self, "calendar", _covered_days(self.calendar))

    def with_calendar(self, calendar: object) -> AnnualCount:
        """This rule with `calendar` as the covered-day calendar its covered years are counted from."""
        return AnnualCount(events_per_year=self.events_per_year, calendar=_covered_days(calendar))

    @property
    def covered_years(self) -> float:
        """The years the count is spread over: the calendar's covered days, in years of 365.25 days, and always above zero.

        A calendar with no covered day is refused where it is read, so this figure is never zero and a rate computed from
        it is never a division by no record.
        """
        if self.calendar is None:
            raise ConfigurationError(
                "the annual count states no calendar: the covered years it keeps its peaks over are counted from a "
                "covered-day calendar, and a run that states the rate alone states no record length to count them over"
            )
        return float(self.calendar.sum()) / DAYS_PER_YEAR

    def events(self) -> int:
        """The number of events the count keeps: the covered years times the rate, rounded, and at least one."""
        return max(1, round(self.covered_years * self.events_per_year))


@dataclass(frozen=True)
class PeakKernelParameters:
    """The parameters of both surge methods: one tagged stop rule, and no other key.

    `stop_rule` is a `PeakThreshold` or an `AnnualCount`, and which one it is names the method the configuration named:
    `peak_threshold` states the first and `annual_rate` the second. One parameter type serves both because the methods
    differ in their stop rule alone, and a rule a method does not offer is refused by the entry point rather than by a
    second parameter type whose table would restate the same key.
    """

    stop_rule: PeakThreshold | AnnualCount

    def __post_init__(self) -> None:
        """Refuse a stop rule of any other type, which states no selection this pair offers."""
        if not isinstance(self.stop_rule, PeakThreshold | AnnualCount):
            raise ConfigurationError(
                f"the stop rule {self.stop_rule!r} is a {type(self.stop_rule).__name__}: a surge method stops on a "
                "PeakThreshold of the event's peak or on an AnnualCount of events per year"
            )

    @classmethod
    def read(cls, table: Mapping[str, object], *, path: str) -> PeakKernelParameters:
        """Read one method table into the one stop rule it states, naming the key's dotted path at every refusal.

        `table` is a `surge.methods.{method}` table and `path` its dotted path. Exactly one of its two keys is stated:
        `threshold` is the level a `peak_threshold` run states, and `events_per_year` the rate an `annual_rate` run
        states. A table stating neither names no rule to stop on, and one stating both names two methods at once, which
        is the ambiguity a surge method's name exists to remove.
        """
        if not isinstance(table, Mapping):
            raise ConfigurationError(
                f"key {path!r} is {table!r}: it is a table of the method's parameters, and a value of another kind "
                "carries none of them"
            )
        _refuse_keys_outside(table, ("events_per_year", "threshold"), path)
        stated = [key for key in ("events_per_year", "threshold") if key in table]
        if not stated:
            raise ConfigurationError(
                f"neither key {f'{path}.threshold'!r} nor key {f'{path}.events_per_year'!r} is stated: a surge method "
                "stops on one of them, and a run that states neither selects nothing"
            )
        if len(stated) > 1:
            both = " and ".join(repr(f"{path}.{key}") for key in stated)
            raise ConfigurationError(
                f"keys {both} are both stated: a surge method stops on one rule, and a table stating both names two "
                "methods where the configuration names one"
            )
        key = stated[0]
        if key == "threshold":
            return cls(stop_rule=PeakThreshold(_finite(table[key], f"{path}.threshold")))
        return cls(stop_rule=AnnualCount(_positive(table[key], f"{path}.events_per_year")))

    def statistics_keys(self) -> tuple[StatisticKey, ...]:
        """The statistic the method reads: the peak of each event, which is the largest reading of its own steps."""
        return (PEAK_KEY,)

    def with_calendar(self, calendar: object) -> PeakKernelParameters:
        """These parameters with `calendar` attached to an annual count, and unchanged under a peak threshold."""
        if isinstance(self.stop_rule, AnnualCount):
            return PeakKernelParameters(stop_rule=self.stop_rule.with_calendar(calendar))
        return self


@dataclass(frozen=True)
class _LegacySurge:
    """The two values the pre-refactor side reads which no configuration states, because they reproduce an instance.

    `event_limit_level` is the level at or below which a step bounded an event in the legacy selection, in feet, and
    `max_event_duration` the longest event it kept before it grew an event around its peak to that length.
    """

    event_limit_level: float
    max_event_duration: pd.Timedelta


LEGACY_SURGE = _LegacySurge(event_limit_level=2.0, max_event_duration=pd.Timedelta(48, "hours"))

# The surge methods, filled at import by the decorators of this module. A registry holds one variable's methods, so a
# rain method is registered in `rain_selection.RAIN_METHODS` and never here.
SURGE_METHODS = MethodRegistry()


def select_surge_events(
    series: pd.Series,
    configuration: EventDefinitionConfiguration,
    product: str,
    side: SideSelection,
    **inputs: object,
) -> Selection:
    """Select the surge events of `series` by the method `configuration` names, on the side `side` selects.

    `series` is the surge record as its adaptor delivers it, indexed by its naive UTC stamps in feet, and `product` names
    the delivered product the values came from, which the identifiers of the selected events state. `configuration` is
    the run's event definition and its surge method, and `side` chooses which registered side of the method's pair runs.
    `inputs` are the extra values the method names — the covered-day calendar an `annual_rate` run counts its years
    from — which the entry passes on unchanged; a name the method does not state is refused rather than dropped, because
    an input a selection never reads is a decision its writer believes is live.

    A method whose parameters state the other method's stop rule is refused with `UnofferedStopRuleError` naming both,
    because the rule a run states is the method it runs and a run that names one method and states the other's rule would
    otherwise select under a method it did not name. A method with a pair is run through the pair's chosen side, which
    returns the whole result. A method with no pair runs here: the entry reads the statistics the method declares, and
    `peak`, over the independent events, hands the vectors with the inputs the method names to the registered function to
    resolve the criterion, keeps the events the criterion selects, and returns the result. Every event the result states
    is then measured over the span its separation widens, and the configuration's exclusions decide which of them the
    selection keeps.

    A method whose parameters are the shared return-period parameters is selected differently in one respect and
    publishes one figure more: its candidates are the independent events whose own peak reaches its candidate floor, and
    its result holds the `RateRecord` it publishes over the refits and the calendar stated beside it. A duration any
    method reads must be a whole number of the series' steps, which the entry refuses with `DurationStepError` before the
    method runs, so a window no set of steps fills is refused rather than read short.
    """
    if not isinstance(configuration, EventDefinitionConfiguration):
        raise ValueError(
            f"configuration {configuration!r} is a {type(configuration).__name__}: a surge selection reads the "
            "event-definition configuration its method is named in"
        )
    name = _method_name(configuration)
    method = SURGE_METHODS.method(name)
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
    if isinstance(parameters, PeakKernelParameters):
        _require_named_method(name, parameters)

    definition = configuration.surge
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


def candidate_surge_events(
    series: pd.Series,
    configuration: EventDefinitionConfiguration,
) -> CandidateSet:
    """The candidate set of `series` by the surge method `configuration` names, read with no fits.

    `series` is the surge record as its adaptor delivers it, indexed by its naive UTC stamps in feet, and `configuration`
    names the surge method and holds the variable definition the candidate phase reads. The method is looked up in
    `SURGE_METHODS`; a name the registry does not hold is refused by `UnknownMethodError`, and a method whose
    registration states no candidate callable is refused with `NoCandidatePhaseError` naming the method, because only a
    method with a candidate phase publishes a candidate set before its fits exist. Every duration the method reads must
    be a whole number of the series' steps, which is refused before the candidate callable runs, and no level map or
    calendar is read.
    """
    if not isinstance(configuration, EventDefinitionConfiguration):
        raise ValueError(
            f"configuration {configuration!r} is a {type(configuration).__name__}: a surge candidate set reads the "
            "event-definition configuration its method is named in"
        )
    name = _method_name(configuration)
    method = SURGE_METHODS.method(name)
    candidates = method.candidates
    if candidates is None:
        raise NoCandidatePhaseError(
            f"method {name!r} has no candidate phase: a candidate set is published only for a method whose registration "
            "states one, and this method selects its events directly from the record"
        )
    parameters = _parameters_of(configuration, name)
    step = _series_step(series)
    require_whole_steps(durations_of(method.statistics(parameters)), step)
    found = candidates(series, configuration.surge, parameters)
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
    """
    spans = independent_events(series, definition)
    durations = durations_of(declared)
    read = event_statistics(series, spans, durations, variable=SURGE, aggregation=MEAN)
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
        (event_identifier(SURGE, product, by_label[label].start), by_label[label].start, by_label[label].end)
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


@pair_side(pair="combined-event-identification.surge-peak-kernel", side="current")
def peak_kernel(
    series: pd.Series,
    definition: VariableDefinition,
    parameters: object,
    *,
    product: str,
    **inputs: object,
) -> SelectionResult:
    """The current side of the surge pair: the peaks the stop rule keeps, over the independent events of the definition.

    The events are the independent events of the definition, so the independence rule decides what an event is and this
    side decides only which events are kept. Under a `PeakThreshold` an event is kept when its peak reaches the stated
    level. Under an `AnnualCount` exactly the number the covered years and the rate state, rounded and at least one, are
    kept: the events are ordered by their peaks, and two events whose peaks are equal are ordered by the instant they
    start, so the earlier one is kept first and the tie cannot make the count keep more than it counted. The covered
    years are read from the covered-day calendar the rule carries — the record's calendar, not the series' row count,
    because a row count reads a gap as a measured day.

    Either way the criterion is one pair of the peak against the smallest kept peak, so a reader sees the level the
    selection came to a stop at and no kept event's peak lies below it. Under an annual count that pair is the level and
    not the count: a reader who applies the pair alone keeps every event whose peak reaches it, which on tied peaks is
    more events than the count kept, so the tie is broken here and stated here.

    The result's `covered_years` and `realized_rate` are stated only under an annual count, because they are the record
    length and the rate that rule reads; a threshold run reads neither.
    """
    if not isinstance(parameters, PeakKernelParameters):
        raise ValueError(
            f"parameters {parameters!r} are a {type(parameters).__name__}: this side reads the parameters its "
            "registration declares"
        )
    rule = _resolved_rule(parameters, inputs)
    spans = independent_events(series, definition)
    read = event_statistics(series, spans, (), variable=SURGE, aggregation=MEAN)
    keys = (PEAK_KEY,)
    statistics = _narrow(read, keys, read.events)
    vectors = {label: statistics.vector(label) for label in statistics.events}
    criterion = _criterion(vectors, rule)
    kept = _kept(statistics.events, vectors, criterion, rule)
    by_label = dict(zip(statistics.events, spans, strict=True))
    rows = tuple(
        (event_identifier(SURGE, product, by_label[label].start), by_label[label].start, by_label[label].end)
        for label in kept
    )
    covered_years = rule.covered_years if isinstance(rule, AnnualCount) else None
    return SelectionResult(
        method=_method_of(rule),
        parameters=parameters,
        separation=definition.separation,
        events=rows,
        statistics=_narrow(statistics, keys, kept),
        criterion=criterion,
        covered_years=covered_years,
        realized_rate=len(rows) / covered_years if covered_years is not None else None,
    )


@pair_side(pair="combined-event-identification.surge-peak-kernel", side="pre_refactor")
def legacy_peak_selection(
    series: pd.Series,
    definition: VariableDefinition,
    parameters: object,
    *,
    product: str,
    **inputs: object,
) -> SelectionResult:
    """The pre-refactor side of the surge pair: the legacy selection's events, as the legacy text found them.

    `series` is the legacy function's own argument, one product's surge in feet on the record's stamps. `parameters`
    states the one stop rule the legacy function was given, which is either the level it stopped below or the number of
    events per year it kept, and `product` is the legacy function's data-source text, which the identifiers of its events
    carry. `definition` supplies the minimum inter-event time the legacy function was handed, which is the variable's
    separation, and it is named here because both sides of a pair take one argument list.

    The events are in the order the legacy loop found them, which is the largest peak first, and each spans the boundary
    stamps either side of the peak it was grown from: from the last step at or below the event limit before the peak to
    the first one after it, or the length the legacy buffer and the longest-event rule left. The result's statistics
    state each event's peak, read over the span its bounds name, and its criterion is that peak against the smallest peak
    the run kept, which is the derived surge threshold the legacy function returned: the legacy text returns that
    threshold under both stop rules, so a threshold run's criterion states the level its own events came to, which lies at
    or above the threshold it was given. `covered_years` and `realized_rate` are the record's years and the events per
    year the legacy function published.

    The departures from the legacy text are these and no other. Every statement that recorded a column of the summary or
    the time-series table is dropped, because those tables are rebuilt from this result and the series by the
    registration that reproduces the legacy cell, and a recording left here would be a second statement of them. The
    derived threshold is read from the peaks this result states rather than from the summary table it was built for,
    which is the same figure: the running maximum the loop stopped on is the event's own peak.
    """
    if not isinstance(series, pd.Series):
        raise ValueError(
            f"the series is a {type(series).__name__}: the legacy selection reads one product's surge indexed by its "
            "stamps"
        )
    if not isinstance(parameters, PeakKernelParameters):
        raise ValueError(
            f"parameters {parameters!r} are a {type(parameters).__name__}: this side reads the parameters its "
            "registration declares"
        )
    del inputs
    min_interevent_time = definition.separation
    surge_threshold_to_determine_event_limits = LEGACY_SURGE.event_limit_level
    max_event_duration_h = LEGACY_SURGE.max_event_duration / np.timedelta64(1, "h")
    str_data_source = product
    threshold: float | None
    target_events_per_year: float | None
    if isinstance(parameters.stop_rule, PeakThreshold):
        threshold, target_events_per_year = parameters.stop_rule.value, None
    else:
        threshold, target_events_per_year = None, parameters.stop_rule.events_per_year

    s_surge = series
    tstep = pd.Series(s_surge.index.diff()).mode().iloc[0]

    lst_surge_event_start = []
    lst_surge_event_end = []

    s_surge_events_removed = s_surge.copy()
    if target_events_per_year is not None:
        tot_events = (len(pd.Series(s_surge.index.date).unique()) / 365.25) * target_events_per_year
    else:
        tot_events = np.nan
    possible_event_boundaries = s_surge_events_removed[
        s_surge_events_removed <= surge_threshold_to_determine_event_limits
    ]
    event_id = 1
    event_selection_ongoing = True
    while event_selection_ongoing:
        max_surge_ft = s_surge_events_removed.max()
        if threshold is not None:  # noqa: SIM102  (the legacy text's own nesting, kept as it stands)
            if max_surge_ft < threshold:
                event_selection_ongoing = False
                break
        tsep_max_surge_ft = s_surge_events_removed.idxmax()
        # find next timestep below threshold
        surge_event_start = possible_event_boundaries[:tsep_max_surge_ft].index[-1]
        # find prior timestep below threshold
        surge_event_end = possible_event_boundaries[tsep_max_surge_ft:].index[0]
        # if the duration is less than the minimum interevent time, adjust start and end times to achieve that
        if (surge_event_end - surge_event_start) < min_interevent_time:
            buffer = (min_interevent_time - (surge_event_end - surge_event_start)) / 2
            buffer = buffer.ceil(freq=tstep)
            # buffer event start earlier
            surge_event_start -= buffer
            # buffere event end later
            surge_event_end += buffer
        # subset the surge time series
        s_surge_event_tseries = s_surge[surge_event_start:surge_event_end]
        # if duration is greater than max duration, subset portion with largest rolling mean
        duration_h = (surge_event_end - surge_event_start) / np.timedelta64(1, "h")
        if duration_h > max_event_duration_h:
            duration_h = 0
            preceding_hr = tsep_max_surge_ft - pd.Timedelta(1, "hour")
            proceding_hr = tsep_max_surge_ft + pd.Timedelta(1, "hour")
            surge_event_start = surge_event_end = tsep_max_surge_ft
            while duration_h < max_event_duration_h:
                # go hour by hour to build a max_event_duration_h event working out from the peak
                preceding_hr_mean = s_surge[preceding_hr : preceding_hr + pd.Timedelta(1, "hour")].mean()
                proceding_hr_mean = s_surge[proceding_hr - pd.Timedelta(1, "hour") : proceding_hr].mean()
                use_proceding = True
                if preceding_hr_mean > proceding_hr_mean:
                    use_proceding = False
                if use_proceding:
                    surge_event_end = proceding_hr
                    proceding_hr = proceding_hr + pd.Timedelta(1, "hour")
                else:
                    surge_event_start = preceding_hr
                    preceding_hr = preceding_hr - pd.Timedelta(1, "hour")
                s_surge_event_tseries = s_surge[surge_event_start:surge_event_end]
                duration_h = (surge_event_end - surge_event_start) / np.timedelta64(1, "h")
                # if the first and last timesteps are below the event limit threshold, break the loop
                if (s_surge_event_tseries.iloc[0] <= surge_threshold_to_determine_event_limits) and (
                    s_surge_event_tseries.iloc[-1] <= surge_threshold_to_determine_event_limits
                ):
                    break
                if duration_h >= max_event_duration_h:
                    break
        # remove selected event from the time series
        s_tsteps_to_remove = s_surge[
            (surge_event_start - min_interevent_time) : (surge_event_end + min_interevent_time)
        ]
        s_surge_events_removed = s_surge_events_removed[~s_surge_events_removed.index.isin(s_tsteps_to_remove.index)]

        # append lists
        lst_surge_event_start.append(surge_event_start)
        lst_surge_event_end.append(surge_event_end)
        event_id += 1
        if target_events_per_year is not None:
            if event_id < round(tot_events) + 1:
                event_selection_ongoing = True
            else:
                break

    n_events = len(lst_surge_event_start)
    n_years = len(pd.Series(s_surge.index.date).unique()) / 365.25
    event_return_rate_n_per_year = n_events / n_years

    spans = tuple(
        Event(start=start, end=end + tstep)
        for start, end in zip(lst_surge_event_start, lst_surge_event_end, strict=True)
    )
    statistics = event_statistics(series, spans, (), variable=SURGE, aggregation=MEAN)
    peaks = [statistics.value(label, PEAK_KEY) for label in statistics.events]
    if any(peak is None for peak in peaks):
        raise ValueError(
            "an event the legacy selection found states no peak: every event it found holds the largest reading of the "
            "record as it stood, so an event with no peak is one the record states no reading inside"
        )
    resolved_threshold = float(min(peaks))
    return SelectionResult(
        method=LEGACY_PEAK_SELECTION,
        parameters=parameters,
        separation=min_interevent_time,
        events=tuple(
            (event_identifier(SURGE, str_data_source, event.start), event.start, event.end) for event in spans
        ),
        statistics=statistics,
        criterion=Pair(PEAK_KEY, resolved_threshold, CONFIGURED),
        covered_years=n_years,
        realized_rate=event_return_rate_n_per_year,
    )


def surge_histogram_figure(peaks: pd.Series, series: pd.Series, threshold: float, rate: float) -> Figure:
    """The histogram of the selected events' peaks, and the caption the legacy chart carried.

    `peaks` holds each selected event's peak level in feet and its own name labels the x axis, as the legacy chart's
    summary column did. `series` is the record the events were selected from, whose years the caption states; `threshold`
    is the level the selection came to a stop at and `rate` the arrival rate in events per year. The figure is the size
    the legacy chart's own subplot call gave it and it is returned rather than saved or shown: the legacy chart saved a
    file or displayed the figure, so a caller that wants either does it with this figure. Every bar is drawn on this
    figure and nothing is registered with `pyplot`, so a caller's plotting state is the same after the call as before
    it — which is what lets a chart be drawn without opening a figure the caller never sees.
    """
    if not isinstance(peaks, pd.Series):
        raise ValueError(
            f"the peaks are a {type(peaks).__name__}: the chart counts one level per selected event, and its x axis is "
            "labelled by the name of the column they were read from"
        )
    if peaks.name is None:
        raise ValueError("the peaks state no name: the chart's x axis is the name of the column they were read from")
    if not isinstance(series.index, pd.DatetimeIndex):
        raise ValueError(
            f"the record's index is a {type(series.index).__name__}: the caption counts the years of record, and only a "
            "pandas.DatetimeIndex states them"
        )
    figure = Figure(dpi=200)
    axes = figure.subplots()
    # The bars are drawn on the axis this function built rather than through pandas' `Series.hist`: that call reads its
    # figure from a `dict.pop` DEFAULT, which Python evaluates before the call, so it registered a pyplot figure even
    # when one was passed here. The values, the bin count and the grid are the ones that call drew.
    axes.hist(peaks.dropna().to_numpy(), bins=10)
    axes.grid(True)
    axes.set_xlabel(str(peaks.name))
    caption = f"Surge threshold for event selection: {_finite(threshold, 'the surge threshold'):.2f} ft\n"
    caption += (
        f"n_events = {len(peaks)} | n_years = {len(pd.Series(series.index.date).unique()) / DAYS_PER_YEAR:.2f} | "
        f"Events per year = {_finite(rate, 'the arrival rate'):.2f}"
    )
    figure.text(0.5, -0.08, caption, ha="center")
    figure.tight_layout()
    return figure


@dataclass(frozen=True)
class _SurgeEventReport:
    """What a surge report publishes about its events: the two figures it draws and the record length it reads.

    `histogram` charts the events' peaks against the level the selection came to a stop at, `annual` charts their number
    per year, and `event_count`, `rate`, `step` and `record_length` are the figures the legacy report cell computed: the
    events it charted, the arrival rate per year of record it was handed, the record's step, and the length the record's
    readings span. `return_rate_n_per_year` is the cell's second rate, which divides a year by the mean interval between
    events.
    """

    histogram: Figure
    annual: Figure
    event_count: int
    rate: float
    step: pd.Timedelta
    record_length: pd.Timedelta
    return_rate_n_per_year: float

    def __post_init__(self) -> None:
        """Refuse a field the report cannot hold, and a rate no number states."""
        for figure_name in ("histogram", "annual"):
            figure = getattr(self, figure_name)
            if not isinstance(figure, Figure):
                raise ValueError(
                    f"{figure_name} {figure!r} is a {type(figure).__name__}: a report holds the figure it drew"
                )
        if isinstance(self.event_count, bool) or not isinstance(self.event_count, int) or self.event_count < 1:
            raise ValueError(
                f"the event count {self.event_count!r} is no positive whole number: a report states the events it "
                "charted, and a report over none states no rate"
            )
        object.__setattr__(self, "rate", _positive(self.rate, "the arrival rate"))
        object.__setattr__(self, "return_rate_n_per_year", _positive(self.return_rate_n_per_year, "the return rate"))
        if not isinstance(self.step, pd.Timedelta) or pd.isna(self.step) or self.step <= pd.Timedelta(0):
            raise ValueError(f"the record's step {self.step!r} is no positive pandas.Timedelta")
        if not isinstance(self.record_length, pd.Timedelta) or pd.isna(self.record_length):
            raise ValueError(f"the record's length {self.record_length!r} is not a pandas.Timedelta")


def surge_selection_report(
    peaks: pd.Series,
    starts: pd.Series,
    series: pd.Series,
    threshold: float,
    rate: float,
    *,
    title: str | None = None,
) -> _SurgeEventReport:
    """The report of a surge selection: its two charts, the two rates the legacy report cell computed, and its record.

    `peaks` holds each selected event's peak level in feet and `starts` the instant each of them starts, so the two
    charts count one event per row of the tables they were read from. `series` is the record the events were selected
    from, whose own step and readings give the record length the second rate divides. `threshold` is the level the
    selection came to a stop at and `rate` the arrival rate per year of record the selection counted; `title` is the
    annual chart's title, which a caller that wants none leaves out. The rate is the caller's figure rather than one this
    function recomputes, because a report charts a selection and does not make one: a rate read back from the events
    charted here would be a second statement of what the selection already published.
    """
    if not isinstance(peaks, pd.Series) or not isinstance(starts, pd.Series):
        raise ValueError(
            f"the peaks are a {type(peaks).__name__} and the starts a {type(starts).__name__}: a report charts one peak "
            "and one start instant per selected event"
        )
    if len(peaks) != len(starts):
        raise ValueError(
            f"the peaks state {len(peaks)} event(s) and the starts {len(starts)}: the two charts are drawn over one event "
            "set, so every peak has its start"
        )
    if len(peaks) == 0:
        raise ValueError(
            "no event is stated: the report's rates divide by the events charted and by the interval between them, and "
            "neither is stated over an empty selection"
        )
    step = _mode_step(series)
    record_length = len(series.dropna().index) * step
    return_rate = 365 / ((record_length / len(peaks)) / pd.Timedelta(1, "D"))
    return _SurgeEventReport(
        histogram=surge_histogram_figure(peaks, series, threshold, rate),
        annual=annual_events_figure(starts, series, threshold, return_rate, title=title, units="feet"),
        event_count=len(peaks),
        rate=_positive(rate, "the arrival rate"),
        step=step,
        record_length=record_length,
        return_rate_n_per_year=return_rate,
    )


def _peak_threshold_statistics(parameters: object) -> tuple[StatisticKey, ...]:
    """The statistic both surge methods read, as their registration states it: the peak of each event."""
    return _parameters(parameters).statistics_keys()


@register_method(
    SURGE_METHODS,
    name=PEAK_THRESHOLD,
    parameters=PeakKernelParameters,
    statistics=_peak_threshold_statistics,
    pair=PAIR,
    inputs=(PARAMETERS,),
)
def _peak_threshold(
    candidates: Sequence[object],
    vectors: Mapping[object, Mapping[StatisticKey, float | None]],
    *,
    parameters: object,
) -> Pair:
    """The criterion a `peak_threshold` run resolves to: the peak against the level its parameters state.

    `candidates` is not consulted, because the level is the same for every event and `keep` is what applies it; the
    vectors are read so that a record stating no event states no level either. A table stating the annual count's rate
    under this name is refused rather than run as a threshold, because the rule a run states is the method it names.
    """
    del candidates
    stated = _parameters(parameters)
    _require_offered_rule(stated.stop_rule, PEAK_THRESHOLD, PeakThreshold)
    return _criterion(vectors, stated.stop_rule)


@register_method(
    SURGE_METHODS,
    name=ANNUAL_RATE,
    parameters=PeakKernelParameters,
    statistics=_peak_threshold_statistics,
    pair=PAIR,
    inputs=(PARAMETERS, CALENDAR),
)
def _annual_rate(
    candidates: Sequence[object],
    vectors: Mapping[object, Mapping[StatisticKey, float | None]],
    *,
    parameters: object,
    calendar: object = None,
) -> Pair:
    """The criterion an `annual_rate` run resolves to: the peak against the smallest peak the count keeps.

    `calendar` is the covered-day calendar the count's covered years are read from, which the run supplies because it is
    read from the delivered product and not chosen by a run; a rule that carries one already keeps it. A table stating a
    threshold under this name is refused as the other method's rule.
    """
    del candidates
    stated = _parameters(parameters)
    rule = stated.stop_rule
    _require_offered_rule(rule, ANNUAL_RATE, AnnualCount)
    resolved = rule if rule.calendar is not None else stated.with_calendar(calendar).stop_rule
    return _criterion(vectors, resolved)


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
    if definition.variable != SURGE:
        raise ConfigurationError(
            f"definition {definition!r} states variable {definition.variable!r}: a surge candidate phase reads the surge "
            "definition"
        )
    _, _, found = _surge_candidates(series, definition, parameters)
    return found


@register_method(
    SURGE_METHODS,
    name=MULTI_DURATION_RETURN_PERIOD,
    parameters=ReturnPeriodParameters,
    statistics=_multi_duration_statistics,
    candidates=_multi_duration_candidates,
    inputs=(PARAMETERS, CALENDAR, LEVEL_MAPS),
)
def _multi_duration(
    candidates: Sequence[object],
    vectors: Mapping[object, Mapping[StatisticKey, float | None]],
    *,
    parameters: object,
    calendar: object = None,
    level_maps: object = None,
) -> AnyOf:
    """The criterion the multi-duration method resolves to: one fitted pair per duration of interest, under `any_of`.

    `candidates` and `vectors` are what the entry read, and the criterion is the same for every event, so neither is
    consulted: `keep` is what reads the vectors against it. `calendar` is not read here either, because the entry counts
    the rate record's years over it; it is named because the method declares it, and a declared input the entry forwards
    is an argument list both statements share.

    Every refit handed in is checked against the candidate floor before any level is used, because a floor at or above a
    level censors the selection; for a surge level the comparison is made in feet, which is the quantity the floor and
    the levels are both stated in, so no conversion stands between them. The pairs are then resolved from the first refit,
    which is the one the run selects with and the one the realized rate is counted under; each pair's source is the
    source the parameters name for that statistic, so a configuration and a criterion never disagree about where a
    threshold came from.
    """
    del candidates, vectors, calendar
    if not isinstance(parameters, ReturnPeriodParameters):
        raise ValueError(
            f"parameters {parameters!r} are a {type(parameters).__name__}: the method reads the return-period parameters "
            "its registration declares"
        )
    maps = refits(level_maps)
    for level_map in maps:
        check_floor(level_map.levels, variable=SURGE, floor=parameters.candidate_floor)
    first = maps[0]
    return AnyOf(
        tuple(
            Pair(key, level_at(first, key), parameters.threshold_source_for(key)) for key in parameters.statistic_keys()
        )
    )


def _surge_candidates(
    series: pd.Series,
    definition: VariableDefinition,
    parameters: ReturnPeriodParameters,
) -> tuple[EventStatistics, tuple[StatisticKey, ...], CandidateSet]:
    """The independent events of `series`, their statistics, and the floor-gated candidate set of the method.

    The candidate phase and the final selection both call this function, so both read the independent events from the
    same definition and gate the same labels on each event's own peak against the configured floor. The mapping from
    each candidate's span to its statistic vector is the one both phases use: the candidate set states each candidate's
    span and vector, and the selection keeps the subset of those labels the resolved criterion selects.
    """
    declared = parameters.statistic_keys()
    step = _series_step(series)
    spans = independent_events(series, definition)
    durations = durations_of(declared) or (step,)
    read = event_statistics(series, spans, durations, variable=SURGE, aggregation=MEAN)
    keys = with_peak(declared)
    statistics = _narrow(read, keys, read.events)
    vectors = {label: statistics.vector(label) for label in statistics.events}
    spans_by_label = dict(zip(statistics.events, spans, strict=True))
    labels = candidate_labels(parameters, statistics.events, _candidate_measures(vectors, statistics.events))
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
    """Run the multi-duration method over `series`: its floor-gated candidates, its criterion and the rate it realized.

    This is the shape of a current method — the declared statistics and `peak` read over the independent events, the
    registered criterion resolved from them, and the events it keeps in time order — selected over a candidate set the
    candidate floor gates, and published with a `RateRecord` over the refits and the calendar the caller states. It is
    stated apart from the peak methods' path for the reason those two are stated apart from the rain pair: a selection
    whose candidates are gated and whose result carries a rate record reads one more figure than a method that keeps
    events by a stop rule, and folding that into the path both peak methods share would make their result's shape depend
    on which of them ran.

    The trailing means are read on the record's own readings and not on anything derived from them: a surge level is the
    quantity the floors and the levels are stated in, so a mean of feet is a level, and nothing about the step's length
    stands between the statistic and its level.
    """
    statistics, keys, candidate_set = _surge_candidates(series, definition, parameters)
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
        (event_identifier(SURGE, product, by_label[label].start), by_label[label].start, by_label[label].end)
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


def _resolved_rule(parameters: PeakKernelParameters, inputs: Mapping[str, object]) -> PeakThreshold | AnnualCount:
    """The stop rule `parameters` state, with a calendar attached to an annual count that states none yet.

    The calendar is the caller's, because which days a product covers is read from the product and not chosen by a run.
    A rule that states no calendar and receives none is refused here rather than counted from the series' rows, because
    a row count reads a gap of unmeasured days as a measured record.
    """
    rule = parameters.stop_rule
    if not isinstance(rule, AnnualCount) or rule.calendar is not None:
        return rule
    if CALENDAR not in inputs:
        raise ConfigurationError(
            f"input {CALENDAR!r} is absent and an annual count states no calendar: the covered years a count keeps its "
            "peaks over are counted from a covered-day calendar, and the series' rows are no calendar"
        )
    return rule.with_calendar(inputs[CALENDAR])


def _criterion(
    vectors: Mapping[object, Mapping[StatisticKey, float | None]], rule: PeakThreshold | AnnualCount
) -> Pair:
    """The one pair a surge selection is resolved to: the peak against the level the rule comes to a stop at.

    A `PeakThreshold` is its own level. An `AnnualCount` keeps the largest `events()` peaks and states the smallest of
    them, so the criterion selects exactly the events that count keeps where no two peaks tie; a record holding fewer
    candidates than the count asks for states its smallest candidate, which keeps all of them.
    """
    if isinstance(rule, PeakThreshold):
        return Pair(PEAK_KEY, rule.value, CONFIGURED)
    peaks = [value for vector in vectors.values() if (value := vector.get(PEAK_KEY)) is not None]
    if not peaks:
        raise ValueError(
            "the record states no event for the annual count to keep: the count keeps the largest peaks of a candidate "
            "set, and a record holding none states no level it could stop at"
        )
    ordered = sorted(peaks, reverse=True)
    return Pair(PEAK_KEY, float(ordered[min(rule.events(), len(ordered)) - 1]), CONFIGURED)


def _kept(
    labels: Sequence[object],
    vectors: Mapping[object, Mapping[StatisticKey, float | None]],
    criterion: Pair,
    rule: PeakThreshold | AnnualCount,
) -> tuple[object, ...]:
    """The labels a surge selection keeps, in the order they were given.

    Under a `PeakThreshold` the criterion decides alone, so every event whose peak reaches the level is kept. Under an
    `AnnualCount` the count decides the number: the events are ordered by their peak, the earliest first where two peaks
    are equal, and as many as the count states are kept. The criterion cannot stand in for that number, because a pair
    of the peak against the smallest kept peak reaches every event tied with it; the tie is broken by the record's own
    order, which is the one the selection already reads its events in, so the same record always yields the same set.
    """
    order = {label: position for position, label in enumerate(labels)}
    if not isinstance(rule, AnnualCount):
        return keep(labels, vectors, criterion)
    peaks = {label: vectors[label].get(PEAK_KEY) for label in labels}
    ranked = sorted(
        (label for label in labels if peaks[label] is not None),
        key=lambda label: (-peaks[label], order[label]),
    )
    counted = set(ranked[: rule.events()])
    return tuple(label for label in labels if label in counted)


def _method_of(rule: PeakThreshold | AnnualCount) -> str:
    """The method `rule` states, which is the name a configuration's `surge.method` key carries for it."""
    return PEAK_THRESHOLD if isinstance(rule, PeakThreshold) else ANNUAL_RATE


def _parameters(parameters: object) -> PeakKernelParameters:
    """`parameters` as the surge pair's parameter object, refusing a value its registration does not declare."""
    if not isinstance(parameters, PeakKernelParameters):
        raise ValueError(
            f"parameters {parameters!r} are a {type(parameters).__name__}: the surge pair reads the parameters its "
            "registration declares"
        )
    return parameters


def _require_offered_rule(rule: object, method: str, offered: type) -> None:
    """Refuse a stop rule `method` does not offer, naming the rule, the method and the rule it does offer."""
    if not isinstance(rule, offered):
        raise UnofferedStopRuleError(
            f"method {method!r} states a {type(rule).__name__} and selects on a {offered.__name__}: a surge method is "
            "its stop rule, so a configuration states the rule of the method it names"
        )


def _require_named_method(name: str, parameters: PeakKernelParameters) -> None:
    """Refuse a run whose named surge method and whose stated stop rule are two different methods.

    The refusal names both, because a run that named one method and stated another's rule has to be told which of the
    two the table it wrote selects under; running it under the stated rule would select with a method the run did not
    name, and running it under the named one would ignore the table it wrote.
    """
    stated = _method_of(parameters.stop_rule)
    if stated != name:
        raise UnofferedStopRuleError(
            f"method {name!r} is named and its parameters state a {type(parameters.stop_rule).__name__}, which selects as "
            f"{stated!r}: a surge method is its stop rule, so a configuration states the rule of the method it names"
        )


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
    threshold and the listed identifiers of this selection's own `(surge, product)` scope, and account for every event
    the result states.
    """
    step = _series_step(series)
    measures = {
        identifier: missing_measure(series, step, start, end, definition.separation)
        for identifier, start, end in result.events
    }
    kept, exclusions = apply_exclusions(result.events, measures, result.statistics, configuration, SURGE, product)
    return Selection(result=result, kept=kept, report=MissingDataReport(measures=measures, exclusions=exclusions))


def _method_name(configuration: EventDefinitionConfiguration) -> str:
    """The surge method `configuration` names, refusing a configuration that names none."""
    name = configuration.surge_method
    if name is None:
        raise UnknownMethodError(
            "the configuration names no surge method: a run selects through the name its `surge.method` key states, and "
            "a configuration that states none leaves no method to look up"
        )
    return name


def _parameters_of(configuration: EventDefinitionConfiguration, name: str) -> object:
    """The parameter object `configuration` read for the surge method `name`, refusing a table it does not hold."""
    try:
        return configuration.surge_method_parameters[name]
    except KeyError as error:
        raise ConfigurationError(
            f"the configuration holds no table for the surge method {name!r}: its parameters are read from the "
            f"`surge.methods.{name}` table, and the tables it holds are "
            f"{', '.join(repr(held) for held in configuration.surge_method_parameters) or 'none'}"
        ) from error


def _candidate_measures(
    vectors: Mapping[object, Mapping[StatisticKey, float | None]], labels: Sequence[object]
) -> tuple[float | None, ...]:
    """Each event's own peak level, which is the quantity a surge candidate floor is stated in.

    The gate itself is the criterion module's, shared with the rain selection; what differs by variable is the figure it
    is handed. A surge record is a level, so the figure is the event's peak in feet and never the sum of its steps: feet
    summed over an event's steps state a quantity neither the floor nor a trailing mean is in, so a floor read against
    that sum would keep an event on a figure no level of the run could be compared with.
    """
    return tuple(vectors[label].get(PEAK_KEY) for label in labels)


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


def _mode_step(series: pd.Series) -> pd.Timedelta:
    """The step `series` is written at, as the legacy report cell read it: the commonest gap between consecutive stamps."""
    if not isinstance(series, pd.Series):
        raise ValueError(
            f"the series is a {type(series).__name__}: a rate per year is read over one variable's values indexed by "
            "their stamps"
        )
    if not isinstance(series.index, pd.DatetimeIndex) or len(series.index) < 2:
        raise ValueError(
            "the series states no step: its index is a pandas.DatetimeIndex of at least two stamps, and the gaps "
            "between them are the step"
        )
    return pd.Series(series.index.diff()).mode().iloc[0]


def _covered_days(calendar: object) -> pd.Series:
    """`calendar` as the covered-day calendar it is, refusing a value that is not one, and copied so no caller edits it.

    A covered-day calendar is what `observed_record_assembly.product_calendar` returns: a `pandas.Series` of booleans
    indexed by day, dense over the product's span, marking each day covered or not. A calendar that marks no day covered
    is refused here rather than counted: it states no record length at all, so a count that read it would divide the
    events it keeps by zero years and a rate would be a quotient of nothing.
    """
    if not isinstance(calendar, pd.Series):
        raise ConfigurationError(
            f"the calendar {calendar!r} is a {type(calendar).__name__}: a covered-day calendar is a pandas.Series of "
            "booleans indexed by day"
        )
    if calendar.dtype != bool:
        raise ConfigurationError(
            f"the calendar holds {calendar.dtype} values: a covered-day calendar states, for each day, whether it is "
            "covered, so every value is a boolean"
        )
    if not isinstance(calendar.index, pd.DatetimeIndex):
        raise ConfigurationError(
            f"the calendar's index is a {type(calendar.index).__name__}: it is indexed by day, and a calendar of another "
            "index states no days to count"
        )
    if calendar.empty:
        raise ConfigurationError(
            "the calendar states no day: a covered-day calendar is dense over the product's span, and a calendar holding "
            "none counts no years"
        )
    if not bool(calendar.any()):
        raise ConfigurationError(
            f"the calendar marks none of its {len(calendar)} day(s) covered: the covered years a count keeps its peaks "
            "over are its calendar's covered days, so a calendar with no covered day states no record length to divide "
            "the events by"
        )
    return calendar.copy()


def _series_step(series: pd.Series) -> pd.Timedelta:
    """The step `series` is written at: the greatest common divisor of the gaps between consecutive stamps.

    The step is what the measure of an event's span is counted in, so it is read from the record itself rather than from
    any declaration beside it.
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
