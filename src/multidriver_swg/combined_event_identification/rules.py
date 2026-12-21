"""The two compositions this system's run-graph rules run: per-source event sets and the assembled event set.

`compose_per_source_event_sets` reads the run's `pre_selection.json` document once and publishes
`per_source_event_sets.json` as a `PerSourceEventSets`: every rain product gets an entry, every water-level product gets
an entry, and the surge events of each water-level product are selected once and shared by every rain product.
`compose_product_event_set` builds one rain product's entry and is called once per rain product.

`compose_event_set` reads the run's `observed_record.json` document, its record id, the `exceedance_fits.json` artifact
and (where the run has one) the recorded selection, and publishes `event_set.json` as an `EventSetDocument`. It first
refuses fits whose recorded record id differs from the observed record's id, before any selection runs; every other
section it publishes is the record of DR-3 beside the events and the two tables fitting reads.

Both compositions dispatch on the method registries rather than on method names. A variable whose configured
method carries a candidate phase publishes its candidates entry at the per-source rule and runs its final selection from
the fitted levels at the assembled rule. A variable whose method carries no candidate phase selects at the per-source
rule, and its selected payload is read from the observed record's merged fields at the assembled rule without being
re-selected. When both variables were selected per-source, their paired, typed combined events are read from
`observed_record.json`'s `merged_events`; otherwise the assembled rule pairs the two selections with `combine_events` and
types each output event with `combined_event_statistics`, which reads both resolved criteria.

The compositions take every input as an argument and exit no process (`ASR-3`). The bodies in `workflow.rule_bodies`
read the paths and the run-start record and call these functions.
"""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

import pandas as pd

from multidriver_swg.combined_event_identification.commensurability import (
    DurationCriteria,
    EventVectors,
    ObservedEvent,
    commensurability_test,
)
from multidriver_swg.combined_event_identification.configuration import (
    RAIN,
    SURGE,
    ConfigurationError,
    EventDefinitionConfiguration,
    VariableDefinition,
)
from multidriver_swg.combined_event_identification.criterion import (
    CALENDAR,
    LEVEL_MAPS,
    AllOf,
    AnyOf,
    CandidateSet,
    NoPreRefactorSideError,
    Pair,
    RateRecord,
    ReturnPeriodParameters,
    SelectionResult,
    UnknownMethodError,
    write_criterion,
)
from multidriver_swg.combined_event_identification.event_set import EventSetDocument, EventSetEvent
from multidriver_swg.combined_event_identification.independence import Event
from multidriver_swg.combined_event_identification.missing_data import (
    ExclusionRecord,
    MissingMeasure,
    Selection,
    check_exclusion_scopes,
    event_identifier,
    missing_measure,
)
from multidriver_swg.combined_event_identification.pairing import (
    CombinedEventRecord,
    EventType,
    combine_events,
    combined_event_statistics,
)
from multidriver_swg.combined_event_identification.predicates import event_thresholds
from multidriver_swg.combined_event_identification.rain_selection import (
    RAIN_METHODS,
    candidate_rain_events,
    select_rain_events,
)
from multidriver_swg.combined_event_identification.source_documents import (
    CandidateEntry,
    CombinedEventEntry,
    EventEntry,
    ObservedRecordMerged,
    PerSourceEventSets,
    PreSelectionDocument,
    SelectedEntry,
    SelectedPayload,
    SeriesDocument,
)
from multidriver_swg.combined_event_identification.statistics import (
    WINDOW_DEPTH,
    WINDOW_MEAN,
    EventStatistics,
    StatisticKey,
    event_statistics,
)
from multidriver_swg.combined_event_identification.surge_selection import (
    SURGE_METHODS,
    candidate_surge_events,
    select_surge_events,
)
from multidriver_swg.dispatch import SideSelection, side_for
from multidriver_swg.event_frequency_assessment.artifact import ExceedanceFits
from multidriver_swg.event_frequency_assessment.levels import LevelMaps, level_maps
from multidriver_swg.observed_record_assembly.calendar import product_calendar
from multidriver_swg.pairs import CURRENT, PRE_REFACTOR

if TYPE_CHECKING:
    from multidriver_swg.run_configuration.selection_artifact import SelectionArtifact

__all__ = [
    "ASSEMBLED_PRODUCT",
    "compose_event_set",
    "compose_per_source_event_sets",
    "compose_product_event_set",
]

#: The product text the assembled record's final selections give an event identifier, because the observed record's
#: series is the merged record and names no single source product.
ASSEMBLED_PRODUCT = "observed"

#: The reason published beside a null criterion-failure fraction when the event set is published (DQ-1's ruling).
CRITERION_FAILURE_ABSENT_REASON = (
    "the event set is published before any generated event exists, so the criterion-failure fraction is null here; "
    "generator-validation computes it on the generated events"
)

Criterion = Pair | AnyOf | AllOf


@dataclass(frozen=True)
class _OutputEvent:
    """One event the assembled event set publishes, with the two variables' vectors kept as text-keyed mappings."""

    identifier: str
    event_class: str
    start: pd.Timestamp
    end: pd.Timestamp
    product: str | None
    rain_events: tuple[str, ...]
    surge_events: tuple[str, ...]
    rain_statistics: Mapping[str, float | None]
    surge_statistics: Mapping[str, float | None]


def compose_per_source_event_sets(
    pre_selection: PreSelectionDocument,
    configuration: EventDefinitionConfiguration,
    side_selection: SideSelection,
) -> PerSourceEventSets:
    """Build `per_source_event_sets.json` from the pre-selection document, the configuration and the side selection.

    `pre_selection` is read once. The surge events of each water-level product are selected once (or its candidate set
    published when its method carries a candidate phase) and that one selection is shared by every rain product.
    `compose_product_event_set` is called once per rain product with that product's series and the shared surge
    selections, and no rain product's call reads another rain product's series (DR-4).
    """
    _require_pre_selection(pre_selection)
    _require_configuration(configuration)
    _require_side_selection(side_selection)

    rain_name = _method_name(configuration, RAIN, RAIN_METHODS)
    surge_name = _method_name(configuration, SURGE, SURGE_METHODS)
    rain_candidates = _has_candidate_phase(RAIN_METHODS, rain_name)
    surge_candidates = _has_candidate_phase(SURGE_METHODS, surge_name)
    # The first row of the run that reads the exclusion list refuses an identifier no selection of the run holds (DR-17).
    check_exclusion_scopes(
        configuration.exclusion_identifiers, _selection_scopes(pre_selection, rain_candidates, surge_candidates)
    )
    surge_calendar: pd.Series | None = None
    if not surge_candidates and CALENDAR in set(SURGE_METHODS.inputs(surge_name)):
        surge_calendar = _calendar_from_dates(pre_selection.covered_day_calendar)

    surge_entries: dict[str, CandidateEntry | SelectedEntry] = {}
    surge_sources: dict[str, tuple[SeriesDocument, Selection]] = {}
    if surge_candidates:
        _refuse_pre_refactor_candidate_phase(surge_name, SURGE_METHODS, side_selection)
        for product, series_document in pre_selection.surge.items():
            series = _series_of(series_document, SURGE, product)
            candidate_set = candidate_surge_events(series, configuration)
            surge_entries[product] = _candidate_entry(candidate_set, SURGE, product)
    else:
        for product, series_document in pre_selection.surge.items():
            series = _series_of(series_document, SURGE, product)
            inputs = _selection_inputs(SURGE_METHODS, surge_name, calendar=surge_calendar)
            selection = select_surge_events(series, configuration, product, side_selection, **inputs)
            surge_entries[product] = SelectedEntry(
                criterion=selection.result.criterion,
                events=_event_entries(selection, SURGE),
                measures=selection.report.measures,
            )
            surge_sources[product] = (series_document, selection)

    rain_entries: dict[str, CandidateEntry | SelectedEntry] = {}
    for product, series_document in pre_selection.rain.items():
        rain_entries[product] = compose_product_event_set(
            product,
            series_document,
            configuration,
            side_selection,
            surge_sources,
        )
    return PerSourceEventSets(rain=rain_entries, surge=surge_entries)


def compose_product_event_set(
    product: str,
    rain: SeriesDocument,
    configuration: EventDefinitionConfiguration,
    side_selection: SideSelection,
    surge_sources: Mapping[str, tuple[SeriesDocument, Selection]] | None = None,
) -> CandidateEntry | SelectedEntry:
    """Build one rain product's per-source entry, pairing it with each shared surge selection where both selected.

    `surge_sources` maps each water-level product key to its series and the `Selection` the per-source rule made once
    for it. A rain method carrying a candidate phase publishes its candidates entry and pairs and types nothing. A rain
    method with no candidate phase selects with `select_rain_events`, publishes its selected entry, and, when a surge
    selection is present, pairs the kept events by `combine_events` and computes and types each output event with
    `combined_event_statistics` (DR-6).
    """
    if not isinstance(product, str) or not product:
        raise ValueError(f"product {product!r} is not non-empty text: a product key names the delivered series")
    _require_configuration(configuration)
    _require_side_selection(side_selection)
    series = _series_of(rain, RAIN, product)

    name = _method_name(configuration, RAIN, RAIN_METHODS)
    if _has_candidate_phase(RAIN_METHODS, name):
        _refuse_pre_refactor_candidate_phase(name, RAIN_METHODS, side_selection)
        candidate_set = candidate_rain_events(series, configuration)
        return _candidate_entry(candidate_set, RAIN, product)

    declared = set(RAIN_METHODS.inputs(name))
    calendar = _calendar_from_series(series, RAIN) if CALENDAR in declared else None
    inputs = _selection_inputs(RAIN_METHODS, name, calendar=calendar)
    selection = select_rain_events(series, configuration, product, side_selection, **inputs)
    rain_result = _kept_result(selection, RAIN)
    rain_entry = SelectedEntry(
        criterion=selection.result.criterion,
        events=_event_entries(selection, RAIN),
        measures=selection.report.measures,
    )
    if not surge_sources:
        return rain_entry

    combined_entries: list[CombinedEventEntry] = []
    by_identifier: dict[str, tuple[tuple[str, ...], tuple[str, ...]]] = {}
    for surge_product, (surge_document, surge_selection) in surge_sources.items():
        surge_series = _series_of(surge_document, SURGE, surge_product)
        surge_result = _kept_result(surge_selection, SURGE)
        combined = combine_events(rain_result, surge_result, rule=configuration.combination_rule)
        durations = _criterion_durations(rain_result.criterion, surge_result.criterion)
        table = combined_event_statistics(
            combined,
            series,
            surge_series,
            durations,
            rain_criterion=rain_result.criterion,
            surge_criterion=surge_result.criterion,
        )
        for record in table.records:
            event = record.event
            members = (event.rain_events, event.surge_events)
            identifier = event.identifier
            if identifier in by_identifier:
                if by_identifier[identifier] == members:
                    continue
                identifier = _disambiguate_identifier(identifier, surge_product, by_identifier)
            by_identifier[identifier] = members
            combined_entries.append(_combined_entry(record, identifier))
    return SelectedEntry(
        criterion=rain_entry.criterion,
        events=rain_entry.events,
        combined_events=tuple(combined_entries),
        measures=rain_entry.measures,
    )


def compose_event_set(
    observed_record: ObservedRecordMerged,
    record_id: str,
    configuration: EventDefinitionConfiguration,
    side_selection: SideSelection,
    fits: ExceedanceFits,
    selection: SelectionArtifact | None = None,
    per_source_event_sets: PerSourceEventSets | None = None,
) -> EventSetDocument:
    """Compose `event_set.json` from the observed record, the fits, the selection and the configuration.

    `observed_record` is the frozen merged-field document, `record_id` the id `artifact.record_id` computes for the
    observed record file, `fits` the `exceedance_fits.json` artifact and `selection` the run's recorded selection (or
    `None`). The first comparison is `fits.record` against `record_id`, refused naming both ids before any selection
    runs (DR-7).

    A variable whose method carries a candidate phase builds its level maps through
    `event_frequency_assessment.levels.level_maps`, with the methods the run's selection names, and runs its final
    selection on the record's series, passing `level_maps` and `calendar` only when the method's registry entry declares
    them. A variable whose method carries no candidate phase is read from `selected_events` and its selection
    result is rebuilt without re-selecting. When both variables were selected per-source, `merged_events` is read as
    already paired and typed; otherwise the two selections are paired and typed here with both resolved criteria.
    `per_source_event_sets` is the `per_source_event_sets.json` document: the measures of a variable selected per-source
    are read from its entries, because the merged payload carries none, and a variable selected here publishes its own
    selection's report (DR-15). The returned `EventSetDocument` carries the events and the record sections of DR-3.
    """
    if not isinstance(observed_record, ObservedRecordMerged):
        raise ValueError(
            f"observed_record {observed_record!r} is a {type(observed_record).__name__}: it is the ObservedRecordMerged "
            "document read from observed_record.json"
        )
    if not isinstance(fits, ExceedanceFits):
        raise ValueError(
            f"fits {fits!r} is a {type(fits).__name__}: it is the ExceedanceFits artifact read from exceedance_fits.json"
        )
    if not isinstance(record_id, str) or not record_id:
        raise ValueError(f"record_id {record_id!r} is not non-empty text: it is the observed record file's id")
    _require_configuration(configuration)
    _require_side_selection(side_selection)

    # The record mismatch is refused before any selection, level map or frequency lookup runs.
    if fits.record != record_id:
        raise ValueError(
            f"the fits were made on record {fits.record!r}, and the observed record handed is {record_id!r}: the fit "
            "artifact names a different record's bytes, so no selection may read its levels"
        )

    rain_name = _method_name(configuration, RAIN, RAIN_METHODS)
    surge_name = _method_name(configuration, SURGE, SURGE_METHODS)
    rain_candidate = _has_candidate_phase(RAIN_METHODS, rain_name)
    surge_candidate = _has_candidate_phase(SURGE_METHODS, surge_name)

    rain_series = observed_record.rain_series.to_series()
    surge_series = observed_record.surge_series.to_series()

    fit_identifiers: list[str] = []
    rate_section: dict[str, Any] = {}
    exclusion_records: list[ExclusionRecord] = []
    selection_measures: dict[str, Mapping[str, MissingMeasure]] = {}
    outputs: list[_OutputEvent] = []

    if not rain_candidate and not surge_candidate:
        # Both variables were selected at the per-source rule: the merged record carries the paired, typed events.
        if observed_record.merged_events is None:
            raise ValueError(
                "observed_record.merged_events is absent while both variables' methods select per-source: the "
                "composition reads the paired, typed events the assembly merged"
            )
        outputs = [_output_from_combined_entry(entry) for entry in observed_record.merged_events]
        rain_payload = _selected_payload(observed_record, RAIN)
        surge_payload = _selected_payload(observed_record, SURGE)
        rain_criterion = rain_payload.criterion
        surge_criterion = surge_payload.criterion
        rain_observed_spans = tuple((event.start, event.end) for event in rain_payload.events)
        surge_observed_spans = tuple((event.start, event.end) for event in surge_payload.events)
    else:
        rain_result, rain_criterion = _assembled_variable_result(
            observed_record,
            RAIN,
            rain_name,
            rain_candidate,
            configuration,
            side_selection,
            fits,
            selection,
            rain_series,
            fit_identifiers,
            rate_section,
            exclusion_records,
            selection_measures,
        )
        surge_result, surge_criterion = _assembled_variable_result(
            observed_record,
            SURGE,
            surge_name,
            surge_candidate,
            configuration,
            side_selection,
            fits,
            selection,
            surge_series,
            fit_identifiers,
            rate_section,
            exclusion_records,
            selection_measures,
        )
        combined = combine_events(rain_result, surge_result, rule=configuration.combination_rule)
        durations = _criterion_durations(rain_criterion, surge_criterion)
        table = combined_event_statistics(
            combined,
            rain_series,
            surge_series,
            durations,
            rain_criterion=rain_criterion,
            surge_criterion=surge_criterion,
        )
        outputs = [_output_from_record(record) for record in table.records]
        rain_observed_spans = tuple((start, end) for _, start, end in rain_result.events)
        surge_observed_spans = tuple((start, end) for _, start, end in surge_result.events)

    for variable, candidate in ((RAIN, rain_candidate), (SURGE, surge_candidate)):
        if not candidate:
            selection_measures[variable] = _per_source_measures(per_source_event_sets, variable)

    event_documents = tuple(
        EventSetEvent(
            identifier=output.identifier,
            event_class=output.event_class,
            statistics=_event_statistics_map(output),
            start=output.start.isoformat(),
            end=output.end.isoformat(),
            product=output.product,
        )
        for output in outputs
    )

    method_section = {
        RAIN: {"name": rain_name, "side": _side_of(RAIN_METHODS, rain_name, side_selection)},
        SURGE: {"name": surge_name, "side": _side_of(SURGE_METHODS, surge_name, side_selection)},
    }
    criterion_section = {
        RAIN: write_criterion(rain_criterion),
        SURGE: write_criterion(surge_criterion),
    }
    separations_section = {
        RAIN: _separation_entry(configuration.rain),
        SURGE: _separation_entry(configuration.surge),
    }
    missing_data_section = _missing_data_section(
        outputs,
        rain_series,
        surge_series,
        observed_record.rain_series,
        observed_record.surge_series,
        configuration,
        _collect_exclusions(exclusion_records),
        selection_measures,
    )
    rain_durations = _variable_durations(
        RAIN_METHODS,
        rain_name,
        _parameters_of(configuration, RAIN, rain_name),
        rain_criterion,
    )
    omitted_section = _omitted_depth_section(outputs, rain_series, rain_durations)
    predicates_section = {
        "observed": _observed_thresholds(rain_observed_spans, surge_observed_spans, rain_series, surge_series),
        "simulated": {
            RAIN: write_criterion(rain_criterion),
            SURGE: write_criterion(surge_criterion),
        },
    }
    commensurability_section = _commensurability_section(
        outputs,
        rain_criterion,
        surge_criterion,
        configuration,
    )

    unique_fits = tuple(dict.fromkeys(fit_identifiers))
    return EventSetDocument(
        events=event_documents,
        record=record_id,
        fits=unique_fits,
        method=method_section,
        criterion=criterion_section,
        separations=separations_section,
        missing_data=missing_data_section,
        omitted_depth=omitted_section,
        rate=rate_section,
        predicates=predicates_section,
        commensurability=commensurability_section,
    )


def _assembled_variable_result(
    observed_record: ObservedRecordMerged,
    variable: str,
    name: str,
    has_candidates: bool,
    configuration: EventDefinitionConfiguration,
    side_selection: SideSelection,
    fits: ExceedanceFits,
    selection: SelectionArtifact | None,
    series: pd.Series,
    fit_identifiers: list[str],
    rate_section: dict[str, Any],
    exclusion_records: list[ExclusionRecord],
    selection_measures: dict[str, Mapping[str, MissingMeasure]],
) -> tuple[SelectionResult, Criterion]:
    """One variable's assembled selection result and its resolved criterion.

    A method carrying a candidate phase builds its level maps from the fits and the run's selection and runs its final
    selection through the variable's entry point, with only the inputs its registration declares. A method with no
    candidate phase is read from `selected_events` and rebuilt without being selected again.
    """
    registry = RAIN_METHODS if variable == RAIN else SURGE_METHODS
    if not has_candidates:
        payload = _selected_payload(observed_record, variable)
        rebuilt = _selection_from_payload(payload, variable, configuration, series)
        return rebuilt, payload.criterion

    parameters = _parameters_of(configuration, variable, name)
    if not isinstance(parameters, ReturnPeriodParameters):
        raise ValueError(
            f"method {name!r} registers a candidate phase and its parameters are a {type(parameters).__name__}: a "
            "candidate-phase method builds level maps from the shared return-period parameters"
        )
    keys = parameters.statistic_keys()
    return_periods = {key: parameters.return_period_for(key) for key in keys}
    selected_methods = _fit_method_selection(selection, variable, keys)
    maps = level_maps(fits.fits, selected_methods, keys, return_periods)
    declared = set(registry.inputs(name))
    calendar = _calendar_from_series(series, variable) if CALENDAR in declared else None
    level_inputs = maps.maps if LEVEL_MAPS in declared else None
    inputs = _selection_inputs(registry, name, calendar=calendar, level_maps=level_inputs)
    if variable == RAIN:
        chosen = select_rain_events(series, configuration, ASSEMBLED_PRODUCT, side_selection, **inputs)
    else:
        chosen = select_surge_events(series, configuration, ASSEMBLED_PRODUCT, side_selection, **inputs)
    fit_identifiers.extend(_fit_identifiers(maps))
    record = chosen.result.rate_record
    if record is not None:
        rate_section[variable] = _rate_entry(record, maps)
    exclusion_records.append(chosen.report.exclusions)
    selection_measures[variable] = chosen.report.measures
    return _kept_result(chosen, variable), chosen.result.criterion


def _selection_from_payload(
    payload: SelectedPayload,
    variable: str,
    configuration: EventDefinitionConfiguration,
    series: pd.Series,
) -> SelectionResult:
    """Rebuild one variable's selection result and resolved criterion from its merged selected payload, re-selecting nothing."""
    registry = RAIN_METHODS if variable == RAIN else SURGE_METHODS
    name = _method_name(configuration, variable, registry)
    parameters = _parameters_of(configuration, variable, name)
    durations = _variable_durations(registry, name, parameters, payload.criterion)
    spans = tuple(Event(entry.start, entry.end) for entry in payload.events)
    statistics = event_statistics(series, spans, durations, variable=variable, aggregation="mean")
    rows = tuple((entry.event_id, entry.start, entry.end) for entry in payload.events)
    definition = configuration.rain if variable == RAIN else configuration.surge
    return SelectionResult(
        method=name,
        parameters=parameters,
        separation=definition.separation,
        events=rows,
        statistics=statistics,
        criterion=payload.criterion,
    )


def _candidate_entry(candidate_set: object, variable: str, product: str) -> CandidateEntry:
    """One variable product's candidates-phase entry from the candidate set the registry's candidate callable returned."""
    if not isinstance(candidate_set, CandidateSet):
        raise ValueError(
            f"the {variable} candidate phase returned {candidate_set!r}, a {type(candidate_set).__name__}: it returns a "
            "CandidateSet"
        )
    events = tuple(
        EventEntry(
            event_id=event_identifier(variable, product, candidate.span.start),
            start=candidate.span.start,
            end=candidate.span.end,
            statistics=_vector_statistics(candidate.vector),
        )
        for candidate in candidate_set.candidates
    )
    return CandidateEntry(floor=candidate_set.floor, events=events)


def _event_entries(selection: Selection, variable: str) -> tuple[EventEntry, ...]:
    """The kept events of `selection`, in the selection's order, each with its span and statistic vector."""
    result = selection.result
    labels = result.statistics.events
    if len(labels) != len(result.events):
        raise ValueError(
            f"the {variable} selection states {len(result.events)} event(s) and {len(labels)} statistic label(s): one "
            "statistic label belongs to each event"
        )
    by_identifier: dict[str, EventEntry] = {}
    for position, (identifier, start, end) in enumerate(result.events):
        label = labels[position]
        statistics = _vector_statistics(result.statistics.vector(label))
        by_identifier[identifier] = EventEntry(
            event_id=identifier,
            start=start,
            end=end,
            statistics=statistics,
        )
    missing = [identifier for identifier in selection.kept if identifier not in by_identifier]
    if missing:
        raise ValueError(
            f"the {variable} selection keeps identifier(s) {missing!r} that name no event of its result: the kept "
            "events are the result's own events"
        )
    return tuple(by_identifier[identifier] for identifier in selection.kept)


def _kept_result(selection: Selection, variable: str) -> SelectionResult:
    """`selection`'s result narrowed to the events its exclusions keep, statistics included."""
    result = selection.result
    labels = result.statistics.events
    if len(labels) != len(result.events):
        raise ValueError(
            f"the {variable} selection states {len(result.events)} event(s) and {len(labels)} statistic label(s): one "
            "statistic label belongs to each event"
        )
    kept = set(selection.kept)
    rows: list[tuple[str, pd.Timestamp, pd.Timestamp]] = []
    kept_labels: list[object] = []
    for position, (identifier, start, end) in enumerate(result.events):
        if identifier in kept:
            rows.append((identifier, start, end))
            kept_labels.append(labels[position])
    keys = result.statistics.keys
    records = {(label, key): result.statistics.statistic(label, key) for label in kept_labels for key in keys}
    statistics = EventStatistics(
        variable=result.statistics.variable,
        aggregation=result.statistics.aggregation,
        keys=keys,
        events=tuple(kept_labels),
        records=records,
    )
    return SelectionResult(
        method=result.method,
        parameters=result.parameters,
        separation=result.separation,
        events=tuple(rows),
        statistics=statistics,
        criterion=result.criterion,
        covered_years=result.covered_years,
        realized_rate=result.realized_rate,
        rate_record=result.rate_record,
        method_record=result.method_record,
    )


def _combined_entry(record: CombinedEventRecord, identifier: str) -> CombinedEventEntry:
    """One paired, typed combined event of the per-source entry, from the combined-statistics record."""
    event = record.event
    return CombinedEventEntry(
        event_id=identifier,
        event_type=record.type.value,
        start=event.start,
        end=event.end,
        rain_events=event.rain_events,
        surge_events=event.surge_events,
        rain_statistics=_vector_statistics(record.rain_vector),
        surge_statistics=_vector_statistics(record.surge_vector),
        product=None,
    )


def _output_from_combined_entry(entry: CombinedEventEntry) -> _OutputEvent:
    """One assembled output event read from a merged combined-event entry of `observed_record.json`."""
    return _OutputEvent(
        identifier=entry.event_id,
        event_class=entry.event_type,
        start=entry.start,
        end=entry.end,
        product=entry.product,
        rain_events=entry.rain_events,
        surge_events=entry.surge_events,
        rain_statistics=_text_statistics(entry.rain_statistics),
        surge_statistics=_text_statistics(entry.surge_statistics),
    )


def _output_from_record(record: CombinedEventRecord) -> _OutputEvent:
    """One assembled output event from a combined-statistics record the composition paired and typed."""
    event = record.event
    return _OutputEvent(
        identifier=event.identifier,
        event_class=record.type.value,
        start=event.start,
        end=event.end,
        product=_product_from_members(event.rain_events, event.surge_events),
        rain_events=event.rain_events,
        surge_events=event.surge_events,
        rain_statistics=_vector_statistics(record.rain_vector),
        surge_statistics=_vector_statistics(record.surge_vector),
    )


def _event_statistics_map(output: _OutputEvent) -> dict[str, float | None]:
    """The event's published statistics map: each key as its segment, both variables prefixed on a combined event."""
    if output.event_class == RAIN:
        return {StatisticKey.parse(key).segment: value for key, value in output.rain_statistics.items()}
    if output.event_class == SURGE:
        return {StatisticKey.parse(key).segment: value for key, value in output.surge_statistics.items()}
    merged: dict[str, float | None] = {}
    for key, value in output.rain_statistics.items():
        merged[f"{RAIN}_{StatisticKey.parse(key).segment}"] = value
    for key, value in output.surge_statistics.items():
        merged[f"{SURGE}_{StatisticKey.parse(key).segment}"] = value
    return merged


def _separation_entry(definition: VariableDefinition) -> dict[str, object]:
    """One variable's separation and inactive level in the event set's record form."""
    return {
        "separation": _duration_text(definition.separation),
        "inactive_level": float(definition.inactive_level),
    }


def _missing_data_section(
    outputs: Sequence[_OutputEvent],
    rain_series: pd.Series,
    surge_series: pd.Series,
    rain_document: SeriesDocument,
    surge_document: SeriesDocument,
    configuration: EventDefinitionConfiguration,
    exclusions: Mapping[str, Mapping[str, object]],
    selection_measures: Mapping[str, Mapping[str, MissingMeasure]],
) -> dict[str, object]:
    """Each event's missing-data measure per variable, every selection's measures, and the exclusion record.

    `selections` is `{variable: {identifier: {missing_steps, span_steps, fraction}}}`: every event a variable's selection
    returned, the ones pairing or an exclusion dropped included, so the identifiers an exclusion can name are published.
    """
    measures: dict[str, dict[str, dict[str, object]]] = {}
    for output in outputs:
        per_variable: dict[str, dict[str, object]] = {}
        for variable, series, step, definition in (
            (RAIN, rain_series, rain_document.step, configuration.rain),
            (SURGE, surge_series, surge_document.step, configuration.surge),
        ):
            measure = missing_measure(series, step, output.start, output.end, definition.separation)
            per_variable[variable] = {
                "missing_steps": int(measure.missing_steps),
                "span_steps": int(measure.span_steps),
                "fraction": float(measure.fraction),
            }
        measures[output.identifier] = per_variable
    selections = {
        variable: {
            identifier: {
                "missing_steps": int(measure.missing_steps),
                "span_steps": int(measure.span_steps),
                "fraction": float(measure.fraction),
            }
            for identifier, measure in selection_measures.get(variable, {}).items()
        }
        for variable in (RAIN, SURGE)
    }
    return {"events": measures, "exclusions": dict(exclusions), "selections": selections}


def _per_source_measures(
    per_source_event_sets: PerSourceEventSets | None, variable: str
) -> Mapping[str, MissingMeasure]:
    """The measures of every event `variable`'s per-source selections returned, each product's entry merged.

    An identifier names its product, so no two products' measures share a key. A variable with a candidate phase has no
    selected entry, and a run read without the per-source document has none to merge.
    """
    merged: dict[str, MissingMeasure] = {}
    if per_source_event_sets is None:
        return merged
    entries = per_source_event_sets.rain if variable == RAIN else per_source_event_sets.surge
    for entry in entries.values():
        if isinstance(entry, SelectedEntry):
            merged.update(entry.measures)
    return merged


def _selection_scopes(
    pre_selection: PreSelectionDocument, rain_candidate: bool, surge_candidate: bool
) -> set[tuple[str, str]]:
    """The `(variable, product)` of every selection the run makes, which an exclusion identifier names one of.

    A variable selected per-source selects once on each product the pre-selection document holds; a variable with a
    candidate phase selects once in the assembled rule, on the merged record under `ASSEMBLED_PRODUCT`.
    """
    scopes: set[tuple[str, str]] = set()
    for variable, candidate, products in (
        (RAIN, rain_candidate, pre_selection.rain),
        (SURGE, surge_candidate, pre_selection.surge),
    ):
        if candidate:
            scopes.add((variable, ASSEMBLED_PRODUCT))
        else:
            scopes.update((variable, product) for product in products)
    return scopes


def _omitted_depth_section(
    outputs: Sequence[_OutputEvent], rain_series: pd.Series, rain_durations: Sequence[pd.Timedelta]
) -> dict[str, dict[str, float]]:
    """The rain depth each rain event's window reads beyond the event, per duration longer than the event.

    An event shorter than a duration records the window's depth minus the event's own total depth (zero where no rain
    outside the event enters the window); an event longer than a duration records none for it.
    """
    rain_outputs = tuple(output for output in outputs if output.event_class == RAIN or output.rain_events)
    if not rain_outputs:
        return {}
    spans = tuple(Event(output.start, output.end) for output in rain_outputs)
    statistics = event_statistics(rain_series, spans, rain_durations, variable=RAIN, aggregation="mean")
    omitted: dict[str, dict[str, float]] = {}
    for output in rain_outputs:
        per_duration: dict[str, float] = {}
        seen_durations: set[pd.Timedelta] = set()
        for key in statistics.keys:
            if key.name not in (WINDOW_DEPTH, WINDOW_MEAN) or key.duration is None:
                continue
            if key.duration in seen_durations:
                continue
            value = statistics.omitted_depth(output.start, key)
            if value is None:
                continue
            seen_durations.add(key.duration)
            per_duration[_duration_text(key.duration)] = float(value)
        omitted[output.identifier] = per_duration
    return omitted


def _observed_thresholds(
    rain_spans: Sequence[tuple[pd.Timestamp, pd.Timestamp]],
    surge_spans: Sequence[tuple[pd.Timestamp, pd.Timestamp]],
    rain_series: pd.Series,
    surge_series: pd.Series,
) -> dict[str, float | None]:
    """The observed-side thresholds: the smallest selected rain depth and the smallest selected surge peak."""
    depths = [value for start, end in rain_spans if (value := _rain_depth(rain_series, start, end)) is not None]
    peaks = [value for start, end in surge_spans if (value := _surge_peak(surge_series, start, end)) is not None]
    if depths and peaks:
        thresholds = event_thresholds(
            pd.DataFrame({"surge_peak_ft": peaks}),
            pd.DataFrame({"precip_depth_mm": depths}),
        )
        return {"surge_peak_ft": thresholds.surge_peak_ft, "rain_depth_mm": thresholds.rain_depth_mm}
    return {
        "surge_peak_ft": float(min(peaks)) if peaks else None,
        "rain_depth_mm": float(min(depths)) if depths else None,
    }


def _commensurability_section(
    outputs: Sequence[_OutputEvent],
    rain_criterion: Criterion,
    surge_criterion: Criterion,
    configuration: EventDefinitionConfiguration,
) -> dict[str, object]:
    """The published commensurability result over the event set's observed events, with no generated population yet."""
    observed: list[ObservedEvent] = []
    for output in outputs:
        observed.append(
            ObservedEvent(
                identifier=output.identifier,
                label=EventType(output.event_class),
                vectors=EventVectors(
                    rain=_parsed_vector(output.rain_statistics),
                    surge=_parsed_vector(output.surge_statistics),
                ),
            )
        )
    result = commensurability_test(
        observed,
        (),
        rain_criterion=rain_criterion,
        surge_criterion=surge_criterion,
        unmodelled={
            RAIN: DurationCriteria(rain_criterion),
            SURGE: DurationCriteria(surge_criterion),
        },
        configuration=configuration,
    )
    matrix = result.matrix
    return {
        "matrix": {
            str(row): {str(column): int(matrix.loc[row, column]) for column in matrix.columns} for row in matrix.index
        },
        "intervals": {
            getattr(member, "value", str(member)): (
                None
                if interval is None
                else {
                    "successes": int(interval.successes),
                    "trials": int(interval.trials),
                    "proportion": float(interval.proportion),
                    "lower": float(interval.lower),
                    "upper": float(interval.upper),
                }
            )
            for member, interval in result.intervals.items()
        },
        "criterion_failure_fraction": result.criterion_failure_fraction,
        "criterion_failure_reason": (
            CRITERION_FAILURE_ABSENT_REASON if result.criterion_failure_fraction is None else None
        ),
        "unmodelled_duration_count": int(result.unmodelled_duration_count),
        "undefined_entry_count": int(result.undefined_entry_count),
        "interval_route": result.interval_route,
        "confidence_level": float(result.confidence_level),
        "unmodelled_count_route": result.unmodelled_count_route,
    }


def _rate_entry(record: RateRecord, level_maps_result: LevelMaps) -> dict[str, object]:
    """One multi-duration variable's realized-rate record in the event set's plain form, with its band state."""
    return {
        "realized_rate": float(record.realized_rate),
        "candidate_events_per_year": float(record.candidate_events_per_year),
        "statistics": [str(key) for key in record.statistics],
        "levels": {str(key): float(value) for key, value in record.levels.items()},
        "additions": {str(key): int(value) for key, value in record.additions.items()},
        "band": [float(record.band[0]), float(record.band[1])],
        "band_state": level_maps_result.band,
        "rejected_replicates": int(level_maps_result.rejected),
        "fits_identity": _jsonable(record.fits_identity),
    }


def _fit_identifiers(level_maps_result: LevelMaps) -> list[str]:
    """The identifiers of the fits the point level map read, in its own order."""
    identity = level_maps_result.maps[0].fits_identity
    identifiers: list[str] = []
    items: Sequence[object]
    if isinstance(identity, Mapping):
        items = tuple(identity.values())
    elif isinstance(identity, Sequence) and not isinstance(identity, str | bytes):
        items = tuple(identity)
    else:
        items = (identity,)
    for item in items:
        if isinstance(item, Sequence) and not isinstance(item, str | bytes) and len(item) == 2:
            identifier = item[1]
        else:
            identifier = item
        text = str(identifier)
        if text not in identifiers:
            identifiers.append(text)
    return identifiers


def _fit_method_selection(
    selection: SelectionArtifact | Mapping[object, object] | None,
    variable: str,
    keys: Sequence[StatisticKey],
) -> dict[StatisticKey, str] | None:
    """The fit method per statistic the run's selection names, as `level_maps` reads it, or `None` where it names none.

    A selection artifact's frequency table is read for each statistic; a mapping already keyed by `StatisticKey` with
    method text is passed through unchanged. A frequency entry with no method is omitted, leaving the level reader's
    single-fit choice and its totality check in place.
    """
    if selection is None:
        return None
    if isinstance(selection, Mapping):
        if all(isinstance(key, StatisticKey) for key in selection):
            return {key: str(value) for key, value in selection.items() if isinstance(key, StatisticKey)}
        direct = {key: _frequency_method(_frequency_choice_in_mapping(selection, variable, key)) for key in keys}
        return {key: method for key, method in direct.items() if method is not None}
    direct = {key: _frequency_method(_frequency_choice_from_artifact(selection, variable, key)) for key in keys}
    return {key: method for key, method in direct.items() if method is not None}


def _frequency_choice_from_artifact(selection: object, variable: str, key: StatisticKey) -> object | None:
    """The selection artifact's frequency choice for `key`, looked up under the prefixed and plain statistic segments."""
    for statistic_segment in _statistic_segments(variable, key):
        choice = selection.frequency_selection(statistic_segment, _duration_segment(key))  # type: ignore[attr-defined]
        if choice is not None:
            return choice
    return None


def _frequency_choice_in_mapping(selection: Mapping[object, object], variable: str, key: StatisticKey) -> object | None:
    """The frequency choice for `key` in a plain frequency mapping keyed by `(statistic, duration)`."""
    for statistic_segment in _statistic_segments(variable, key):
        choice = selection.get((statistic_segment, _duration_segment(key)))
        if choice is not None:
            return choice
    return None


def _statistic_segments(variable: str, key: StatisticKey) -> tuple[str, str]:
    """The statistic segment spellings a frequency table may key `key` by: variable-prefixed and plain."""
    return (f"{variable}_{key.name}", key.name)


def _duration_segment(key: StatisticKey) -> str:
    """The frequency table's duration segment for `key`: its duration text, or `step` for the one-step statistic."""
    if key.duration is None:
        return "step"
    _, separator, duration = str(key).partition("@")
    return duration if separator else _duration_text(key.duration)


def _frequency_method(choice: object | None) -> str | None:
    """The fit method `choice` names, with the selection's hyphen spelling mapped to the artifact's underscore one."""
    if choice is None:
        return None
    method = choice.get("method") if isinstance(choice, Mapping) else getattr(choice, "method", None)  # type: ignore[attr-defined]
    if method is None:
        return None
    return str(method).replace("-", "_")


def _variable_durations(
    registry: object,
    name: str,
    parameters: object,
    criterion: Criterion,
) -> tuple[pd.Timedelta, ...]:
    """Every duration the variable's method declares and its criterion reads, in the order first met."""
    durations: list[pd.Timedelta] = []
    for key in _criterion_keys(criterion):
        if key.duration is not None and key.duration not in durations:
            durations.append(key.duration)
    reader = registry.statistics(name)  # type: ignore[attr-defined]
    for key in reader(parameters):
        if key.duration is not None and key.duration not in durations:
            durations.append(key.duration)
    return tuple(durations)


def _criterion_durations(*criteria: Criterion) -> tuple[pd.Timedelta, ...]:
    """The distinct durations the given criteria read, in the order first met."""
    durations: list[pd.Timedelta] = []
    for criterion in criteria:
        for key in _criterion_keys(criterion):
            if key.duration is not None and key.duration not in durations:
                durations.append(key.duration)
    return tuple(durations)


def _criterion_keys(criterion: Criterion) -> tuple[StatisticKey, ...]:
    """Every statistic `criterion` reads, in its own order and without repeats."""
    if isinstance(criterion, Pair):
        return (criterion.statistic,)
    keys: list[StatisticKey] = []
    for member in criterion.members:
        for key in _criterion_keys(member):
            if key not in keys:
                keys.append(key)
    return tuple(keys)


def _selection_inputs(
    registry: object,
    name: str,
    *,
    calendar: pd.Series | None = None,
    level_maps: object | None = None,
) -> dict[str, object]:
    """The inputs a method declares besides its parameters, refusing a declared input its caller did not supply."""
    declared = set(registry.inputs(name))  # type: ignore[attr-defined]
    supplied: dict[str, object] = {}
    if CALENDAR in declared:
        if calendar is None:
            raise ValueError(
                f"method {name!r} declares input {CALENDAR!r} and no calendar was supplied: the covered-day calendar "
                "is what its covered years are counted over"
            )
        supplied[CALENDAR] = calendar
    if LEVEL_MAPS in declared:
        if level_maps is None:
            raise ValueError(
                f"method {name!r} declares input {LEVEL_MAPS!r} and no level maps were supplied: the method resolves "
                "its criterion from fitted levels"
            )
        supplied[LEVEL_MAPS] = level_maps
    return supplied


def _refuse_pre_refactor_candidate_phase(name: str, registry: object, side_selection: SideSelection) -> None:
    """Refuse a run asking the pre-refactor side of a method that has no pair."""
    if registry.pair(name) is None and side_selection.default_side == PRE_REFACTOR:  # type: ignore[attr-defined]
        raise NoPreRefactorSideError(
            f"method {name!r} has no pre-refactor side: it has no legacy function to reproduce, so the run's "
            "pre-refactor side names a method this variable offers no legacy form of"
        )


def _method_name(configuration: EventDefinitionConfiguration, variable: str, registry: object) -> str:
    """The method name `configuration` gives `variable`, refusing an unnamed or unregistered method."""
    name = configuration.rain_method if variable == RAIN else configuration.surge_method
    if name is None:
        raise UnknownMethodError(
            f"the configuration names no {variable} method: a run selects through the name its `{variable}.method` key "
            "states, and a configuration that states none leaves no method to look up"
        )
    registry.method(name)  # type: ignore[attr-defined]
    return name


def _has_candidate_phase(registry: object, name: str) -> bool:
    """Whether method `name`'s registry entry carries a candidate-phase callable."""
    return registry.candidates(name) is not None  # type: ignore[attr-defined]


def _parameters_of(configuration: EventDefinitionConfiguration, variable: str, name: str) -> object:
    """The parameter object `configuration` read for `variable`'s method `name`."""
    tables = configuration.rain_method_parameters if variable == RAIN else configuration.surge_method_parameters
    try:
        return tables[name]
    except KeyError as error:
        raise ConfigurationError(
            f"the configuration holds no table for the {variable} method {name!r}: its parameters are read from the "
            f"`{variable}.methods.{name}` table, and the tables it holds are "
            f"{', '.join(repr(held) for held in tables) or 'none'}"
        ) from error


def _side_of(registry: object, name: str, side_selection: SideSelection) -> str:
    """The side selection in force for method `name`, `current` where the method has no registered pair."""
    pair = registry.pair(name)  # type: ignore[attr-defined]
    if pair is None:
        return CURRENT
    return side_for(pair, side_selection)


def _selected_payload(observed_record: ObservedRecordMerged, variable: str) -> SelectedPayload:
    """The observed record's merged selected payload for `variable`, refused when absent naming the field."""
    if variable not in observed_record.selected_events:
        raise ValueError(
            f"observed_record.selected_events carries no {variable!r} payload: a variable whose method has no candidate "
            "phase is selected per-source, and its resolved criterion and events are read from this field"
        )
    return observed_record.selected_events[variable]


def _series_of(document: SeriesDocument, variable: str, product: str) -> pd.Series:
    """`document` as its `pandas.Series`, refusing a value that is no series document."""
    if not isinstance(document, SeriesDocument):
        raise ValueError(
            f"the {variable} series of product {product!r} is a {type(document).__name__}: it is a SeriesDocument"
        )
    return document.to_series()


def _calendar_from_dates(days: Sequence[object]) -> pd.Series:
    """A covered-day calendar over `days`, each day marked covered."""
    index = pd.DatetimeIndex([pd.Timestamp(day) for day in days])
    return pd.Series(True, index=index, dtype=bool, name="covered")


def _calendar_from_series(series: pd.Series, variable: str) -> pd.Series:
    """The covered-day calendar of `series`: a day covered when a row holds a reading for the variable."""
    if series.empty:
        raise ValueError(
            f"the {variable} series holds no row: a product with no rows has no span, so its calendar cannot be built"
        )
    return product_calendar(series.to_frame(variable), (variable,))


def _vector_statistics(vector: Mapping[StatisticKey, float | None]) -> dict[str, float | None]:
    """A statistic vector keyed by `StatisticKey` as the text-keyed mapping a source document states."""
    return {str(key): (None if value is None else float(value)) for key, value in vector.items()}


def _text_statistics(statistics: Mapping[str, float | None]) -> dict[str, float | None]:
    """A source document's statistic mapping copied with every value a float or `None`."""
    return {str(key): (None if value is None else float(value)) for key, value in statistics.items()}


def _parsed_vector(statistics: Mapping[str, float | None]) -> dict[StatisticKey, float | None]:
    """A text-keyed statistic mapping parsed into the `StatisticKey` vector a criterion is evaluated over."""
    parsed: dict[StatisticKey, float | None] = {}
    for name, value in statistics.items():
        try:
            key = StatisticKey.parse(name)
        except ValueError:
            continue
        parsed[key] = None if value is None else float(value)
    return parsed


def _product_from_members(rain_events: Sequence[str], surge_events: Sequence[str]) -> str | None:
    """The product the member event identifiers name, read as `<variable>:<product>:<start>`."""
    for identifier in (*rain_events, *surge_events):
        parts = identifier.split(":", 2)
        if len(parts) == 3 and parts[0] in (RAIN, SURGE) and parts[1]:
            return parts[1]
    return None


def _rain_depth(series: pd.Series, start: pd.Timestamp, end: pd.Timestamp) -> float | None:
    """The total of the readings `series` holds over `[start, end)`, or `None` where it holds none."""
    readings = series[(series.index >= start) & (series.index < end)].dropna()
    if readings.empty:
        return None
    return math.fsum(float(value) for value in readings.to_numpy())


def _surge_peak(series: pd.Series, start: pd.Timestamp, end: pd.Timestamp) -> float | None:
    """The largest reading `series` holds over `[start, end)`, or `None` where it holds none."""
    readings = series[(series.index >= start) & (series.index < end)].dropna()
    if readings.empty:
        return None
    return float(readings.max())


def _collect_exclusions(records: Sequence[ExclusionRecord]) -> dict[str, dict[str, object]]:
    """The exclusion record of every selection that ran, keyed by excluded identifier."""
    collected: dict[str, dict[str, object]] = {}
    for record in records:
        for identifier in record:
            collected[identifier] = {
                "reason": record.reason(identifier),
                "undefined": [str(key) for key in record.undefined(identifier)],
            }
    return collected


def _duration_text(duration: pd.Timedelta) -> str:
    """`duration` in the largest unit its integer nanosecond count is a whole multiple of."""
    nanoseconds = int(duration.value)
    for unit, size in (
        ("h", 3_600_000_000_000),
        ("min", 60_000_000_000),
        ("s", 1_000_000_000),
        ("ms", 1_000_000),
        ("us", 1_000),
    ):
        if nanoseconds % size == 0:
            return f"{nanoseconds // size}{unit}"
    return f"{nanoseconds}ns"


def _disambiguate_identifier(identifier: str, surge_product: str, taken: Mapping[str, object]) -> str:
    """`identifier` with `surge_product` appended until it names no event already taken."""
    candidate = f"{identifier}:{surge_product}"
    suffix = 1
    while candidate in taken:
        candidate = f"{identifier}:{surge_product}:{suffix}"
        suffix += 1
    return candidate


def _jsonable(value: object) -> object:
    """`value` as plain JSON-serializable data: mappings as objects, sequences as lists, other values by text."""
    if isinstance(value, Mapping):
        return {str(key): _jsonable(item) for key, item in value.items()}
    if isinstance(value, Sequence) and not isinstance(value, str | bytes | bytearray):
        return [_jsonable(item) for item in value]
    if isinstance(value, str | int | float | bool) or value is None:
        return value
    return str(value)


def _require_pre_selection(pre_selection: object) -> None:
    """Refuse a value that is not a `PreSelectionDocument`."""
    if not isinstance(pre_selection, PreSelectionDocument):
        raise ValueError(
            f"pre_selection {pre_selection!r} is a {type(pre_selection).__name__}: it is the PreSelectionDocument read "
            "from pre_selection.json"
        )


def _require_configuration(configuration: object) -> None:
    """Refuse a value that is not an `EventDefinitionConfiguration`."""
    if not isinstance(configuration, EventDefinitionConfiguration):
        raise ValueError(
            f"configuration {configuration!r} is a {type(configuration).__name__}: it is the event-definition "
            "configuration the run read"
        )


def _require_side_selection(side_selection: object) -> None:
    """Refuse a value that is not a `SideSelection`."""
    if not isinstance(side_selection, SideSelection):
        raise ValueError(
            f"side_selection {side_selection!r} is a {type(side_selection).__name__}: it is the run's SideSelection"
        )
