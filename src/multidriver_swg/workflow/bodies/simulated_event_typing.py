"""The `simulated_event_typing` row's body: type each assigned simulated event by the observed criteria.

The row reads `event_set.json`, `per_source_event_sets.json`, `event_slots.json`, `synthesis_statistics.nc` and
`accepted_marginals.json`, and writes `simulated_labels.json` and `commensurability.json` (DR-7).

THE CRITERIA. The observed events were selected with two resolved criteria, one per variable. They are the criteria
the event set publishes in its `criterion` section, and the criteria the per-source selections of
`per_source_event_sets.json` state on their selected-phase entries; a variable whose method carries a candidate phase
states its criterion in the event set alone (the per-source entries of a candidate-phase method carry no criterion).
Where both documents state a variable's criterion they must state the same one, and where neither does the row is
refused naming both files: the criteria are what both populations are typed by, so an ambiguous or absent one is no
label at all.

THE SIMULATED EVENTS. The assigned slots are the rows of `event_slots.json` (`read_slot_table`), each keyed by its
event type, year and event number (`timeseries_synthesis.orchestrator.slot_key`). `synthesis_statistics.nc` holds one
row per evaluated candidate; its `assigned` rows are the simulated events, keyed by `emission_identity`, and a
`{statistic}__realized` column carries each modelled statistic's value. The modelled statistics of a slot's class are
the accepted statistic names of that class in `accepted_marginals.json` (`classes[class].accepted`), which is also
what resolves a statistic name into its variable and `StatisticKey`: an unprefixed name belongs to the variable of a
rain or surge class, a `rain_`/`surge_` prefixed name to that prefix's variable (a combined event carries both
variables' statistics). A published name that states no statistic key enters no vector. The assigned rows and the
slot table must name the same slots: an assigned row naming a slot the table does not hold and a slot the statistics
hold no assigned row for are each refused by its key.

THE TYPING. The row calls the selected side of the method pair `combined-event-identification.simulated-type` with a
table of the class's simulated events and a `TypingBasis` carrying the two resolved criteria and the column-to-key
maps of each variable; each criterion key the class's statistics do not carry is given a column of its own (a missing
value), so a verdict never reads one variable's statistic as another's. The label of each event is the pair function's
`event_type`: a word outside the three event classes is `none` (the event reached neither criterion), which is a
published label (`simulated_labels.json` holds one entry per assigned slot, in the slot table's order, as
`simulated_labels.write_simulated_labels` writes it). The pre-refactor side of the pair types a table carrying the
legacy `precip_depth_mm` and `surge_peak_ft` columns against thresholds read off observed event tables, where a
simulated event carries the modelled statistic names of its class, so a run selecting that side is refused naming the
pair and the reason.

THE COMMENSURABILITY EVIDENCE. The observed population is the event set's events, each typed with the observed label
the event set gives it and its statistic vectors under the same two criteria; the simulated population is the assigned
events' vectors. `commensurability_test` computes the agreement over the observed events, the intervals, and apart
from them the simulated criterion-failure fraction, and the row writes the result through
`simulated_labels.write_commensurability`. The test reads its interval route, confidence level and unmodelled-count
route from the run's event definition, which the owning system reads through its one reader
`event_frequency_assessment.checkpoint.read_event_definitions` (the same configuration the pre-run check and the
event rows read); the run-start record carries it beside the row's own declared settings.

An upstream stub writes a zero-byte input file. The body treats a zero-byte declared input as an upstream row that
computed nothing, writes its declared outputs empty and returns no `SeedOrigin`, so a stub-graph run does not stop at
this row. The typing draws nothing: the interval routes are deterministic and no statistic is sampled, so the body
returns no `SeedOrigin`.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, cast

import pandas as pd

from multidriver_swg.combined_event_identification.commensurability import (
    DurationCriteria,
    EventVectors,
    ObservedEvent,
    commensurability_test,
)
from multidriver_swg.combined_event_identification.configuration import RAIN, SURGE
from multidriver_swg.combined_event_identification.criterion import (
    AllOf,
    AnyOf,
    Pair,
    read_criterion,
    write_criterion,
)
from multidriver_swg.combined_event_identification.event_set import EventSetDocument, read_event_set
from multidriver_swg.combined_event_identification.pairing import EventType
from multidriver_swg.combined_event_identification.predicates import TypingBasis
from multidriver_swg.combined_event_identification.simulated_labels import (
    NONE,
    SIMULATED_LABEL_WORDS,
    write_commensurability,
    write_simulated_labels,
)
from multidriver_swg.combined_event_identification.source_documents import (
    PerSourceEventSets,
    SelectedEntry,
    read_per_source_event_sets,
)
from multidriver_swg.combined_event_identification.statistics import StatisticKey
from multidriver_swg.event_frequency_assessment.checkpoint import read_event_definitions
from multidriver_swg.event_occurrence_modelling.slot_files import read_slot_table
from multidriver_swg.pairs import CURRENT
from multidriver_swg.run_configuration.seed_propagation import SeedOrigin
from multidriver_swg.timeseries_synthesis.candidate_table import ASSIGNED
from multidriver_swg.timeseries_synthesis.orchestrator import slot_key
from multidriver_swg.timeseries_synthesis.output_files import read_statistics
from multidriver_swg.workflow.bodies.settings import DeclaredSettings, declared_settings
from multidriver_swg.workflow.graph import rule_named
from multidriver_swg.workflow.run_start import RUN_START_FILE, read_run_start
from multidriver_swg.workflow.stubs import write_stub_outputs

if TYPE_CHECKING:
    from multidriver_swg.workflow.rule_bodies import RuleContext

EVENT_SET_FILE = "event_set.json"
PER_SOURCE_EVENT_SETS_FILE = "per_source_event_sets.json"
EVENT_SLOTS_FILE = "event_slots.json"
SYNTHESIS_STATISTICS_FILE = "synthesis_statistics.nc"
ACCEPTED_MARGINALS_FILE = "accepted_marginals.json"
SIMULATED_LABELS_FILE = "simulated_labels.json"
COMMENSURABILITY_FILE = "commensurability.json"

SIMULATED_TYPE_PAIR = "combined-event-identification.simulated-type"

# The suffix the statistics table files a realized modelled statistic under, and the outcome an assigned row states.
_REALIZED_SUFFIX = "__realized"
_ABSENT_PREFIX = "__absent_"

Criterion = Pair | AnyOf | AllOf


class SimulatedTypingRowError(ValueError):
    """A `simulated_event_typing` row whose inputs, settings or selected pair side it cannot honour."""


def _row_paths(context: RuleContext) -> tuple[dict[str, Path], dict[str, Path]]:
    """The row's declared inputs and outputs keyed by their declared names."""
    row = rule_named(context.rule_name)
    inputs = dict(zip(row.reads, context.inputs, strict=True))
    outputs = dict(zip(row.outputs, context.outputs, strict=True))
    return inputs, outputs


def _upstream_is_stub(inputs: Mapping[str, Path]) -> bool:
    """Whether any declared input is a zero-byte file an upstream stub left."""
    return any(Path(path).stat().st_size == 0 for path in inputs.values())


def _read_accepted_statistics(path: Path) -> dict[str, tuple[str, ...]]:
    """Each event class's accepted modelled statistic names, in the order `accepted_marginals.json` states them.

    `classes[class].accepted` is the table the accepted marginals state per event class; the names are the statistics
    the synthesis modelled for that class, which are the statistic names a simulated event of the class carries.
    """
    try:
        document = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
        raise SimulatedTypingRowError(f"accepted_marginals {str(path)!r} cannot be read as JSON: {error}") from error
    classes = document.get("classes") if isinstance(document, Mapping) else None
    if not isinstance(classes, Mapping):
        raise SimulatedTypingRowError(
            f"accepted_marginals {str(path)!r} holds no 'classes' table: it is one object of that name keyed by "
            "event class"
        )
    accepted: dict[str, tuple[str, ...]] = {}
    for event_class, entry in classes.items():
        chosen = entry.get("accepted") if isinstance(entry, Mapping) else None
        if not isinstance(chosen, Mapping):
            raise SimulatedTypingRowError(
                f"accepted_marginals {str(path)!r} class {event_class!r} holds no 'accepted' table: it maps each "
                "modelled statistic to its accepted fit"
            )
        accepted[event_class] = tuple(chosen)
    return accepted


def _statistic_key_and_variable(name: str, event_class: str) -> tuple[str | None, StatisticKey | None]:
    """The variable and `StatisticKey` a published statistic name states, or `(None, None)` for another name.

    A name prefixed with its variable (`rain_window_depth_24h`, `surge_peak`) states that variable; an unprefixed name
    (`window_depth_24h`, `peak`) states `event_class`'s variable when that class is rain or surge. A combined event's
    statistics are prefixed, so an unprefixed name of a combined class states no variable.
    """
    candidates: list[tuple[str, str | None]] = [(name, None)]
    for variable in (RAIN, SURGE):
        prefix = f"{variable}_"
        if name.startswith(prefix):
            candidates.append((name[len(prefix) :], variable))
    for text, prefix_variable in candidates:
        for parser in (StatisticKey.from_segment, StatisticKey.parse):
            try:
                key = parser(text)
            except ValueError:
                continue
            variable = prefix_variable
            if variable is None and event_class in (RAIN, SURGE):
                variable = event_class
            return variable, key
    return None, None


def _vectors(
    statistics: Mapping[str, float | None], event_class: str
) -> tuple[dict[StatisticKey, float | None], dict[StatisticKey, float | None]]:
    """One event's rain and surge statistic vectors from its published statistic names and values."""
    rain: dict[StatisticKey, float | None] = {}
    surge: dict[StatisticKey, float | None] = {}
    for name, value in statistics.items():
        variable, key = _statistic_key_and_variable(name, event_class)
        if key is None or variable is None:
            continue
        vector = rain if variable == RAIN else surge
        vector[key] = None if value is None else float(value)
    return rain, surge


def _criterion_keys(criterion: Criterion) -> list[StatisticKey]:
    """Every statistic key a criterion reads, in its own order and without repeats."""
    if isinstance(criterion, Pair):
        return [criterion.statistic]
    found: list[StatisticKey] = []
    for member in criterion.members:
        for key in _criterion_keys(member):
            if key not in found:
                found.append(key)
    return found


def _event_set_criteria(document: EventSetDocument) -> dict[str, Criterion]:
    """The resolved per-variable criteria `event_set.json`'s `criterion` section states, empty when it states none."""
    section = document.criterion
    if not section:
        return {}
    missing = [variable for variable in (RAIN, SURGE) if variable not in section]
    if missing:
        raise SimulatedTypingRowError(
            f"event_set.json criterion section holds no {', '.join(missing)} entry: it holds {sorted(section)}"
        )
    return {
        variable: read_criterion(section[variable], path=f"event_set.criterion.{variable}")
        for variable in (RAIN, SURGE)
    }


def _per_source_criteria(document: PerSourceEventSets) -> dict[str, Criterion]:
    """The resolved criterion each variable's selected-phase per-source entries state, where they state one.

    Every selected-phase entry of one variable states the criterion its events were selected with; two products whose
    criteria disagree are refused naming both, and a variable whose entries are all candidate-phase states none here
    (its criterion is the one the event set publishes).
    """
    found: dict[str, Criterion] = {}
    for variable in (RAIN, SURGE):
        entries = document.rain if variable == RAIN else document.surge
        chosen: tuple[str, Criterion] | None = None
        for product, entry in entries.items():
            if not isinstance(entry, SelectedEntry):
                continue
            if chosen is None:
                chosen = (product, entry.criterion)
                continue
            if write_criterion(entry.criterion) != write_criterion(chosen[1]):
                raise SimulatedTypingRowError(
                    f"per_source_event_sets.json states two {variable} criteria: product {chosen[0]!r} states "
                    f"{write_criterion(chosen[1])!r} and product {product!r} states {write_criterion(entry.criterion)!r}"
                )
        if chosen is not None:
            found[variable] = chosen[1]
    return found


def _observed_criteria(document: EventSetDocument, per_source: PerSourceEventSets) -> tuple[Criterion, Criterion]:
    """The rain and surge criteria the observed events were selected with, resolved from the two documents that state them."""
    in_event_set = _event_set_criteria(document)
    in_per_source = _per_source_criteria(per_source)
    chosen: dict[str, Criterion] = {}
    for variable in (RAIN, SURGE):
        stated = in_event_set.get(variable)
        selected = in_per_source.get(variable)
        if stated is None and selected is None:
            raise SimulatedTypingRowError(
                f"neither event_set.json's criterion section nor per_source_event_sets.json states the {variable} "
                "criterion the observed events were selected with"
            )
        if stated is not None and selected is not None and write_criterion(stated) != write_criterion(selected):
            raise SimulatedTypingRowError(
                f"event_set.json states the {variable} criterion {write_criterion(stated)!r} and "
                f"per_source_event_sets.json states {write_criterion(selected)!r}: the observed events were selected "
                "with one criterion, and the two documents disagree"
            )
        if stated is not None:
            chosen[variable] = stated
        else:
            assert selected is not None
            chosen[variable] = selected
    return chosen[RAIN], chosen[SURGE]


def _observed_population(document: EventSetDocument) -> tuple[ObservedEvent, ...]:
    """The event set's observed events, each with its observed label and its two statistic vectors."""
    population: list[ObservedEvent] = []
    for event in document.events:
        try:
            label = EventType(event.event_class)
        except ValueError as error:
            raise SimulatedTypingRowError(
                f"event_set.json event {event.identifier!r} states class {event.event_class!r}: an observed event is "
                f"one of {', '.join(member.value for member in EventType)}"
            ) from error
        rain, surge = _vectors(event.statistics, event.event_class)
        population.append(
            ObservedEvent(identifier=event.identifier, label=label, vectors=EventVectors(rain=rain, surge=surge))
        )
    return tuple(population)


def _slot_classes(path: Path) -> dict[str, str]:
    """Each assigned slot's key mapped to its event class, in slot-table order, refusing a repeated key."""
    frame = read_slot_table(path)
    classes: dict[str, str] = {}
    for record in frame.to_dict("records"):
        key = slot_key(record)
        if key in classes:
            raise SimulatedTypingRowError(f"event_slots.json repeats the slot key {key!r}")
        classes[key] = str(record["event_type"])
    return classes


def _assigned_statistics(path: Path) -> dict[str, dict[str, float | None]]:
    """Each assigned row's realized statistic values by modelled statistic name, keyed by its `emission_identity`."""
    frame = read_statistics(path).frame
    realized = {
        str(column)[: -len(_REALIZED_SUFFIX)]: str(column)
        for column in frame.columns
        if str(column).endswith(_REALIZED_SUFFIX)
    }
    assigned: dict[str, dict[str, float | None]] = {}
    for position, (_, row) in enumerate(frame.iterrows()):
        if str(row.get("candidate_outcome")) != ASSIGNED:
            continue
        raw_key = row.get("emission_identity")
        if not isinstance(raw_key, str) or not raw_key.strip():
            raise SimulatedTypingRowError(
                f"synthesis_statistics.nc assigned row {position} states no emission_identity: an assigned row names "
                "the slot it fills"
            )
        if raw_key in assigned:
            raise SimulatedTypingRowError(
                f"synthesis_statistics.nc holds two assigned rows for the slot key {raw_key!r}: one slot is one "
                "simulated event"
            )
        values: dict[str, float | None] = {}
        for name, column in realized.items():
            value = row[column]
            if value is None or pd.isna(value):
                values[name] = None
            else:
                values[name] = float(value)
        assigned[raw_key] = values
    return assigned


def _reconcile_slots(slots: Mapping[str, str], assigned: Mapping[str, dict[str, float | None]]) -> None:
    """Refuse an assigned row no slot names and a slot the statistics hold no assigned row for, each by its key."""
    unknown = sorted(set(assigned) - set(slots))
    if unknown:
        raise SimulatedTypingRowError(
            f"synthesis_statistics.nc holds assigned row(s) for the slot key(s) {', '.join(map(repr, unknown))}, "
            "which event_slots.json does not hold"
        )
    missing = [key for key in slots if key not in assigned]
    if missing:
        raise SimulatedTypingRowError(
            f"synthesis_statistics.nc holds no assigned row for the slot key(s) {', '.join(map(repr, missing))} of "
            "event_slots.json"
        )


def _statistics_columns(
    event_class: str, statistics: Sequence[str], rain_criterion: Criterion, surge_criterion: Criterion
) -> tuple[dict[str, StatisticKey], dict[str, StatisticKey]]:
    """The column-to-key maps of the two variables for one class's simulated events.

    A criterion key no statistic of the class states gets a column of its own (a missing value), so the criterion's
    verdict reads it as unevaluated rather than as another variable's value of the same statistic name.
    """
    rain_columns: dict[str, StatisticKey] = {}
    surge_columns: dict[str, StatisticKey] = {}
    for name in statistics:
        variable, key = _statistic_key_and_variable(name, event_class)
        if key is None or variable is None:
            continue
        (rain_columns if variable == RAIN else surge_columns)[name] = key
    for variable, columns, criterion in (
        (RAIN, rain_columns, rain_criterion),
        (SURGE, surge_columns, surge_criterion),
    ):
        present = set(columns.values())
        for key in _criterion_keys(criterion):
            if key in present:
                continue
            column = f"{_ABSENT_PREFIX}{variable}_{key.segment}"
            while column in columns:
                column = f"_{column}"
            columns[column] = key
            present.add(key)
    return rain_columns, surge_columns


def _label_word(value: object, key: str) -> str:
    """The published label `value`, `none` for an event typed by neither criterion, refused otherwise."""
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return NONE
    word = str(value)
    if word not in SIMULATED_LABEL_WORDS:
        raise SimulatedTypingRowError(
            f"the simulated-type function typed slot {key!r} as {word!r}: a simulated label is one of "
            f"{', '.join(SIMULATED_LABEL_WORDS)}"
        )
    return word


def _type_class(
    typing_function: Callable[[pd.DataFrame, TypingBasis], pd.DataFrame],
    event_class: str,
    keys: Sequence[str],
    assigned: Mapping[str, Mapping[str, float | None]],
    statistics: Sequence[str],
    rain_criterion: Criterion,
    surge_criterion: Criterion,
) -> dict[str, str]:
    """Type the simulated events of one event class through the selected simulated-type side, keyed by slot key."""
    rain_columns, surge_columns = _statistics_columns(event_class, statistics, rain_criterion, surge_criterion)
    columns = list(dict.fromkeys([*rain_columns, *surge_columns]))
    data: dict[str, list[float]] = {}
    for column in columns:
        statistic = None if column.startswith(_ABSENT_PREFIX) else column
        if statistic is None:
            data[column] = [float("nan")] * len(keys)
            continue
        values: list[float] = []
        for key in keys:
            value = assigned[key].get(statistic)
            values.append(float("nan") if value is None else float(value))
        data[column] = values
    frame = pd.DataFrame(data, index=list(keys))
    basis = TypingBasis(
        rain_criterion=rain_criterion,
        surge_criterion=surge_criterion,
        rain_columns=rain_columns,
        surge_columns=surge_columns,
    )
    typed = typing_function(frame, basis)
    labels = [_label_word(value, key) for key, value in zip(keys, typed["event_type"].tolist(), strict=True)]
    return dict(zip(keys, labels, strict=True))


def simulated_event_typing_body(context: RuleContext) -> SeedOrigin | None:
    """Type the assigned simulated events and write `simulated_labels.json` and `commensurability.json`."""
    settings: DeclaredSettings = declared_settings(context)
    inputs, outputs = _row_paths(context)
    if _upstream_is_stub(inputs):
        write_stub_outputs(context)
        return None

    # `tests/correspondence/pair_scan.py` reads any call written `pair_side(...)` as a decorator registration, so the
    # declared-settings method is bound here before it is called.
    selected_side = settings.pair_side
    side = selected_side(SIMULATED_TYPE_PAIR)
    if side != CURRENT:
        raise SimulatedTypingRowError(
            f"pair {SIMULATED_TYPE_PAIR!r}: the run selects its {side!r} side, which cannot run here: that side "
            "types an event table carrying the legacy 'precip_depth_mm' and 'surge_peak_ft' columns against thresholds "
            "read from observed event tables, while a simulated event carries the modelled statistic names of its class"
        )
    typing_function = cast(
        "Callable[[pd.DataFrame, TypingBasis], pd.DataFrame]", settings.function(SIMULATED_TYPE_PAIR)
    )

    event_set = read_event_set(inputs[EVENT_SET_FILE])
    per_source = read_per_source_event_sets(inputs[PER_SOURCE_EVENT_SETS_FILE])
    rain_criterion, surge_criterion = _observed_criteria(event_set, per_source)
    accepted = _read_accepted_statistics(inputs[ACCEPTED_MARGINALS_FILE])

    slots = _slot_classes(inputs[EVENT_SLOTS_FILE])
    assigned = _assigned_statistics(inputs[SYNTHESIS_STATISTICS_FILE])
    _reconcile_slots(slots, assigned)

    by_class: dict[str, list[str]] = {}
    for key, event_class in slots.items():
        by_class.setdefault(event_class, []).append(key)
    labels: dict[str, str] = {}
    for event_class, keys in by_class.items():
        statistics = accepted.get(event_class)
        if statistics is None:
            raise SimulatedTypingRowError(
                f"accepted_marginals.json holds no accepted modelled statistics for the slot class {event_class!r}: it "
                f"holds {', '.join(map(repr, sorted(accepted))) or 'no class'}"
            )
        realized = set(assigned[keys[0]])
        absent = [name for name in statistics if name not in realized]
        if absent:
            raise SimulatedTypingRowError(
                f"synthesis_statistics.nc holds no realized column for the modelled statistic(s) "
                f"{', '.join(map(repr, absent))} of slot class {event_class!r}"
            )
        labels.update(
            _type_class(
                typing_function,
                event_class,
                keys,
                assigned,
                statistics,
                rain_criterion,
                surge_criterion,
            )
        )

    observed = _observed_population(event_set)
    simulated: list[EventVectors] = []
    for key, event_class in slots.items():
        statistics_of_slot = {name: assigned[key][name] for name in accepted[event_class]}
        rain, surge = _vectors(statistics_of_slot, event_class)
        simulated.append(EventVectors(rain=rain, surge=surge))

    run = read_run_start(outputs[COMMENSURABILITY_FILE].parent.parent / RUN_START_FILE)
    configuration = read_event_definitions(run.compute_system_tables)
    if configuration is None:
        raise SimulatedTypingRowError(
            "the run-start record carries no [combined_event_identification] table: the commensurability test reads "
            "its interval route, confidence level and unmodelled-count route from it"
        )
    result = commensurability_test(
        observed,
        simulated,
        rain_criterion=rain_criterion,
        surge_criterion=surge_criterion,
        unmodelled={
            RAIN: DurationCriteria(rain_criterion),
            SURGE: DurationCriteria(surge_criterion),
        },
        configuration=configuration,
    )

    for output in outputs.values():
        output.parent.mkdir(parents=True, exist_ok=True)
    write_simulated_labels(labels, outputs[SIMULATED_LABELS_FILE])
    write_commensurability(result, outputs[COMMENSURABILITY_FILE])
    return None


__all__ = [
    "ACCEPTED_MARGINALS_FILE",
    "COMMENSURABILITY_FILE",
    "EVENT_SET_FILE",
    "EVENT_SLOTS_FILE",
    "PER_SOURCE_EVENT_SETS_FILE",
    "SIMULATED_LABELS_FILE",
    "SIMULATED_TYPE_PAIR",
    "SYNTHESIS_STATISTICS_FILE",
    "SimulatedTypingRowError",
    "simulated_event_typing_body",
]
