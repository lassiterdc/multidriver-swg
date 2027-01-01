"""The validation rows end to end: simulated-event typing, modelled statistics and the validation record.

The three rows run over one small published run: `marginal_acceptance` accepts the fitted marginals and writes
`modelled_statistics.json`, `simulated_event_typing` types the assigned simulated events and writes
`simulated_labels.json` and `commensurability.json`, and `generator_validation` reads the twelve files its design
names — the three the rows just wrote included — and writes a record its schema accepts. Each of the twelve files
removed in turn is refused by name.
"""

from __future__ import annotations

import copy
import json
import re
import shutil
from pathlib import Path
from typing import Any

import pandas as pd
import pytest

from multidriver_swg.combined_event_identification.commensurability import (
    CommensurabilityResult,
    DurationCriteria,
    EventVectors,
    ObservedEvent,
    commensurability_test,
)
from multidriver_swg.combined_event_identification.configuration import RAIN, SURGE, EventDefinitionConfiguration
from multidriver_swg.combined_event_identification.criterion import Pair, write_criterion
from multidriver_swg.combined_event_identification.event_set import EventSetDocument, EventSetEvent, write_event_set
from multidriver_swg.combined_event_identification.pairing import EventType
from multidriver_swg.combined_event_identification.simulated_labels import (
    NONE,
    read_commensurability,
    read_simulated_labels,
)
from multidriver_swg.combined_event_identification.source_documents import (
    EventEntry,
    PerSourceEventSets,
    SelectedEntry,
    write_per_source_event_sets,
)
from multidriver_swg.combined_event_identification.statistics import PEAK, WINDOW_DEPTH, StatisticKey
from multidriver_swg.dispatch import SideSelection
from multidriver_swg.event_frequency_assessment.checkpoint import read_event_definitions
from multidriver_swg.event_occurrence_modelling.candidate_supply import CandidatePool
from multidriver_swg.event_occurrence_modelling.slot_files import (
    RejectedDraws,
    write_candidate_pools,
    write_rejected_draws,
    write_slot_table,
)
from multidriver_swg.generator_validation import cells as cells_module
from multidriver_swg.generator_validation.inputs import REQUIRED_INPUTS
from multidriver_swg.generator_validation.record import validate_record
from multidriver_swg.marginal_distribution_fitting.candidate_fitting import fit_candidates
from multidriver_swg.marginal_distribution_fitting.gof_calibration import LEGACY_SCREEN_ROUTE
from multidriver_swg.marginal_distribution_fitting.modelled_statistics import read_modelled_statistics
from multidriver_swg.run_configuration.main_configuration import (
    ComputeSystemTables,
    MarginalDistributionFittingConfiguration,
    populate_pair_registry,
)
from multidriver_swg.run_configuration.provenance import ImplementationIdentity
from multidriver_swg.run_configuration.seed_propagation import seed_keyring
from multidriver_swg.timeseries_synthesis import forms
from multidriver_swg.timeseries_synthesis.candidate_table import (
    ASSIGNED,
    NO_VALID_ATTEMPT,
    REJECTED,
    CandidateRow,
    ReplayToken,
    StatisticRecord,
    build_table,
)
from multidriver_swg.timeseries_synthesis.output_files import write_series, write_statistics
from multidriver_swg.timeseries_synthesis.publisher import PublishedEvent, build_series
from multidriver_swg.workflow.bodies.simulated_event_typing import (
    COMMENSURABILITY_FILE,
    SIMULATED_LABELS_FILE,
    SIMULATED_TYPE_PAIR,
    SimulatedTypingRowError,
)
from multidriver_swg.workflow.graph import rule_named
from multidriver_swg.workflow.rule_bodies import RuleContext, body_for
from multidriver_swg.workflow.run_start import RUN_START_FILE, RunStart
from tests.workflow.conftest import baseline_compute_system_tables

ACCEPTANCE_RULE = "marginal_acceptance"
TYPING_RULE = "simulated_event_typing"
VALIDATION_RULE = "generator_validation"

# The modelled statistics of each event class, as the event set publishes them: unprefixed on a single-variable
# class, prefixed with its variable on a combined class.
CLASS_STATISTICS: dict[str, tuple[str, ...]] = {
    "rain": ("window_depth_24h",),
    "surge": ("peak",),
    "combined": ("rain_window_depth_24h", "surge_peak"),
}
UNITS: dict[str, str] = {
    "window_depth_24h": "mm",
    "rain_window_depth_24h": "mm",
    "peak": "ft",
    "surge_peak": "ft",
}

RAIN_CRITERION = Pair(StatisticKey(WINDOW_DEPTH, "24h"), 40.0, "fitted")
SURGE_CRITERION = Pair(StatisticKey(PEAK), 3.0, "fitted")

# Eight observed events of each event class; every statistic varies so a fit exists.
_OBSERVED: dict[str, dict[str, tuple[float, ...]]] = {
    "rain": {"window_depth_24h": (44.0, 48.5, 52.0, 46.5, 55.0, 41.0, 49.5, 53.5)},
    "surge": {"peak": (3.2, 3.8, 4.4, 5.0, 3.5, 4.1, 3.9, 4.7)},
    "combined": {
        "rain_window_depth_24h": (45.0, 50.0, 55.0, 47.0, 52.0, 49.0, 53.0, 46.0),
        "surge_peak": (3.4, 4.2, 5.1, 3.7, 4.6, 3.9, 4.8, 4.4),
    },
}

# The assigned slots: five rain, four surge and six combined. One combined slot is typed `rain` (its surge value is
# below the surge threshold) and one is typed `none` (below both), so the failure fraction is 1/15.
_SLOTS: tuple[tuple[str, int, int], ...] = (
    ("rain", 0, 1),
    ("rain", 0, 2),
    ("rain", 1, 1),
    ("rain", 1, 2),
    ("rain", 2, 1),
    ("surge", 0, 1),
    ("surge", 1, 1),
    ("surge", 2, 1),
    ("surge", 2, 2),
    ("combined", 0, 1),
    ("combined", 1, 1),
    ("combined", 2, 1),
    ("combined", 3, 1),
    ("combined", 4, 1),
    ("combined", 5, 1),
)
_SIMULATED: dict[str, tuple[dict[str, float], ...]] = {
    "rain": (
        {"window_depth_24h": 47.0},
        {"window_depth_24h": 51.0},
        {"window_depth_24h": 45.0},
        {"window_depth_24h": 54.0},
        {"window_depth_24h": 49.0},
    ),
    "surge": (
        {"peak": 3.6},
        {"peak": 4.2},
        {"peak": 3.3},
        {"peak": 4.8},
    ),
    "combined": (
        {"rain_window_depth_24h": 48.0, "surge_peak": 3.8},
        {"rain_window_depth_24h": 51.0, "surge_peak": 4.3},
        {"rain_window_depth_24h": 46.0, "surge_peak": 3.2},
        {"rain_window_depth_24h": 54.0, "surge_peak": 4.9},
        {"rain_window_depth_24h": 53.0, "surge_peak": 2.2},
        {"rain_window_depth_24h": 12.0, "surge_peak": 1.1},
    ),
}
EXPECTED_LABELS: tuple[str, ...] = (
    "rain",
    "rain",
    "rain",
    "rain",
    "rain",
    "surge",
    "surge",
    "surge",
    "surge",
    "combined",
    "combined",
    "combined",
    "combined",
    "rain",
    NONE,
)

_HOUR = pd.Timedelta(hours=1)
FIT_TABLE = MarginalDistributionFittingConfiguration(
    fit_metric_set="real-space-likelihood",
    gof_pvalue_calibration=LEGACY_SCREEN_ROUTE,
    pvalue_thresholds=(0.05, 0.1),
    bootstrap_replicates=2,
    calibration_finalists=1,
)


@pytest.fixture(autouse=True, scope="module")
def _registered_pairs() -> None:
    """Fill the pair registry as a run's preparation does."""
    populate_pair_registry()


@pytest.fixture(autouse=True)
def _small_battery(monkeypatch: pytest.MonkeyPatch) -> None:
    """Shrink the bootstrap sample count and the replicate count so the validation row runs in a second."""
    monkeypatch.setattr(cells_module, "TAU_SAMPLES", 19)
    monkeypatch.setattr(cells_module, "CELL_REPLICATES", 1)


def _write_json(path: Path, document: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")


def _slot_key(event_type: str, year: int, number: int) -> str:
    return f"{event_type}_{year}_{number}"


def _events() -> tuple[EventSetEvent, ...]:
    events: list[EventSetEvent] = []
    for event_class, by_statistic in _OBSERVED.items():
        sample_size = len(next(iter(by_statistic.values())))
        for index in range(sample_size):
            statistics = {name: values[index] for name, values in by_statistic.items()}
            events.append(
                EventSetEvent(
                    identifier=f"{event_class}-{index + 1:02d}",
                    event_class=event_class,
                    statistics=statistics,
                    start="2020-01-01T00:00:00",
                    end="2020-01-01T06:00:00",
                    product="radar" if event_class == "rain" else "water_level",
                )
            )
    return tuple(events)


def _observed_population(events: tuple[EventSetEvent, ...]) -> tuple[ObservedEvent, ...]:
    """The observed events with both variables' vectors, the other variable's value below its threshold."""
    quiet_rain = {StatisticKey(WINDOW_DEPTH, "24h"): 1.0}
    quiet_surge = {StatisticKey(PEAK): 1.0}
    population: list[ObservedEvent] = []
    for event in events:
        if event.event_class == "rain":
            rain = {StatisticKey(WINDOW_DEPTH, "24h"): event.statistics["window_depth_24h"]}
            surge = quiet_surge
        elif event.event_class == "surge":
            rain = quiet_rain
            surge = {StatisticKey(PEAK): event.statistics["peak"]}
        else:
            rain = {StatisticKey(WINDOW_DEPTH, "24h"): event.statistics["rain_window_depth_24h"]}
            surge = {StatisticKey(PEAK): event.statistics["surge_peak"]}
        population.append(ObservedEvent(event.identifier, EventType(event.event_class), EventVectors(rain, surge)))
    return tuple(population)


def _evidence_section(result: CommensurabilityResult) -> dict[str, object]:
    """The `commensurability` section of the event set: the composition's observed agreement and its counts."""
    matrix = result.matrix
    intervals: dict[str, object] = {}
    for member, interval in result.intervals.items():
        intervals[member.value] = (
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
    return {
        "matrix": {
            str(row): {str(column): int(matrix.loc[row, column]) for column in matrix.columns} for row in matrix.index
        },
        "intervals": intervals,
        "criterion_failure_fraction": result.criterion_failure_fraction,
        "criterion_failure_reason": None,
        "unmodelled_duration_count": int(result.unmodelled_duration_count),
        "undefined_entry_count": int(result.undefined_entry_count),
        "interval_route": result.interval_route,
        "confidence_level": float(result.confidence_level),
        "unmodelled_count_route": result.unmodelled_count_route,
    }


def _event_set_document(configuration: EventDefinitionConfiguration) -> EventSetDocument:
    events = _events()
    result = commensurability_test(
        _observed_population(events),
        (),
        rain_criterion=RAIN_CRITERION,
        surge_criterion=SURGE_CRITERION,
        unmodelled={
            RAIN: DurationCriteria(RAIN_CRITERION),
            SURGE: DurationCriteria(SURGE_CRITERION),
        },
        configuration=configuration,
    )
    return EventSetDocument(
        events=events,
        criterion={RAIN: write_criterion(RAIN_CRITERION), SURGE: write_criterion(SURGE_CRITERION)},
        commensurability=_evidence_section(result),
    )


def _per_source_document() -> PerSourceEventSets:
    start = pd.Timestamp("2020-01-01T00:00:00")
    end = start + pd.Timedelta(hours=6)
    return PerSourceEventSets(
        rain={
            "radar": SelectedEntry(
                criterion=RAIN_CRITERION,
                events=(EventEntry("rain:radar:1", start, end, {"window_depth@24h": 50.0}),),
            )
        },
        surge={
            "water_level": SelectedEntry(
                criterion=SURGE_CRITERION,
                events=(EventEntry("surge:water_level:1", start, end, {"peak": 4.0}),),
            )
        },
    )


def _candidate_rows() -> list[CandidateRow]:
    rows: list[CandidateRow] = []
    index_by_class: dict[str, int] = {}
    for event_class, year, number in _SLOTS:
        position = index_by_class.get(event_class, 0)
        index_by_class[event_class] = position + 1
        key = _slot_key(event_class, year, number)
        values = _SIMULATED[event_class][position]
        rows.append(
            CandidateRow(
                event_form=forms.RAINFALL_CONSTANT_BOUNDARY,
                arm="absolute",
                candidate_outcome=ASSIGNED,
                event_type=event_class,
                candidate_index=position,
                emission_identity=key,
                statistics={name: StatisticRecord(target=value, realized=value) for name, value in values.items()},
                token=ReplayToken("none"),
                provenance_record_id="prov-1",
                provenance_record_sha256="ab" * 32,
            )
        )
    rows.append(
        CandidateRow(
            event_form=forms.RAINFALL_CONSTANT_BOUNDARY,
            arm="absolute",
            candidate_outcome=REJECTED,
            event_type="rain",
            candidate_index=100,
            candidate_reason=NO_VALID_ATTEMPT,
            statistics={},
            token=ReplayToken("none"),
            provenance_record_id="prov-1",
            provenance_record_sha256="ab" * 32,
        )
    )
    return rows


def _forcing_events() -> list[PublishedEvent]:
    events: list[PublishedEvent] = []
    for event_class, year, number in _SLOTS:
        key = _slot_key(event_class, year, number)
        index = pd.TimedeltaIndex([_HOUR * step for step in range(4)])
        events.append(
            PublishedEvent(
                key=key,
                form=forms.RAINFALL_CONSTANT_BOUNDARY,
                arm="absolute",
                forcing=pd.DataFrame(
                    {"rainfall": [0.0, 2.5, 4.0, 1.5], "boundary": [1.0, 1.2, 1.5, 1.1]},
                    index=index,
                ),
            )
        )
    return events


def _occurrence_document(kind: str, counts: dict[str, tuple[int, ...]]) -> dict[str, object]:
    rows: list[dict[str, object]] = []
    for year in range(len(counts["rain"])):
        row: dict[str, object] = {column: int(counts[column][year]) for column in ("rain", "surge", "combined")}
        row["any"] = int(counts["rain"][year] + counts["surge"][year] + counts["combined"][year])
        if kind == "observed":
            row["first_day"] = f"{2020 + year}-01-01"
            row["uncovered_days"] = 0
            row["uncovered_rainfall_days"] = 0
            row["uncovered_water_level_days"] = 0
        else:
            row["source_year"] = year
        rows.append(row)
    if kind == "observed":
        return {
            "kind": "observed",
            "year_count": len(rows),
            "year_start": "01-01",
            "missing_day_limit": 10,
            "covered_days": 365 * len(rows) + 1,
            "observed_year_count": None,
            "distinct_count_vectors": None,
            "rows": rows,
        }
    return {
        "kind": "simulated",
        "year_count": len(rows),
        "year_start": None,
        "missing_day_limit": None,
        "covered_days": None,
        "observed_year_count": len(rows),
        "distinct_count_vectors": len(rows),
        "rows": rows,
    }


def _selection_text(fit_identifiers: list[str]) -> str:
    lines = [
        'rule = "modelled-selection:4"',
        "selection = " + json.dumps(fit_identifiers),
        "[copula_input]",
        'copula_input_values = "fitted-marginal"',
        "m_out_bound_per_n = 20.0",
        "[stamp.inputs]",
        'source = "test"',
        "[stamp.seeds.swg]",
        "run_seed = 7",
        "spawn_key = [1, 2]",
        "wildcards = {}",
        'bit_generator = "PCG64"',
        "extensions = []",
        "[stamp.identities.swg]",
        'system = "swg"',
        'implementation = "vine"',
        'code_version = "0"',
        'package_versions = { numpy = "2.4.6" }',
    ]
    return "\n".join(lines) + "\n"


def _tables() -> ComputeSystemTables:
    """The run's compute-system tables: the baseline tables with this run's fit table and validation routes."""
    document = baseline_compute_system_tables()
    document["marginal_distribution_fitting"] = FIT_TABLE.to_document()
    document["generator_validation"] = {"tau_statistic": "kendall_tau_b"}
    return ComputeSystemTables.from_document(document, "validation rows fixture")


def _run_start(root: Path, selection: Path, tables: ComputeSystemTables) -> None:
    RunStart(
        main_configuration=str(root / "run.toml"),
        targets=("generator_validation/validation_results.json",),
        selection=str(selection),
        judgement="present",
        compute_system_tables=tables,
        seed=7,
        stub_graph=True,
    ).write(root / RUN_START_FILE)


def _context(root: Path, rule: str, inputs: tuple[Path, ...]) -> RuleContext:
    row = rule_named(rule)
    return RuleContext(
        rule_name=rule,
        system=row.system,
        inputs=inputs,
        outputs=tuple(root / rule / name for name in row.outputs),
        identity=ImplementationIdentity(row.system, "test", "0", ()),
    )


def _calibrate(record: dict[str, Any]) -> dict[str, Any]:
    """A copy of the candidate record whose every candidate carries a passing calibration."""
    changed = copy.deepcopy(record)
    for class_entry in changed["classes"].values():
        for statistic_entry in class_entry["statistics"].values():
            for candidate in statistic_entry["candidates"]:
                candidate["calibration"] = {"p_value": 0.5, "pvalue_thresholds": [0.05, 0.1]}
    return changed


def _publish_inputs(root: Path) -> Path:
    """Write the published run's inputs and the run-start record, and return the inputs directory."""
    inputs = root / "inputs"
    inputs.mkdir(parents=True, exist_ok=True)
    event_set_path = inputs / "event_set.json"
    tables = _tables()
    configuration = read_event_definitions(tables)
    assert configuration is not None
    write_event_set(event_set_path, _event_set_document(configuration))
    write_per_source_event_sets(inputs / "per_source_event_sets.json", _per_source_document())
    write_slot_table(
        pd.DataFrame([{"event_type": e, "year": y, "event_number": n} for e, y, n in _SLOTS]),
        inputs / "event_slots.json",
    )
    write_statistics(build_table(_candidate_rows(), UNITS), inputs / "synthesis_statistics.nc")
    write_series(build_series(_forcing_events()), inputs / "synthetic_forcing.nc")
    _write_json(
        inputs / "observed_record.json",
        {
            "schema": {"name": "observed-record", "version": 1},
            "rain_series": {"start": "2020-01-01T00:00:00", "step": "1h", "unit": "mm/hr", "values": [1.0, 2.0]},
            "surge_series": {"start": "2020-01-01T00:00:00", "step": "1h", "unit": "ft", "values": [0.5, 0.6]},
            "covered_day_calendar": ["2020-01-01"],
            "selected_events": {},
        },
    )
    _write_json(
        inputs / "observed_occurrence.json",
        _occurrence_document("observed", {"rain": (2, 3, 2), "surge": (1, 2, 2), "combined": (1, 1, 2)}),
    )
    _write_json(
        inputs / "simulated_occurrence.json",
        _occurrence_document("simulated", {"rain": (2, 2, 3), "surge": (2, 1, 2), "combined": (1, 2, 1)}),
    )
    write_candidate_pools(
        {
            event_class: CandidatePool(
                event_class,
                pd.DataFrame(columns=list(CLASS_STATISTICS[event_class])),
                0,
                0,
                0,
            )
            for event_class in ("rain", "surge", "combined")
        },
        inputs / "candidate_pools.json",
    )
    write_rejected_draws(
        {
            event_class: RejectedDraws(
                event_class,
                0,
                0,
                1,
                pd.DataFrame(columns=list(CLASS_STATISTICS[event_class])),
            )
            for event_class in ("rain", "surge", "combined")
        },
        inputs / "rejected_draws.json",
    )

    record = _calibrate(
        fit_candidates(event_set_path, FIT_TABLE, SideSelection(), seed_keyring(5, "marginal_fitting", {}))
    )
    _write_json(inputs / "candidate_marginals.json", record)
    fit_identifiers = [
        statistics["candidates"][0]["fit_identifier"]
        for class_entry in record["classes"].values()
        for statistics in class_entry["statistics"].values()
    ]
    selection = root / "selection.toml"
    selection.write_text(_selection_text(fit_identifiers), encoding="utf-8")
    (root / "run.toml").write_text("# validation rows fixture\n", encoding="utf-8")
    _run_start(root, selection, tables)

    return inputs


def _run_acceptance(root: Path) -> Path:
    """Run the `marginal_acceptance` row over its two inputs and return its accepted marginals."""
    inputs = root / "inputs"
    context = _context(
        root,
        ACCEPTANCE_RULE,
        (inputs / "candidate_marginals.json", inputs / "event_set.json"),
    )
    (root / ACCEPTANCE_RULE).mkdir(parents=True, exist_ok=True)
    body_for(ACCEPTANCE_RULE).run(context)
    return root / ACCEPTANCE_RULE / "accepted_marginals.json"


def _run_typing(root: Path) -> tuple[Path, Path]:
    """Run the `simulated_event_typing` row over its five inputs and return its two outputs."""
    inputs = root / "inputs"
    context = _context(
        root,
        TYPING_RULE,
        (
            inputs / "event_set.json",
            inputs / "per_source_event_sets.json",
            inputs / "event_slots.json",
            inputs / "synthesis_statistics.nc",
            root / ACCEPTANCE_RULE / "accepted_marginals.json",
        ),
    )
    (root / TYPING_RULE).mkdir(parents=True, exist_ok=True)
    body_for(TYPING_RULE).run(context)
    return root / TYPING_RULE / SIMULATED_LABELS_FILE, root / TYPING_RULE / COMMENSURABILITY_FILE


def _validation_inputs(root: Path) -> tuple[Path, ...]:
    """The twelve declared paths of the validation row, in the row's read order."""
    produced = {
        SIMULATED_LABELS_FILE: root / TYPING_RULE / SIMULATED_LABELS_FILE,
        COMMENSURABILITY_FILE: root / TYPING_RULE / COMMENSURABILITY_FILE,
        "modelled_statistics.json": root / ACCEPTANCE_RULE / "modelled_statistics.json",
    }
    return tuple(produced.get(name, root / "inputs" / name) for name in rule_named(VALIDATION_RULE).reads)


def _run_validation(root: Path, inputs: tuple[Path, ...] | None = None) -> Path:
    """Run the `generator_validation` row and return the record it wrote."""
    context = _context(root, VALIDATION_RULE, _validation_inputs(root) if inputs is None else inputs)
    body_for(VALIDATION_RULE).run(context)
    return root / VALIDATION_RULE / "validation_results.json"


@pytest.fixture(scope="module")
def published(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """One published run: the acceptance and typing rows have written the three files validation reads."""
    root = tmp_path_factory.mktemp("published")
    _publish_inputs(root)
    _run_acceptance(root)
    _run_typing(root)
    return root


@pytest.fixture
def run_dir(published: Path, tmp_path: Path) -> Path:
    """A fresh copy of the published run, one per test so a test's edit reaches no other."""
    root = tmp_path / "run"
    shutil.copytree(published, root)
    return root


def test_the_three_rows_write_a_record_the_schema_accepts(run_dir: Path) -> None:
    """The labels, evidence and modelled statistics the rows write are read by validation, which writes a valid record.

    Killed by: validation dropping a row file's content, the typing row labelling a simulated event by the wrong
    criterion, or the acceptance row writing a modelled-statistics table validation cannot build cells from.
    """
    tmp_path = run_dir
    labels_path, evidence_path = _run_typing(tmp_path)

    modelled = read_modelled_statistics(tmp_path / ACCEPTANCE_RULE / "modelled_statistics.json")
    assert {name: list(statistics) for name, statistics in modelled.items()} == {
        name: list(statistics) for name, statistics in CLASS_STATISTICS.items()
    }

    labels = read_simulated_labels(labels_path)
    assert [labels[_slot_key(*slot)] for slot in _SLOTS] == list(EXPECTED_LABELS)

    evidence = read_commensurability(evidence_path)
    assert evidence.criterion_failure_fraction == pytest.approx(1 / len(_SLOTS))
    assert evidence.undefined_entry_count == 0
    diagonal = int(evidence.matrix.loc["rain", "rain"]) + int(evidence.matrix.loc["surge", "surge"])
    assert diagonal > 0
    observed_matrix_total = int(evidence.matrix.to_numpy().sum())
    observed_events = sum(len(next(iter(statistics.values()))) for statistics in _OBSERVED.values())
    assert observed_matrix_total == observed_events

    record_path = _run_validation(tmp_path)
    record = json.loads(record_path.read_text(encoding="utf-8"))
    validate_record(record)
    assert record["unlabelled_events"] == {"count": EXPECTED_LABELS.count(NONE), "simulated_events": len(_SLOTS)}
    assert {row["row_kind"] for row in record["rows"]} == {"test", "statistic"}


def test_each_of_the_twelve_files_removed_in_turn_is_refused_by_name(run_dir: Path) -> None:
    """Removing each declared input in turn makes the validation body refuse naming the file.

    Killed by: validation defaulting a missing file, or reading a row file under another name so the refusal names
    nothing a reader can repair.
    """
    tmp_path = run_dir
    names = rule_named(VALIDATION_RULE).reads
    inputs = _validation_inputs(tmp_path)
    assert tuple(names) == REQUIRED_INPUTS

    for index, name in enumerate(names):
        removed = inputs[index]
        backup = removed.read_bytes()
        removed.unlink()
        output = tmp_path / VALIDATION_RULE / "validation_results.json"
        if output.exists():
            output.unlink()
        try:
            with pytest.raises((OSError, ValueError), match=re.escape(name)):
                _run_validation(tmp_path, inputs)
            assert not output.exists(), name
        finally:
            removed.write_bytes(backup)


def test_a_slot_with_no_label_is_refused_by_its_key(run_dir: Path) -> None:
    """DR-7: a slot of the assigned events with no label entry is refused by that slot's key."""
    tmp_path = run_dir
    labels_path = tmp_path / TYPING_RULE / SIMULATED_LABELS_FILE
    labels = read_simulated_labels(labels_path)
    key = _slot_key("surge", 2, 2)
    del labels[key]
    labels_path.write_text(json.dumps({"labels": labels}), encoding="utf-8")

    with pytest.raises(ValueError, match=re.escape(key)):
        _run_validation(tmp_path)


def test_an_event_set_with_no_commensurability_section_is_refused(run_dir: Path) -> None:
    """DR-7: the observed agreement is the event set's own; an event set that states none is refused naming the section."""
    tmp_path = run_dir
    path = tmp_path / "inputs" / "event_set.json"
    document = json.loads(path.read_text(encoding="utf-8"))
    del document["commensurability"]
    path.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")

    with pytest.raises(SimulatedTypingRowError, match="commensurability"):
        _run_typing(tmp_path)


def _select_pre_refactor(root: Path, *pair_names: str) -> None:
    document = json.loads((root / RUN_START_FILE).read_text(encoding="utf-8"))
    document["side_selection"] = {"default_side": "current", "per_pair": dict.fromkeys(pair_names, "pre_refactor")}
    (root / RUN_START_FILE).write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")


def test_the_pre_refactor_typing_labels_by_the_smallest_observed_depth_and_peak(run_dir: Path) -> None:
    """The old side types each simulated event against 41.0 mm and 3.2 ft, the smallest of the rain and surge events."""
    _select_pre_refactor(run_dir, SIMULATED_TYPE_PAIR)

    labels_path, _evidence = _run_typing(run_dir)

    expected = {}
    taken: dict[str, int] = {}
    for event_class, year, number in _SLOTS:
        position = taken.get(event_class, 0)
        taken[event_class] = position + 1
        values = _SIMULATED[event_class][position]
        wet = any(value >= 41.0 for name, value in values.items() if name.endswith("window_depth_24h"))
        high = any(value >= 3.2 for name, value in values.items() if name.endswith("peak"))
        label = "combined" if wet and high else "surge" if high else "rain" if wet else NONE
        expected[_slot_key(event_class, year, number)] = label
    assert dict(read_simulated_labels(labels_path)) == expected


def test_the_pre_refactor_tau_test_and_battery_are_carried_into_the_record(run_dir: Path) -> None:
    """Both old validation sides run and their rows state the pre-refactor method, seven battery tests a cell."""
    _select_pre_refactor(run_dir, "generator-validation.pairwise-tau-test", "generator-validation.two-sample-tests")

    record = json.loads(_run_validation(run_dir).read_text(encoding="utf-8"))

    validate_record(record)
    rows = [
        row for row in record["rows"] if row["row_kind"] == "test" and row["comparison_kind"] != "synthesized_series"
    ]
    assert rows and {row["method_identity"]["side"] for row in rows} == {"pre_refactor"}
    tau = [row for row in rows if row["test"] == "pairwise_tau_test"]
    assert any(row["status"] == "tested" and 0.0 < row["legacy_score"] <= 1.0 for row in tau)
    cells: dict[str, list[str]] = {}
    for row in rows:
        if row["test"] != "pairwise_tau_test":
            cells.setdefault(row["cell_id"], []).append(row["test"])
    assert cells and all(len(tests) == 7 for tests in cells.values())


def test_a_zero_byte_input_writes_the_declared_outputs_empty_and_returns_none(run_dir: Path) -> None:
    """DR-5: an upstream stub leaves zero-byte files; each of the two rows writes its outputs empty and stops."""
    tmp_path = run_dir
    inputs = tmp_path / "inputs"
    stub = tmp_path / "stub"
    stub.mkdir()
    blank = stub / "event_set.json"
    blank.write_bytes(b"")
    typing = _context(
        tmp_path,
        TYPING_RULE,
        (
            blank,
            inputs / "per_source_event_sets.json",
            inputs / "event_slots.json",
            inputs / "synthesis_statistics.nc",
            stub / "accepted_marginals.json",
        ),
    )
    assert body_for(TYPING_RULE).run(typing) is None
    for output in typing.outputs:
        assert output.is_file() and output.stat().st_size == 0

    validation = _context(tmp_path, VALIDATION_RULE, tuple(blank for _ in rule_named(VALIDATION_RULE).reads))
    assert body_for(VALIDATION_RULE).run(validation) is None
    for output in validation.outputs:
        assert output.is_file() and output.stat().st_size == 0
