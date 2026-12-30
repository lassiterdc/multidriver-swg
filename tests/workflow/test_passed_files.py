"""The passed files of the run graph: every file one system's row writes and another system's row reads.

The cases are derived from the graph rather than listed by hand. `passed_pairs` walks the rows of a graph table and
collects every declared output that a row of another system reads — in `reads` or in `reached_reads` — with the
producing and consuming rows and their systems. `CASES` holds one case per passed file: a callable that writes a value
through the file's one writer and reads it back through its one reader. A passed file with no case fails
`check_passed_file_cases`, and a graph with an extra passed file and no case fails the same check; a case naming a file
that is no passed file of the graph fails too.
"""

from __future__ import annotations

import datetime
import json
from collections.abc import Callable, Mapping
from pathlib import Path
from types import MappingProxyType

import pandas as pd
import pytest

from multidriver_swg.combined_event_identification import AnyOf, Pair, StatisticKey
from multidriver_swg.combined_event_identification.commensurability import (
    OBSERVED_CLASSES,
    SIMULATED_COLUMNS,
    ClassInterval,
    CommensurabilityResult,
)
from multidriver_swg.combined_event_identification.event_set import (
    DonorEvent,
    DonorIndex,
    EventSetDocument,
    EventSetEvent,
    read_donor_index,
    read_event_set,
    write_donor_index,
    write_event_set,
)
from multidriver_swg.combined_event_identification.pairing import EventType
from multidriver_swg.combined_event_identification.simulated_labels import (
    NONE,
    read_commensurability,
    read_simulated_labels,
    write_commensurability,
    write_simulated_labels,
)
from multidriver_swg.combined_event_identification.source_documents import (
    EventEntry,
    PerSourceEventSets,
    PreSelectionDocument,
    SelectedEntry,
    SeriesDocument,
    read_observed_record_merged,
    read_per_source_event_sets,
    read_pre_selection,
    write_per_source_event_sets,
)
from multidriver_swg.combined_event_identification.threshold_sweep import write_threshold_sweep
from multidriver_swg.dependence_modelling import artifact as joint_artifacts
from multidriver_swg.dependence_modelling.diagnostics import write_diagnostics
from multidriver_swg.dependence_modelling.fit import final_fit, read_joint_models
from multidriver_swg.dependence_modelling.fit_input import read_fit_input
from multidriver_swg.event_frequency_assessment import artifact as exceedance_artifacts
from multidriver_swg.event_occurrence_modelling.candidate_supply import CandidatePool
from multidriver_swg.event_occurrence_modelling.occurrence_record import (
    OccurrenceRecord,
    read_occurrence_record,
    write_occurrence_record,
)
from multidriver_swg.event_occurrence_modelling.slot_files import (
    RejectedDraws,
    read_candidate_pools,
    read_rejected_draws,
    read_slot_table,
    write_candidate_pools,
    write_rejected_draws,
    write_slot_table,
)
from multidriver_swg.interactive_decision_support.adapters.pooling import paired_rates
from multidriver_swg.interactive_decision_support.candidates import read_candidates
from multidriver_swg.interactive_decision_support.judgements import JUDGEMENTS, Judgement
from multidriver_swg.marginal_distribution_fitting.acceptance import (
    COPULA_INPUT_FORMAT,
    Acceptance,
    read_candidate_record,
    write_acceptance,
)
from multidriver_swg.marginal_distribution_fitting.candidate_fitting import (
    CANDIDATE_RECORD_FORMAT,
    write_candidate_record,
)
from multidriver_swg.marginal_distribution_fitting.modelled_statistics import (
    read_modelled_statistics,
    write_modelled_statistics,
)
from multidriver_swg.observed_record_assembly.observed_tide import read_observed_tide, write_observed_tide
from multidriver_swg.observed_record_assembly.pooling_licence import read_licence, write_licence
from multidriver_swg.observed_record_assembly.rules import (
    write_licence_pairs,
    write_observed_record,
    write_pre_selection,
)
from multidriver_swg.timeseries_synthesis import forms
from multidriver_swg.timeseries_synthesis.candidate_table import (
    ASSIGNED,
    CandidateRow,
    ReplayToken,
    StatisticRecord,
    StatisticsTable,
)
from multidriver_swg.timeseries_synthesis.lag_supports import read_lag_supports
from multidriver_swg.timeseries_synthesis.output_files import (
    read_series,
    read_statistics,
    write_series,
    write_statistics,
)
from multidriver_swg.timeseries_synthesis.publisher import PublishedEvent, publish
from multidriver_swg.workflow.graph import GRAPH, RuleSpec

Case = Callable[[Path], None]

_PROVENANCE = {"provenance_record_id": "prov-1", "provenance_record_sha256": "ab" * 32}
_HOUR = pd.Timedelta(hours=1)


def _judgement(key: str) -> Judgement:
    return next(row for row in JUDGEMENTS if row.key == key)


def _synthesis_outputs():
    """A small synthesis output: one assigned event with one realized statistic."""
    forcing = pd.DataFrame({"boundary": [1.0, 1.5]}, index=pd.TimedeltaIndex([_HOUR, 2 * _HOUR], name="time"))
    event = PublishedEvent("surge_3_0", forms.COASTAL_ONLY_CONSTANT, "absolute", forcing)
    row = CandidateRow(
        event_form=forms.COASTAL_ONLY_CONSTANT,
        arm="absolute",
        candidate_outcome=ASSIGNED,
        event_type="surge",
        candidate_index=0,
        emission_identity="surge_3_0",
        statistics={"surge_peak": StatisticRecord(1.5, 1.5)},
        token=ReplayToken("none"),
        **_PROVENANCE,
    )
    return publish([event], [row], {"surge_peak": "m"})


def _pre_selection_case(path: Path) -> None:
    day = (datetime.date(2020, 1, 1),)
    document = PreSelectionDocument(
        rain={"radar": SeriesDocument(pd.Timestamp("2020-01-01"), _HOUR, "mm/hr", (1.0, None))},
        surge={"tide": SeriesDocument(pd.Timestamp("2020-01-01"), _HOUR, "ft", (0.5,))},
        covered_day_calendar=day,
        rainfall_day_calendar=day,
        water_level_day_calendar=day,
    )
    write_pre_selection(path, document)
    assert read_pre_selection(path) == document


def _observed_tide_case(path: Path) -> None:
    tide = SeriesDocument(pd.Timestamp("2020-01-01"), _HOUR, "ft", (0.5, None, 1.5))
    write_observed_tide(path, tide)
    assert read_observed_tide(path) == tide


def _per_source_event_sets_case(path: Path) -> None:
    criterion = AnyOf((Pair(StatisticKey("peak"), 1.0, "configured"),))
    event = EventEntry("rain_2020_1", pd.Timestamp("2020-01-01"), pd.Timestamp("2020-01-02"), {"peak": 2.0})
    document = PerSourceEventSets(rain={"radar": SelectedEntry(criterion, (event,))}, surge={})
    write_per_source_event_sets(path, document)
    loaded = read_per_source_event_sets(path)
    assert loaded.rain["radar"].criterion == criterion
    assert [entry.event_id for entry in loaded.rain["radar"].events] == ["rain_2020_1"]


def _observed_record_case(path: Path) -> None:
    payload = {
        "schema": {"name": "observed-record", "version": 1},
        "rain_series": {"start": "2020-01-01T00:00:00", "step": "1h", "unit": "mm/hr", "values": [1.0, None]},
        "surge_series": {"start": "2020-01-01T00:00:00", "step": "1h", "unit": "ft", "values": [0.5]},
        "selected_events": {},
        "assembled_candidates": {"rain": {}, "surge": {}},
    }
    write_observed_record(path, payload)
    loaded = read_observed_record_merged(path)
    assert loaded.rain_series.values == (1.0, None)
    assert loaded.surge_series.unit == "ft"
    assert dict(loaded.selected_events) == {}


def _exceedance_fits_case(path: Path) -> None:
    exceedance_artifacts.write(path, record="rec-1", interval_method=exceedance_artifacts.INTERVAL_METHODS[0], fits=())
    loaded = exceedance_artifacts.read(path)
    assert loaded.record == "rec-1"
    assert dict(loaded.fits) == {}


def _event_set_case(path: Path) -> None:
    document = EventSetDocument(events=(EventSetEvent("rain-1", "rain", {"peak": 1.0}),))
    write_event_set(path, document)
    assert read_event_set(path).events == document.events


def _acceptance_documents() -> Acceptance:
    return Acceptance(
        accepted={"format": "marginal-acceptance:1", "classes": {}},
        copula_input={"format": COPULA_INPUT_FORMAT, "classes": {}},
    )


def _accepted_marginals_case(path: Path) -> None:
    copula_path = path.with_name("copula_input.json")
    write_acceptance(_acceptance_documents(), path, copula_path)
    assert json.loads(path.read_text(encoding="utf-8"))["classes"] == {}
    assert read_fit_input(path, copula_path, {}, ()) == {}


def _copula_input_case(path: Path) -> None:
    accepted_path = path.with_name("accepted_marginals.json")
    write_acceptance(_acceptance_documents(), accepted_path, path)
    assert json.loads(path.read_text(encoding="utf-8"))["format"] == COPULA_INPUT_FORMAT
    assert read_fit_input(accepted_path, path, {}, ()) == {}


def _threshold_sweep_case(path: Path) -> None:
    record = {"rain": {"radar": [{"threshold": 1.0, "events": 2.0, "events_per_year": 0.4}]}, "surge": {}}
    write_threshold_sweep(path, record)
    assert json.loads(path.read_text(encoding="utf-8")) == record
    domains = read_candidates(_judgement("thresholds"), {"threshold_sweep.json": path})
    assert set(domains) == {("rain",), ("surge",)}


def _licence_case(path: Path) -> None:
    document = {"required_entries": [], "tests": [], "draws": [], "annual_counts": []}
    write_licence(path, document)
    assert read_licence(path) == document


def _licence_pairs_case(path: Path) -> None:
    payload = {"schema": 1, "hourly": [], "event": []}
    write_licence_pairs(path, payload)
    loaded = json.loads(path.read_text(encoding="utf-8"))
    assert loaded == payload
    assert paired_rates({"licence_pairs.json": loaded}) == {"hourly": [], "event": []}


def _candidate_marginals_case(path: Path) -> None:
    document = {"format": CANDIDATE_RECORD_FORMAT, "classes": {}}
    write_candidate_record(path, document)
    assert read_candidate_record(path) == document


def _dependence_diagnostics_case(path: Path) -> None:
    records = {"rain": [{"key": "candidate-a"}]}
    write_diagnostics(path, records)
    domains = read_candidates(_judgement("dependence"), {"dependence_diagnostics.json": path})
    assert set(domains) == {("rain",)}
    assert set(domains[("rain",)].members) == {"candidate-a"}


def _joint_model_case(path: Path) -> None:
    event_set_path = path.with_name("event_set.json")
    write_event_set(event_set_path, EventSetDocument(events=()))
    census_path = path.with_name("fit_input_census.json")
    assert final_fit({}, event_set_path, path, census_path, lambda _name: None) == {}
    assert read_joint_models(path) == {}
    assert joint_artifacts.serialise({}) == path.read_text(encoding="utf-8")


def _event_slots_case(path: Path) -> None:
    slots = pd.DataFrame([{"event_type": "rain", "year": 0, "event_number": 1}])
    write_slot_table(slots, path)
    pd.testing.assert_frame_equal(read_slot_table(path), slots)


def _candidate_pools_case(path: Path) -> None:
    pool = CandidatePool("rain", pd.DataFrame({"peak": pd.Series(dtype=float)}), 0, 0, 0)
    write_candidate_pools({"rain": pool}, path)
    loaded = read_candidate_pools(path)
    assert set(loaded) == {"rain"}
    assert list(loaded["rain"].vectors.columns) == ["peak"]
    assert (loaded["rain"].drawn, loaded["rain"].invalid, loaded["rain"].other_type) == (0, 0, 0)


def _rejected_draws_case(path: Path) -> None:
    draws = RejectedDraws("rain", 2, 1, 0, pd.DataFrame({"peak": [float("nan")]}))
    write_rejected_draws({"rain": draws}, path)
    loaded = read_rejected_draws(path)
    assert (loaded["rain"].drawn, loaded["rain"].invalid, loaded["rain"].other_type) == (2, 1, 0)
    assert pd.isna(loaded["rain"].vectors["peak"].iloc[0])


def _observed_donor_index_case(path: Path) -> None:
    index = DonorIndex("record-1", "digest", (DonorEvent("rain_2020_1", ("rain",)),))
    write_donor_index(path, index)
    assert read_donor_index(path) == index


def _synthetic_forcing_case(path: Path) -> None:
    outputs = _synthesis_outputs()
    write_series(outputs.series, path)
    assert read_series(path).equals(outputs.series)


def _synthesis_statistics_case(path: Path) -> None:
    outputs = _synthesis_outputs()
    write_statistics(StatisticsTable(outputs.statistics, outputs.statistics_column_attrs), path)
    loaded = read_statistics(path)
    assert loaded.frame.equals(outputs.statistics)
    assert loaded.column_attrs == outputs.statistics_column_attrs


def _simulated_labels_case(path: Path) -> None:
    labels = {
        "rain_0_1": NONE,
        "rain_0_2": "rain",
        "surge_0_1": "surge",
        "combined_0_1": "combined",
    }
    write_simulated_labels(labels, path)
    assert read_simulated_labels(path) == labels


def _commensurability_case(path: Path) -> None:
    matrix = pd.DataFrame(
        [[1, 0, 0, 0], [0, 0, 0, 0], [0, 0, 0, 0]],
        index=[member.value for member in OBSERVED_CLASSES],
        columns=list(SIMULATED_COLUMNS),
        dtype=int,
    )
    matrix.index.name = "observed"
    matrix.columns.name = "simulated"
    result = CommensurabilityResult(
        matrix=matrix,
        intervals=MappingProxyType(
            {
                EventType.RAIN: ClassInterval(1, 1, 1.0, 0.5, 1.0),
                EventType.SURGE: None,
                EventType.COMBINED: None,
            }
        ),
        criterion_failure_fraction=0.25,
        unmodelled_duration_count=0,
        undefined_entry_count=0,
        interval_route="exact",
        confidence_level=0.95,
        unmodelled_count_route="re_resolve",
    )
    write_commensurability(result, path)
    loaded = read_commensurability(path)
    pd.testing.assert_frame_equal(loaded.matrix, result.matrix)
    assert loaded.criterion_failure_fraction == pytest.approx(0.25)
    assert loaded.interval_route == "exact"


def _modelled_statistics_case(path: Path) -> None:
    statistics = {"rain": ["rainfall_depth", "peak_intensity"], "combined": ["rainfall_depth"]}
    write_modelled_statistics(statistics, path)
    loaded = read_modelled_statistics(path)
    assert loaded == {"rain": ("rainfall_depth", "peak_intensity"), "combined": ("rainfall_depth",)}


def _occurrence_case(path: Path) -> None:
    counts = pd.DataFrame(
        {
            "rain": [1],
            "surge": [0],
            "combined": [0],
            "any": [1],
            "source_year": pd.array([0], dtype="Int64"),
        }
    )
    record = OccurrenceRecord("simulated", counts, 1, observed_year_count=1, distinct_count_vectors=1)
    write_occurrence_record(record, path)
    assert read_occurrence_record(path) == record


def _lag_supports_case(path: Path) -> None:
    acceptance = Acceptance(
        accepted={"format": "marginal-acceptance:1", "classes": {}},
        copula_input={"format": COPULA_INPUT_FORMAT, "classes": {}},
        lag_supports={"samples": [], "fits": []},
    )
    write_acceptance(
        acceptance,
        path.with_name("accepted_marginals.json"),
        path.with_name("copula_input.json"),
        path,
    )
    loaded = read_lag_supports(path, sample=True, fit=True)
    assert dict(loaded.samples) == {}
    assert dict(loaded.fits) == {}


CASES: dict[str, Case] = {
    "pre_selection.json": _pre_selection_case,
    "observed_tide.json": _observed_tide_case,
    "per_source_event_sets.json": _per_source_event_sets_case,
    "observed_record.json": _observed_record_case,
    "exceedance_fits.json": _exceedance_fits_case,
    "event_set.json": _event_set_case,
    "accepted_marginals.json": _accepted_marginals_case,
    "copula_input.json": _copula_input_case,
    "threshold_sweep.json": _threshold_sweep_case,
    "licence.json": _licence_case,
    "licence_pairs.json": _licence_pairs_case,
    "candidate_marginals.json": _candidate_marginals_case,
    "dependence_diagnostics.json": _dependence_diagnostics_case,
    "joint_model.json": _joint_model_case,
    "event_slots.json": _event_slots_case,
    "candidate_pools.json": _candidate_pools_case,
    "rejected_draws.json": _rejected_draws_case,
    "observed_donor_index.json": _observed_donor_index_case,
    "synthetic_forcing.nc": _synthetic_forcing_case,
    "synthesis_statistics.nc": _synthesis_statistics_case,
    "simulated_labels.json": _simulated_labels_case,
    "commensurability.json": _commensurability_case,
    "modelled_statistics.json": _modelled_statistics_case,
    "observed_occurrence.json": _occurrence_case,
    "simulated_occurrence.json": _occurrence_case,
    "lag_supports.json": _lag_supports_case,
}
"""One case per passed file, keyed by the file name the graph declares."""


def passed_pairs(table: tuple[RuleSpec, ...] = GRAPH) -> dict[str, tuple[tuple[str, str, str, str], ...]]:
    """Each passed file of `table` and its `(writer row, writer system, reader row, reader system)` pairs.

    A passed file is a declared output of a row that a row of another system reads, in its `reads` or its
    `reached_reads`. A `table` argument lets a test pass a graph carrying an extra passed file.
    """
    producers = {output: (rule.name, rule.system) for rule in table for output in rule.outputs}
    pairs: dict[str, list[tuple[str, str, str, str]]] = {}
    for rule in table:
        reads = (*rule.reads, *(read.artifact for read in rule.reached_reads))
        for read in reads:
            producer = producers.get(read)
            if producer is not None and producer[1] != rule.system:
                pairs.setdefault(read, []).append((producer[0], producer[1], rule.name, rule.system))
    return {name: tuple(entries) for name, entries in pairs.items()}


def check_passed_file_cases(table: tuple[RuleSpec, ...] = GRAPH, cases: Mapping[str, Case] = CASES) -> None:
    """Fail naming every passed file of `table` that `cases` has no case for.

    One message names each missing file with every writer-to-reader pair of the graph that makes it passed, so a
    graph carrying an extra passed file with no case fails here.
    """
    pairs = passed_pairs(table)
    missing = [name for name in sorted(pairs) if name not in cases]
    if missing:
        described = "; ".join(
            f"{name} ({', '.join(f'{writer} -> {reader}' for writer, _, reader, _ in pairs[name])})" for name in missing
        )
        raise AssertionError(f"passed files with no case: {described}")


def missing_cases(table: tuple[RuleSpec, ...] = GRAPH, cases: Mapping[str, Case] = CASES) -> tuple[str, ...]:
    """The passed files of `table` that `cases` has no case for, sorted by file name."""
    return tuple(sorted(name for name in passed_pairs(table) if name not in cases))


def test_every_passed_file_has_a_case() -> None:
    """Every file one system's row writes and another's reads has a case in `CASES`."""
    check_passed_file_cases()


def test_a_graph_with_an_extra_passed_file_and_no_case_fails() -> None:
    """A graph row pair passing a file the case table does not name fails the check, naming the file."""
    table = (
        *GRAPH,
        RuleSpec(name="extra_writer", system="extra-writer-system", outputs=("extra_passed.json",)),
        RuleSpec(
            name="extra_reader",
            system="extra-reader-system",
            reads=("extra_passed.json",),
            outputs=("extra_read.json",),
        ),
    )
    with pytest.raises(
        AssertionError, match=r"passed files with no case.*extra_passed\.json.*extra_writer -> extra_reader"
    ):
        check_passed_file_cases(table)
    assert "extra_passed.json" in missing_cases(table)


def test_every_case_names_a_passed_file_of_the_graph() -> None:
    """No case is a leftover for a file the graph does not pass between two systems."""
    pairs = passed_pairs()
    stale = sorted(name for name in CASES if name not in pairs)
    assert stale == [], f"cases for files the graph does not pass: {stale}"


@pytest.mark.parametrize("name", sorted(CASES))
def test_a_passed_file_goes_from_its_writer_to_its_reader(name: str, tmp_path: Path) -> None:
    """Each passed file is written through its writer and read back through its reader."""
    assert name in passed_pairs(), f"{name} is no passed file of the graph"
    CASES[name](tmp_path / name)
