"""Check the validation input reader: what it reads from the published artifacts and what it refuses, by name.

Every case runs on copies of the complete-run fixture, so the reader sees files in the shapes the siblings publish and
no sibling's computing code is called to build the inputs under test.
"""

from __future__ import annotations

import json
import shutil
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
import xarray as xr

from multidriver_swg.generator_validation.inputs import (
    CANDIDATE_POOLS,
    COMMENSURABILITY,
    EVENT_SET,
    EVENT_SLOTS,
    MODELLED_STATISTICS,
    OBSERVED_OCCURRENCE,
    OBSERVED_RECORD,
    REJECTED_DRAWS,
    REQUIRED_INPUTS,
    SIMULATED_LABELS,
    SIMULATED_OCCURRENCE,
    SYNTHESIS_STATISTICS,
    SYNTHETIC_FORCING,
    InputError,
    read_inputs,
)
from tests.generator_validation.fixtures import (
    COMPLETE_RUN_LABELS,
    COMPLETE_RUN_MODELLED_STATISTICS,
    write_complete_run,
)

RULINGS = {"_b7.1_qaqc_simulated_events.py:1-116": {72: "LICENSED"}}


def _named(name: str) -> str:
    return name.replace(".", r"\.")


@pytest.fixture(scope="module")
def base_run(tmp_path_factory: pytest.TempPathFactory) -> Path:
    directory = tmp_path_factory.mktemp("base_run")
    write_complete_run(directory)
    return directory


@pytest.fixture
def run(base_run: Path, tmp_path: Path) -> Path:
    """A fresh copy of the complete-run fixture that one case may damage."""
    return Path(shutil.copytree(base_run, tmp_path / "run"))


def _edit(directory: Path, name: str, change: Callable[[Any], Any]) -> None:
    """Rewrite one JSON input: `change` edits the document in place or returns its replacement."""
    path = directory / name
    document = json.loads(path.read_text(encoding="utf-8"))
    replacement = change(document)
    path.write_text(json.dumps(document if replacement is None else replacement), encoding="utf-8")


def test_the_reader_loads_every_published_input_and_only_assigned_simulated_events(base_run: Path) -> None:
    """The fixture's events, counts, slots and labels reach the loaded value; a rejected candidate row does not."""
    loaded = read_inputs(base_run)
    assert set(loaded.paths) == set(REQUIRED_INPUTS)
    assert set(loaded.classes) == set(COMPLETE_RUN_MODELLED_STATISTICS)
    assert {name: list(stats) for name, stats in loaded.modelled_statistics.items()} == COMPLETE_RUN_MODELLED_STATISTICS
    observed_by_class = {
        event_class: [event for event in loaded.observed_events if event.event_class == event_class]
        for event_class in loaded.classes
    }
    assert {name: len(events) for name, events in observed_by_class.items()} == {"rain": 8, "surge": 6, "combined": 5}
    # A published null statistic stays null: the reader neither fills it nor drops the event.
    assert observed_by_class["rain"][-1].statistics["peak_intensity"] is None
    assert {event.slot_key: event.event_class for event in loaded.simulated_events} == COMPLETE_RUN_LABELS
    assert dict(loaded.simulated_labels) == COMPLETE_RUN_LABELS
    first_rain = next(event for event in loaded.simulated_events if event.slot_key == "rain_0_1")
    assert first_rain.statistics["rainfall_depth"] == pytest.approx(2.4)
    assert loaded.observed_occurrence.values("rain") == (2, 2, 1, 2)
    assert loaded.simulated_occurrence.values("combined") == (1, 2, 1, 1)
    assert loaded.observed_occurrence.values("not_a_column") == ()
    assert len(loaded.slots) == len(COMPLETE_RUN_LABELS)
    assert set(loaded.candidate_pools) == {"rain", "surge", "combined"}
    assert [len(pool.vectors) for pool in loaded.candidate_pools.values()] == [0, 0, 0]
    assert dict(loaded.rejected_draws) == {}
    assert len(loaded.synthetic_forcing.data_vars) > 0


def test_the_three_input_forms_read_the_same_run(base_run: Path) -> None:
    """A directory, a mapping of names to paths and an iterable of paths name the same twelve files."""
    from_directory = read_inputs(base_run)
    mapping = {name: base_run / name for name in REQUIRED_INPUTS}
    from_mapping = read_inputs(mapping)
    from_iterable = read_inputs(list(mapping.values()))
    assert from_directory.paths == from_mapping.paths == from_iterable.paths
    assert from_mapping.simulated_events == from_directory.simulated_events == from_iterable.simulated_events


def test_the_reader_opens_only_the_declared_inputs(run: Path) -> None:
    """A file beside the inputs that the rule does not declare, such as the model-format output, is never read."""
    (run / "boundary_conditions.nc").write_text("{ this is not JSON", encoding="utf-8")
    loaded = read_inputs(run)
    assert "boundary_conditions.nc" not in loaded.paths
    assert set(loaded.paths) == set(REQUIRED_INPUTS)


@pytest.mark.parametrize("missing", REQUIRED_INPUTS)
def test_a_missing_input_is_refused_naming_it(base_run: Path, missing: str) -> None:
    """Without any one required input the reader refuses, in the mapping form and in the directory form."""
    mapping = {name: base_run / name for name in REQUIRED_INPUTS if name != missing}
    with pytest.raises(InputError, match=_named(missing)):
        read_inputs(mapping)


@pytest.mark.parametrize("missing", REQUIRED_INPUTS)
def test_a_deleted_file_in_a_directory_is_refused_naming_it(run: Path, missing: str) -> None:
    (run / missing).unlink()
    with pytest.raises(InputError, match=_named(missing)):
        read_inputs(run)


def test_a_simulated_event_with_no_published_label_is_refused_and_never_labelled(run: Path) -> None:
    """The label input is named; the reader does not fall back on the event's own type column."""
    _edit(run, SIMULATED_LABELS, _drop_first_rain_label)
    with pytest.raises(InputError, match=r"simulated_labels\.json.*rain_0_1"):
        read_inputs(run)


@pytest.mark.equivalence(unit="_b7.1_qaqc_simulated_events.py:1-116", system="generator-validation")
def test_simulated_event_labels_are_read_from_the_published_label_and_never_assigned(run: Path) -> None:
    """The class of a simulated event is its published label, whatever its statistics or its table type say.

    The legacy script re-labelled each simulated event from its rain depth; the reader carries no such rule. An event
    whose statistics and `event_type` column say rain, but whose published label says surge, is a surge event.
    """
    _edit(run, SIMULATED_LABELS, lambda document: document["labels"].update({"rain_0_1": "surge"}))
    loaded = read_inputs(run)
    by_key = {event.slot_key: event for event in loaded.simulated_events}
    assert by_key["rain_0_1"].event_class == "surge"
    assert by_key["rain_0_1"].statistics["rainfall_depth"] == pytest.approx(2.4)
    assert by_key["rain_0_2"].event_class == "rain"
    surge_count = sum(label == "surge" for label in COMPLETE_RUN_LABELS.values())
    assert sum(event.event_class == "surge" for event in loaded.simulated_events) == surge_count + 1


def test_a_label_outside_the_event_classes_is_refused(run: Path) -> None:
    _edit(run, SIMULATED_LABELS, lambda document: document["labels"].update({"rain_0_1": "hail"}))
    with pytest.raises(InputError, match=r"simulated_labels\.json.*rain_0_1.*hail"):
        read_inputs(run)


def test_the_label_list_form_is_read_and_a_repeated_slot_key_is_refused(run: Path) -> None:
    listed = [{"slot_key": key, "event_class": label} for key, label in COMPLETE_RUN_LABELS.items()]
    _edit(run, SIMULATED_LABELS, lambda _document: listed)
    assert dict(read_inputs(run).simulated_labels) == COMPLETE_RUN_LABELS
    _edit(run, SIMULATED_LABELS, lambda document: [*document, document[0]])
    with pytest.raises(InputError, match=r"simulated_labels\.json.*repeats"):
        read_inputs(run)


def _drop_first_rain_label(document: dict[str, Any]) -> None:
    del document["labels"]["rain_0_1"]


def _drop_assembled(document: dict[str, Any]) -> None:
    del document["assembled_candidates"]


def _repeat_event(document: dict[str, Any]) -> None:
    document["events"].append(document["events"][0])


def _event_without_statistics(document: dict[str, Any]) -> None:
    del document["events"][0]["statistics"]


def _text_statistic(document: dict[str, Any]) -> None:
    document["events"][0]["statistics"]["rainfall_depth"] = "high"


def _wrong_kind(document: dict[str, Any]) -> None:
    document["kind"] = "simulated"


def _short_rows(document: dict[str, Any]) -> None:
    document["rows"].pop()


def _any_mismatch(document: dict[str, Any]) -> None:
    document["rows"][0]["any"] += 1


def _fractional_count(document: dict[str, Any]) -> None:
    document["rows"][0]["rain"] = 1.5


def _repeat_slot(document: dict[str, Any]) -> None:
    document["slots"].append(document["slots"][0])


def _zero_number_slot(document: dict[str, Any]) -> None:
    document["slots"][0]["event_number"] = 0


def _double_underscore_statistic(document: dict[str, Any]) -> None:
    document["rain"][0] = "rain__depth"


def _repeat_statistic(document: dict[str, Any]) -> None:
    document["rain"].append(document["rain"][0])


def _empty_statistics(document: dict[str, Any]) -> None:
    document["rain"] = []


def _no_intervals(document: dict[str, Any]) -> None:
    del document["intervals"]


def _drop_pool_drawn(document: dict[str, Any]) -> None:
    del document["pools"]["rain"]["drawn"]


def _unknown_pool_type(document: dict[str, Any]) -> None:
    document["pools"]["hail"] = document["pools"]["rain"]


def _pool_vector_lacks_statistic(document: dict[str, Any]) -> None:
    pool = document["pools"]["rain"]
    pool["statistics"] = ["peak"]
    pool["vectors"] = [{"other": 1.0}]


def _unknown_rejected_type(document: dict[str, Any]) -> None:
    document["rejected"].append({"event_type": "hail", "drawn": 1, "invalid": 0, "other_type": 0, "vectors": []})


@pytest.mark.parametrize(
    ("name", "damage", "expected"),
    [
        (OBSERVED_RECORD, _drop_assembled, r"observed_record\.json.*assembled_candidates"),
        (EVENT_SET, _repeat_event, r"event_set\.json.*more than once"),
        (EVENT_SET, _event_without_statistics, r"event_set\.json.*statistics"),
        (EVENT_SET, _text_statistic, r"event_set\.json.*neither a number nor null"),
        (OBSERVED_OCCURRENCE, _wrong_kind, r"observed_occurrence\.json.*kind"),
        (SIMULATED_OCCURRENCE, _short_rows, r"simulated_occurrence\.json.*year_count"),
        (OBSERVED_OCCURRENCE, _any_mismatch, r"observed_occurrence\.json.*rows\[0\]\.any"),
        (OBSERVED_OCCURRENCE, _fractional_count, r"observed_occurrence\.json.*whole number"),
        (EVENT_SLOTS, _repeat_slot, r"event_slots\.json.*repeats"),
        (EVENT_SLOTS, _zero_number_slot, r"event_slots\.json.*whole number"),
        (CANDIDATE_POOLS, _drop_pool_drawn, r"candidate_pools\.json.*drawn"),
        (CANDIDATE_POOLS, _unknown_pool_type, r"candidate_pools\.json.*hail"),
        (CANDIDATE_POOLS, _pool_vector_lacks_statistic, r"candidate_pools\.json.*vectors\[0\].*'other'"),
        (REJECTED_DRAWS, _unknown_rejected_type, r"rejected_draws\.json.*hail"),
        (MODELLED_STATISTICS, _double_underscore_statistic, r"modelled_statistics\.json.*'__'"),
        (MODELLED_STATISTICS, _repeat_statistic, r"modelled_statistics\.json.*repeats"),
        (MODELLED_STATISTICS, _empty_statistics, r"modelled_statistics\.json.*non-empty list"),
        (COMMENSURABILITY, _no_intervals, r"commensurability\.json.*intervals"),
    ],
)
def test_a_malformed_document_is_refused_naming_the_input_and_the_field(
    run: Path, name: str, damage: Callable[[Any], None], expected: str
) -> None:
    _edit(run, name, damage)
    with pytest.raises(InputError, match=expected):
        read_inputs(run)


@pytest.mark.parametrize(
    "name", [name for name in REQUIRED_INPUTS if name not in (SYNTHESIS_STATISTICS, SYNTHETIC_FORCING)]
)
def test_a_json_input_that_is_not_json_is_refused_naming_it(run: Path, name: str) -> None:
    (run / name).write_text("{ not json", encoding="utf-8")
    with pytest.raises(InputError, match=_named(name) + ".*not JSON"):
        read_inputs(run)


@pytest.mark.parametrize(
    "name", [name for name in REQUIRED_INPUTS if name not in (SYNTHESIS_STATISTICS, SYNTHETIC_FORCING)]
)
def test_a_json_input_that_is_not_utf8_is_refused_naming_it(run: Path, name: str) -> None:
    """Bytes that are not UTF-8 text are refused naming the input, never a bare decoding error."""
    (run / name).write_bytes(b"\xff\xfe\x00")
    with pytest.raises(InputError, match=_named(name) + ".*cannot be read"):
        read_inputs(run)


@pytest.mark.parametrize("name", [SYNTHESIS_STATISTICS, SYNTHETIC_FORCING])
def test_an_empty_or_unreadable_netcdf_input_is_refused_naming_it(run: Path, name: str) -> None:
    (run / name).write_bytes(b"")
    with pytest.raises(InputError, match=_named(name) + ".*empty"):
        read_inputs(run)
    (run / name).write_bytes(b"this is not a NetCDF-4 file")
    with pytest.raises(InputError, match=_named(name) + ".*cannot be read"):
        read_inputs(run)


def test_a_statistics_table_naming_an_assigned_event_twice_is_refused(run: Path) -> None:
    """Two assigned rows for one emission identity would count one simulated event twice, so the reader refuses it."""
    path = run / SYNTHESIS_STATISTICS
    with xr.open_dataset(path, group="tables/statistics", engine="netcdf4") as opened:
        table = opened.load()
    identities = table["emission_identity"].to_numpy().copy()
    assigned = [index for index, outcome in enumerate(table["candidate_outcome"].to_numpy()) if outcome == "assigned"]
    identities[assigned[1]] = identities[assigned[0]]
    table["emission_identity"] = (table["emission_identity"].dims, identities)
    damaged = run / "damaged.nc"
    table.to_netcdf(damaged, group="tables/statistics", engine="netcdf4")
    damaged.replace(path)
    with pytest.raises(InputError, match=r"synthesis_statistics\.nc.*repeats assigned emission_identity"):
        read_inputs(run)


def test_a_mapping_with_a_non_path_value_or_a_non_text_key_is_refused(base_run: Path) -> None:
    mapping: dict[Any, Any] = {name: base_run / name for name in REQUIRED_INPUTS}
    with pytest.raises(InputError, match="keyed by artifact file name"):
        read_inputs({**mapping, 3: base_run})
    with pytest.raises(InputError, match="not a path"):
        read_inputs({**mapping, OBSERVED_RECORD: 3})
    with pytest.raises(InputError, match="is not a mapping of the required inputs or a directory"):
        read_inputs(base_run / "nowhere")


def test_a_repeated_json_object_key_is_refused_naming_the_input_and_the_key(run: Path) -> None:
    """json.loads would keep the last of two equal keys, so a label published twice would pass unnoticed."""
    path = run / SIMULATED_LABELS
    path.write_text('{"labels": {"rain_0_1": "rain", "rain_0_1": "surge"}}', encoding="utf-8")
    with pytest.raises(InputError, match=r"simulated_labels\.json.*repeats the JSON object key .rain_0_1."):
        read_inputs(run)
