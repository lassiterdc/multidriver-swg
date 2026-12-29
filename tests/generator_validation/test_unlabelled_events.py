"""Check validation's acceptance of the published `none` label: reported, in no sample, and never assigned here.

Each case runs on a copy of the complete-run fixture whose published labels are rewritten through their one writer.
"""

from __future__ import annotations

import json
import shutil
from pathlib import Path

import pytest

from multidriver_swg.combined_event_identification.simulated_labels import write_simulated_labels
from multidriver_swg.generator_validation import cells as cells_module
from multidriver_swg.generator_validation.cells import build_cells, simulated_frame
from multidriver_swg.generator_validation.inputs import SIMULATED_LABELS, InputError, read_inputs
from multidriver_swg.generator_validation.record import validate_record
from multidriver_swg.generator_validation.routes import resolve_routes
from multidriver_swg.generator_validation.rule import run_validation
from multidriver_swg.run_configuration.seed_propagation import seed_keyring
from tests.generator_validation.fixtures import COMPLETE_RUN_LABELS, write_complete_run


@pytest.fixture(scope="module")
def base_run(tmp_path_factory: pytest.TempPathFactory) -> Path:
    directory = tmp_path_factory.mktemp("complete_run")
    write_complete_run(directory)
    return directory


@pytest.fixture
def run(base_run: Path, tmp_path: Path) -> Path:
    return Path(shutil.copytree(base_run, tmp_path / "run"))


@pytest.fixture
def fast_cells(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cells_module, "TAU_SAMPLES", 19)
    monkeypatch.setattr(cells_module, "CELL_REPLICATES", 1)


def _labels_with_unlabelled() -> dict[str, str]:
    """The fixture's labels with `rain_0_1` marked `none` and `rain_0_2` typed `combined`."""
    labels = dict(COMPLETE_RUN_LABELS)
    labels["rain_0_1"] = "none"
    labels["rain_0_2"] = "combined"
    return labels


def test_a_none_label_is_read_kept_and_reported_over_the_assigned_events(run: Path, fast_cells: None) -> None:
    """`none` is an accepted label: the reader keeps it, and the record reports its count over every assigned event."""
    labels = _labels_with_unlabelled()
    write_simulated_labels(labels, run / SIMULATED_LABELS)
    loaded = read_inputs(run)
    assert loaded.simulated_labels["rain_0_1"] == "none"
    assert [event.slot_key for event in loaded.unlabelled_events] == ["rain_0_1"]
    by_key = {event.slot_key: event.event_class for event in loaded.simulated_events}
    assert by_key["rain_0_1"] == "none"
    assert by_key["rain_0_2"] == "combined"
    assert len(loaded.simulated_events) == len(labels)

    output = run / "out" / "validation_results.json"
    routes = resolve_routes({"tau_statistic": "kendall_tau_b"})
    run_validation(
        run,
        {"validation_results.json": output},
        routes,
        seed_keyring(41, "generator_validation", {}),
        save=lambda f, n: None,
    )
    document = json.loads(output.read_text(encoding="utf-8"))
    validate_record(document)
    assert document["unlabelled_events"] == {"count": 1, "simulated_events": len(labels)}


def test_a_none_labelled_event_enters_no_types_sample(run: Path) -> None:
    """The `none` event is in no class's frame: each class's simulated sample drops it, and `none` is no class."""
    labels = _labels_with_unlabelled()
    write_simulated_labels(labels, run / SIMULATED_LABELS)
    loaded = read_inputs(run)
    assert set(loaded.classes) == {"rain", "surge", "combined"}
    assert "none" not in {cell.event_class for cell in build_cells(loaded)}
    sizes = {event_class: len(simulated_frame(loaded, event_class)) for event_class in loaded.classes}
    assert sum(sizes.values()) == len(labels) - 1
    assert len(simulated_frame(loaded, "none")) == 0
    assert len(loaded.unlabelled_events) == 1
    assert loaded.unlabelled_events[0].slot_key == "rain_0_1"


def test_a_removed_label_is_refused_by_its_slot_key(run: Path) -> None:
    """A slot key with no label entry is a missing label, refused naming the key even though `none` is accepted."""
    labels = _labels_with_unlabelled()
    del labels["surge_0_1"]
    write_simulated_labels(labels, run / SIMULATED_LABELS)
    with pytest.raises(InputError, match=r"simulated_labels\.json.*surge_0_1"):
        read_inputs(run)


def test_a_label_outside_the_four_words_is_refused_naming_its_slot_and_word(run: Path) -> None:
    path = run / SIMULATED_LABELS
    document = json.loads(path.read_text(encoding="utf-8"))
    document["labels"]["rain_0_1"] = "hail"
    path.write_text(json.dumps(document), encoding="utf-8")
    with pytest.raises(InputError, match=r"simulated_labels\.json.*rain_0_1.*hail"):
        read_inputs(run)
