"""Review checks: one reader per passed file, and each reader refuses a malformed file.

Validation reads a copy of the complete-run fixture with one file damaged in a way only that file's one reader rejects.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from pathlib import Path

import pytest

from multidriver_swg.generator_validation.inputs import InputError, read_inputs
from multidriver_swg.marginal_distribution_fitting.modelled_statistics import (
    ModelledStatisticsError,
    read_modelled_statistics,
)
from tests.generator_validation.fixtures import write_complete_run


def test_the_modelled_statistics_reader_refuses_a_repeated_class_key(tmp_path: Path) -> None:
    """A repeated class is refused naming it; keeping the last list silently drops modelled statistics."""
    path = tmp_path / "modelled_statistics.json"
    path.write_text('{"rain": ["rainfall_depth"], "rain": ["peak_intensity"]}', encoding="utf-8")
    with pytest.raises(ModelledStatisticsError, match="rain"):
        read_modelled_statistics(path)


@pytest.mark.parametrize(
    ("name", "damage"),
    [
        ("event_set.json", lambda document: document.update(schema=99)),
        ("simulated_occurrence.json", lambda document: document.update(occurrence_model="no-such-model")),
        ("observed_record.json", lambda document: document.pop("rain_series", None)),
    ],
)
def test_validation_refuses_what_the_files_one_reader_refuses(
    tmp_path: Path, name: str, damage: Callable[[dict], None]
) -> None:
    """Validation calls the writing system's reader, so it admits nothing that reader refuses."""
    write_complete_run(tmp_path)
    path = tmp_path / name
    document = json.loads(path.read_text(encoding="utf-8"))
    damage(document)
    path.write_text(json.dumps(document), encoding="utf-8")
    with pytest.raises(InputError, match=name.replace(".", r"\.")):
        read_inputs(tmp_path)


@pytest.mark.parametrize(
    ("name", "key"),
    [
        ("event_set.json", "events"),
        ("observed_occurrence.json", "year_count"),
        ("observed_record.json", "rain_series"),
    ],
)
def test_validation_refuses_a_repeated_object_key(tmp_path: Path, name: str, key: str) -> None:
    """A repeated key is refused naming the file and key; keeping the last value silently drops the first."""
    write_complete_run(tmp_path)
    path = tmp_path / name
    text = path.read_text(encoding="utf-8").lstrip()
    path.write_text(f'{{"{key}": null, {text[1:]}', encoding="utf-8")
    with pytest.raises(InputError, match=rf"{name}.*{key}".replace(".json", r"\.json")):
        read_inputs(tmp_path)
