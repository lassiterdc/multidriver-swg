"""Tests of the main-configuration edit the event-definition configuration owns, and of the identifier grammar it publishes.

Each file below is a commented main-configuration fragment in the form a run states it, so a test of an edit reads the bytes
the edit leaves as well as the values: the edit exists to change one key and leave the operator's comments and layout alone.
"""

from __future__ import annotations

import tomllib
from pathlib import Path

import pytest

from multidriver_swg.combined_event_identification import ConfigurationError, configuration
from multidriver_swg.combined_event_identification.configuration import (
    read_exclusion_identifier,
    stage_event_definition_table,
    threshold_address,
    update_event_definition_table,
)

DOCUMENT = """\
# The run's main configuration. Operator notes live here.
rule = "main_configuration_v1"

[combined_event_identification]
# Rain first.
[combined_event_identification.rain]
method = "single_duration"  # the rain method
separation = "12h"

[combined_event_identification.rain.methods.single_duration]
threshold_duration = "6h"
threshold = 25.0  # millimetres

[combined_event_identification.surge]
method = "peak_threshold"
separation = "24h"

[combined_event_identification.surge.methods.peak_threshold]
threshold = 3.5 # feet

[combined_event_identification.exclusions]
# Kept events are those missing at most this much.
percent_missing = 10
events = ["rain:radar:2019-01-01T00:00:00"]

[other_table]
keep = "this"
"""


def _write(tmp_path: Path, text: str = DOCUMENT) -> Path:
    path = tmp_path / "main.toml"
    path.write_bytes(text.encode("utf-8"))
    return path


def _accept(_: Path) -> None:
    return None


def _refuse(_: Path) -> None:
    raise RuntimeError("the validator refuses this file")


def test_replacing_exclusions_leaves_the_table_holding_events_alone(tmp_path: Path) -> None:
    path = _write(tmp_path)

    update_event_definition_table(path, exclusions={"events": ["e1:radar:2020-01-01T00:00:00"]}, validate=_accept)

    held = tomllib.loads(path.read_text())
    assert held["combined_event_identification"]["exclusions"] == {"events": ["e1:radar:2020-01-01T00:00:00"]}
    assert held["other_table"] == {"keep": "this"}
    assert not list(tmp_path.glob("*.partial"))


@pytest.mark.parametrize(
    ("variable", "old", "new"),
    [
        ("rain", "threshold = 25.0  # millimetres", "threshold = 31.5  # millimetres"),
        ("surge", "threshold = 3.5 # feet", "threshold = 4.0 # feet"),
    ],
)
def test_a_threshold_is_written_at_its_address_and_every_other_byte_is_kept(
    tmp_path: Path, variable: str, old: str, new: str
) -> None:
    path = _write(tmp_path)
    value = float(new.split("=")[1].split("#")[0])

    update_event_definition_table(path, threshold=(variable, value), validate=_accept)

    assert path.read_text() == DOCUMENT.replace(old, new)


def test_a_threshold_update_keeps_crlf_documents_in_crlf(tmp_path: Path) -> None:
    path = _write(tmp_path, DOCUMENT.replace("\n", "\r\n"))

    update_event_definition_table(path, threshold=("rain", 40.0), exclusions={"events": []}, validate=_accept)

    text = path.read_bytes().decode()
    assert text.count("\n") == text.count("\r\n")
    held = tomllib.loads(text)["combined_event_identification"]
    assert held["rain"]["methods"]["single_duration"]["threshold"] == 40.0
    assert held["exclusions"] == {"events": []}


def test_a_refusing_validator_leaves_the_file_unchanged_and_no_partial(tmp_path: Path) -> None:
    path = _write(tmp_path)
    before = path.read_bytes()

    with pytest.raises(RuntimeError, match="validator refuses"):
        stage_event_definition_table(path, threshold=("rain", 30.0), validate=_refuse)

    assert path.read_bytes() == before
    assert not list(tmp_path.glob("*.partial"))


def test_the_validator_reads_the_proposed_file_and_discard_removes_it(tmp_path: Path) -> None:
    path = _write(tmp_path)
    before = path.read_bytes()
    seen: list[float] = []

    def validate(staged: Path) -> None:
        assert staged != path
        seen.append(
            tomllib.loads(staged.read_text())["combined_event_identification"]["surge"]["methods"]["peak_threshold"][
                "threshold"
            ]
        )

    staged = stage_event_definition_table(path, threshold=("surge", 5.0), validate=validate)
    assert seen == [5.0]
    assert staged.staged.exists()
    assert path.read_bytes() == before

    staged.discard()

    assert not list(tmp_path.glob("*.partial"))
    assert path.read_bytes() == before


def test_commit_renames_the_staged_file_over_the_target(tmp_path: Path) -> None:
    path = _write(tmp_path)

    stage_event_definition_table(path, threshold=("surge", 5.0), validate=_accept).commit()

    assert (
        tomllib.loads(path.read_text())["combined_event_identification"]["surge"]["methods"]["peak_threshold"][
            "threshold"
        ]
        == 5.0
    )
    assert not list(tmp_path.glob("*.partial"))


@pytest.mark.parametrize("value", [float("nan"), float("inf"), "high", True])
def test_a_threshold_that_is_no_finite_number_is_refused_before_anything_is_written(
    tmp_path: Path, value: object
) -> None:
    path = _write(tmp_path)

    with pytest.raises(ConfigurationError):
        stage_event_definition_table(path, threshold=("rain", value), validate=_accept)

    assert path.read_text() == DOCUMENT
    assert not list(tmp_path.glob("*.partial"))


@pytest.mark.parametrize(
    "exclusions",
    [{"percent_missing": 101}, {"events": ["rain:radar:x:2020-01-01T00:00:00"]}, {"other": 1}, {"events": "e1"}],
)
def test_exclusions_the_reader_refuses_are_refused_before_anything_is_written(
    tmp_path: Path, exclusions: dict[str, object]
) -> None:
    path = _write(tmp_path)

    with pytest.raises(ConfigurationError):
        stage_event_definition_table(path, exclusions=exclusions, validate=_accept)

    assert path.read_text() == DOCUMENT
    assert not list(tmp_path.glob("*.partial"))


def test_an_edit_that_states_nothing_is_refused(tmp_path: Path) -> None:
    with pytest.raises(ConfigurationError, match="neither"):
        stage_event_definition_table(_write(tmp_path), validate=_accept)


def test_threshold_address_follows_the_selected_method() -> None:
    table = tomllib.loads(DOCUMENT)["combined_event_identification"]

    assert threshold_address(table, "rain") == ("rain", "methods", "single_duration", "threshold")
    assert threshold_address(table, "surge") == ("surge", "methods", "peak_threshold", "threshold")


def test_threshold_address_refuses_a_method_that_states_a_count_and_a_variable_outside_the_two() -> None:
    table = {
        "rain": {"method": "single_duration", "methods": {"single_duration": {"target_events_per_year": 2}}},
        "surge": {"methods": {}},
    }

    with pytest.raises(ConfigurationError, match=r"rain\.methods\.single_duration\.threshold"):
        threshold_address(table, "rain")
    with pytest.raises(ConfigurationError, match=r"surge\.method'"):
        threshold_address(table, "surge")
    with pytest.raises(ConfigurationError, match="not one of"):
        threshold_address(table, "wind")


def test_the_identifier_reader_returns_the_parts_the_loader_reads() -> None:
    assert read_exclusion_identifier("rain:radar:2020-01-01T00:00:00") == ("rain", "radar", "2020-01-01T00:00:00")
    assert read_exclusion_identifier("surge:gauge:2020-01-01") == ("surge", "gauge", "2020-01-01")


@pytest.mark.parametrize(
    "text", ["rain:radar", ":radar:2020-01-01", "rain::2020-01-01", "rain:radar:x:2020-01-01T00:00:00", 7]
)
def test_the_identifier_reader_refuses_what_the_loader_refuses(text: object) -> None:
    with pytest.raises(ConfigurationError, match=r"exclusions\.events"):
        read_exclusion_identifier(text)
    with pytest.raises(ConfigurationError):
        configuration._identifier(text, "exclusions.events[0]")


@pytest.mark.parametrize(
    "name",
    [
        "EVENT_DEFINITION_TABLE",
        "read_exclusion_identifier",
        "stage_event_definition_table",
        "threshold_address",
        "update_event_definition_table",
    ],
)
def test_each_name_the_update_adds_is_published_by_the_module_and_the_package(name: str) -> None:
    from multidriver_swg import combined_event_identification

    assert name in configuration.__all__
    assert name in combined_event_identification.__all__
    assert getattr(combined_event_identification, name) is getattr(configuration, name)
