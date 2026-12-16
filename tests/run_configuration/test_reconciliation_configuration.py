"""The `[reconciliation]` table: one relative and one absolute tolerance per registered pair, no default, refused at load.

Class: NEW CAPABILITY. A run configuration that names `[timeseries_synthesis]` now states the tolerances the publication
gate reconciles under, and every refusal happens in `MainConfiguration.load`, before any data is read.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

from multidriver_swg.boundary_condition_output.reconciliation import registered_pair_names
from multidriver_swg.run_configuration.main_configuration import (
    ComputeSystemTables,
    MainConfiguration,
    MainConfigurationError,
    ReconciliationConfiguration,
    ReconciliationToleranceConfiguration,
)
from tests.test_main_configuration import _document, _toml

if TYPE_CHECKING:
    from pathlib import Path

PAIRS = registered_pair_names()
SYNTHESIS = '\n[timeseries_synthesis.donor]\nroute = "legacy_two_search"\n'


def reconciliation_toml(omit: tuple[str, str] | None = None) -> str:
    """A `[reconciliation]` table stating every registered pair, minus the `(pair, key)` that `omit` names."""
    text = ""
    for pair in PAIRS:
        text += f"\n[reconciliation.{pair}]\n"
        if omit != (pair, "rtol"):
            text += "rtol = 0.0\n"
        if omit != (pair, "atol"):
            text += "atol = 0.05\n"
    return text


def load(tmp_path: Path, extra: str) -> MainConfiguration:
    """Load a conforming document followed by `extra`."""
    path = tmp_path / "run_configuration.toml"
    path.write_text(_toml(_document()) + extra, encoding="utf-8")
    return MainConfiguration.load(path)


def refused(tmp_path: Path, extra: str) -> str:
    """Load a conforming document followed by `extra`, assert a refusal, return its message."""
    with pytest.raises(MainConfigurationError) as caught:
        load(tmp_path, extra)
    return str(caught.value)


def test_a_complete_table_loads_with_each_pairs_tolerances_and_round_trips(tmp_path: Path) -> None:
    """The stated tolerances are the ones the configuration holds, and the record document reads back to them.

    Killed by: a loader that drops a key or applies one pair's tolerance to the other, or a record without the table.
    """
    stated = {pair: (position * 0.001, position + 0.5) for position, pair in enumerate(PAIRS)}
    extra = SYNTHESIS + "".join(
        f"\n[reconciliation.{pair}]\nrtol = {rtol}\natol = {atol}\n" for pair, (rtol, atol) in stated.items()
    )

    configuration = load(tmp_path, extra)

    assert configuration.reconciliation is not None
    assert {pair: (t.rtol, t.atol) for pair, t in configuration.reconciliation.tolerances.items()} == stated
    document = configuration.compute_system_tables().to_document()
    assert document["reconciliation"] == {pair: {"rtol": rtol, "atol": atol} for pair, (rtol, atol) in stated.items()}
    assert ComputeSystemTables.from_document(document, "the record").reconciliation == configuration.reconciliation


def test_a_file_naming_timeseries_synthesis_without_the_table_is_refused(tmp_path: Path) -> None:
    """Naming timeseries synthesis with no `[reconciliation]` is refused, and a file naming neither loads.

    Killed by: defaulting the tolerances, or requiring the table of every run.
    """
    assert "reconciliation" in refused(tmp_path, SYNTHESIS)
    assert load(tmp_path, "").reconciliation is None


@pytest.mark.parametrize("key", ["rtol", "atol"])
def test_a_pair_missing_either_tolerance_is_refused_naming_the_field(tmp_path: Path, key: str) -> None:
    """Each tolerance is required on its own; the refusal names `reconciliation.{pair}.{key}`.

    Killed by: a default of 0 for the missing tolerance.
    """
    message = refused(tmp_path, SYNTHESIS + reconciliation_toml(omit=(PAIRS[0], key)))
    assert f"reconciliation.{PAIRS[0]}.{key}" in message


def test_an_unregistered_pair_and_an_omitted_pair_are_each_refused(tmp_path: Path) -> None:
    """A pair the registry does not hold configures nothing, and a registered pair left out would run on no tolerance.

    Killed by: accepting any pair name, or checking only the names the file states.
    """
    unknown = reconciliation_toml() + "\n[reconciliation.not_a_pair]\nrtol = 0.0\natol = 0.0\n"
    assert "reconciliation.not_a_pair" in refused(tmp_path, SYNTHESIS + unknown)
    only_first = f"\n[reconciliation.{PAIRS[0]}]\nrtol = 0.0\natol = 0.05\n"
    assert PAIRS[1] in refused(tmp_path, SYNTHESIS + only_first)


@pytest.mark.parametrize("value", ["-0.1", "nan", "inf", "true", '"0.1"'])
def test_a_tolerance_that_is_not_a_finite_non_negative_number_is_refused(tmp_path: Path, value: str) -> None:
    """A negative, non-finite, boolean or text tolerance has no meaning as a distance and is refused.

    Killed by: float() coercion of text or of a boolean, or no lower bound.
    """
    table = f"\n[reconciliation.{PAIRS[0]}]\nrtol = {value}\natol = 0.05\n"
    rest = "".join(f"\n[reconciliation.{pair}]\nrtol = 0.0\natol = 0.05\n" for pair in PAIRS[1:])
    assert f"reconciliation.{PAIRS[0]}.rtol" in refused(tmp_path, SYNTHESIS + table + rest)


def test_a_hand_built_configuration_refuses_an_incomplete_table() -> None:
    """The value checks its own pairs, so a configuration built in code cannot hold a table the loader would refuse."""
    with pytest.raises(MainConfigurationError):
        ReconciliationConfiguration({PAIRS[0]: ReconciliationToleranceConfiguration(rtol=0.0, atol=0.0)})
    with pytest.raises(MainConfigurationError):
        ReconciliationToleranceConfiguration(rtol=-1.0, atol=0.0)
