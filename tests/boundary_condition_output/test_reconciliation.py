"""The reconciliation: a statistics table must agree with a recomputation from the series, or the gate refuses.

Class: NEW CAPABILITY. `reconciliation` does not exist on the pre-change tree, so a pre-change run is a collection error;
each test instead names the plausible wrong implementation it is red under.

Every expected value is computed here by hand from the fixture (a depth is the sum of its hourly intensities, a peak is the
largest surge), never by calling the module's own recomputation.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from multidriver_swg import pairs
from multidriver_swg.boundary_condition_output import gate
from multidriver_swg.boundary_condition_output.assembly import series_publication
from multidriver_swg.boundary_condition_output.container import NetCDF4Container
from multidriver_swg.boundary_condition_output.gate import publish
from multidriver_swg.boundary_condition_output.reconciliation import (
    ReconciliationRefusal,
    ReconciliationTableError,
    check_reconciliation,
    load_reconciliation_pairs,
    reconcile,
    registered_pair_names,
)
from multidriver_swg.boundary_condition_output.writer import GateInputs, Publication, PublicationRefusal
from multidriver_swg.run_configuration.main_configuration import MainConfiguration
from tests.test_main_configuration import _document, _toml

if TYPE_CHECKING:
    from collections.abc import Mapping
    from pathlib import Path

CONTAINER = NetCDF4Container()
FEET_PER_METRE_CURRENT = 1 / 0.3048
EVENTS = [("rain", 0, 1), ("rain", 0, 2), ("surge", 0, 1)]
# One row of intensities (mm/h) and surge (m) per event, over four hourly steps.
RAIN = np.array([[1.0, 2.0, 3.0, 4.0], [0.0, 0.0, 5.0, 5.0], [2.0, 2.0, 2.0, 2.0]])
SURGE = np.array([[0.5, 1.5, 1.0, 0.0], [2.0, 2.5, 0.5, 1.0], [0.25, 0.75, 3.0, 1.0]])
DEPTHS = RAIN.sum(axis=1)  # 10, 10, 8 mm at one hour a step
PEAKS = SURGE.max(axis=1)  # 1.5, 2.5, 3.0 m
PEAKS_FT = PEAKS * FEET_PER_METRE_CURRENT
TOLERANCES = {pair: {"rtol": 0.0, "atol": 0.05} for pair in registered_pair_names()}


def tolerances(**per_pair: tuple[float, float]) -> dict[str, dict[str, float]]:
    """The tolerances of every registered pair, with `(rtol, atol)` overrides by pair name."""
    stated = {pair: dict(value) for pair, value in TOLERANCES.items()}
    for pair, (rtol, atol) in per_pair.items():
        stated[pair] = {"rtol": rtol, "atol": atol}
    return stated


def build(
    *,
    depths: np.ndarray = DEPTHS,
    peaks_ft: np.ndarray = PEAKS_FT,
    rain: np.ndarray = RAIN,
    surge: np.ndarray = SURGE,
    step: str = "1h",
    table_events: list[tuple[str, int, int]] = EVENTS,
    stated: Mapping[str, object] = TOLERANCES,
    route_side: str = pairs.CURRENT,
    drop_table_column: str | None = None,
    surge_dtype: str = "float64",
) -> Publication:
    """A generated-series publication: the series of `EVENTS`, and a statistics table of `table_events` stating the values."""
    dataset = xr.Dataset(
        {"rain_intensity": (("event", "timestep"), rain), "surge": (("event", "timestep"), surge)},
        coords={
            "event_type": ("event", np.array([event[0] for event in EVENTS], dtype=object)),
            "year": ("event", np.array([event[1] for event in EVENTS], dtype="int64")),
            "event_number": ("event", np.array([event[2] for event in EVENTS], dtype="int64")),
            "timestep": pd.date_range("2025-09-01", periods=rain.shape[1], freq=step),
        },
    )
    rows = len(table_events)
    statistics = pd.DataFrame(
        {
            "event_type": pd.Series([row[0] for row in table_events], dtype=object),
            "year": np.array([row[1] for row in table_events], dtype="int64"),
            "event_number": np.array([row[2] for row in table_events], dtype="int64"),
            "precip_depth_mm": np.asarray(depths, dtype="float64")[:rows],
            "surge_peak_ft": np.asarray(peaks_ft, dtype=surge_dtype)[:rows],
        }
    )
    if drop_table_column is not None:
        statistics = statistics.drop(columns=drop_table_column)
    inputs = GateInputs(
        occurrence_record={"n_synthetic_years": 1}, route_side=route_side, reconciliation_tolerances=stated
    )
    return Publication(dataset, {"statistics": statistics}, kind="generated_series", inputs=inputs)


def refusal(publication: Publication) -> ReconciliationRefusal:
    with pytest.raises(ReconciliationRefusal) as caught:
        check_reconciliation(publication, publication.inputs)
    return caught.value


# --- agreement and the tolerance rule --------------------------------------------------------------------------------


def test_a_table_that_matches_its_series_passes_on_the_current_side() -> None:
    """Rain depth (sum of intensity times the hourly step) and peak surge (feet, converted by 0.3048) both agree.

    Killed by: a comparison that does not convert the feet column, or that sums without the step.
    """
    publication = build()
    check_reconciliation(publication, publication.inputs)


def test_the_route_side_selects_the_length_conversion() -> None:
    """A table of feet made with 3.28084 agrees on the pre-refactor side and is refused on the current side.

    The two factors differ by 3e-7 relative, so a tolerance of 1e-9 separates them. Killed by: one factor for both sides,
    or a side that is read and ignored.
    """
    tight = tolerances(peak_surge=(1e-9, 0.0))
    publication = build(peaks_ft=PEAKS * 3.28084, stated=tight)
    reconcile(publication, tight, pairs.PRE_REFACTOR)
    with pytest.raises(ReconciliationRefusal, match="peak_surge"):
        reconcile(publication, tight, pairs.CURRENT)


def test_the_step_comes_from_the_timestep_axis() -> None:
    """On a half-hour axis the depth is half the intensity sum; a table of the hourly sum is refused.

    Killed by: assuming a one-hour step.
    """
    reconcile(build(depths=DEPTHS / 2, step="30min"), TOLERANCES, pairs.CURRENT)
    with pytest.raises(ReconciliationRefusal, match="rain_depth"):
        reconcile(build(step="30min"), TOLERANCES, pairs.CURRENT)


def test_the_bound_is_atol_plus_rtol_times_the_series_value_and_inclusive() -> None:
    """A difference of exactly `atol + rtol*|series|` passes and one a hair over is refused; rtol scales the series.

    Event 0's series depth is 10: with rtol 0.25 and atol 0.5 the bound is 3.0. Killed by: scaling rtol by the table
    value (the bound would then be 3.75), or a strict inequality.
    """
    stated = tolerances(rain_depth=(0.25, 0.5))

    def depths(offset: float) -> np.ndarray:
        return DEPTHS + np.array([offset, 0.0, 0.0])

    reconcile(build(depths=depths(3.0), stated=stated), stated, pairs.CURRENT)
    for offset in (3.0 + 1e-6, 3.5):
        with pytest.raises(ReconciliationRefusal):
            reconcile(build(depths=depths(offset), stated=stated), stated, pairs.CURRENT)


def test_missing_steps_are_skipped_and_two_missing_values_agree_while_one_does_not() -> None:
    """A NaN step adds nothing to a depth; an all-missing surge agrees with a missing table peak and not with a number.

    Killed by: propagating NaN through the depth sum, treating NaN as unequal to NaN, or letting a missing table value
    pass against a real peak.
    """
    rain = RAIN.copy()
    rain[0, 1] = np.nan  # event 0 depth: 1 + 3 + 4 = 8
    surge = SURGE.copy()
    surge[2, :] = np.nan  # event 2 has no peak
    depths = np.array([8.0, 10.0, 8.0])
    peaks_ft = PEAKS_FT.copy()
    peaks_ft[2] = np.nan
    reconcile(build(rain=rain, surge=surge, depths=depths, peaks_ft=peaks_ft), TOLERANCES, pairs.CURRENT)

    with pytest.raises(ReconciliationRefusal, match="surge_peak_ft"):
        reconcile(
            build(rain=rain, surge=surge, depths=depths, peaks_ft=np.array([*peaks_ft[:2], 5.0])),
            TOLERANCES,
            pairs.CURRENT,
        )
    with pytest.raises(ReconciliationRefusal, match="precip_depth_mm"):
        reconcile(
            build(rain=rain, surge=surge, depths=np.array([8.0, 10.0, np.nan]), peaks_ft=peaks_ft),
            TOLERANCES,
            pairs.CURRENT,
        )


# --- the refusal -----------------------------------------------------------------------------------------------------


def test_the_refusal_lists_every_failing_event_with_its_values_tolerances_and_dtypes() -> None:
    """Two events fail on different statistics; one refusal names both, each with every figure the design lists.

    Killed by: stopping at the first failure, or a message missing the key, statistic, either value, the difference, a
    tolerance or the stored dtype.
    """
    stated = tolerances(rain_depth=(0.0, 0.05), peak_surge=(0.0, 0.01))
    bad_depths = DEPTHS + np.array([0.0, 0.5, 0.0])  # event ("rain", 0, 2): 10.5 against 10
    bad_peaks_ft = PEAKS_FT + np.array([0.0, 0.0, 1.0])  # event ("surge", 0, 1)
    caught = refusal(build(depths=bad_depths, peaks_ft=bad_peaks_ft, stated=stated, surge_dtype="float32"))

    assert len(caught.findings) == 2
    rain_line = next(line for line in caught.findings if "rain_depth" in line)
    for expected in (
        "event_type='rain'",
        "year=0",
        "event_number=2",
        "10.5",
        "10.0",
        "rtol 0.0",
        "atol 0.05",
        "float64",
    ):
        assert expected in rain_line
    assert "0.5" in rain_line  # the difference
    surge_line = next(line for line in caught.findings if "peak_surge" in line)
    for expected in ("event_type='surge'", "event_number=1", "3.0", "atol 0.01", "float32"):
        assert expected in surge_line  # the series peak and the table's stored dtype among them
    for line in caught.findings:
        assert line in str(caught)
    assert isinstance(caught, PublicationRefusal)


def test_events_are_matched_by_key_and_a_row_either_side_lacks_is_refused() -> None:
    """Shuffled table rows still match; a table without one event's row, or with an extra row, is refused.

    Killed by: matching by position, or comparing only the events both sides hold.
    """
    order = [2, 0, 1]
    reconcile(
        build(table_events=[EVENTS[i] for i in order], depths=DEPTHS[order], peaks_ft=PEAKS_FT[order]),
        TOLERANCES,
        pairs.CURRENT,
    )
    with pytest.raises(ReconciliationRefusal, match="no row for it"):
        reconcile(build(table_events=EVENTS[:2]), TOLERANCES, pairs.CURRENT)
    extra = build(
        table_events=[*EVENTS, ("rain", 0, 3)], depths=np.append(DEPTHS, 1.0), peaks_ft=np.append(PEAKS_FT, 1.0)
    )
    with pytest.raises(ReconciliationRefusal, match="no event for it"):
        reconcile(extra, TOLERANCES, pairs.CURRENT)


@pytest.mark.parametrize("column", ["precip_depth_mm", "surge_peak_ft"])
def test_a_missing_statistics_column_is_refused_and_not_skipped(column: str) -> None:
    """A table lacking a registered pair's column is refused naming it; the smaller comparison is never the outcome.

    Killed by: skipping a pair whose column is absent.
    """
    with pytest.raises(ReconciliationRefusal, match=column):
        reconcile(build(drop_table_column=column), TOLERANCES, pairs.CURRENT)


def test_a_publication_with_no_statistics_table_or_series_variable_is_refused() -> None:
    """No `statistics` table, and a series lacking the pair's variable, are each refused.

    Killed by: treating a publication with nothing to compare as reconciled.
    """
    publication = build()
    without_table = Publication(publication.dataset, {}, kind=publication.kind, inputs=publication.inputs)
    with pytest.raises(ReconciliationRefusal, match="statistics"):
        reconcile(without_table, TOLERANCES, pairs.CURRENT)
    without_variable = Publication(
        publication.dataset.drop_vars("surge"), publication.tables, kind=publication.kind, inputs=publication.inputs
    )
    with pytest.raises(ReconciliationRefusal, match="surge"):
        reconcile(without_variable, TOLERANCES, pairs.CURRENT)


def test_a_pair_with_no_configured_tolerance_is_refused_naming_it() -> None:
    """Tolerances missing a registered pair refuse naming the pair, rather than comparing it under a default.

    Killed by: a default tolerance, or comparing only the configured pairs.
    """
    only_rain = {"rain_depth": TOLERANCES["rain_depth"]}
    with pytest.raises(ReconciliationRefusal, match="peak_surge"):
        refusal_input = build(stated=only_rain)
        check_reconciliation(refusal_input, refusal_input.inputs)
    empty = build(stated={})
    with pytest.raises(ReconciliationRefusal, match="rain_depth"):
        check_reconciliation(empty, empty.inputs)


def test_a_repeated_table_event_key_is_refused() -> None:
    """Two statistics rows for one event cannot be matched to the series and are refused.

    Killed by: a dict that keeps the last row, so the first is never compared.
    """
    publication = build(
        table_events=[*EVENTS, EVENTS[0]], depths=np.append(DEPTHS, 99.0), peaks_ft=np.append(PEAKS_FT, 99.0)
    )
    with pytest.raises(ReconciliationRefusal, match="repeats"):
        reconcile(publication, TOLERANCES, pairs.CURRENT)


# --- the registry ----------------------------------------------------------------------------------------------------


def test_the_shipped_registry_holds_the_rain_depth_and_peak_surge_pairs_and_the_check_is_required() -> None:
    """The floor rows exist with callable recomputations, and the shipped check table requires `reconciliation`.

    Killed by: a registry missing a floor row, or a gate whose generated_series set does not run the reconciliation.
    """
    registered = load_reconciliation_pairs()
    assert {"rain_depth", "peak_surge"} <= set(registered)
    assert all(callable(pair.function) for pair in registered.values())
    assert "reconciliation" in gate.load_check_table().required["generated_series"]


ROW = (
    '[pairs.p]\ntable_column = "c"\nseries_variable = "v"\n'
    'function = "multidriver_swg.timeseries_synthesis.event_statistics:event_peak_surge"\n'
    'takes_step_hours = false\nconversion = "identity"\n'
)


@pytest.mark.parametrize(
    ("text", "match"),
    [
        (ROW.replace("event_statistics:event_peak_surge", "event_statistics:no_such_function"), "does not import"),
        (ROW.replace("multidriver_swg.timeseries_synthesis.event_statistics", "no.such.module"), "does not import"),
        (ROW.replace('"identity"', '"furlongs"'), "conversion"),
        (ROW + "extra = 1\n", "keys"),
        (ROW.replace("takes_step_hours = false\n", ""), "keys"),
        (ROW + ROW.replace("[pairs.p]", "[pairs.q]"), "both compare"),
        ("", "no rows"),
        ("[other]\nx = 1\n" + ROW, "unknown top-level"),
    ],
)
def test_a_registry_the_gate_cannot_use_is_refused_whole(tmp_path: Path, text: str, match: str) -> None:
    """Each malformed registry is refused with a `ReconciliationTableError`, and the well-formed row loads.

    Killed by: a loader that skips a bad row, accepts an unknown key or loads the function lazily.
    """
    path = tmp_path / "reconciliation.toml"
    path.write_text(text, encoding="utf-8")
    with pytest.raises(ReconciliationTableError, match=match):
        load_reconciliation_pairs(path)
    path.write_text(ROW, encoding="utf-8")
    assert load_reconciliation_pairs(path)["p"].table_column == "c"


# Through the gate: the count-and-reconciliation acceptance paths.

RECONCILIATION_ONLY = (
    '[kinds.generated_series]\nrequired = ["reconciliation"]\n\n[checks.reconciliation]\n'
    'function = "multidriver_swg.boundary_condition_output.reconciliation:check_reconciliation"\n'
)


@pytest.fixture
def reconciliation_gate(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """An empty destination directory, with the gate pointed at a table requiring only the reconciliation."""
    tables = tmp_path / "tables"
    tables.mkdir()
    table = tables / "checks.toml"
    table.write_text(RECONCILIATION_ONLY, encoding="utf-8")
    monkeypatch.setattr(gate, "CHECKS_PATH", table)
    out = tmp_path / "out"
    out.mkdir()
    return out


def test_a_refused_reconciliation_leaves_no_file_and_one_within_tolerance_publishes(reconciliation_gate: Path) -> None:
    """Rain depth out of tolerance is refused and the directory stays empty; the agreeing publication is written.

    Killed by: a reconciliation that runs after the write, or one that is not part of the gate's required set.
    """
    destination = reconciliation_gate / "series.nc"
    with pytest.raises(ReconciliationRefusal, match="rain_depth"):
        publish(build(depths=DEPTHS + 1.0), destination, CONTAINER)
    assert list(reconciliation_gate.iterdir()) == []

    publish(build(), destination, CONTAINER)
    assert [path.name for path in reconciliation_gate.iterdir()] == ["series.nc"]


def _configuration(tmp_path: Path, atol: float) -> MainConfiguration:
    path = tmp_path / f"run_configuration_{atol}.toml"
    table = "".join(f"\n[reconciliation.{pair}]\nrtol = 0.0\natol = {atol}\n" for pair in registered_pair_names())
    synthesis = '\n[timeseries_synthesis.donor]\nroute = "legacy_two_search"\n'
    path.write_text(_toml(_document()) + synthesis + table, encoding="utf-8")
    return MainConfiguration.load(path)


def test_two_tolerances_decide_one_publication(tmp_path: Path, reconciliation_gate: Path) -> None:
    """A rain depth 0.02 mm off is published under atol 0.05 and refused under atol 0.01, both with rtol 0.

    The publication is assembled by `series_publication` from each run's own configuration, so the gate reads the tolerance
    through the publication. Killed by: a gate reading a fixed or module-level tolerance, or `gate_inputs` dropping the
    configured values.
    """
    base = build(depths=DEPTHS + np.array([0.02, 0.0, 0.0]))

    def assembled(atol: float) -> Publication:
        return series_publication(base.dataset, base.tables, _configuration(tmp_path, atol), {"n_synthetic_years": 1})

    publish(assembled(0.05), reconciliation_gate / "loose.nc", CONTAINER)
    assert [path.name for path in reconciliation_gate.iterdir()] == ["loose.nc"]

    with pytest.raises(ReconciliationRefusal) as caught:
        publish(assembled(0.01), reconciliation_gate / "tight.nc", CONTAINER)
    assert "atol 0.01" in str(caught.value)
    assert [path.name for path in reconciliation_gate.iterdir()] == ["loose.nc"]
