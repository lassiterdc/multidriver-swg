"""Tests of the Huff-curve and surge-shape derivations: expected curves worked by hand from small event sets, the refusals and the provenance digests."""

from __future__ import annotations

import hashlib
from pathlib import Path

import numpy
import pytest

from multidriver_swg.timeseries_synthesis.decisions import DECISIONS
from multidriver_swg.timeseries_synthesis.forms import NTR_RAW, NTR_SEPARATED
from multidriver_swg.timeseries_synthesis.patterns import (
    AXIS_NORMALIZED,
    FORM_CUMULATIVE,
    PatternError,
    SurgeShape,
    derive_huff_curve,
    derive_surge_shape,
    read_event_set,
)

HUFF = {"quartile": 1, "exceedance_probability": 0.5, "n_points": 5, "min_event_depth_mm": 1.0}
SURGE = {"hours_before": 2.0, "hours_after": 2.0, "step_hours": 1.0, "quantile": 1.0}


def _write(path: Path, header: str, rows: list[tuple]) -> Path:
    path.write_text(header + "\n" + "\n".join(",".join(str(c) for c in row) for row in rows) + "\n", encoding="utf-8")
    return path


def _rain_events(tmp_path: Path):
    """Four 1-hour-step events of four rows (4 h each, so each quartile is one row).

    A: all depth in Q1; B: half in Q1, half in Q2 (a tie, resolved to Q1); C: all in Q4; D: Q1 but only 0.1 mm deep.
    """
    rows = []
    for event_id, values in (("A", [4, 0, 0, 0]), ("B", [2, 2, 0, 0]), ("C", [0, 0, 0, 5]), ("D", [0.1, 0, 0, 0])):
        rows += [(event_id, hour, value) for hour, value in enumerate(values)]
    return read_event_set(
        _write(tmp_path / "rain.csv", "event_id,hours,rain_mm_per_hr", rows), value_column="rain_mm_per_hr"
    )


def _surge_events(tmp_path: Path, basis: str | None = NTR_SEPARATED):
    rows = []
    for event_id, hours, values in (
        ("E1", range(-2, 3), [0, 0.5, 2, 1, 0]),
        ("E2", range(-2, 3), [0, 1, 4, 3, 2]),
    ):
        rows += [(event_id, h, v) for h, v in zip(hours, values, strict=True)]
    return read_event_set(
        _write(tmp_path / "surge.csv", "event_id,hours,separated_ntr", rows), value_column="separated_ntr", basis=basis
    )


# --- decisions ---


def test_decisions_are_registered_with_their_routes_and_parameters() -> None:
    huff = DECISIONS.decision("huff_derivation")
    assert [r.entry.name for r in huff.routes] == ["huff_quartile_quantile"]
    assert huff.routes[0].entry.function is derive_huff_curve
    assert dict(huff.routes[0].parameters) == {
        "quartile": int,
        "exceedance_probability": float,
        "n_points": int,
        "min_event_depth_mm": float,
    }
    surge = DECISIONS.decision("surge_shape_derivation")
    assert [r.entry.name for r in surge.routes] == ["peak_aligned_ensemble_quantile"]
    assert surge.routes[0].entry.function is derive_surge_shape
    assert set(surge.routes[0].parameters) == {"hours_before", "hours_after", "step_hours", "quantile"}


def test_a_route_selection_drives_the_derivation(tmp_path: Path) -> None:
    selection = DECISIONS.select("huff_derivation", "huff_quartile_quantile", HUFF)
    curve = selection.entry.function(_rain_events(tmp_path), selection)
    assert curve.values == pytest.approx((0.0, 0.75, 1.0, 1.0, 1.0))


# --- read_event_set ---


def test_event_set_carries_the_file_digest_events_in_order_and_basis(tmp_path: Path) -> None:
    events = _rain_events(tmp_path)
    assert events.sha256 == hashlib.sha256((tmp_path / "rain.csv").read_bytes()).hexdigest()
    assert [e.event_id for e in events.events] == ["A", "B", "C", "D"]
    assert events.basis is None
    assert _surge_events(tmp_path).basis == NTR_SEPARATED


@pytest.mark.parametrize(
    ("header", "rows", "match"),
    [
        ("event_id,hours,other", [("A", 0, 1), ("A", 1, 1)], "has no column 'rain_mm_per_hr'"),
        ("event_id,hours,rain_mm_per_hr", [], "holds no rows"),
        ("event_id,hours,rain_mm_per_hr", [("A", 0, 1)], "at least two rows"),
        ("event_id,hours,rain_mm_per_hr", [("A", 0, 1), ("A", 0, 1)], "strictly increasing"),
        ("event_id,hours,rain_mm_per_hr", [("A", 0, 1), ("A", 1, "")], "not a number"),
        ("event_id,hours,rain_mm_per_hr", [("A", 0, 1), ("A", 1, "nan")], "non-finite"),
        ("event_id,hours,rain_mm_per_hr", [("", 0, 1), ("A", 1, 1)], "blank event_id"),
    ],
)
def test_event_set_refusals(tmp_path: Path, header: str, rows: list, match: str) -> None:
    path = _write(tmp_path / "bad.csv", header, rows)
    with pytest.raises(PatternError, match=match):
        read_event_set(path, value_column="rain_mm_per_hr")


# --- Huff derivation ---


def test_huff_median_of_the_qualifying_quartile_events(tmp_path: Path) -> None:
    curve = derive_huff_curve(_rain_events(tmp_path), HUFF)
    # A and B qualify for Q1 (D is too shallow, C is Q4). At the first quarter A holds 1.0 and B 0.5; the median is 0.75.
    assert curve.form == FORM_CUMULATIVE and curve.axis == AXIS_NORMALIZED
    assert curve.times == pytest.approx((0.0, 0.25, 0.5, 0.75, 1.0))
    assert curve.values == pytest.approx((0.0, 0.75, 1.0, 1.0, 1.0))
    assert curve.values[0] == 0.0 and curve.values[-1] == 1.0


def test_huff_exceedance_probability_reads_the_upper_tail(tmp_path: Path) -> None:
    # 10 % exceedance is the 90th percentile of the cumulative fractions: 0.5 + 0.9 * (1.0 - 0.5) at the first quarter.
    curve = derive_huff_curve(_rain_events(tmp_path), HUFF | {"exceedance_probability": 0.1})
    assert curve.values == pytest.approx((0.0, 0.95, 1.0, 1.0, 1.0))
    low = derive_huff_curve(_rain_events(tmp_path), HUFF | {"exceedance_probability": 0.9})
    assert low.values[1] == pytest.approx(0.55)


def test_huff_last_quartile_selects_only_events_in_it(tmp_path: Path) -> None:
    curve = derive_huff_curve(_rain_events(tmp_path), HUFF | {"quartile": 4})
    assert curve.values == pytest.approx((0.0, 0.0, 0.0, 0.0, 1.0))


def test_huff_minimum_depth_excludes_shallow_events(tmp_path: Path) -> None:
    events = _rain_events(tmp_path)
    kept_all = derive_huff_curve(events, HUFF | {"min_event_depth_mm": 0.0})
    # D (depth 0.1, all in Q1, curve [0,1,1,1,1]) joins A and B; the median at the first quarter is 1.0, not 0.75.
    assert kept_all.values[1] == pytest.approx(1.0)
    assert "events_kept=3" in kept_all.source
    assert "events_kept=2" in derive_huff_curve(events, HUFF).source


def test_huff_curve_is_non_decreasing_and_pinned(tmp_path: Path) -> None:
    rows = []
    for event_id, values in (
        ("A", [1, 3, 2, 0, 1, 0, 2, 1]),
        ("B", [0, 1, 4, 1, 0, 0, 0, 1]),
        ("C", [2, 2, 2, 2, 0, 0, 0, 0]),
    ):
        rows += [(event_id, 0.5 * i, v) for i, v in enumerate(values)]
    events = read_event_set(
        _write(tmp_path / "r.csv", "event_id,hours,rain_mm_per_hr", rows), value_column="rain_mm_per_hr"
    )
    settings = {"quartile": 2, "exceedance_probability": 0.3, "n_points": 17, "min_event_depth_mm": 0.0}
    values = numpy.array(derive_huff_curve(events, settings).values)
    assert values[0] == 0.0 and values[-1] == 1.0
    assert numpy.all(numpy.diff(values) >= 0)


def test_huff_with_no_qualifying_event_names_the_quartile(tmp_path: Path) -> None:
    with pytest.raises(PatternError, match="quartile 2"):
        derive_huff_curve(_rain_events(tmp_path), HUFF | {"quartile": 2})
    with pytest.raises(PatternError, match="quartile 1"):
        derive_huff_curve(_rain_events(tmp_path), HUFF | {"min_event_depth_mm": 50.0})


def test_huff_negative_intensity_is_refused_naming_the_event(tmp_path: Path) -> None:
    path = _write(tmp_path / "r.csv", "event_id,hours,rain_mm_per_hr", [("neg", 0, 1), ("neg", 1, -1)])
    with pytest.raises(PatternError) as raised:
        derive_huff_curve(read_event_set(path, value_column="rain_mm_per_hr"), HUFF)
    assert raised.value.entry == "neg"


@pytest.mark.parametrize(
    "override",
    [
        {"quartile": 0},
        {"quartile": 5},
        {"quartile": 1.0},
        {"quartile": True},
        {"exceedance_probability": 0.0},
        {"exceedance_probability": 1.0},
        {"exceedance_probability": float("nan")},
        {"n_points": 1},
        {"n_points": 2.5},
        {"min_event_depth_mm": -1.0},
    ],
)
def test_huff_parameters_outside_their_range_are_refused(tmp_path: Path, override: dict) -> None:
    with pytest.raises(PatternError):
        derive_huff_curve(_rain_events(tmp_path), HUFF | override)


def test_huff_missing_parameter_is_refused_without_a_default(tmp_path: Path) -> None:
    for key in HUFF:
        with pytest.raises(PatternError, match=key):
            derive_huff_curve(_rain_events(tmp_path), {k: v for k, v in HUFF.items() if k != key})


def test_huff_provenance_records_method_settings_and_both_digests(tmp_path: Path) -> None:
    events = _rain_events(tmp_path)
    curve = derive_huff_curve(events, HUFF)
    assert "huff_quartile_quantile" in curve.source
    assert events.sha256 in curve.source
    for text in ("quartile=1", "exceedance_probability=0.5", "n_points=5", "min_event_depth_mm=1.0"):
        assert text in curve.source
    assert derive_huff_curve(events, HUFF).source == curve.source
    other = derive_huff_curve(events, HUFF | {"exceedance_probability": 0.1})
    assert other.source != curve.source
    assert len(curve.source.rsplit("output sha256 ", 1)[1]) == 64


# --- surge-shape derivation ---


def test_surge_shape_is_the_peak_aligned_quantile_per_step(tmp_path: Path) -> None:
    events = _surge_events(tmp_path)
    # Peak-normalised E1 = [0, .25, 1, .5, 0]; E2 = [0, .25, 1, .75, .5].
    maximum = derive_surge_shape(events, SURGE)
    assert isinstance(maximum, SurgeShape)
    assert maximum.times_hours == pytest.approx((-2.0, -1.0, 0.0, 1.0, 2.0))
    assert maximum.values == pytest.approx((0.0, 0.25, 1.0, 0.75, 0.5))
    assert maximum.peak_index == 2 and maximum.values[maximum.peak_index] == 1.0
    median = derive_surge_shape(events, SURGE | {"quantile": 0.5})
    assert median.values == pytest.approx((0.0, 0.25, 1.0, 0.625, 0.25))
    minimum = derive_surge_shape(events, SURGE | {"quantile": 0.0})
    assert minimum.values == pytest.approx((0.0, 0.25, 1.0, 0.5, 0.0))


def test_surge_shape_interpolates_onto_the_configured_step(tmp_path: Path) -> None:
    rows = [("E1", h, v) for h, v in zip(range(-2, 3), [0, 0.5, 2, 1, 0], strict=True)]
    events = read_event_set(
        _write(tmp_path / "s.csv", "event_id,hours,separated_ntr", rows),
        value_column="separated_ntr",
        basis=NTR_SEPARATED,
    )
    shape = derive_surge_shape(events, {"hours_before": 1.0, "hours_after": 1.0, "step_hours": 0.5, "quantile": 1.0})
    assert shape.times_hours == pytest.approx((-1.0, -0.5, 0.0, 0.5, 1.0))
    assert shape.values == pytest.approx((0.25, 0.625, 1.0, 0.75, 0.5))
    assert shape.peak_index == 2


def test_surge_steps_outside_an_event_are_left_out_of_its_quantile(tmp_path: Path) -> None:
    rows = []
    for event_id, hours, values in (
        ("E1", range(-2, 3), [0, 0.5, 2, 1, 0]),
        ("E2", range(-2, 3), [0, 1, 4, 3, 2]),
        ("E3", range(-3, 2), [1, 1, 1, 2, 0]),
    ):
        rows += [(event_id, h, v) for h, v in zip(hours, values, strict=True)]
    events = read_event_set(
        _write(tmp_path / "s.csv", "event_id,hours,separated_ntr", rows),
        value_column="separated_ntr",
        basis=NTR_SEPARATED,
    )
    # Offset -3 is covered by E3 alone (0.5); offset 2 by E1 (0) and E2 (0.5) but not E3, which ends at +1.
    shape = derive_surge_shape(events, SURGE | {"hours_before": 3.0})
    assert shape.times_hours[0] == -3.0 and shape.peak_index == 3
    assert shape.values == pytest.approx((0.5, 0.5, 0.5, 1.0, 0.75, 0.5))


def test_surge_step_covered_by_no_event_is_refused(tmp_path: Path) -> None:
    with pytest.raises(PatternError, match="covered by no event"):
        derive_surge_shape(_surge_events(tmp_path), SURGE | {"hours_before": 3.0})


@pytest.mark.parametrize("basis", [None, NTR_RAW, "anything"])
def test_surge_derivation_refuses_an_undeclared_or_raw_basis(tmp_path: Path, basis: str | None) -> None:
    with pytest.raises(PatternError, match="basis"):
        derive_surge_shape(_surge_events(tmp_path, basis), SURGE)


def test_surge_basis_argument_overrides_the_set(tmp_path: Path) -> None:
    undeclared = _surge_events(tmp_path, None)
    assert derive_surge_shape(undeclared, SURGE, basis=NTR_SEPARATED).basis == NTR_SEPARATED
    with pytest.raises(PatternError, match="raw"):
        derive_surge_shape(_surge_events(tmp_path), SURGE, basis=NTR_RAW)


def test_surge_event_without_a_positive_peak_is_refused_naming_it(tmp_path: Path) -> None:
    rows = [("flat", h, 0.0) for h in range(-1, 2)]
    events = read_event_set(
        _write(tmp_path / "s.csv", "event_id,hours,separated_ntr", rows),
        value_column="separated_ntr",
        basis=NTR_SEPARATED,
    )
    with pytest.raises(PatternError) as raised:
        derive_surge_shape(events, SURGE | {"hours_before": 1.0, "hours_after": 1.0})
    assert raised.value.entry == "flat"


@pytest.mark.parametrize(
    "override",
    [
        {"quantile": 1.5},
        {"quantile": -0.1},
        {"step_hours": 0.0},
        {"step_hours": -1.0},
        {"hours_before": -1.0},
        {"hours_after": -1.0},
        {"hours_before": 1.5},
        {"hours_after": 0.7},
    ],
)
def test_surge_parameters_outside_their_range_are_refused(tmp_path: Path, override: dict) -> None:
    with pytest.raises(PatternError):
        derive_surge_shape(_surge_events(tmp_path), SURGE | override)


def test_surge_missing_parameter_is_refused_without_a_default(tmp_path: Path) -> None:
    for key in SURGE:
        with pytest.raises(PatternError, match=key):
            derive_surge_shape(_surge_events(tmp_path), {k: v for k, v in SURGE.items() if k != key})


def test_surge_provenance_records_method_settings_and_both_digests(tmp_path: Path) -> None:
    events = _surge_events(tmp_path)
    provenance = derive_surge_shape(events, SURGE).provenance
    assert provenance.method == "peak_aligned_ensemble_quantile"
    assert dict(provenance.settings) == SURGE
    assert provenance.input_sha256 == events.sha256
    assert len(provenance.output_sha256) == 64
    assert derive_surge_shape(events, SURGE).provenance == provenance
    assert derive_surge_shape(events, SURGE | {"quantile": 0.5}).provenance.output_sha256 != provenance.output_sha256
    assert events.sha256 in provenance.text() and provenance.output_sha256 in provenance.text()
