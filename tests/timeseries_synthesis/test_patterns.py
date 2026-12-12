"""Tests of unit rainfall patterns: validation, resampling, superposition, the Chicago generator and the shipped NRCS curves.

The shipped-curve checkpoints are the NRCS 24-hour Type I, IA, II and III cumulative fractions as published in NRCS NEH Part 630
Chapter 4 and tabulated in the SCS TR-20 User Manual, Appendix G
(https://www.wcc.nrcs.usda.gov/ftpref/wntsc/H&H/other/tr20userManual.pdf); they are written here independently of the shipped files.
"""

from __future__ import annotations

import hashlib
import json
from decimal import Decimal
from importlib import resources

import numpy
import pytest

from multidriver_swg.timeseries_synthesis import patterns
from multidriver_swg.timeseries_synthesis.decisions import DECISIONS
from multidriver_swg.timeseries_synthesis.patterns import (
    AXIS_HOURS,
    AXIS_NORMALIZED,
    FORM_CUMULATIVE,
    FORM_INCREMENTAL,
    PatternError,
    Placement,
    UnitPattern,
    check_placements,
    chicago_pattern,
    parse_pattern_csv,
    resample_pattern,
    shipped_pattern,
    shipped_pattern_names,
    superpose,
)

D = Decimal


def _pattern(form: str, axis: str, times, values, name: str = "p") -> UnitPattern:
    return UnitPattern(
        name=name, source="test", licence="test", form=form, axis=axis, times=tuple(times), values=tuple(values)
    )


def _normalized(name: str = "n") -> UnitPattern:
    """A 3-point normalized cumulative curve that is not linear: 0.8 of the depth falls in the first half."""
    return _pattern(FORM_CUMULATIVE, AXIS_NORMALIZED, [D(0), D("0.5"), D(1)], [D(0), D("0.8"), D(1)], name)


def _hours(name: str, hours: int) -> UnitPattern:
    """A uniform cumulative curve of `hours` hours."""
    return _pattern(FORM_CUMULATIVE, AXIS_HOURS, [D(0), D(hours)], [D(0), D(1)], name)


# --- UnitPattern validation (the two mislabels of G30) ---


def test_cumulative_values_declared_incremental_are_refused() -> None:
    with pytest.raises(PatternError, match="sum to exactly one"):
        _pattern(FORM_INCREMENTAL, AXIS_HOURS, [D(0), D(1), D(2), D(3)], [D("0.1"), D("0.4"), D("0.9"), D("1.0")])


def test_incremental_values_declared_cumulative_are_refused() -> None:
    with pytest.raises(PatternError, match="never decreases"):
        _pattern(FORM_CUMULATIVE, AXIS_HOURS, [D(0), D(1), D(2), D(3)], [D("0.1"), D("0.3"), D("0.5"), D("0.1")])


@pytest.mark.parametrize("form", [FORM_CUMULATIVE, FORM_INCREMENTAL])
def test_zero_zero_one_is_accepted_under_both_forms(form: str) -> None:
    pattern = _pattern(form, AXIS_HOURS, [D(0), D(1), D(2)], [D(0), D(0), D(1)])
    assert pattern.cumulative().tolist() == [0.0, 0.0, 1.0]


def test_supplied_decimal_sum_is_exact_not_toleranced() -> None:
    thirds = [D("0.3333333333"), D("0.3333333333"), D("0.3333333333")]
    with pytest.raises(PatternError, match="exactly one"):
        _pattern(FORM_INCREMENTAL, AXIS_HOURS, [D(0), D(1), D(2)], thirds)
    ok = _pattern(FORM_INCREMENTAL, AXIS_HOURS, [D(0), D(1), D(2)], [D("0.1"), D("0.2"), D("0.7")])
    assert ok.cumulative()[-1] == 1.0


def test_cumulative_must_end_exactly_at_one() -> None:
    with pytest.raises(PatternError, match="ends at exactly one"):
        _pattern(FORM_CUMULATIVE, AXIS_HOURS, [D(0), D(1)], [D(0), D("0.9999999999")])


@pytest.mark.parametrize(
    ("times", "values", "axis"),
    [
        ([D("0.5"), D(1)], [D(0), D(1)], AXIS_HOURS),  # does not start at 0
        ([D(0), D(1), D(1)], [D(0), D("0.5"), D(1)], AXIS_HOURS),  # not strictly increasing
        ([D(0), D("0.9")], [D(0), D(1)], AXIS_NORMALIZED),  # normalized axis must end at 1
        ([D(0)], [D(1)], AXIS_HOURS),  # fewer than two points
        ([D(0), D(1)], [D(-1), D(1)], AXIS_HOURS),  # negative start
    ],
)
def test_malformed_curves_are_refused(times, values, axis) -> None:
    with pytest.raises(PatternError):
        _pattern(FORM_CUMULATIVE, axis, times, values)


def test_negative_incremental_value_is_refused() -> None:
    with pytest.raises(PatternError, match="zero or more"):
        _pattern(FORM_INCREMENTAL, AXIS_HOURS, [D(0), D(1), D(2)], [D("-0.5"), D("0.5"), D(1)])


def test_decimal_and_float_values_do_not_mix_and_non_finite_is_refused() -> None:
    with pytest.raises(PatternError, match="do not mix"):
        _pattern(FORM_CUMULATIVE, AXIS_HOURS, [D(0), D(1), D(2)], [D(0), 0.5, D(1)])
    with pytest.raises(PatternError, match="finite"):
        _pattern(FORM_CUMULATIVE, AXIS_HOURS, [D(0), D(1)], [D(0), D("NaN")])
    with pytest.raises(PatternError, match="finite"):
        _pattern(FORM_CUMULATIVE, AXIS_HOURS, [D(0), D(1)], [D(0), True])


def test_undeclared_form_axis_and_blank_provenance_are_refused() -> None:
    with pytest.raises(PatternError, match="form"):
        _pattern("rate", AXIS_HOURS, [D(0), D(1)], [D(0), D(1)])
    with pytest.raises(PatternError, match="axis"):
        _pattern(FORM_CUMULATIVE, "days", [D(0), D(1)], [D(0), D(1)])
    with pytest.raises(PatternError, match="source"):
        UnitPattern("p", " ", "lic", FORM_CUMULATIVE, AXIS_HOURS, (D(0), D(1)), (D(0), D(1)))


def test_incremental_value_is_the_depth_added_at_its_time() -> None:
    pattern = _pattern(FORM_INCREMENTAL, AXIS_HOURS, [D(0), D(1), D(2)], [D("0.2"), D("0.3"), D("0.5")])
    assert numpy.allclose(pattern.cumulative(), [0.2, 0.5, 1.0])


# --- pattern_resampling ---


def test_resampling_decision_is_registered_with_one_route_and_no_parameters() -> None:
    decision = next(d for d in DECISIONS.decisions() if d.name == "pattern_resampling")
    assert [r.entry.name for r in decision.routes] == ["linear_cumulative"]
    assert dict(decision.routes[0].parameters) == {}
    assert decision.routes[0].entry.function is resample_pattern


@pytest.mark.parametrize("step", [1.0, 0.25])
def test_linear_cumulative_conserves_depth_and_follows_the_curve(step: float) -> None:
    steps = round(24.0 / step)
    per_step = resample_pattern(_normalized(), step, duration_hours=24.0)
    assert per_step.shape == (steps,)
    assert per_step.sum() == pytest.approx(1.0, abs=1e-12)
    half = steps // 2
    assert per_step[:half].sum() == pytest.approx(0.8)
    assert per_step[half:].sum() == pytest.approx(0.2)
    assert numpy.allclose(per_step[:half], 0.8 / half)


def test_resampling_an_hours_axis_pattern_uses_its_own_duration_and_refuses_a_configured_one() -> None:
    pattern = _hours("h", 6)
    assert numpy.allclose(resample_pattern(pattern, 1.0), 1 / 6)
    with pytest.raises(PatternError, match="conflicts"):
        resample_pattern(pattern, 1.0, duration_hours=6.0)


def test_resampling_refuses_missing_duration_and_non_whole_steps() -> None:
    with pytest.raises(PatternError, match="duration_hours"):
        resample_pattern(_normalized(), 1.0)
    with pytest.raises(PatternError, match="whole multiple"):
        resample_pattern(_normalized(), 1.0, duration_hours=10.5)
    with pytest.raises(PatternError, match="positive"):
        resample_pattern(_normalized(), 0.0, duration_hours=10.0)


def test_depth_already_fallen_at_time_zero_lands_in_the_first_step() -> None:
    pattern = _pattern(FORM_CUMULATIVE, AXIS_HOURS, [D(0), D(2)], [D("0.25"), D(1)])
    per_step = resample_pattern(pattern, 1.0)
    assert per_step.sum() == pytest.approx(1.0)
    assert per_step[0] == pytest.approx(0.25 + 0.375)
    assert per_step[1] == pytest.approx(0.375)


def test_incremental_pattern_resamples_to_its_running_sum() -> None:
    pattern = _pattern(FORM_INCREMENTAL, AXIS_HOURS, [D(0), D(1), D(2)], [D(0), D("0.5"), D("0.5")])
    assert numpy.allclose(resample_pattern(pattern, 1.0), [0.5, 0.5])


# --- superposition ---


def _placement(pattern: UnitPattern, weight: str, offset: float, duration: float | None = None) -> Placement:
    return Placement(pattern, D(weight), offset, duration)


def test_offsets_before_zero_and_past_the_duration_are_refused_and_zero_is_admitted() -> None:
    pattern = _hours("p24", 24)
    for offset in (-2.0, 20.0):
        with pytest.raises(PatternError, match="p24") as caught:
            check_placements("storm-1", [_placement(pattern, "1", offset)], 24.0, 1.0)
        assert "storm-1" in str(caught.value)
    assert check_placements("storm-1", [_placement(pattern, "1", 0.0)], 24.0, 1.0) == ((0, 24),)


def test_pattern_ending_exactly_at_the_storm_end_is_admitted() -> None:
    assert check_placements("e", [_placement(_hours("p", 6), "1", 18.0)], 24.0, 1.0) == ((18, 6),)


def test_decimal_weights_must_sum_to_exactly_one() -> None:
    a, b, c = _hours("a", 4), _hours("b", 4), _hours("c", 4)
    good = [_placement(a, "0.362", 0.0), _placement(b, "0.565", 0.0), _placement(c, "0.073", 0.0)]
    bad = [_placement(a, "0.362", 0.0), _placement(b, "0.565", 0.0), _placement(c, "0.074", 0.0)]
    assert len(check_placements("e", good, 4.0, 1.0)) == len(good)
    with pytest.raises(PatternError, match="weights sum"):
        check_placements("e", bad, 4.0, 1.0)


@pytest.mark.parametrize("weight", ["0", "-0.5", "NaN"])
def test_non_positive_weight_is_refused(weight: str) -> None:
    with pytest.raises(PatternError, match="weight"):
        check_placements("e", [_placement(_hours("p", 4), weight, 0.0)], 4.0, 1.0)


def test_float_weight_is_refused() -> None:
    placement = Placement(_hours("p", 4), 1.0, 0.0)  # type: ignore[arg-type]
    with pytest.raises(PatternError, match="weight"):
        check_placements("e", [placement], 4.0, 1.0)


def test_placement_duration_rules_by_axis() -> None:
    with pytest.raises(PatternError, match="states its duration_hours"):
        check_placements("e", [_placement(_normalized("n"), "1", 0.0)], 24.0, 1.0)
    with pytest.raises(PatternError, match="conflicts"):
        check_placements("e", [_placement(_hours("h", 6), "1", 0.0, 6.0)], 24.0, 1.0)


def test_offset_and_duration_must_be_whole_steps() -> None:
    with pytest.raises(PatternError, match="offset"):
        check_placements("e", [_placement(_hours("h", 6), "1", 0.5)], 24.0, 1.0)
    with pytest.raises(PatternError, match="duration"):
        check_placements("e", [_placement(_normalized("n"), "1", 0.0, 10.5)], 24.0, 1.0)
    with pytest.raises(PatternError, match="duration"):
        check_placements("e", [_placement(_hours("h", 6), "1", 0.0)], 24.0, 4.0)


def test_empty_composite_is_refused() -> None:
    with pytest.raises(PatternError, match="at least one"):
        check_placements("e", [], 24.0, 1.0)


def test_superpose_weights_and_offsets_each_pattern() -> None:
    early = _hours("early", 2)
    late = _normalized("late")
    series = superpose("e", [_placement(early, "0.25", 0.0), _placement(late, "0.75", 2.0, 4.0)], 6.0, 1.0)
    expected = [0.125, 0.125, 0.75 * 0.4, 0.75 * 0.4, 0.75 * 0.1, 0.75 * 0.1]
    assert numpy.allclose(series, expected)
    assert series.sum() == pytest.approx(1.0)


def test_superpose_enforces_the_extent_rule_through_check_placements() -> None:
    with pytest.raises(PatternError, match="after the entry's duration"):
        superpose("e", [_placement(_hours("p", 6), "1", 1.0)], 6.0, 1.0)


# --- Chicago generator ---


def _chicago(
    r: float,
    *,
    a: float = 100.0,
    b: float = 10.0,
    c: float = 0.8,
    duration: float = 6.0,
    step: float = 0.25,
    unit="minutes",
) -> UnitPattern:
    return chicago_pattern("chi", a, b, c, r, duration, step, unit, "unit test", entry="storm-7")


@pytest.mark.parametrize("r", [0.0, 0.375, 1.0])
def test_chicago_curve_starts_at_zero_ends_at_one_and_peaks_at_r_times_t(r: float) -> None:
    pattern = _chicago(r)
    assert pattern.axis == AXIS_HOURS and pattern.form == FORM_CUMULATIVE
    values = numpy.array([float(v) for v in pattern.values])
    assert values[0] == 0.0
    assert values[-1] == 1.0
    increments = numpy.diff(values)
    assert numpy.all(increments >= 0)
    # the largest step is the one next to the peak instant r*T on the 0.25 h grid
    peak_step_start = int(numpy.argmax(increments)) * 0.25
    peak_step_end = peak_step_start + 0.25
    assert peak_step_start - 1e-9 <= r * 6.0 <= peak_step_end + 1e-9


def test_chicago_is_the_stated_closed_form() -> None:
    a, b, c, r, total = 80.0, 12.0, 0.85, 0.4, 4.0

    def depth(hours: float) -> float:
        tau = hours * 60.0
        return 0.0 if tau <= 0 else a * tau / (tau + b) ** c

    pattern = chicago_pattern("chi", a, b, c, r, total, 0.5, "minutes", "unit test")
    tp = r * total
    for time, value in zip(pattern.times, pattern.values, strict=True):
        t = float(time)
        if t <= tp:
            expected = r * depth(total) - r * depth((tp - t) / r)
        else:
            expected = r * depth(total) + (1 - r) * depth((t - tp) / (1 - r))
        assert float(value) == pytest.approx(expected / depth(total), abs=1e-12)


def test_chicago_with_zero_b_and_c_below_one_is_finite() -> None:
    values = numpy.array([float(v) for v in _chicago(0.375, b=0.0, c=0.8).values])
    assert numpy.all(numpy.isfinite(values))
    assert values[0] == 0.0 and values[-1] == 1.0


def test_chicago_idf_time_unit_changes_the_curve() -> None:
    minutes = [float(v) for v in _chicago(0.4, unit="minutes").values]
    hours = [float(v) for v in _chicago(0.4, unit="hours").values]
    assert minutes != hours


@pytest.mark.parametrize(
    ("kwargs", "match"),
    [
        ({"b": -3.0}, "b -3.0"),
        ({"b": 0.0, "c": 1.3}, "decreases"),
        ({"a": 0.0}, "a 0.0"),
        ({"r": 1.5}, "r 1.5"),
        ({"r": -0.1}, "r -0.1"),
        ({"c": float("nan")}, "finite"),
        ({"unit": "days"}, "idf_time_unit"),
        ({"duration": 6.1}, "whole multiple"),
    ],
)
def test_chicago_refusals_name_the_entry_and_pattern(kwargs, match: str) -> None:
    with pytest.raises(PatternError, match=match) as caught:
        _chicago(**({"r": 0.375} | kwargs))
    assert "storm-7" in str(caught.value) and "chi" in str(caught.value)


def test_chicago_pattern_superposes_like_any_hours_pattern() -> None:
    series = superpose("e", [_placement(_chicago(0.375), "1", 0.0)], 6.0, 0.25)
    assert series.sum() == pytest.approx(1.0)


# --- CSV parsing ---

_CSV = dict(  # noqa: C408
    name="c", source="s", licence="l", form=FORM_CUMULATIVE, axis=AXIS_HOURS, time_column="hours", value_column="v"
)


def test_csv_values_are_read_as_exact_decimals() -> None:
    pattern = parse_pattern_csv("hours,v\n0,0\n1,0.1\n2,1.0\n", **_CSV)
    assert pattern.values == (D(0), D("0.1"), D(1))
    assert all(isinstance(v, Decimal) for v in pattern.values)


@pytest.mark.parametrize(
    "text",
    [
        "hours\n0\n1\n",
        "hours,v\n",
        "hours,v\n0,0\n1,abc\n",
        "hours,v\n0,0\n1,\n",
        "hours,v\n0,0\n1\n",
        "hours,v\n0,0\n1,inf\n",
    ],
)
def test_malformed_csv_is_refused_naming_the_pattern(text: str) -> None:
    with pytest.raises(PatternError, match="'c'"):
        parse_pattern_csv(text, **_CSV)


# --- shipped NRCS distributions ---

_CHECKPOINTS = {
    "nrcs_24h_type_i": {
        0.0: "0", 6.0: "0.125", 8.0: "0.194", 9.0: "0.254", 10.0: "0.515", 12.0: "0.684", 16.0: "0.832",
        20.0: "0.932", 24.0: "1",
    },
    "nrcs_24h_type_ia": {
        0.0: "0", 6.0: "0.206", 8.0: "0.425", 9.0: "0.520", 10.0: "0.577", 12.0: "0.664", 16.0: "0.801", 24.0: "1",
    },
    "nrcs_24h_type_ii": {
        0.0: "0", 6.0: "0.080", 8.0: "0.120", 9.0: "0.147", 10.0: "0.181", 11.0: "0.235", 11.5: "0.283",
        12.0: "0.663", 12.5: "0.735", 13.0: "0.772", 14.0: "0.820", 16.0: "0.880", 20.0: "0.952", 24.0: "1",
    },
    "nrcs_24h_type_iii": {
        0.0: "0", 6.0: "0.072", 8.0: "0.114", 10.0: "0.189", 11.0: "0.250", 12.0: "0.500", 13.0: "0.750",
        14.0: "0.811", 16.0: "0.886", 20.0: "0.957", 24.0: "1",
    },
}  # fmt: skip


def test_the_four_nrcs_types_are_shipped() -> None:
    assert set(shipped_pattern_names()) == set(_CHECKPOINTS)


@pytest.mark.parametrize("name", sorted(_CHECKPOINTS))
def test_shipped_curve_matches_the_cited_checkpoints(name: str) -> None:
    pattern = shipped_pattern(name)
    assert pattern.axis == AXIS_HOURS and pattern.form == FORM_CUMULATIVE
    assert pattern.licence == "US federal work, public domain, 17 U.S.C. 105"
    assert "NRCS" in pattern.source
    by_time = {float(t): v for t, v in zip(pattern.times, pattern.values, strict=True)}
    for hour, expected in _CHECKPOINTS[name].items():
        assert by_time[hour] == D(expected), (name, hour)
    assert pattern.times[-1] == 24


@pytest.mark.parametrize("name", sorted(_CHECKPOINTS))
def test_shipped_curve_is_a_complete_valid_24_hour_table(name: str) -> None:
    pattern = shipped_pattern(name)
    assert numpy.allclose(numpy.diff([float(t) for t in pattern.times]), 0.1)
    per_step = resample_pattern(pattern, 0.5)
    assert per_step.shape == (48,)
    assert per_step.sum() == pytest.approx(1.0)
    assert per_step.min() >= 0


def test_type_ii_and_iii_put_their_peak_in_the_hour_around_noon() -> None:
    for name in ("nrcs_24h_type_ii", "nrcs_24h_type_iii"):
        per_hour = resample_pattern(shipped_pattern(name), 1.0)
        assert int(numpy.argmax(per_hour)) == 11 or int(numpy.argmax(per_hour)) == 12


def test_manifest_digest_matches_each_file() -> None:
    root = resources.files("multidriver_swg.timeseries_synthesis") / "patterns"
    manifest = json.loads((root / "manifest.json").read_text(encoding="utf-8"))
    assert manifest
    for name, record in manifest.items():
        assert hashlib.sha256((root / record["file"]).read_bytes()).hexdigest() == record["sha256"], name


def test_a_tampered_file_or_unknown_name_is_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(PatternError, match="not a shipped pattern"):
        shipped_pattern("nrcs_24h_type_iv")
    real = patterns._shipped_manifest()
    tampered = {k: dict(v) for k, v in real.items()}
    tampered["nrcs_24h_type_ii"]["sha256"] = "0" * 64
    monkeypatch.setattr(patterns, "_shipped_manifest", lambda: tampered)
    with pytest.raises(PatternError, match="manifest records"):
        shipped_pattern("nrcs_24h_type_ii")
    shipped_pattern("nrcs_24h_type_i")  # an untampered entry still loads
