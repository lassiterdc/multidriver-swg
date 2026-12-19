"""Tests of the target-interval forms, the bound rule, the pair entry and the JSON document."""

from __future__ import annotations

import json
import math
from pathlib import Path
from types import SimpleNamespace

import pytest

from multidriver_swg.event_frequency_assessment import intervals
from multidriver_swg.event_frequency_assessment.intervals import (
    FORM_AVAILABLE,
    FORM_BAND_UNAVAILABLE,
    FORM_UNAVAILABLE,
    INTERVAL_FORMS,
    PAIR_ID,
    active_document,
    form_entries,
    inactive_document,
    interval_bound,
    published_forms,
    read_target_intervals,
    target_periods,
    target_return_level,
    target_return_period,
    write_target_intervals,
)

from .fixtures.fits import DAILY, am_fit, make_record, pot_fit


@pytest.mark.parametrize(
    ("values", "low", "high"),
    [
        ([float(value) for value in range(1, 21)], 1.05, 19.95),
        ([*(float(value) for value in range(1, 20)), math.inf], 1.05, math.inf),
        ([*(float(value) for value in range(1, 19)), math.inf, math.inf], 1.05, math.inf),
        ([1.0, *(math.inf for _ in range(19))], math.inf, math.inf),
        ([math.inf for _ in range(20)], math.inf, math.inf),
    ],
)
def test_interval_bound_returns_the_five_acceptance_vectors(values: list[float], low: float, high: float) -> None:
    """DR-13's five acceptance vectors at p = 0.05 and 0.95 equal the stated bounds exactly."""
    assert interval_bound(values, 0.05) == low
    assert interval_bound(values, 0.95) == high


def test_a_bound_over_an_empty_or_nan_sequence_is_refused() -> None:
    with pytest.raises(intervals.IntervalError):
        interval_bound([], 0.5)
    with pytest.raises(intervals.IntervalError):
        interval_bound([1.0, math.nan], 0.5)


def test_both_registered_forms_are_available_at_twenty_years_and_unavailable_at_two() -> None:
    """A POT fit with one exceedance in ten record years evaluates at T = 20 and refuses T = 2 in both forms."""
    point = pot_fit(years=10, exceedances=1)
    replicates = tuple(pot_fit(parameters=(0.1 + tick * 0.01, 0.0, 2.0), years=10, exceedances=1) for tick in range(4))
    record = make_record(DAILY, point, replicates)
    assert set(INTERVAL_FORMS) == {"target_return_period", "target_return_level"}

    level = target_return_level(record, 20.0)
    assert level.status == FORM_AVAILABLE
    assert level.value == pytest.approx(point.annual_level(20.0))
    assert level.valid == 4 and level.unsupported == 0 and level.invalid == 0
    assert level.unbounded is None
    assert level.lower is not None and level.upper is not None and level.lower <= level.upper

    period = target_return_period(record, 20.0)
    assert period.status == FORM_AVAILABLE
    assert period.value == pytest.approx(20.0, rel=1e-9)
    assert period.valid == 4 and period.unsupported == 0 and period.invalid == 0
    assert period.unbounded == 0
    assert period.lower is not None and period.upper is not None

    for entry in (target_return_level(record, 2.0), target_return_period(record, 2.0)):
        assert entry.status == FORM_UNAVAILABLE
        assert entry.value is None
        assert entry.reason
        assert "return period 2" in entry.reason


def test_the_period_form_reports_an_unbounded_bound_where_a_replicate_level_exceeds_the_point_endpoint() -> None:
    """A point GEV with upper endpoint 30 and replicate levels above it leaves the period upper bound unbounded."""
    point = am_fit((0.1, 10.0, 2.0), years=20)
    low_replicates = tuple(am_fit((0.1, 10.0, 2.0), years=20) for _ in range(10))
    high_replicates = tuple(am_fit((0.1, 40.0, 2.0), years=20) for _ in range(10))
    record = make_record(DAILY, point, low_replicates + high_replicates)

    period = target_return_period(record, 20.0)
    level = target_return_level(record, 20.0)

    assert period.status == FORM_AVAILABLE
    assert period.unbounded == 10
    assert period.valid == 20
    assert period.lower_unbounded is False
    assert period.upper_unbounded is True and math.isinf(period.upper)

    assert level.status == FORM_AVAILABLE
    assert level.unbounded is None
    assert level.lower_unbounded is False and level.upper_unbounded is False
    assert level.lower is not None and level.upper is not None
    assert math.isfinite(level.lower) and math.isfinite(level.upper)


def test_each_form_applies_its_own_share_rule_and_counts() -> None:
    """The two forms publish their own valid, unsupported and invalid counts."""
    point = pot_fit(years=10, exceedances=1)
    good = pot_fit(years=10, exceedances=1)
    thin = pot_fit(parameters=(0.1, 0.0, 2.0), years=100, exceedances=1)
    record = make_record(DAILY, point, (good, good, None, thin), min_valid_share=0.5)
    period = target_return_period(record, 20.0)
    level = target_return_level(record, 20.0)
    assert period.invalid == 1 and period.unsupported == 1 and period.valid == 2
    assert level.invalid == 1 and level.unsupported == 1 and level.valid == 2
    assert period.status == FORM_AVAILABLE and level.status == FORM_AVAILABLE

    strict = make_record(DAILY, point, (good, good, None, None), min_valid_share=0.75)
    below = target_return_level(strict, 20.0)
    assert below.status == FORM_BAND_UNAVAILABLE
    assert below.value == pytest.approx(point.annual_level(20.0))
    assert below.valid == 2 and below.invalid == 2
    assert below.lower is None and below.upper is None


class _IdentityLaw:
    """A replicate law whose target-period level is `level`, so the point fit's identity period returns it."""

    def __init__(self, level: float) -> None:
        self.level = level

    def annual_level(self, target: float) -> float:
        return self.level


class _PointLaw:
    """A point law whose annual_level is zero and whose annual_period returns the level itself."""

    def annual_level(self, target: float) -> float:
        return 0.0

    def annual_period(self, level: float) -> float:
        return level


def _fake_record(levels: list[float]) -> SimpleNamespace:
    return SimpleNamespace(
        fit=_PointLaw(),
        replicates=tuple(SimpleNamespace(fit=_IdentityLaw(level)) for level in levels),
        min_valid_share=0.5,
    )


def test_the_json_encodes_an_infinite_period_bound_as_null_with_its_unbounded_flag() -> None:
    """The period form's JSON for [1..19, inf] has lower 1.05 finite and upper null with upper_unbounded true."""
    mixed = _fake_record([*[float(value) for value in range(1, 20)], math.inf])
    entries = form_entries([("rain_trailing_mean", "24h", mixed)], ("target_return_period",), [10.0])
    (entry,) = entries
    assert entry["status"] == FORM_AVAILABLE
    assert entry["lower"] == pytest.approx(1.05) and entry["lower_unbounded"] is False
    assert entry["upper"] is None and entry["upper_unbounded"] is True
    assert entry["unbounded"] == 1

    every = _fake_record([math.inf for _ in range(20)])
    (entry,) = form_entries([("rain_trailing_mean", "24h", every)], ("target_return_period",), [10.0])
    assert entry["lower"] is None and entry["lower_unbounded"] is True
    assert entry["upper"] is None and entry["upper_unbounded"] is True
    assert entry["unbounded"] == 20


def test_writer_and_reader_round_trip_bytes_and_refuse_non_json_constants(tmp_path: Path) -> None:
    point = pot_fit(years=10, exceedances=1)
    record = make_record(DAILY, point, (point, point, point, point))
    table = SimpleNamespace(target_return_periods=(20.0, 2.0), interval_forms=("target_return_level",))
    document = active_document([("rain_trailing_mean", "24h", record)], table)
    path = tmp_path / "univariate_target_intervals.json"
    write_target_intervals(path, document)
    text = path.read_text(encoding="utf-8")

    def refuse(token: str) -> float:
        raise AssertionError(f"non-JSON constant {token}")

    parsed = json.loads(text, parse_constant=refuse)
    assert parsed == document
    read_back = read_target_intervals(path)
    second = tmp_path / "again.json"
    write_target_intervals(second, read_back)
    assert second.read_bytes() == path.read_bytes()
    assert "Infinity" not in text and "NaN" not in text


def test_a_form_not_published_is_absent_from_forms_while_the_pair_entry_is_present() -> None:
    """DR-7: interval_forms selects published forms, but the pair entry always carries the period comparison."""
    point = pot_fit(years=10, exceedances=1)
    record = make_record(DAILY, point, (point, point, point, point))
    table = SimpleNamespace(target_return_periods=(20.0, 2.0), interval_forms=("target_return_level",))
    document = active_document([("rain_trailing_mean", "24h", record)], table)

    assert [entry["form"] for entry in document["forms"]] == ["target_return_level", "target_return_level"]
    assert all(entry["form"] != "target_return_period" for entry in document["forms"])
    pair = document["pair"]
    assert pair["pair"] == PAIR_ID and pair["side"] == "current"
    assert [entry["form"] for entry in pair["result"]] == ["target_return_period", "target_return_period"]
    statuses = {entry["target"]: entry["status"] for entry in pair["result"]}
    assert statuses == {20.0: FORM_AVAILABLE, 2.0: FORM_UNAVAILABLE}


def test_inactive_document_has_the_stated_shape_and_round_trips(tmp_path: Path) -> None:
    document = inactive_document("no fit")
    assert set(document) == {"schema", "status", "reason", "forms", "pair"}
    assert document["status"] == "inactive" and document["reason"] == "no fit"
    assert document["forms"] == [] and document["pair"] is None
    path = tmp_path / "inactive.json"
    write_target_intervals(path, document)
    assert read_target_intervals(path) == document


def test_missing_target_periods_and_unknown_forms_are_refused_by_name() -> None:
    table = SimpleNamespace(target_return_periods=None, interval_forms=("target_return_level",))
    with pytest.raises(intervals.IntervalError, match="target_return_periods"):
        target_periods(table)
    unknown = SimpleNamespace(target_return_periods=(2.0,), interval_forms=("no_such_form",))
    with pytest.raises(intervals.IntervalError, match="no_such_form"):
        published_forms(unknown)


def test_read_refuses_a_document_holding_an_infinity_token(tmp_path: Path) -> None:
    path = tmp_path / "bad.json"
    path.write_text(
        json.dumps(
            {
                "schema": {"name": intervals.SCHEMA_NAME, "version": intervals.SCHEMA_VERSION},
                "status": "inactive",
                "reason": "x",
                "forms": [],
                "pair": None,
            }
        ).replace('"x"', "Infinity"),
        encoding="utf-8",
    )
    with pytest.raises(intervals.IntervalError):
        read_target_intervals(path)
