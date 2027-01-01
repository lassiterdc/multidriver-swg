"""Tests of the current-side univariate labels: values, intervals, classes, refusals and the unlabelled entries."""

from __future__ import annotations

import hashlib
import json
import math
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from multidriver_swg.boundary_condition_output.label_tables import load_label_contracts
from multidriver_swg.combined_event_identification.statistics import StatisticKey, event_statistics
from multidriver_swg.event_frequency_assessment.fit import FitError
from multidriver_swg.event_frequency_assessment.intervals import interval_bound
from multidriver_swg.event_frequency_assessment.labelling import (
    REASON_BELOW_FIT_LEVEL,
    REASON_MISSING_STATISTIC,
    REASON_SINGLE_SAMPLE,
    REASON_WINDOW_EXCEEDS,
    LabelError,
    empty_label_frame,
    row_active,
    selected_fits,
    selection_document_id,
    univariate_labels,
)

from .fixtures.fits import DAILY, HOURLY, am_fit, generated_event, make_record, observed_event, pot_fit, selection

SELECTION_ID = "a" * 64
YEAR_COUNT = 1000


def _generated_fit(duration_label: str = "1h") -> tuple[dict, object]:
    key = HOURLY if duration_label == "1h" else StatisticKey("trailing_mean", duration_label)
    point = am_fit()
    replicates = (
        am_fit(),
        am_fit((0.1, 12.0, 2.0)),
        am_fit((0.1, 14.0, 2.0)),
        am_fit((0.1, 16.0, 2.0)),
    )
    record = make_record(key, point, replicates, identifier=f"fit-{duration_label}")
    fits = {key: {"annual_maxima": record}}
    chosen = selection(**{f"rain.trailing_mean.{duration_label}": "annual-maxima"})
    return fits, chosen


def test_a_several_sample_event_is_labelled_from_the_realised_statistic_and_the_other_keys_are_listed() -> None:
    """T-15/T-20: the several-sample event's 1h key gets a row, its 24h key exceeds the event, the one-sample event gets none."""
    fits_short, selection_short = _generated_fit("1h")
    fits_long, selection_long = _generated_fit("24h")
    fits = {**fits_short, **fits_long}
    chosen = type(selection_short)(
        frequency={**selection_short.frequency, **selection_long.frequency},
        variables={**selection_short.variables, **selection_long.variables},
    )
    several = generated_event("rain_0_1", [1.0, 2.0, 3.0, 4.0])
    single = generated_event("rain_0_2", [5.0])
    result = univariate_labels(
        fits,
        chosen,
        SELECTION_ID,
        generated=(several, single),
        n_synthetic_years=YEAR_COUNT,
        variables=chosen.variables,
    )

    assert len(result.rows) == 1
    row = result.rows.iloc[0]
    expected_stats = event_statistics(
        several.series["rainfall"], [several.span], [pd.Timedelta(hours=1)], variable="rain", aggregation="mean"
    )
    realised = expected_stats.value(several.span.start, HOURLY)
    assert realised == pytest.approx(4.0)
    assert row["event"] == "rain_0_1"
    assert row["statistic"] == "rain_trailing_mean"
    assert row["duration"] == "1h"
    assert row["method"] == "annual_maxima"
    assert row["fit_id"] == "fit-1h"
    assert row["selection_id"] == SELECTION_ID
    assert row["return_period"] == pytest.approx(fits_short[HOURLY]["annual_maxima"].fit.annual_period(realised))

    record = fits_short[HOURLY]["annual_maxima"]
    periods = [replicate.fit.annual_period(realised) for replicate in record.replicates]
    assert row["interval_lower"] == pytest.approx(interval_bound(periods, 0.05))
    assert row["interval_upper"] == pytest.approx(interval_bound(periods, 0.95))

    assert row["n_record_years"] == 20
    assert row["n_synthetic_years"] == YEAR_COUNT
    assert pd.isna(row["exceedance_rate"])

    listed = [list(entry) for entry in result.unlabelled]
    assert listed == [
        ["rain_0_1", "rain_trailing_mean", "24h", REASON_WINDOW_EXCEEDS],
        ["rain_0_2", "rain_trailing_mean", "1h", REASON_SINGLE_SAMPLE],
        ["rain_0_2", "rain_trailing_mean", "24h", REASON_SINGLE_SAMPLE],
    ]
    assert json.loads(result.unlabelled_json()) == listed


def test_an_observed_row_omits_the_synthetic_count_and_a_pot_row_carries_its_exceedance_rate() -> None:
    """T-8/T-9: the current observed and generated row classes carry exactly their count columns."""
    point = pot_fit(years=10, exceedances=1)
    replicates = (
        pot_fit(years=10, exceedances=1),
        pot_fit(parameters=(0.1, 0.0, 2.5), years=10, exceedances=1),
    )
    record = make_record(DAILY, point, replicates, identifier="fit-pot-24h")
    fits = {DAILY: {"peaks_over_threshold": record}}
    chosen = selection(**{"rain.trailing_mean.24h": "peaks-over-threshold"})
    observed = observed_event("evt-1", {"rain_trailing_mean@24h": 12.0})
    result = univariate_labels(fits, chosen, SELECTION_ID, observed=(observed,), variables=chosen.variables)

    assert len(result.rows) == 1
    row = result.rows.iloc[0]
    assert row["event"] == "evt-1"
    assert row["method"] == "peaks_over_threshold"
    assert row["fit_id"] == "fit-pot-24h"
    assert row["return_period"] == pytest.approx(point.annual_period(12.0))
    assert row["n_record_years"] == 10
    assert row["exceedance_rate"] == pytest.approx(0.1)
    assert pd.isna(row["n_synthetic_years"])

    assert row["selection_id"] == SELECTION_ID


def test_a_generated_surge_row_reads_the_boundary_series_and_carries_the_synthetic_count() -> None:
    point = pot_fit(years=10, exceedances=1)
    record = make_record(HOURLY, point, (pot_fit(years=10, exceedances=1),))
    fits = {HOURLY: {"peaks_over_threshold": record}}
    chosen = selection(**{"surge.trailing_mean.1h": "peaks-over-threshold"})
    event = generated_event("surge_0_0", [6.0, 7.0, 8.0, 9.0], variable="boundary")
    result = univariate_labels(
        fits, chosen, SELECTION_ID, generated=(event,), n_synthetic_years=YEAR_COUNT, variables=chosen.variables
    )
    assert len(result.rows) == 1
    row = result.rows.iloc[0]
    assert row["statistic"] == "surge_trailing_mean"
    assert row["n_record_years"] == 10
    assert row["exceedance_rate"] == pytest.approx(0.1)
    assert row["n_synthetic_years"] == YEAR_COUNT
    assert row["return_period"] == pytest.approx(point.annual_period(9.0))


def test_a_both_methods_pair_with_no_selected_method_is_refused_before_any_row() -> None:
    key = HOURLY
    annual = make_record(key, am_fit(), (am_fit(),))
    pot = make_record(key, pot_fit(), (pot_fit(),))
    fits = {key: {"annual_maxima": annual, "peaks_over_threshold": pot}}
    chosen = selection(**{"rain.trailing_mean.1h": None})
    event = generated_event("rain_0_1", [6.0, 7.0, 8.0, 9.0])
    with pytest.raises(FitError, match="selection names neither"):
        univariate_labels(
            fits, chosen, SELECTION_ID, generated=(event,), n_synthetic_years=YEAR_COUNT, variables=chosen.variables
        )

    chosen_pot = selection(**{"rain.trailing_mean.1h": "peaks-over-threshold"})
    result = univariate_labels(
        fits,
        chosen_pot,
        SELECTION_ID,
        generated=(event,),
        n_synthetic_years=YEAR_COUNT,
        variables=chosen_pot.variables,
    )
    assert result.rows.iloc[0]["method"] == "peaks_over_threshold"


def test_a_share_refused_interval_publishes_missing_bounds_and_keeps_the_point_period() -> None:
    point = am_fit()
    record = make_record(HOURLY, point, (am_fit(), am_fit(), None, None), min_valid_share=0.75)
    fits = {HOURLY: {"annual_maxima": record}}
    chosen = selection(**{"rain.trailing_mean.1h": "annual-maxima"})
    event = generated_event("rain_0_1", [1.0, 2.0, 3.0, 4.0])
    result = univariate_labels(
        fits, chosen, SELECTION_ID, generated=(event,), n_synthetic_years=YEAR_COUNT, variables=chosen.variables
    )
    row = result.rows.iloc[0]
    assert row["return_period"] == pytest.approx(point.annual_period(4.0))
    assert pd.isna(row["interval_lower"]) and pd.isna(row["interval_upper"])


def test_an_event_above_the_point_endpoint_gets_an_infinite_period_and_an_infinite_interval_bound() -> None:
    """DR-5/DR-13: at or above the upper endpoint the period is +inf, never NaN, and an infinite replicate stays in the bound."""
    point = am_fit((0.1, 10.0, 2.0))
    finite = am_fit((0.1, 40.0, 2.0))
    infinite = am_fit((0.1, 10.0, 2.0))
    record = make_record(DAILY, point, (finite, finite, infinite, infinite))
    fits = {DAILY: {"annual_maxima": record}}
    chosen = selection(**{"rain.trailing_mean.24h": "annual-maxima"})
    observed = observed_event("evt-high", {"rain_trailing_mean@24h": 35.0})
    result = univariate_labels(fits, chosen, SELECTION_ID, observed=(observed,), variables=chosen.variables)
    row = result.rows.iloc[0]

    assert math.isinf(row["return_period"]) and not math.isnan(row["return_period"])
    replicate_periods = [finite.annual_period(35.0), finite.annual_period(35.0), math.inf, math.inf]
    assert math.isinf(replicate_periods[0]) is False
    assert row["interval_lower"] == pytest.approx(interval_bound(replicate_periods, 0.05))
    assert math.isinf(row["interval_upper"])


def test_a_duration_not_a_whole_number_of_the_step_is_refused_naming_event_step_and_duration() -> None:
    key = StatisticKey("trailing_mean", "90min")
    record = make_record(key, am_fit(), (am_fit(),))
    fits = {key: {"annual_maxima": record}}
    chosen = selection(**{"rain.trailing_mean.90min": "annual-maxima"})
    event = generated_event("rain_0_1", [1.0, 2.0, 3.0])
    with pytest.raises(LabelError) as refusal:
        univariate_labels(
            fits, chosen, SELECTION_ID, generated=(event,), n_synthetic_years=YEAR_COUNT, variables=chosen.variables
        )
    message = str(refusal.value)
    assert "rain_0_1" in message
    assert "90min" in message
    assert str(event.step) in message


def test_an_observed_missing_statistic_is_listed_in_unlabelled() -> None:
    fits, chosen = _generated_fit("24h")
    observed = observed_event("evt-null", {"rain_trailing_mean@24h": None})
    result = univariate_labels(fits, chosen, SELECTION_ID, observed=(observed,), variables=chosen.variables)
    assert len(result.rows) == 0
    assert result.unlabelled == (("evt-null", "rain_trailing_mean", "24h", REASON_MISSING_STATISTIC),)


def test_a_value_below_the_censoring_level_is_listed_and_the_other_events_are_labelled() -> None:
    point = am_fit(c0=8.0, p0=0.2, year_rule="censored")
    fits = {DAILY: {"annual_maxima": make_record(DAILY, point, (point,))}}
    chosen = selection(**{"rain.trailing_mean.24h": "annual-maxima"})
    level = point.c0
    low = observed_event("evt-low", {"rain_trailing_mean@24h": level / 2.0})
    reached = observed_event("evt-reached", {"rain_trailing_mean@24h": level})
    result = univariate_labels(fits, chosen, SELECTION_ID, observed=(low, reached), variables=chosen.variables)
    assert list(result.rows["event"]) == ["evt-reached"]
    assert result.unlabelled == (("evt-low", "rain_trailing_mean", "24h", REASON_BELOW_FIT_LEVEL),)


def test_the_label_interval_draws_no_random_number_and_is_repeatable() -> None:
    """T-7's univariate arm: the interval is evaluated on stored replicates, so no draw touches any stream."""
    fits, chosen = _generated_fit("1h")
    event = generated_event("rain_0_1", [1.0, 2.0, 3.0, 4.0])
    before = np.random.get_state()
    first = univariate_labels(
        fits, chosen, SELECTION_ID, generated=(event,), n_synthetic_years=YEAR_COUNT, variables=chosen.variables
    )
    after = np.random.get_state()
    second = univariate_labels(
        fits, chosen, SELECTION_ID, generated=(event,), n_synthetic_years=YEAR_COUNT, variables=chosen.variables
    )
    assert before[0] == after[0]
    assert np.array_equal(before[1], after[1])
    assert before[2:] == after[2:]
    assert first.rows.equals(second.rows)
    assert first.unlabelled == second.unlabelled


def test_the_selection_id_is_the_sha256_of_the_selection_documents_bytes(tmp_path: Path) -> None:
    document = tmp_path / "selection.toml"
    document.write_text('rule = "modelled-selection:4"\n', encoding="utf-8")
    digest = selection_document_id(document)
    assert digest == hashlib.sha256(document.read_bytes()).hexdigest()
    fits, chosen = _generated_fit("24h")
    observed = observed_event("evt-1", {"rain_trailing_mean@24h": 12.0})
    result = univariate_labels(fits, chosen, digest, observed=(observed,), variables=chosen.variables)
    assert result.rows.iloc[0]["selection_id"] == digest


def test_row_activation_and_the_empty_contract_frame() -> None:
    fits, _ = _generated_fit("1h")
    assert row_active(None, fits) is False
    assert row_active(object(), {}) is False
    assert row_active(object(), fits) is True
    frame = empty_label_frame()
    contract = load_label_contracts()["labels_univariate"]
    assert list(frame.columns) == [*contract.key, *contract.columns]
    assert len(frame) == 0


def test_the_selected_fit_list_publishes_the_variable_qualified_statistic_and_duration() -> None:
    fits, chosen = _generated_fit("24h")
    (selected,) = selected_fits(fits, chosen, chosen.variables)
    assert selected.statistic == "rain_trailing_mean"
    assert selected.duration == "24h"
    assert selected.variable == "rain"
    assert selected.name == "trailing_mean"
