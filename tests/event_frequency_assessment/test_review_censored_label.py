"""A value below the level a fit states a period from is listed as unlabelled under every fit method."""

from __future__ import annotations

from multidriver_swg.event_frequency_assessment.labelling import univariate_labels

from .fixtures.fits import DAILY, make_record, observed_event, pot_fit, selection


def test_a_value_below_a_peaks_over_threshold_threshold_is_listed_and_the_other_events_are_labelled() -> None:
    point = pot_fit()
    fits = {DAILY: {"peaks_over_threshold": make_record(DAILY, point, (point,))}}
    chosen = selection(**{"rain.trailing_mean.24h": "peaks-over-threshold"})
    low = observed_event("evt-low", {"rain_trailing_mean@24h": point.threshold / 2.0})
    reached = observed_event("evt-reached", {"rain_trailing_mean@24h": point.threshold})
    result = univariate_labels(fits, chosen, "a" * 64, observed=(low, reached), variables=chosen.variables)
    assert list(result.rows["event"]) == ["evt-reached"]
    assert [entry[:3] for entry in result.unlabelled] == [("evt-low", "rain_trailing_mean", "24h")]
