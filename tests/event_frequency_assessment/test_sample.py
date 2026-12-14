"""Tests of the per-duration fit samples: the declustering, the year grouping, and the censoring level."""

from __future__ import annotations

import pandas as pd
import pytest

from multidriver_swg.combined_event_identification.configuration import (
    RAIN,
    SURGE,
    LongEventTreatment,
    MissingStepTreatment,
    VariableDefinition,
)
from multidriver_swg.combined_event_identification.independence import Event
from multidriver_swg.event_frequency_assessment.sample import (
    SampleError,
    annual_maxima_sample,
    censoring_level,
    peaks_over_threshold_sample,
)

# Two whole record years, so a candidate either side of a year boundary lands in its own year.
YEARS = pd.DataFrame(
    {
        "first_day": [pd.Timestamp(2000, 1, 1), pd.Timestamp(2001, 1, 1)],
        "last_day": [pd.Timestamp(2000, 12, 31), pd.Timestamp(2001, 12, 31)],
    }
)

RAIN_DEFINITION = VariableDefinition(
    variable=RAIN,
    separation=pd.Timedelta("24h"),
    inactive_level=0.0,
    long_event=LongEventTreatment.NONE,
    long_event_length=None,
    missing_step=MissingStepTreatment.INACTIVE,
)


def _event(start: str, hours: int = 12) -> Event:
    """One candidate starting at `start` and lasting `hours`."""
    beginning = pd.Timestamp(start)
    return Event(start=beginning, end=beginning + pd.Timedelta(hours=hours))


def test_two_candidates_twelve_hours_apart_thin_to_the_larger_at_a_one_day_separation() -> None:
    """A 24-hour statistic's sample keeps one of two candidates whose own gap is shorter than the duration.

    The peaks-over-threshold sample is read here because it states every kept candidate, where the annual-maxima
    sample would state one value per year whatever the declustering kept.
    """
    early = _event("2000-03-01T00:00")
    late = _event("2000-03-01T12:00")
    sample = peaks_over_threshold_sample(
        values={early: 4.0, late: 9.0},
        definition=RAIN_DEFINITION,
        duration="24h",
        record_years_frame=YEARS,
        threshold=1.0,
    )
    assert sample.exceedances == (8.0,)


def test_candidates_thirty_hours_apart_both_enter_the_sample() -> None:
    """A gap longer than the statistic's duration keeps both candidates: they are two observations."""
    early = _event("2000-03-01T00:00")
    late = _event("2000-03-02T18:00")
    sample = peaks_over_threshold_sample(
        values={early: 4.0, late: 9.0},
        definition=RAIN_DEFINITION,
        duration="24h",
        record_years_frame=YEARS,
        threshold=1.0,
    )
    assert sample.exceedances == (3.0, 8.0)


def test_candidates_across_a_year_boundary_thin_to_one_inside_the_later_year() -> None:
    """The declustering runs across a year boundary, and the kept candidate counts in the year it starts."""
    early = _event("2000-12-31T18:00")
    late = _event("2001-01-01T04:00")
    sample = peaks_over_threshold_sample(
        values={early: 3.0, late: 7.0},
        definition=RAIN_DEFINITION,
        duration="24h",
        record_years_frame=YEARS,
        threshold=1.0,
    )
    assert sample.years == 2
    assert sample.by_year == ((), (6.0,))


def test_a_candidate_later_on_a_records_last_day_counts_in_that_year() -> None:
    """A record year's last day is a whole day, so a candidate after midnight on it is still that year's."""
    on_the_last_day = _event("2000-12-31T14:00")
    sample = annual_maxima_sample(
        values={on_the_last_day: 4.5},
        definition=RAIN_DEFINITION,
        duration="24h",
        record_years_frame=YEARS,
        floor=None,
    )
    assert sample.maxima == (4.5, None)
    assert sample.years == 2


def test_an_annual_maxima_sample_states_one_value_per_record_year_and_none_for_an_empty_year() -> None:
    """Each record year enters, the largest kept candidate where it holds one and no value where it holds none."""
    first = _event("2000-02-01T00:00")
    second = _event("2000-08-01T00:00")
    third = _event("2001-05-01T00:00")
    sample = annual_maxima_sample(
        values={first: 2.5, second: 6.0, third: 1.5},
        definition=RAIN_DEFINITION,
        duration="24h",
        record_years_frame=YEARS,
        floor=None,
    )
    assert sample.maxima == (6.0, 1.5)
    assert sample.years == 2


def test_a_year_that_holds_no_candidate_states_none_and_still_counts_as_a_year() -> None:
    """An empty record year keeps its place in the exposure: the sample does not shorten behind it."""
    only = _event("2001-05-01T00:00")
    sample = annual_maxima_sample(
        values={only: 1.5},
        definition=RAIN_DEFINITION,
        duration="24h",
        record_years_frame=YEARS,
        floor=None,
    )
    assert sample.maxima == (None, 1.5)
    assert sample.years == 2
    assert sample.observed() == (1.5,)


def test_the_censoring_level_of_a_null_floor_is_the_variables_inactive_level() -> None:
    """With no candidate floor the inactive level is the largest value an unobserved event could reach."""
    assert censoring_level(floor=None, variable=RAIN, duration="24h", inactive_level=0.4) == 0.4


def test_a_rain_floor_is_a_depth_so_the_rate_censoring_level_divides_it_over_the_duration() -> None:
    """A rain floor states millimetres, and a trailing statistic states millimetres per hour."""
    assert censoring_level(floor=48.0, variable=RAIN, duration="24h", inactive_level=0.4) == pytest.approx(2.0)
    assert censoring_level(floor=6.0, variable=RAIN, duration="6h", inactive_level=0.4) == pytest.approx(1.0)


def test_a_surge_floor_is_a_level_and_is_the_censoring_level_itself() -> None:
    """A surge floor states feet and a surge statistic is a level, so the floor is compared as it stands."""
    assert censoring_level(floor=2.5, variable=SURGE, duration="24h", inactive_level=1.2) == 2.5


def test_a_peaks_over_threshold_sample_states_its_exceedances_per_record_year() -> None:
    """Every candidate above the threshold enters as the amount above it, and an empty year states the empty set."""
    first = _event("2000-02-01T00:00")
    second = _event("2001-05-01T00:00")
    third = _event("2001-09-01T00:00")
    sample = peaks_over_threshold_sample(
        values={first: 10.0, second: 4.0, third: 7.5},
        definition=RAIN_DEFINITION,
        duration="24h",
        record_years_frame=YEARS,
        threshold=5.0,
    )
    assert sample.by_year == ((5.0,), (2.5,))
    assert sample.count == 2
    assert sample.years == 2
    assert sample.count / sample.years == 1.0


def test_a_candidate_tied_with_the_threshold_is_not_an_exceedance() -> None:
    """The sample draws the candidates above the threshold, so an exact tie states nothing above it."""
    only = _event("2000-02-01T00:00")
    sample = peaks_over_threshold_sample(
        values={only: 5.0},
        definition=RAIN_DEFINITION,
        duration="24h",
        record_years_frame=YEARS,
        threshold=5.0,
    )
    assert sample.count == 0
    assert sample.by_year == ((), ())


def test_a_candidate_before_the_first_record_year_is_refused_by_name() -> None:
    """A candidate outside the record years states an event the sample cannot count, so it is refused."""
    stray = _event("1999-12-31T00:00")
    with pytest.raises(SampleError, match="before the first record year"):
        annual_maxima_sample(
            values={stray: 3.0},
            definition=RAIN_DEFINITION,
            duration="24h",
            record_years_frame=YEARS,
            floor=None,
        )


def test_a_candidate_in_a_year_the_record_does_not_keep_is_refused_by_name() -> None:
    """A year dropped for too many missing days is no year of exposure, and a candidate inside it is refused."""
    kept = pd.DataFrame(
        {
            "first_day": [pd.Timestamp(2000, 1, 1), pd.Timestamp(2002, 1, 1)],
            "last_day": [pd.Timestamp(2000, 12, 31), pd.Timestamp(2002, 12, 31)],
        }
    )
    inside_the_gap = _event("2001-06-01T00:00")
    with pytest.raises(SampleError, match="outside every record year"):
        annual_maxima_sample(
            values={inside_the_gap: 3.0},
            definition=RAIN_DEFINITION,
            duration="24h",
            record_years_frame=kept,
            floor=None,
        )
