"""The declustering of one duration statistic's candidate sample into the members a fit reads as independent."""

from __future__ import annotations

import pandas as pd
import pytest

from multidriver_swg.combined_event_identification import Event, thin_sample

T0 = pd.Timestamp("2020-03-01 00:00")


def _candidate(after: str, lasted: str = "6h") -> Event:
    """The candidate that starts `after` past the sample's first hour and lasts `lasted`."""
    start = T0 + pd.Timedelta(after)
    return Event(start=start, end=start + pd.Timedelta(lasted))


def test_two_candidates_twelve_hours_apart_thin_to_the_larger() -> None:
    """Two candidates twelve hours apart are one observation at a 24-hour separation, and the larger is kept."""
    earlier = _candidate("0h", "24h")
    later = _candidate("12h", "24h")
    assert thin_sample((earlier, later), {earlier: 47.0, later: 61.0}, "24h") == (later,)
    assert thin_sample((earlier, later), {earlier: 61.0, later: 47.0}, "24h") == (earlier,)


def test_candidates_a_full_separation_of_record_apart_both_stay() -> None:
    """A whole separation of inactive record between two candidates leaves both in the sample.

    The earlier candidate ends where its 24-hour window ends, so the second starts a day after that end and the gap
    the rule reads is 24 hours, not the 48 hours between the two starts.
    """
    earlier = _candidate("0h", "24h")
    later = _candidate("48h", "24h")
    assert thin_sample((earlier, later), {earlier: 47.0, later: 61.0}, "24h") == (earlier, later)


def test_candidates_whose_starts_outrun_the_separation_thin_on_the_record_between_them() -> None:
    """Two 24-hour windows starting 30 hours apart hold 6 hours of record between them, so they thin.

    A reading that measures one start to the next calls 30 hours independent at a 24-hour separation and keeps both;
    the gap the rule reads is what is left of the record once the earlier window is done with it.
    """
    earlier = _candidate("0h", "24h")
    later = _candidate("30h", "24h")
    assert thin_sample((earlier, later), {earlier: 47.0, later: 61.0}, "24h") == (later,)
    assert thin_sample((earlier, later), {earlier: 61.0, later: 47.0}, "24h") == (earlier,)


def test_candidates_across_a_year_boundary_thin_to_one() -> None:
    """A candidate in the old year and one in the new thin by their own gap, the year boundary adding nothing."""
    old = Event(start=pd.Timestamp("2020-12-31 21:00"), end=pd.Timestamp("2021-01-01 02:00"))
    new = Event(start=pd.Timestamp("2021-01-01 03:00"), end=pd.Timestamp("2021-01-01 09:00"))
    assert thin_sample((old, new), {old: 44.0, new: 62.0}, "24h") == (new,)


def test_candidates_measured_alike_thin_to_the_earlier() -> None:
    """Two candidates of one value are one observation, and the earlier is the one the sample keeps."""
    earlier = _candidate("0h")
    later = _candidate("9h")
    assert thin_sample((earlier, later), {earlier: 20.0, later: 20.0}, pd.Timedelta("24h")) == (earlier,)


def test_a_run_of_close_candidates_thins_to_its_largest() -> None:
    """A run of candidates inside one separation thins to its largest, and the next beyond it stays."""
    first = _candidate("0h")
    second = _candidate("6h")
    third = _candidate("12h")
    fourth = _candidate("40h")
    values = {first: 10.0, second: 30.0, third: 20.0, fourth: 5.0}
    assert thin_sample((first, second, third, fourth), values, "24h") == (second, fourth)


def test_candidates_out_of_time_order_are_refused() -> None:
    """A sample whose starts run backwards is refused: which candidate is the earlier is not the rule's to guess."""
    earlier = _candidate("0h")
    later = _candidate("9h")
    with pytest.raises(ValueError, match="starts before"):
        thin_sample((later, earlier), {earlier: 20.0, later: 30.0}, "24h")


def test_a_candidate_with_no_value_is_refused() -> None:
    """A candidate the sample measures by nothing is refused by name, not kept against a measured one."""
    earlier = _candidate("0h")
    later = _candidate("9h")
    with pytest.raises(KeyError, match="holds no value"):
        thin_sample((earlier, later), {earlier: 20.0}, "24h")


def test_a_value_no_finite_number_states_is_refused() -> None:
    """A value that is no finite number is refused, because it cannot be the larger of two candidates."""
    earlier = _candidate("0h")
    later = _candidate("9h")
    with pytest.raises(ValueError, match="no finite number"):
        thin_sample((earlier, later), {earlier: 20.0, later: float("nan")}, "24h")


def test_a_sample_with_no_candidates_thins_to_none() -> None:
    """A variable whose series holds no candidate has an empty sample at every separation."""
    assert thin_sample((), {}, "24h") == ()
