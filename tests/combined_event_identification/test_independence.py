"""Tests of the independence rule: which stretches of a series are one event, the gaps between them and the long-event cut.

Every definition below is read through the configuration reader rather than constructed, so these tests meet the module the
package already had: the reader is what states a variable's separation, its inactive level and its two treatments, and the
rule reads the definition it returns. A series is built at an hourly step from its own values, and a gap is stated in the two
ways the record states one: as a row holding a missing value, and as a stamp the index omits, which `_sparse` makes.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any, cast

import pandas as pd
import pytest

from multidriver_swg import combined_event_identification
from multidriver_swg.combined_event_identification import (
    ConfigurationError,
    Event,
    EventDefinitionConfiguration,
    fit_sample_separation,
    independent_events,
    read_configuration,
)
from multidriver_swg.combined_event_identification.pairing import COMBINATION_RULES
from tests.combined_event_identification.test_configuration import COMMENSURABILITY_ROUTES, COMMENSURABILITY_TABLE

NO_METHODS: dict[str, object] = {}
START = pd.Timestamp("2020-01-01 00:00")
HOUR = pd.Timedelta(hours=1)


def _table(
    *,
    separation: str = "12h",
    inactive_level: float = 0.0,
    long_event: dict[str, object] | None = None,
    missing_step: str = "inactive",
) -> dict[str, Any]:
    """One variable's configuration table, in the form the reader states it."""
    return {
        "separation": separation,
        "inactive_level": inactive_level,
        "long_event": long_event if long_event is not None else {"treatment": "none"},
        "missing_step": missing_step,
    }


def _definitions(
    rain: dict[str, Any] | None = None, surge: dict[str, Any] | None = None
) -> EventDefinitionConfiguration:
    """The two variables' definitions, each table stated where it differs from the plain hourly rain one."""
    document: dict[str, object] = {
        "rain": rain if rain is not None else _table(),
        "surge": surge if surge is not None else _table(),
    }
    return read_configuration(
        {
            "combination": {"rule": "time_step_overlap"},
            "commensurability": COMMENSURABILITY_TABLE,
            **cast(Mapping[str, object], document),
        },
        rain_methods=NO_METHODS,
        surge_methods=NO_METHODS,
        combination_rules=COMBINATION_RULES,
        **COMMENSURABILITY_ROUTES,
    )


def _series(values: Sequence[float]) -> pd.Series:
    """An hourly series from `values`, a `NaN` being a step the record holds no reading for."""
    return pd.Series(list(values), index=pd.date_range(START, periods=len(values), freq=HOUR), dtype=float)


def _sparse(series: pd.Series) -> pd.Series:
    """`series` with a row holding no reading omitted, which is the form the record declares its gaps in."""
    return series.dropna()


def _runs(
    before: int = 2, gap: int = 11, after: int = 2, *, value: float = 2.0, gap_value: float | None = 0.0
) -> list[float]:
    """Two runs of active steps of `before` and `after` hours, `gap` hours apart, the gap reading `gap_value`."""
    middle = [float("nan") if gap_value is None else gap_value] * gap
    return [value] * before + middle + [value] * after


def _bounds(events: Sequence[Event]) -> list[tuple[pd.Timestamp, pd.Timestamp]]:
    """Each event's bounds, which is what these tests compare an event set by."""
    return [(event.start, event.end) for event in events]


def test_two_runs_eleven_dry_hours_apart_are_one_event():
    """Eleven inactive steps last less than a twelve-hour separation, so the two runs of rain are one event."""
    definitions = _definitions(rain=_table(separation="12h"))

    events = independent_events(_series(_runs(gap=11)), definitions.rain)

    assert len(events) == 1
    assert events[0].start == START
    assert events[0].end == START + 15 * HOUR


def test_two_runs_twelve_dry_hours_apart_are_two_events():
    """A stretch of inactive steps lasting the separation is a boundary: twelve dry hours at twelve hours is two events."""
    definitions = _definitions(rain=_table(separation="12h"))

    events = independent_events(_series(_runs(gap=12)), definitions.rain)

    assert len(events) == 2
    assert events[0].end - events[0].start == 2 * HOUR
    assert events[1].start == START + 14 * HOUR


def test_each_variable_reads_its_own_separation():
    """One configuration states two separations, and the same series is two events for the six-hour variable and one for rain."""
    definitions = _definitions(rain=_table(separation="12h"), surge=_table(separation="6h", inactive_level=1.5))
    series = _series(_runs(gap=8, gap_value=1.0))

    assert len(independent_events(series, definitions.rain)) == 1
    assert len(independent_events(series, definitions.surge)) == 2


def test_each_variable_reads_its_own_inactive_level():
    """A step between the two levels is active for the variable whose level is below it and inactive for the other."""
    definitions = _definitions(
        rain=_table(inactive_level=0.0),
        surge=_table(inactive_level=1.5, separation="1h"),
    )
    series = _series([2.0, 1.0, 2.0])

    assert _bounds(independent_events(series, definitions.rain)) == [(START, START + 3 * HOUR)]
    assert len(independent_events(series, definitions.surge)) == 2


def test_an_event_spans_its_first_to_its_last_active_step():
    """The start is the first active step's stamp and the end is one step after the last one's, so the span is the duration."""
    definitions = _definitions(rain=_table(separation="12h"))
    series = _series([0.0, 2.0, 2.0, 2.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0])

    events = independent_events(series, definitions.rain)

    assert _bounds(events) == [(START + HOUR, START + 4 * HOUR)]


def test_a_series_of_one_step_holds_an_event_that_ends_where_it_starts():
    """A series of one row states no step to add, so its one event has no duration to state."""
    definitions = _definitions(rain=_table())

    events = independent_events(_series([2.0]), definitions.rain)

    assert _bounds(events) == [(START, START)]


def test_a_series_holding_no_active_step_holds_no_event():
    """Every step at or below the inactive level is an inactive series, and an event is a run of active steps."""
    definitions = _definitions(rain=_table(inactive_level=0.5))

    assert independent_events(_series([0.0, 0.4, 0.5]), definitions.rain) == ()


def test_an_empty_series_holds_no_event():
    """An empty series states no step and no reading, so it holds no event."""
    definitions = _definitions(rain=_table())
    empty = pd.Series([], index=pd.DatetimeIndex([]), dtype=float)

    assert independent_events(empty, definitions.rain) == ()


def test_a_step_holding_a_missing_value_counts_as_inactive_under_inactive():
    """A missing step read as inactive counts toward the separation, so the boundary is exactly the separation."""
    definitions = _definitions(rain=_table(separation="12h", missing_step="inactive"))

    assert len(independent_events(_series(_runs(gap=11, gap_value=None)), definitions.rain)) == 1
    assert len(independent_events(_series(_runs(gap=12, gap_value=None)), definitions.rain)) == 2


def test_a_step_holding_a_missing_value_joins_the_runs_under_neither():
    """Neither active nor inactive, a stretch of missing steps counts toward nothing, however long it is."""
    definitions = _definitions(rain=_table(separation="12h", missing_step="neither"))

    assert len(independent_events(_series(_runs(gap=13, gap_value=None)), definitions.rain)) == 1


def test_a_step_holding_a_missing_value_reads_as_zero_under_legacy_for_rain():
    """The legacy reading fills a missing rain step with zero, which is inactive at the rain level and counts as one."""
    definitions = _definitions(rain=_table(separation="12h", missing_step="legacy"))

    assert len(independent_events(_series(_runs(gap=13, gap_value=None)), definitions.rain)) == 2


def test_a_step_holding_a_missing_value_is_no_boundary_under_legacy_for_surge():
    """The legacy surge rule finds no boundary at a step it holds no reading for, so the runs it lies between join."""
    definitions = _definitions(surge=_table(separation="12h", inactive_level=1.5, missing_step="legacy"))

    assert len(independent_events(_series(_runs(gap=13, gap_value=None)), definitions.surge)) == 1


def test_the_legacy_reading_of_a_gap_follows_the_variable_the_definition_names():
    """One series and one configuration: the rain reading counts the missing steps and the surge reading counts none."""
    definitions = _definitions(
        rain=_table(separation="12h", missing_step="legacy"),
        surge=_table(separation="12h", inactive_level=1.5, missing_step="legacy"),
    )
    series = _series(_runs(gap=13, gap_value=None))

    assert len(independent_events(series, definitions.rain)) == 2
    assert len(independent_events(series, definitions.surge)) == 1


@pytest.mark.parametrize("variable", ["rain", "surge"])
@pytest.mark.parametrize("step_word", ["inactive", "neither", "legacy"])
def test_a_stamp_the_index_omits_is_read_as_the_missing_step_it_is(step_word, variable):
    """A gap the record states by omitting the stamp reads exactly as the gap it states with a missing value."""
    definitions = _definitions(**{variable: _table(separation="12h", missing_step=step_word)})
    definition = getattr(definitions, variable)
    dense = _series(_runs(gap=13, gap_value=None))

    assert _bounds(independent_events(_sparse(dense), definition)) == _bounds(independent_events(dense, definition))


def test_an_event_longer_than_the_length_is_kept_whole_under_none():
    """`none` bounds an event by the separation alone, so sixty active hours are one event of sixty hours."""
    definitions = _definitions(rain=_table(long_event={"treatment": "none"}))
    series = _series([1.0] * 60)

    events = independent_events(series, definitions.rain)

    assert _bounds(events) == [(START, START + 60 * HOUR)]


def test_a_long_event_is_cut_to_the_window_of_largest_depth():
    """`cut` keeps the window of the configured length whose readings total the largest, read on the record."""
    definitions = _definitions(rain=_table(long_event={"treatment": "cut", "length": "48h"}))
    series = _series([float(hour + 1) for hour in range(60)])

    events = independent_events(series, definitions.rain)

    assert _bounds(events) == [(START + 12 * HOUR, START + 60 * HOUR)]


def test_two_windows_of_equal_depth_keep_the_earliest():
    """Where several windows total the same, the earliest one is the window the event keeps."""
    definitions = _definitions(rain=_table(long_event={"treatment": "cut", "length": "48h"}))
    series = _series([1.0] * 60)

    events = independent_events(series, definitions.rain)

    assert _bounds(events) == [(START, START + 48 * HOUR)]


def test_a_surge_event_is_cut_to_the_window_of_largest_mean():
    """A window of one length has one total and one mean, so the surge cut keeps the window the rain cut keeps."""
    rain = _definitions(rain=_table(long_event={"treatment": "cut", "length": "48h"}))
    surge = _definitions(surge=_table(inactive_level=0.0, long_event={"treatment": "cut", "length": "48h"}))
    series = _series([float(hour + 1) for hour in range(60)])

    assert _bounds(independent_events(series, surge.surge)) == _bounds(independent_events(series, rain.rain))


def test_a_long_event_length_that_is_not_whole_steps_is_refused():
    """A window of steps states a length in steps, so a length between two of them names no window."""
    definitions = _definitions(rain=_table(long_event={"treatment": "cut", "length": "48h30m"}))

    with pytest.raises(ValueError, match="not a whole number"):
        independent_events(_series([1.0] * 60), definitions.rain)


def test_a_configuration_naming_no_long_event_treatment_is_refused_by_its_reader():
    """No long-event treatment has a default, so a table that names none never reaches the rule."""
    document = {"rain": _table(), "surge": _table()}
    del document["surge"]["long_event"]["treatment"]

    with pytest.raises(ConfigurationError, match=r"surge\.long_event\.treatment"):
        read_configuration(
            {
                "combination": {"rule": "time_step_overlap"},
                "commensurability": COMMENSURABILITY_TABLE,
                **cast(Mapping[str, object], document),
            },
            rain_methods=NO_METHODS,
            surge_methods=NO_METHODS,
            combination_rules=COMBINATION_RULES,
            **COMMENSURABILITY_ROUTES,
        )


def test_a_one_row_series_holds_its_event_under_a_cut_too():
    """One row states no step, so its event has no duration to exceed a cut length and comes back whole."""
    definitions = _definitions(rain=_table(long_event={"treatment": "cut", "length": "48h"}))

    events = independent_events(_series([2.0]), definitions.rain)

    assert _bounds(events) == [(START, START)]


def test_a_window_ranks_by_its_variables_own_reading_where_readings_are_missing():
    """Rain keeps the window of the largest depth; surge keeps the window whose mean of the readings it holds is largest."""
    rain = _definitions(rain=_table(long_event={"treatment": "cut", "length": "4h"}, missing_step="neither"))
    surge = _definitions(
        surge=_table(inactive_level=0.5, long_event={"treatment": "cut", "length": "4h"}, missing_step="neither")
    )
    series = _series([0.0, 3.0, 3.0, float("nan"), float("nan"), 2.0, 2.0, 2.0, 2.0, 0.0])

    assert _bounds(independent_events(series, rain.rain)) == [(START + 5 * HOUR, START + 9 * HOUR)]
    assert _bounds(independent_events(series, surge.surge)) == [(START + HOUR, START + 5 * HOUR)]


def test_a_duration_that_parses_to_no_time_is_refused():
    """`NaT` and the empty text parse without raising and state no duration, so neither may reach a declustering."""
    with pytest.raises(ValueError, match="NaT"):
        fit_sample_separation("NaT", "24h")
    with pytest.raises(ValueError, match="states no duration"):
        fit_sample_separation("", "12h")


def test_a_separation_or_duration_of_another_kind_is_refused():
    """A duration is the duration itself or the text of one, and a number states neither."""
    with pytest.raises(ValueError, match="another kind"):
        fit_sample_separation(5, "12h")  # type: ignore[arg-type]


def test_fit_sample_separation_is_the_larger_of_the_two():
    """A statistic's fit sample is declustered no shorter than its own duration, and no shorter than the variable's."""
    assert fit_sample_separation("12h", "24h") == pd.Timedelta(hours=24)
    assert fit_sample_separation("24h", "12h") == pd.Timedelta(hours=24)
    assert fit_sample_separation(pd.Timedelta(hours=12), pd.Timedelta(hours=12)) == pd.Timedelta(hours=12)


def test_fit_sample_separation_refuses_a_value_that_states_no_duration():
    """A separation or a duration is text the parser reads, and text it does not read names none."""
    with pytest.raises(ValueError, match="fortnight"):
        fit_sample_separation("fortnight", "24h")


def test_the_three_names_the_module_adds_are_public():
    """The subpackage lists the rule, the event and the fit-sample separation among its public names."""
    for name in ("Event", "fit_sample_separation", "independent_events"):
        assert name in combined_event_identification.__all__


def test_a_value_that_is_not_a_series_is_refused():
    """The rule reads a series of values indexed by their stamps, and a value of another kind carries none."""
    definitions = _definitions(rain=_table())

    with pytest.raises(ValueError, match="list"):
        independent_events([1.0, 2.0], definitions.rain)  # type: ignore[arg-type]


def test_a_series_indexed_by_no_instant_is_refused():
    """An event is bounded by the instants its steps carry, so an index of another kind is refused by its type."""
    definitions = _definitions(rain=_table())
    series = pd.Series([1.0, 2.0], index=[0, 1])

    with pytest.raises(ValueError, match="DatetimeIndex"):
        independent_events(series, definitions.rain)


def test_a_series_whose_index_runs_backwards_is_refused():
    """An index that repeats or runs backwards states no order of steps, so no run of active ones can be found."""
    definitions = _definitions(rain=_table())
    series = pd.Series([1.0, 2.0], index=pd.DatetimeIndex([START + HOUR, START]))

    with pytest.raises(ValueError, match="increasing"):
        independent_events(series, definitions.rain)


def test_an_event_that_ends_before_it_starts_is_refused():
    """The event type holds a span, and a span whose end precedes its start holds no steps."""
    with pytest.raises(ValueError, match="before its start"):
        Event(start=START + HOUR, end=START)
