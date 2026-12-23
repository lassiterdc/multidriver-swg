"""Tests of the replicate year list on the event rate, and of the resampling scheme registry (DR-9, DR-12).

Every calendar and event set below is invented: four fully covered record years, 2001 holding two events, 2002 none,
2003 one and 2004 none.
"""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from multidriver_swg.event_occurrence_modelling.observed_occurrence import (
    RECORD_YEAR_BOOTSTRAP,
    EventYears,
    ResamplingError,
    ResamplingScheme,
    draw_years,
    observed_record,
    rate_refit,
    record_year_labels,
    register_scheme,
    registered_schemes,
    replicate_rows,
    resampling_scheme,
    unregister_scheme,
)


def _record():
    days = pd.date_range("2001-01-01", "2004-12-31")
    calendar = pd.DataFrame({"covered": True, "rainfall": True, "water_level": True}, index=days)
    rows = [("rain", "2001-03-01"), ("surge", "2001-04-01"), ("rain", "2003-05-01")]
    events = pd.DataFrame(rows, columns=["event_type", "event_start"]).astype({"event_start": "datetime64[ns]"})
    return observed_record(calendar, events, "01-01", 5)


def test_a_year_drawn_twice_counts_its_events_twice_and_a_zero_event_year_counts_its_exposure():
    """[2001, 2001, 2002] gives four events over three years, where the membership filter gives two over two.

    Class: the year-list input. Killed by: a refit that reduces the list to the set of years it names, that drops a
    zero-event year from the exposure, or that counts a repeated year once.
    """
    record = _record()
    assert record_year_labels(record) == (2001, 2002, 2003, 2004)
    replicate = rate_refit(record, [2001, 2001, 2002])
    assert (replicate.events, replicate.exposure_years) == (4, 3)
    assert replicate.rate == pytest.approx(4 / 3)
    filtered = rate_refit(record, [2001, 2002])
    assert (filtered.events, filtered.exposure_years) == (2, 2)


def test_the_rate_of_one_event_type_reads_that_types_count():
    """The rain count of [2001, 2003, 2003] is 1 + 2 over three years.

    Class: the event type of the rate refit. Killed by: a refit that always sums every type.
    """
    assert rate_refit(_record(), [2001, 2003, 2003], "rain").events == 3
    assert rate_refit(_record(), [2001, 2003, 2003], "any").events == 4


def test_a_year_outside_the_record_and_an_empty_list_are_refused_by_name():
    """A year that is not a record year is refused with its name, not read as a zero-event year.

    Class: the year-list refusal. Killed by: a refit that counts an unknown year as one more year of exposure.
    """
    with pytest.raises(ResamplingError, match="1999"):
        rate_refit(_record(), [2001, 1999])
    with pytest.raises(ResamplingError, match="empty"):
        rate_refit(_record(), [])


def test_event_years_rows_repeat_a_repeated_year_in_list_order():
    """The rows of [C, A, A, B] are C's rows then A's rows twice, in the table's order within a year.

    Class: the row order of the replicate input. Killed by: a membership filter, or rows in table order.
    """
    event_years = EventYears(("A", "A", "C", "C", "C"), ("A", "B", "C"))
    assert replicate_rows(5, event_years, ["C", "A", "A", "B"]).tolist() == [2, 3, 4, 0, 1, 0, 1]
    assert replicate_rows(5, event_years, ["B"]).tolist() == []
    with pytest.raises(ResamplingError, match="5 events"):
        replicate_rows(4, event_years, ["A"])
    with pytest.raises(ResamplingError, match="'Z'"):
        EventYears(("Z",), ("A",))


def test_the_default_scheme_draws_every_record_year_with_replacement_from_the_generator_alone():
    """The default draws as many years as the record holds, from all of them, reproducibly for one seed.

    Class: the default route. Killed by: a draw that omits a zero-event year, differs in length, or ignores the seed.
    """
    years = [2001, 2002, 2003, 2004]
    first = draw_years(years, np.random.default_rng(7))
    assert first == draw_years(years, np.random.default_rng(7), RECORD_YEAR_BOOTSTRAP)
    assert len(first) == 4 and set(first) <= set(years)
    seen = {year for seed in range(40) for year in draw_years(years, np.random.default_rng(seed))}
    assert seen == set(years)
    with pytest.raises(ResamplingError, match="Generator"):
        draw_years(years, 7)  # type: ignore[arg-type]
    with pytest.raises(ResamplingError, match="more than once"):
        draw_years([2001, 2001], np.random.default_rng(0))


def test_a_scheme_registers_by_contract_is_selectable_and_unregisters():
    """A test scheme registered through the contract is selected by name with no change outside the registry.

    Class: the registration contract (DR-12). Killed by: a registry that is a closed table, that accepts a scheme with
    no draw law or seed use, or that lets the shipped scheme be replaced or removed.
    """
    scheme = ResamplingScheme(
        name="first_year_repeated",
        inputs=("record_years",),
        draw_law="the first record year, repeated as many times as the record has years",
        seed_use="none: the scheme reads nothing from the generator",
        draw=lambda years, generator: (years[0],) * len(years),
        check=lambda years: None,
    )
    register_scheme(scheme)
    try:
        assert "first_year_repeated" in registered_schemes()
        assert resampling_scheme("first_year_repeated") is scheme
        assert draw_years([5, 6, 7], np.random.default_rng(0), "first_year_repeated") == (5, 5, 5)
        with pytest.raises(ResamplingError, match="already registered"):
            register_scheme(scheme)
    finally:
        unregister_scheme("first_year_repeated")
    assert "first_year_repeated" not in registered_schemes()
    with pytest.raises(ResamplingError, match="first_year_repeated"):
        draw_years([5], np.random.default_rng(0), "first_year_repeated")
    with pytest.raises(ResamplingError, match="seed_use"):
        register_scheme(ResamplingScheme("x", ("record_years",), "law", "", scheme.draw, scheme.check))
    with pytest.raises(ResamplingError, match="shipped"):
        unregister_scheme(RECORD_YEAR_BOOTSTRAP)
