"""Tests of the dependence refit on a replicate year list (DR-9): the input is the concatenated events of the years.

The table is invented: year A holds two events, year B none and year C three. The vine library's input is read by
wrapping its constructor, so the test sees the rows the fit was handed.
"""

from __future__ import annotations

import numpy as np
import pytest
import pyvinecopulib as pv

from multidriver_swg.dependence_modelling.fit import FitError, refit
from multidriver_swg.event_occurrence_modelling.observed_occurrence import (
    EventYears,
    ResamplingScheme,
    draw_years,
    register_scheme,
    unregister_scheme,
)
from multidriver_swg.run_configuration import FitSetting

SETTING = FitSetting("aic", "mle", "tau", False)
STATISTICS = ("volume", "peak")
TABLE = np.array([[0.1, 0.9], [0.4, 0.3], [0.2, 0.5], [0.8, 0.6], [0.7, 0.1]])
EVENT_YEARS = EventYears(("A", "A", "C", "C", "C"), ("A", "B", "C"))


def _fit(table, monkeypatch, **kwargs):
    seen = []
    real = pv.Vinecop.from_data

    def spy(data, **options):
        seen.append(np.array(data))
        return real(data, **options)

    monkeypatch.setattr(pv.Vinecop, "from_data", staticmethod(spy))
    artifact = refit("wet", STATISTICS, table, SETTING, np.random.default_rng(0), **kwargs)
    return artifact, seen[0]


def test_the_list_a_a_b_fits_four_events_with_a_repeated_and_differs_from_the_membership_filter(monkeypatch):
    """[A, A, B] hands the library A's two rows twice, four rows, where the membership filter hands it two.

    Class: the year-list input. Killed by: a refit that drops the repeat, that reduces the list to a set, or that
    ignores the year list and fits the whole table.
    """
    _, data = _fit(TABLE, monkeypatch, years=["A", "A", "B"], event_years=EVENT_YEARS)
    assert data.tolist() == TABLE[[0, 1, 0, 1]].tolist()
    _, filtered = _fit(TABLE, monkeypatch, years=["A", "B"], event_years=EVENT_YEARS)
    assert filtered.shape == (2, 2)


def test_the_artifact_equals_the_refit_of_the_concatenated_table(monkeypatch):
    """The artifact of a year list is the artifact of the table the list concatenates.

    Class: one code path. Killed by: a year-list branch that fits with other controls or records other fields.
    """
    by_list, _ = _fit(TABLE, monkeypatch, years=["C", "A", "A"], event_years=EVENT_YEARS)
    by_table = refit("wet", STATISTICS, TABLE[[2, 3, 4, 0, 1, 0, 1]], SETTING, np.random.default_rng(0))
    assert by_list == by_table


def test_a_registered_test_scheme_draws_the_year_list_a_refit_takes(monkeypatch):
    """A scheme registered through the contract chooses the list, and the refit builds its input from it.

    Class: the registered route (DR-12). Killed by: a refit that reads only the shipped scheme's draw.
    """
    register_scheme(
        ResamplingScheme(
            "all_c",
            ("record_years",),
            "year C, once for each record year",
            "none: the scheme reads nothing from the generator",
            lambda years, generator: ("C",) * len(years),
            lambda years: None,
        )
    )
    try:
        drawn = draw_years(EVENT_YEARS.record_years, np.random.default_rng(0), "all_c")
        _, data = _fit(TABLE, monkeypatch, years=drawn, event_years=EVENT_YEARS)
    finally:
        unregister_scheme("all_c")
    assert data.shape == (9, 2)


def test_a_year_list_without_event_years_an_unknown_year_and_a_mismatched_table_are_refused(monkeypatch):
    """Each malformed year-list request is refused as a fit error naming the class.

    Class: the refusals. Killed by: a year list read without its event years, or an unknown year read as a zero-event year.
    """
    generator = np.random.default_rng(0)
    with pytest.raises(FitError, match="together"):
        refit("wet", STATISTICS, TABLE, SETTING, generator, years=["A"])
    with pytest.raises(FitError, match="'Q'"):
        refit("wet", STATISTICS, TABLE, SETTING, generator, years=["A", "Q"], event_years=EVENT_YEARS)
    with pytest.raises(FitError, match="5 events"):
        refit("wet", STATISTICS, TABLE[:4], SETTING, generator, years=["A"], event_years=EVENT_YEARS)
    with pytest.raises(FitError, match="too few"):
        refit("wet", STATISTICS, TABLE, SETTING, generator, years=["B", "B"], event_years=EVENT_YEARS)
