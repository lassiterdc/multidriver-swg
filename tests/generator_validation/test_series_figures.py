"""Check the synthesized-series charts on known inputs: the charted quantities first, then the drawn figures.

Every chart is computed as values before it is drawn, so each expected number below is read off the hand-sized
series of the inputs and never from the code under test. The drawn figures are checked only for what they carry of
those values: plotted data, legend names, axis count and the bare report name each item reaches the caller's save under.
"""

from __future__ import annotations

import dataclasses
import re

import pandas as pd
import pytest
from matplotlib.figure import Figure

from multidriver_swg.generator_validation.comparison_figures import ReportFigure
from multidriver_swg.generator_validation.inputs import ValidationInputs, read_inputs
from multidriver_swg.generator_validation.routes import DEFAULT_ROUTES
from multidriver_swg.generator_validation.rule import CONTRIBUTORS
from multidriver_swg.generator_validation.series import rows_for_series
from multidriver_swg.generator_validation.series_figures import (
    SERIES_CONTRIBUTOR,
    PlotLine,
    QuantileBands,
    SeriesFigureError,
    donor_reuse_chart,
    donor_reuse_figure,
    envelope_figure,
    most_rescaled_series,
    most_rescaled_series_figure,
    quantile_bands,
    rain_rescaling_chart,
    rain_rescaling_figure,
    rescaling_envelopes,
    rescaling_figure,
    series_report_items,
    surge_rescaling_chart,
    surge_rescaling_figure,
)
from tests.generator_validation.fixtures import write_complete_run
from tests.generator_validation.test_series import RAIN_SERIES, RAIN_TOKENS, token, with_synthesis

HOUR = pd.Timedelta(hours=1)

# Rainfall aligned from the first to the last wet step: rain_0_1 -> [2, 4], rain_0_2 -> [6], rain_1_1 -> [1, 1].
RAIN_KEYS = ["rain_0_1", "rain_0_2", "rain_1_1", "rain_2_1", "rain_2_2", "rain_3_1"]

# Surge peaks are the zero of each event's elapsed time: surge_0_1 peaks at its third step, surge_1_1 at its second.
SURGE_SERIES: dict[str, dict[str, list[float]]] = {
    "surge_0_1": {"separated_ntr": [0.1, 0.5, 0.9, 0.4, 0.2], "storm_tide": [1.0, 2.0, 3.0, 2.0, 1.0]},
    "surge_1_1": {"separated_ntr": [0.2, 0.8, 0.3], "storm_tide": [1.0, 4.0, 1.0]},
}


@pytest.fixture(scope="module")
def base(tmp_path_factory: pytest.TempPathFactory) -> ValidationInputs:
    return read_inputs(write_complete_run(tmp_path_factory.mktemp("series_figures") / "run"))


@pytest.fixture(scope="module")
def known(base: ValidationInputs) -> ValidationInputs:
    """Rain events with the donors A (three events), B (one) and C (two) and hand-sized rainfall series."""
    return with_synthesis(base, RAIN_TOKENS, RAIN_SERIES)


@pytest.fixture(scope="module")
def mixed(base: ValidationInputs) -> ValidationInputs:
    """The rain events of `known` plus two surge events publishing a surge and a water-level series."""
    return with_synthesis(base, RAIN_TOKENS, RAIN_SERIES | SURGE_SERIES)


def donor_tokens(donors: str) -> dict[str, str]:
    """One replay token per rain event naming the single donor letter at the same position of `donors`."""
    return {key: token(unit={"rain": donor, "ntr": donor}) for key, donor in zip(RAIN_KEYS, donors, strict=True)}


def names_of(items: tuple[ReportFigure, ...]) -> list[str]:
    return [item.name for item in items]


# ---- the quantile band values (`_b7.1:354-454`) ----


@pytest.mark.equivalence(unit="_b7.1_qaqc_simulated_events.py:354-454", system="generator-validation")
def test_quantile_bands_sort_each_step_across_events_and_zero_fill_a_missing_step() -> None:
    """Each elapsed step is sorted across events with a missing value counted as zero, ranks spanning 0 to 1.

    Killed by: sorting along time instead of across events, dropping the missing value rather than filling it with
    zero, or normalising the colour positions by the event count rather than by the last rank.
    """
    aligned = pd.DataFrame(
        {"a": [2.0, 4.0], "b": [6.0, float("nan")], "c": [1.0, 1.0]},
        index=pd.TimedeltaIndex([0 * HOUR, 1 * HOUR]),
    )
    bands = quantile_bands(aligned)
    assert bands.step_hours == (0.0, 1.0)
    assert bands.event_count == 3
    assert bands.levels == (0.0, 0.5, 1.0)
    assert bands.curves == ((1.0, 0.0), (2.0, 1.0), (6.0, 4.0))


def test_a_single_event_and_an_empty_table_give_one_curve_and_no_curve() -> None:
    single = quantile_bands(pd.DataFrame({"a": [3.0, 5.0]}, index=pd.TimedeltaIndex([0 * HOUR, 2 * HOUR])))
    assert single.levels == (0.0,)
    assert single.curves == ((3.0, 5.0),)
    assert single.step_hours == (0.0, 2.0)
    empty = quantile_bands(pd.DataFrame(index=pd.TimedeltaIndex([], name="elapsed")))
    assert empty == QuantileBands((), (), (), 0)


def test_quantile_bands_refuse_a_table_that_is_not_indexed_by_elapsed_time() -> None:
    with pytest.raises(SeriesFigureError, match="DataFrame"):
        quantile_bands([[1.0]])  # type: ignore[arg-type]
    with pytest.raises(SeriesFigureError, match="not elapsed time"):
        quantile_bands(pd.DataFrame({"a": [1.0, 2.0]}, index=["x", "y"]))


# ---- the rescaling envelope panels (`_b7.1:461-587`) ----


@pytest.mark.equivalence(unit="_b7.1_qaqc_simulated_events.py:461-587", system="generator-validation")
def test_rescaling_envelopes_hold_one_panel_per_published_series_in_legacy_order(mixed: ValidationInputs) -> None:
    """The surge class publishes a surge and a water-level panel, the colour bar belongs to the surge panel only.

    Killed by: listing a panel for a series no selected event publishes, reordering the panels, or drawing the
    colour bar on every panel.
    """
    envelopes = rescaling_envelopes(mixed, "surge")
    assert envelopes.event_class == "surge"
    assert envelopes.donor is None
    assert [panel.series for panel in envelopes.panels] == ["surge", "waterlevel"]
    assert [panel.colourbar for panel in envelopes.panels] == [True, False]
    surge = envelopes.panels[0].bands
    # Surge peaks are aligned to zero: steps -2..2, the shorter event is zero-filled outside its own steps.
    assert surge.step_hours == (-2.0, -1.0, 0.0, 1.0, 2.0)
    assert surge.curves[0] == pytest.approx((0.0, 0.2, 0.8, 0.3, 0.0))
    assert surge.curves[1] == pytest.approx((0.1, 0.5, 0.9, 0.4, 0.2))
    level = envelopes.panels[1].bands
    assert level.curves[0] == pytest.approx((0.0, 1.0, 3.0, 1.0, 0.0))
    assert level.curves[1] == pytest.approx((1.0, 2.0, 4.0, 2.0, 1.0))
    assert [panel.series for panel in rescaling_envelopes(mixed, "rain").panels] == ["rainfall"]
    assert rescaling_envelopes(mixed, "combined").panels == ()


def test_a_donor_restricts_the_rescaling_envelope_to_the_events_that_name_it(known: ValidationInputs) -> None:
    """Donor B is named by one event only, so its envelope is that event's single curve; an unnamed donor has none.

    Killed by: ignoring the donor and charting every event of the class.
    """
    everyone = rescaling_envelopes(known, "rain")
    assert everyone.events == 6
    assert everyone.panels[0].bands.event_count == 3
    only_b = rescaling_envelopes(known, "rain", "B")
    assert only_b.donor == "B"
    assert only_b.events == 1
    assert only_b.panels[0].bands.curves == ((6.0,),)
    nobody = rescaling_envelopes(known, "rain", "Z")
    assert nobody.events == 0
    assert nobody.panels == ()


# ---- the rainfall chart's longest and most-intense curves (`_b7.1:588-635`) ----


@pytest.mark.equivalence(unit="_b7.1_qaqc_simulated_events.py:588-635", system="generator-validation")
def test_the_longest_and_most_intense_rain_curves_are_the_events_with_most_steps_and_highest_value(
    known: ValidationInputs,
) -> None:
    """rain_0_1 has two steps (the first of two ties), rain_0_2 holds the highest value, 6.

    Killed by: picking the last of tied lengths, measuring intensity by the sum, or charting the same event as both.
    """
    chart = rain_rescaling_chart(known, "rain")
    assert chart.bands.event_count == 3
    assert chart.bands.curves == ((1.0, 0.0), (2.0, 1.0), (6.0, 4.0))
    assert chart.longest == PlotLine("longest rescaling", (0.0, 1.0), (2.0, 4.0), "rain_0_1")
    assert chart.most_intense == PlotLine("most intense rescaling", (0.0,), (6.0,), "rain_0_2")


def test_a_rain_donor_without_a_published_series_has_a_band_but_no_curves(known: ValidationInputs) -> None:
    only_c = rain_rescaling_chart(known, "rain", "C")
    assert only_c.bands.step_hours == ()
    assert only_c.longest is None
    assert only_c.most_intense is None
    assert rain_rescaling_chart(known, "rain", "Z").bands == QuantileBands((), (), (), 0)


@pytest.mark.equivalence(unit="_b7.1_qaqc_simulated_events.py:636-691", system="generator-validation")
def test_the_surge_rescaling_band_is_built_from_the_surge_series_alone(mixed: ValidationInputs) -> None:
    chart = surge_rescaling_chart(mixed, "surge")
    assert chart.bands.event_count == 2
    assert chart.bands.curves[1] == pytest.approx((0.1, 0.5, 0.9, 0.4, 0.2))
    assert surge_rescaling_chart(mixed, "rain").bands.step_hours == ()


# ---- the donor-reuse counts (`_b7.1:692-702`) ----


@pytest.mark.equivalence(unit="_b7.1_qaqc_simulated_events.py:692-702", system="generator-validation")
def test_donor_reuse_counts_each_donor_once_per_event_and_orders_by_count_then_name(known: ValidationInputs) -> None:
    """Donor A is named by three events (rain_0_1 names it under both drivers and counts once), C by two, B by one.

    Killed by: counting a donor named under both drivers twice, counting the donorless event, ordering by name.
    """
    chart = donor_reuse_chart(known, "rain")
    assert chart.donor_counts == (("A", 3), ("C", 2), ("B", 1))
    assert chart.assigned_events == 6
    assert chart.observed_events == sum(1 for event in known.observed_events if event.event_class == "rain")
    assert chart.observed_events > 0


def test_equal_donor_counts_are_ordered_by_donor_text(base: ValidationInputs) -> None:
    chart = donor_reuse_chart(with_synthesis(base, donor_tokens("BBAACC"), RAIN_SERIES), "rain")
    assert chart.donor_counts == (("A", 2), ("B", 2), ("C", 2))


# ---- the most-rescaled event (`_b7.1:703-720`, `721-749`) ----


@pytest.mark.equivalence(unit="_b7.1_qaqc_simulated_events.py:703-720", system="generator-validation")
def test_the_most_rescaled_series_is_the_first_event_of_the_most_used_donor(known: ValidationInputs) -> None:
    chart = most_rescaled_series(known, "rain", "rainfall")
    assert chart is not None
    assert (chart.donor, chart.donor_events) == ("A", 3)
    assert chart.event_key == "rain_0_1"
    assert chart.step_hours == (0.0, 1.0)
    assert chart.values == (2.0, 4.0)
    realized = dict(chart.realized)
    assert realized["rainfall_depth"] == 2.4
    assert realized["peak_intensity"] == 11.0
    assert [name for name, _value in chart.realized] == sorted(realized)


def test_the_most_rescaled_event_skips_donor_events_without_the_series(base: ValidationInputs) -> None:
    """Donor B is named by three events; the first of them in table order that publishes rainfall is charted."""
    chart = most_rescaled_series(with_synthesis(base, donor_tokens("ABBBAC"), RAIN_SERIES), "rain", "rainfall")
    assert chart is not None
    assert (chart.donor, chart.donor_events, chart.event_key) == ("B", 3, "rain_0_2")
    assert chart.values == (6.0,)


def test_a_class_with_no_donor_falls_back_to_its_first_event_publishing_the_series(base: ValidationInputs) -> None:
    tokens = dict.fromkeys(RAIN_KEYS, token())
    chart = most_rescaled_series(with_synthesis(base, tokens, RAIN_SERIES), "rain", "rainfall")
    assert chart is not None
    assert (chart.donor, chart.donor_events, chart.event_key) == (None, None, "rain_0_1")


def test_no_most_rescaled_series_when_no_candidate_publishes_the_series(
    known: ValidationInputs, mixed: ValidationInputs
) -> None:
    assert most_rescaled_series(known, "rain", "surge") is None
    # The surge class names no donor and its events publish a surge series.
    surge = most_rescaled_series(mixed, "surge", "surge")
    assert surge is not None
    assert surge.event_key == "surge_0_1"
    assert surge.step_hours == (-2.0, -1.0, 0.0, 1.0, 2.0)
    assert surge.values == pytest.approx((0.1, 0.5, 0.9, 0.4, 0.2))


@pytest.mark.equivalence(unit="_b7.1_qaqc_simulated_events.py:721-749", system="generator-validation")
def test_surge_donor_counts_and_the_most_rescaled_surge_event_are_charted(base: ValidationInputs) -> None:
    """Donor A is named by three surge events and B by two; the first donor-A event with surge is charted.

    surge_0_1 names B, surge_1_1 and surge_2_1 name A, surge_3_1 names A and B and counts once for each, and
    surge_3_2 names none. A leads with three events, so the first donor-A event in table order that publishes a
    surge series is surge_1_1, whose two-step series peaks at its second step with peak surge 0.73 m.
    """
    tokens = {
        "surge_0_1": token(unit={"rain": "B", "ntr": "B"}),
        "surge_1_1": token(unit={"rain": "A", "ntr": "A"}),
        "surge_2_1": token(unit={"rain": "A", "ntr": "A"}),
        "surge_3_1": token(unit={"rain": "A", "ntr": "B"}),
    }
    inputs = with_synthesis(base, tokens, SURGE_SERIES)
    chart = donor_reuse_chart(inputs, "surge")
    assert chart.donor_counts == (("A", 3), ("B", 2))
    assert chart.assigned_events == 5
    assert chart.observed_events == 6
    event = most_rescaled_series(inputs, "surge", "surge")
    assert event is not None
    assert (event.donor, event.donor_events, event.event_key) == ("A", 3, "surge_1_1")
    assert event.step_hours == (-1.0, 0.0, 1.0)
    assert event.values == pytest.approx((0.2, 0.8, 0.3))
    realized = dict(event.realized)
    assert realized["surge_peak"] == 0.73
    assert realized["surge_volume"] == 4.4


# ---- the drawn figures carry the charted values ----


def test_the_rain_figure_draws_the_band_beside_its_two_named_lines(known: ValidationInputs) -> None:
    figure = rain_rescaling_figure(rain_rescaling_chart(known, "rain"))
    assert isinstance(figure, Figure)
    # Band axis, line axis and the quantile colour bar.
    assert len(figure.axes) == 3
    band_axis, line_axis = figure.axes[0], figure.axes[1]
    assert "n_rescalings = 3" in band_axis.get_title()
    legend = line_axis.get_legend()
    assert legend is not None
    assert [text.get_text() for text in legend.get_texts()] == ["longest rescaling", "most intense rescaling"]
    longest, intense = line_axis.get_lines()
    assert list(longest.get_ydata()) == [2.0, 4.0]
    assert list(intense.get_ydata()) == [6.0]
    # Two filled quantile bands for three events.
    assert len(band_axis.collections) == 2


def test_the_surge_figure_draws_bands_on_one_axis_without_a_colour_bar(mixed: ValidationInputs) -> None:
    figure = surge_rescaling_figure(surge_rescaling_chart(mixed, "surge"))
    assert len(figure.axes) == 1
    assert "n_rescalings = 2" in figure.axes[0].get_title()
    assert len(figure.axes[0].collections) == 1


def test_the_envelope_figure_draws_one_curve_for_a_single_event_and_a_note_for_none() -> None:
    single = quantile_bands(pd.DataFrame({"a": [3.0, 5.0]}, index=pd.TimedeltaIndex([0 * HOUR, 2 * HOUR])))
    figure = envelope_figure(single, title="one", ylabel="y")
    assert [list(line.get_ydata()) for line in figure.axes[0].get_lines()] == [[3.0, 5.0]]
    empty = envelope_figure(QuantileBands((), (), (), 0), title="none", ylabel="y")
    assert [text.get_text() for text in empty.axes[0].texts] == ["no aligned series"]


def test_the_rescaling_figure_stacks_one_axis_per_panel_and_its_colour_bar(mixed: ValidationInputs) -> None:
    figure = rescaling_figure(rescaling_envelopes(mixed, "surge"))
    # Two panels plus the surge panel's colour bar.
    assert len(figure.axes) == 3
    assert [axis.get_title() for axis in figure.axes[:2]] == ["surge", "waterlevel"]
    suptitle = figure.get_suptitle()
    assert "(n=5)" in suptitle
    blank = rescaling_figure(rescaling_envelopes(mixed, "combined"))
    assert [text.get_text() for text in blank.axes[0].texts] == ["no aligned series"]


def test_the_donor_reuse_figure_draws_one_bar_per_donor_at_its_count(known: ValidationInputs) -> None:
    figure = donor_reuse_figure(donor_reuse_chart(known, "rain"))
    axis = figure.axes[0]
    assert [patch.get_height() for patch in axis.patches] == [3, 2, 1]
    assert [label.get_text() for label in axis.get_xticklabels()] == ["A", "C", "B"]
    assert "3 donors, 6 assigned events" in axis.get_title()


def test_the_most_rescaled_figure_titles_its_donor_and_realized_statistics(known: ValidationInputs) -> None:
    chart = most_rescaled_series(known, "rain", "rainfall")
    assert chart is not None
    axis = most_rescaled_series_figure(chart).axes[0]
    assert list(axis.get_lines()[0].get_ydata()) == [2.0, 4.0]
    title = axis.get_title()
    assert "rescaled from donor A (3 events)" in title
    assert "rainfall_depth = 2.40" in title


# ---- refusals ----


def test_inputs_classes_donors_series_and_charts_of_the_wrong_kind_are_refused(known: ValidationInputs) -> None:
    with pytest.raises(SeriesFigureError, match="ValidationInputs"):
        rescaling_envelopes({"rain": 1}, "rain")
    with pytest.raises(SeriesFigureError, match="published classes"):
        rain_rescaling_chart(known, "ice")
    with pytest.raises(SeriesFigureError, match="non-empty text"):
        donor_reuse_chart(known, "  ")
    with pytest.raises(SeriesFigureError, match="donor"):
        surge_rescaling_chart(known, "rain", 5)
    with pytest.raises(SeriesFigureError, match="series 'sea'"):
        most_rescaled_series(known, "rain", "sea")
    for figure_function in (
        rescaling_figure,
        rain_rescaling_figure,
        surge_rescaling_figure,
        donor_reuse_figure,
        most_rescaled_series_figure,
    ):
        with pytest.raises(SeriesFigureError):
            figure_function(object())  # type: ignore[arg-type]
    with pytest.raises(SeriesFigureError, match="title"):
        envelope_figure(QuantileBands((), (), (), 0), title="", ylabel="y")
    with pytest.raises(SeriesFigureError, match="PlotLine"):
        envelope_figure(QuantileBands((), (), (), 0), title="t", ylabel="y", lines=("x",))  # type: ignore[arg-type]


# ---- the report items and the registered contributor ----


def test_series_report_items_name_every_published_chart_per_class_and_donor(mixed: ValidationInputs) -> None:
    """One item per chart the inputs support, in class order; a donor with no series gets no envelope chart.

    Killed by: drawing an empty envelope for donor C, which names two events and no series, dropping a donor group, or
    reordering the items so the saved set depends on a mapping iteration.
    """
    items = series_report_items(mixed)
    assert all(isinstance(item.figure, Figure) for item in items)
    names = names_of(items)
    rain_names = [name for name in names if name.endswith("_rain") or "_rain_donor_" in name]
    assert rain_names == [
        "rescaled_envelopes_rain_donor_A",
        "rain_rescaling_rain_donor_A",
        "rescaled_envelopes_rain_donor_B",
        "rain_rescaling_rain_donor_B",
        "donor_reuse_counts_rain",
        "most_rescaled_rain_event_rain",
    ]
    assert "rescaled_envelopes_surge" in names
    assert "surge_rescaling_surge" in names
    assert "most_rescaled_surge_event_surge" in names
    assert "most_rescaled_surge_event_rain" not in names
    assert not any("donor_C" in name for name in names)
    assert names == names_of(series_report_items(mixed))
    assert len(names) == len(set(names))


def test_every_report_name_is_bare_even_when_a_class_or_donor_text_carries_a_separator(base: ValidationInputs) -> None:
    """A class or donor text with a directory separator or space is sanitized: no path reaches the caller's save."""
    odd = "rain/x y"
    renamed = dataclasses.replace(
        base,
        simulated_labels={key: (odd if label == "rain" else label) for key, label in base.simulated_labels.items()},
        modelled_statistics={
            (odd if name == "rain" else name): stats for name, stats in base.modelled_statistics.items()
        },
    )
    tokens = {key: token(unit={"rain": "d/1", "ntr": "d/1"}) for key in RAIN_KEYS}
    names = names_of(series_report_items(with_synthesis(renamed, tokens, RAIN_SERIES)))
    assert "rescaled_envelopes_rain_x_y_donor_d_1" in names
    assert all(re.fullmatch(r"[A-Za-z0-9_.-]+", name) for name in names)


def test_the_registered_contributor_returns_the_series_rows_with_every_report_item(known: ValidationInputs) -> None:
    """The contributor returns the descriptive series rows and the charts together: rows with no figures fail here.

    Killed by: returning the rows with an empty item tuple, or building the items from other inputs than the rows.
    """
    rows, items = SERIES_CONTRIBUTOR.contribute(known, None)
    assert rows == rows_for_series(known, DEFAULT_ROUTES)
    assert rows
    assert names_of(items) == names_of(series_report_items(known))
    assert items
    job = type("Job", (), {"inputs": known, "routes": DEFAULT_ROUTES})()
    job_rows, job_items = SERIES_CONTRIBUTOR.contribute(job, None)
    assert job_rows == rows
    assert names_of(job_items) == names_of(items)
    with pytest.raises(SeriesFigureError, match="ValidationInputs"):
        SERIES_CONTRIBUTOR.contribute(object(), None)


def test_the_series_contributor_is_the_last_registered_contributor_of_the_rule() -> None:
    assert CONTRIBUTORS[-1] is SERIES_CONTRIBUTOR
