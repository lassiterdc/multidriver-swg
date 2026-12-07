"""Tests of the source comparison: the current side's tables, figures and repeatability, and its pair with the legacy cell.

The fixture has two copula sources. One source simulates two statistics and a tag column; the other simulates one of
them and leaves the second empty, so a source holds only the statistics all of its rows hold. Every figure is checked in
memory: the comparison writes no file and asks for no folder.
"""

from __future__ import annotations

import matplotlib
import numpy
import pandas
import pytest
from matplotlib.figure import Figure

from multidriver_swg import pairs
from multidriver_swg.dependence_modelling import legacy_comparison, source_comparison
from multidriver_swg.dependence_modelling.source_comparison import compare_sources

matplotlib.use("agg")

PAIR = "dependence-modelling.source-comparison"
BATTERY = [
    "Cramer-von Mises",
    "Kolmogorov-Smirnov",
    "Mann-Whitney U",
    "Wilcoxon rank-sum",
    "Student’s t-test (equal variances)",
    "Welch’s t-test (unequal variances)",
    "Anderson-Darling",
]
N_BOOTSTRAP = 12


def _fixture():
    rng = numpy.random.default_rng(5)
    rows = 30
    simulated = pandas.DataFrame(
        {
            "volume": rng.gamma(2.0, 2.0, rows),
            "peak": rng.gamma(3.0, 1.0, rows),
            "rain_event": [True] * 15 + [False] * 15,
            "surge_event": [False] * 15 + [True] * 15,
            "compound_event": [False] * rows,
            "copula_source": ["rain"] * 15 + ["surge"] * 15,
        }
    )
    simulated.loc[15:, "volume"] = numpy.nan  # the surge source simulates no volume
    observed = {
        "rain": pandas.DataFrame({"volume": rng.gamma(2.0, 2.2, 20), "peak": rng.gamma(3.0, 1.1, 20), "extra": 1.0}),
        "surge": pandas.DataFrame({"volume": rng.gamma(2.0, 2.0, 18), "peak": rng.gamma(3.0, 0.9, 18)}),
    }
    observed["rain"].loc[3, "peak"] = numpy.nan
    return simulated, observed


def _run(seed=3, **changes):
    simulated, observed = _fixture()
    arguments = {"alpha": 0.05, "n_bootstrap": N_BOOTSTRAP, "generator": numpy.random.default_rng(seed)}
    arguments.update(changes)
    return compare_sources(simulated, observed, **arguments)


def test_each_source_gets_one_table_of_the_statistic_columns_all_its_rows_hold():
    rain, surge = _run()
    assert (rain.source, surge.source) == ("rain", "surge")
    assert list(rain.table.columns) == ["volume", "peak"]
    assert list(surge.table.columns) == ["peak"]
    assert len(rain.table) == len(surge.table) == 15
    assert [c.statistic for c in rain.statistics] == ["volume", "peak"]
    assert [c.statistic for c in surge.statistics] == ["peak"]


def test_each_statistic_has_two_figures_that_are_not_saved_and_the_names_they_would_be_saved_under(
    tmp_path, monkeypatch
):
    monkeypatch.chdir(tmp_path)
    rain, _ = _run()
    for comparison in rain.statistics:
        assert isinstance(comparison.bootstrap_figure, Figure) and isinstance(comparison.histogram_figure, Figure)
        assert comparison.bootstrap_figure_name == f"observed vs. simulated_{comparison.statistic}_rain_comparison_.png"
        assert comparison.histogram_figure_name == (
            f"{comparison.statistic}_rain_comparison_observed vs. simulated_histogram.png"
        )
    assert list(tmp_path.iterdir()) == []


def test_the_bootstrap_holds_seven_tests_for_each_resample_at_the_observed_size():
    rain, _ = _run()
    volume = rain.statistics[0]
    assert len(volume.bootstrap_results) == 7 * N_BOOTSTRAP
    assert list(volume.bootstrap_results["Test"].unique()) == BATTERY
    assert sorted(volume.bootstrap_results["samp_id"].unique()) == list(range(N_BOOTSTRAP))
    assert list(volume.full_sample_results["Test"]) == BATTERY
    peak = rain.statistics[1]
    assert "n-per-sample: 19" in peak.bootstrap_figure._suptitle.get_text()  # one observed peak is missing


def test_two_sample_results_repeat_under_one_generator_seed_and_change_with_another():
    first, again, other = _run(seed=3), _run(seed=3), _run(seed=4)
    for one, two in zip(first, again, strict=True):
        for left, right in zip(one.statistics, two.statistics, strict=True):
            pandas.testing.assert_frame_equal(left.bootstrap_results, right.bootstrap_results)
    assert (
        not first[0]
        .statistics[0]
        .bootstrap_results["p-value"]
        .equals(other[0].statistics[0].bootstrap_results["p-value"])
    )
    # The full-sample tests draw nothing, so they do not depend on the seed.
    pandas.testing.assert_frame_equal(
        first[0].statistics[0].full_sample_results, other[0].statistics[0].full_sample_results
    )


def test_the_bootstrap_p_value_figure_has_one_panel_per_test_with_the_rejection_rate_in_its_title():
    figure = _run()[0].statistics[0].bootstrap_figure
    assert len(figure.axes) == 7
    results = _run()[0].statistics[0].bootstrap_results
    for axis, test in zip(figure.axes, BATTERY, strict=True):
        values = results[results["Test"] == test]["p-value"]
        assert axis.get_title().splitlines() == [test, f"{(values < 0.05).mean() * 100:.2f}% rejected"]
        assert axis.get_xlim() == ((0.0, 0.25) if test == "Anderson-Darling" else (0.0, 1.0))
    assert figure.axes[0].get_legend() is not None


def test_the_histogram_figure_draws_both_samples_and_writes_the_full_sample_tests_under_them():
    comparison = _run()[0].statistics[0]
    axis = comparison.histogram_figure.axes[0]
    assert len(axis.lines) == 2
    assert [t.get_text() for t in axis.get_legend().get_texts()] == ["observed", "simulated", "observed", "simulated"]
    lines = axis.texts[0].get_text().splitlines()
    assert [line.split(":")[0] for line in lines] == BATTERY
    assert axis.get_xlabel() == "volume"


def _record(figure):
    """The title, labels, limits, bars, lines, texts and legend of each axes of a figure."""
    out = []
    for axes in figure.axes:
        legend = axes.get_legend()
        out.append(
            (
                axes.get_title(),
                axes.get_xlabel(),
                axes.get_ylabel(),
                [round(float(v), 9) for v in axes.get_xlim()],
                [[round(float(v), 9) for v in numpy.asarray(line.get_ydata(), dtype=float)] for line in axes.lines],
                [t.get_text() for t in axes.texts],
                [] if legend is None else [t.get_text() for t in legend.get_texts()],
            )
        )
    return out


def test_the_current_histogram_matches_the_legacy_one_when_both_see_the_same_full_samples(monkeypatch, tmp_path):
    """The full-sample histogram does not resample, so the current figure equals the legacy figure of the same samples."""
    from matplotlib import pyplot

    simulated, observed = _fixture()
    saved = []

    class Plt:
        def subplots(self, *args, **kwargs):
            return pyplot.subplots(*args, **kwargs)

        def tight_layout(self, *args, **kwargs):
            pyplot.tight_layout(*args, **kwargs)

        def savefig(self, path, **kwargs):
            saved.append((str(path), _record(pyplot.gcf())))

        def clf(self):
            pyplot.clf()

    class Handle:
        def mkdir(self, *args, **kwargs):
            pass

    monkeypatch.setattr(legacy_comparison, "plt", Plt())
    monkeypatch.setattr(legacy_comparison, "Path", lambda path: Handle())
    # The legacy cell still runs for each statistic of each source; only its bootstrap of 1000 resamples is left out,
    # because the histogram of the full samples is drawn after the bootstrap and from the full samples alone.
    legacy_compare = legacy_comparison.compare_2_distributions
    monkeypatch.setattr(
        legacy_comparison,
        "compare_2_distributions",
        lambda *args, **kwargs: legacy_compare(*args, **{**kwargs, "do_bootstrapping": False}),
    )
    pairs.registered_pairs()[PAIR]["pre_refactor"](simulated.copy(), observed, "plots/")
    pyplot.close("all")
    legacy_histograms = [record for path, record in saved if path.endswith("_histogram.png")]
    current = [_record(statistic.histogram_figure) for source in _run() for statistic in source.statistics]
    assert len(legacy_histograms) == len(current) == 3
    assert legacy_histograms == current


def test_a_generator_that_is_not_one_a_count_that_is_not_positive_and_a_level_outside_zero_to_one_are_refused():
    with pytest.raises(TypeError, match="Generator"):
        _run(generator=7)
    with pytest.raises(ValueError, match="n_bootstrap"):
        _run(n_bootstrap=0)
    with pytest.raises(ValueError, match="alpha"):
        _run(alpha=1.5)


def test_a_source_with_no_observed_events_and_a_statistic_the_observed_events_lack_are_refused():
    simulated, observed = _fixture()
    generator = numpy.random.default_rng(1)
    with pytest.raises(ValueError, match="no observed events"):
        compare_sources(simulated, {"rain": observed["rain"]}, 0.05, 3, generator)
    with pytest.raises(ValueError, match="hold no column"):
        compare_sources(
            simulated, {"rain": observed["rain"].drop(columns="peak"), "surge": observed["surge"]}, 0.05, 3, generator
        )


def test_the_current_and_the_legacy_comparison_are_two_sides_of_one_pair():
    registry = pairs.registered_pairs()[PAIR]
    assert registry["current"] is source_comparison.compare_sources
    assert registry["pre_refactor"] is legacy_comparison.compare_sources_legacy
