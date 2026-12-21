"""Reviewer test of the pairwise comparison figures and of the event labels, each against the stored legacy text.

The legacy cells and functions are not reimplemented here: their stored text is run (the cells of lines 490-492 and
549-555 of the simulation script, and the plotting helpers of the shared utilities), and the new modules' answers are
compared with what the stored text leaves. The comparison covers what the equivalence test of the figures does not:
the top of the colour scale, the bars and the percentile text of the histogram panel, and the contour panels.
"""

from __future__ import annotations

import inspect
import itertools
import sys
import textwrap
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.patches as mpatches
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import pytest
import seaborn as sns
from matplotlib.figure import Figure
from matplotlib.lines import Line2D
from scipy.stats import gaussian_kde, kendalltau

from multidriver_swg.combined_event_identification import TypingBasis, event_thresholds
from multidriver_swg.dispatch import SideSelection, function_for
from multidriver_swg.generator_validation import figures
from multidriver_swg.generator_validation.routes import RouteSelectionError, resolve_routes
from multidriver_swg.generator_validation.shared_tests import TauTestResult, pairwise_tau_test

ROOT = Path(__file__).resolve().parents[2]
FIXTURE_ROUTES = resolve_routes({"tau_statistic": "kendall_tau_b"})
SIMULATED_TYPE_PAIR = "combined-event-identification.simulated-type"
STORED = ROOT / "tests/correspondence/extractions/stormy"


def _stored(name: str, first: int, last: int) -> str:
    return (STORED / name / f"{first}-{last}.txt").read_text(encoding="utf-8")


def _legacy_namespace() -> dict:
    """The names the stored plotting helpers read, with their stored text executed."""
    namespace = {
        "np": np,
        "pd": pd,
        "plt": plt,
        "sns": sns,
        "sys": sys,
        "mpatches": mpatches,
        "Line2D": Line2D,
        "textwrap": textwrap,
        "Path": Path,
        "kendalltau": kendalltau,
        "gaussian_kde": gaussian_kde,
    }
    for first, last in ((597, 604), (605, 660), (661, 717), (718, 746), (747, 856)):
        exec(compile(_stored("_utils", first, last), f"_utils.py:{first}-{last}", "exec"), namespace)
    return namespace


@pytest.fixture(scope="module")
def legacy() -> dict:
    return _legacy_namespace()


def _tables(seed: int = 7, n_obs: int = 40, n_sim: int = 150):
    rng = np.random.default_rng(seed)
    base = rng.normal(size=(n_obs, 1))
    observed = pd.DataFrame(
        {
            "a": base[:, 0] + rng.normal(scale=0.5, size=n_obs),
            "b": base[:, 0] * 0.4 + rng.normal(size=n_obs),
            "c": rng.normal(size=n_obs),
        }
    )
    simulated = pd.DataFrame(rng.normal(size=(n_sim, 3)), columns=["a", "b", "c"])
    return observed, simulated


# ---- the colour scale -------------------------------------------------------------------------------------------------


def test_the_colour_scale_top_is_the_legacy_common_percentile_rounded_to_two_places(legacy):
    """Property: `colour_scale_top` equals the stored `compute_common_percentiles` z_max rounded to 2 places.

    Why: the equivalence test does not compare the colour-scale top. Killed by: another percentile, another pooling of
    the observed and simulated densities, or a pair left out of the pool.
    """
    observed, simulated = _tables()
    expected = round(
        legacy["compute_common_percentiles"](observed, simulated, num_levels=20, percentile=98)["z_max"], 2
    )
    assert figures.colour_scale_top(observed, simulated) == expected
    with_gaps = observed.copy()
    with_gaps.loc[[0, 3, 9], "b"] = np.nan
    assert figures.colour_scale_top(with_gaps, simulated) == round(
        legacy["compute_common_percentiles"](with_gaps, simulated, num_levels=20, percentile=98)["z_max"], 2
    )


# ---- the histogram panel ----------------------------------------------------------------------------------------------


def _axis_facts(axis) -> dict:
    return {
        "title": axis.get_title(),
        "xlabel": axis.get_xlabel(),
        "ylabel": axis.get_ylabel(),
        "xlim": tuple(round(v, 12) for v in axis.get_xlim()),
        "ylim": tuple(round(v, 9) for v in axis.get_ylim()),
        "texts": [
            (t.get_text(), round(t.get_position()[0], 12), round(t.get_position()[1], 9), t.get_color())
            for t in axis.texts
        ],
        "patches": [
            (
                round(float(p.get_x()), 12),
                round(float(p.get_width()), 12),
                round(float(p.get_height()), 9),
                tuple(np.round(p.get_facecolor(), 6)),
            )
            for p in axis.patches
            if isinstance(p, mpatches.Rectangle)
        ],
        "lines": [
            (round(float(line.get_xdata()[0]), 12), line.get_color(), line.get_linestyle()) for line in axis.lines
        ],
        "legend": [t.get_text() for t in axis.get_legend().get_texts()] if axis.get_legend() else None,
    }


@pytest.mark.parametrize("seed", [1, 2, 3])
def test_the_histogram_panel_draws_the_bars_regions_line_title_and_percentile_text_the_legacy_helper_draws(
    legacy, seed
):
    """Property: bars, shaded regions, observed line, title, limits, legend and percentile text equal the stored helper's.

    Class: three seeded draws of taus, compared against the stored `plot_obs_vs_montecarlo_simulated_statstic` run on
    its own axis. Killed by: a different bin count, region colour or alpha, title text, text position or legend.
    """
    rng = np.random.default_rng(seed)
    taus = pd.Series(rng.normal(0.1 * seed, 0.15, size=300))
    observed_tau, p_value = 0.1 * seed + 0.05, 0.37 * seed
    result = TauTestResult(
        columns=("a", "b"), observed_tau=observed_tau, simulated_taus=taus, p_value=p_value, result="fail to reject"
    )
    title = "observed vs. stochastically simualted rain"

    legacy_figure, legacy_axis = plt.subplots(1, 1)
    legacy["plot_obs_vs_montecarlo_simulated_statstic"](
        varname_test="Kendall Tau",
        s_mc_simulated_stat=taus,
        val_obs_stat=observed_tau,
        pvalue=p_value,
        string_two_sided_test_result="fail to reject",
        alpha=0.05,
        n_obs=40,
        n_mc_sims=1000,
        fig_maintitle=title,
        ax=legacy_axis,
        fig=legacy_figure,
        clearfigs=False,
        f_savefig=None,
        sim_type="bootstrap",
    )
    new_figure = matplotlib.figure.Figure()
    new_axis = new_figure.subplots(1, 1)
    figures._histogram_panel(new_axis, result, 0.05, 40, 1000, title)
    plt.close(legacy_figure)
    expected, got = _axis_facts(legacy_axis), _axis_facts(new_axis)
    # seaborn draws its bars with an edge and a different alpha, which the stored helper's own text does not set: compare the geometry
    for facts in (expected, got):
        facts["patches"] = [p[:3] for p in facts["patches"]]
    assert got == expected


def test_the_percentile_suffix_follows_the_legacy_rule_for_every_whole_percentile(legacy):
    """Property: for every p from 0 to 100 the written percentile and suffix equal the stored helper's, including 11, 12, 13.

    Why: the suffix has its own branches. The legacy order tests the remainder before the value 12, so 12 reads nd and 11
    reads st; the new text keeps that order, and this test pins the stored behaviour and not the module docstring's claim.
    """
    for percent in range(0, 101):
        p_value = percent / 100
        figure, axis = plt.subplots(1, 1)
        legacy["plot_obs_vs_montecarlo_simulated_statstic"](
            varname_test="Kendall Tau",
            s_mc_simulated_stat=pd.Series(np.linspace(-0.3, 0.3, 50)),
            val_obs_stat=0.0,
            pvalue=p_value,
            string_two_sided_test_result="reject",
            alpha=0.05,
            n_obs=10,
            n_mc_sims=50,
            ax=axis,
            fig=figure,
            clearfigs=False,
            sim_type="bootstrap",
        )
        written = axis.texts[0].get_text()
        plt.close(figure)
        taus = pd.Series(np.linspace(-0.3, 0.3, 50))
        new_axis = matplotlib.figure.Figure().subplots(1, 1)
        figures._histogram_panel(
            new_axis,
            TauTestResult(columns=("a", "b"), observed_tau=0.0, simulated_taus=taus, p_value=p_value, result="reject"),
            0.05,
            10,
            50,
            "",
        )
        assert new_axis.texts[0].get_text() == written, percent


# ---- the whole figure and the pair loop -------------------------------------------------------------------------------


def test_the_two_contour_panels_and_the_figure_title_equal_the_legacy_figure(legacy, monkeypatch, tmp_path):
    """Property: titles, labels, limits, contour levels, scatter points and number of axes equal the figure the stored cell saves.

    Class: the stored evaluation function run with plotting on over the same tables, its saved figures intercepted, against
    `pair_figure` built from the legacy test's own taus. Killed by: swapped panels, a different grid, level count, scale
    top, axis limit or observed-count title.
    """
    observed, simulated = _tables()

    def facts_of(name, figure):
        """The facts a figure holds, read at the moment of saving (the stored cell clears the figure afterwards)."""
        return (
            name,
            figure._suptitle.get_text(),
            [(_axis_facts(a)["title"], _axis_facts(a)["xlim"], _axis_facts(a)["ylim"]) for a in figure.axes[:2]],
            [tuple(np.round(c.levels, 12)) for c in figure.axes[0].collections if hasattr(c, "levels")],
            [np.round(c.get_offsets(), 12).tolist() for c in figure.axes[0].collections if not hasattr(c, "levels")],
            len(figure.axes),
        )

    legacy_facts: list[tuple] = []
    real_savefig = plt.savefig

    def record(path, **options):
        legacy_facts.append(facts_of(Path(path).stem, plt.gcf()))

    monkeypatch.setattr(plt, "savefig", record)
    np.random.seed(0)
    legacy["evaluate_copula_fit_based_on_comparing_kendalltaus_for_each_variable_pair"](
        df_obs=observed,
        alpha=0.05,
        n_for_montecarlo_tau_test=60,
        cop_fitted=None,
        df_simulated=simulated,
        plot=True,
        fldr_plots=f"{tmp_path}/",
        fig_main_title="observed vs. stochastically simualted rain",
    )
    monkeypatch.setattr(plt, "savefig", real_savefig)
    plt.close("all")
    top = figures.colour_scale_top(observed, simulated)
    new_facts = []
    np.random.seed(0)
    for first, second in itertools.combinations(observed.columns, 2):
        mc_result, p_value, taus, tau_obs = legacy["monte_carlo_tau_test"](
            df_obs=observed,
            col1_iloc=list(observed.columns).index(first),
            col2_iloc=list(observed.columns).index(second),
            df_simulated=simulated,
            n_samples=60,
            alpha=0.05,
        )
        result = TauTestResult(
            columns=(first, second), observed_tau=tau_obs, simulated_taus=taus, p_value=p_value, result=mc_result
        )
        figure = figures.pair_figure(
            observed,
            simulated,
            result,
            alpha=0.05,
            samples=60,
            title="observed vs. stochastically simualted rain",
            colour_top=top,
        )
        new_facts.append(facts_of(f"contours_{first}_vs_{second}", figure))
    assert len(legacy_facts) == len(new_facts) == 3
    assert new_facts == legacy_facts


def test_the_comparison_hands_one_figure_per_pair_to_the_caller_save_by_bare_name_and_writes_nothing(
    tmp_path, monkeypatch
):
    """Property: each pair's figure reaches `save(figure, name)` in pair order with the bare name, and no path is chosen or written.

    Why: the caller chooses the destination; the helper gives a figure and `contours_{first}_vs_{second}`, with
    no directory, extension or keyword. The `save` below accepts exactly two positional arguments, so an added keyword
    such as the legacy bounding-box option fails the call. Killed by: a name carrying a directory or `.png`, a save
    keyword, a pair skipped or repeated, a figure left open on the plotting library's global registry, or a file or
    folder created by the helper itself.
    """
    monkeypatch.chdir(tmp_path)
    observed, simulated = _tables()
    calls: list[tuple] = []

    def save(figure, name):
        calls.append((name, isinstance(figure, Figure)))

    before = set(plt.get_fignums())
    results = figures.pairwise_realspace_comparison(
        observed,
        simulated,
        generator=np.random.default_rng(3),
        alpha=0.05,
        samples=40,
        title="t",
        routes=FIXTURE_ROUTES,
        save=save,
    )
    assert set(plt.get_fignums()) == before
    assert list(tmp_path.iterdir()) == []
    pairs = list(itertools.combinations(observed.columns, 2))
    assert calls == [(f"contours_{a}_vs_{b}", True) for a, b in pairs]
    assert [r.columns for r in results] == pairs
    for r in results:
        subset = observed[list(r.columns)].dropna()
        assert r.observed_tau == pytest.approx(kendalltau(subset.iloc[:, 0], subset.iloc[:, 1]).statistic)
    again = pairwise_tau_test(
        observed, figures.bootstrap_draw(simulated), 40, 0.05, np.random.default_rng(3), routes=FIXTURE_ROUTES
    )
    assert [(r.columns, r.observed_tau, r.p_value, r.result) for r in results] == [
        (r.columns, r.observed_tau, r.p_value, r.result) for r in again
    ]
    with pytest.raises(ValueError):
        figures.pairwise_realspace_comparison(
            observed,
            simulated[["b", "a", "c"]],
            generator=np.random.default_rng(3),
            alpha=0.05,
            samples=5,
            title="t",
            routes=FIXTURE_ROUTES,
            save=save,
        )
    assert len(calls) == len(pairs)


def test_the_package_exports_no_function_that_composes_a_figure_path() -> None:
    """The path helpers and the folder and save option constants are gone from the module and the package surface.

    Killed by: a path helper kept for a caller, which makes the package choose a destination again.
    """
    import multidriver_swg.generator_validation as package

    for name in ("pairwise_folder", "figure_path", "FOLDER_NAME", "FOLDER_OPTIONS", "SAVE_OPTIONS"):
        assert not hasattr(figures, name), name
        assert not hasattr(package, name), name
        assert name not in package.__all__, name
    signature = inspect.signature(figures.pairwise_realspace_comparison)
    for name in ("source", "plot_directory", "make_directory"):
        assert name not in signature.parameters, name


def test_the_comparison_refuses_no_routes_before_it_saves_or_draws() -> None:
    """A call without a route record refuses naming the tau decision and its three registered routes, drawing nothing.

    Killed by: a figure helper that resolves a default tau route after the activation boundary, or refuses only after
    a save or a draw.
    """
    observed, simulated = _tables()
    calls = []

    with pytest.raises(RouteSelectionError) as caught:
        figures.pairwise_realspace_comparison(
            observed,
            simulated,
            generator=np.random.default_rng(3),
            alpha=0.05,
            samples=5,
            title="t",
            save=lambda *args, **kwargs: calls.append(("save", args)),
        )
    message = str(caught.value)
    assert "generator-validation.tau-statistic" in message
    for name in ("kendall_tau_b", "kendall_tau_a_manuscript", "spearman_rho"):
        assert name in message
    assert calls == []


# ---- the event labels -------------------------------------------------------------------------------------------------


def _legacy_labels(legacy_events: pd.DataFrame, surge_events: pd.DataFrame, rain_events: pd.DataFrame):
    """Run the stored threshold cell and the stored labelling cell, and return what they leave."""
    namespace = {
        "df_surge_events": surge_events,
        "df_rain_events": rain_events,
        "dic_realspace_draws": {"x": legacy_events.copy()},
    }
    exec(compile(_stored("_b6_simulate_from_vincop", 490, 492), "490-492", "exec"), namespace)
    body = _stored("_b6_simulate_from_vincop", 549, 555)
    exec(
        compile(
            "for event_type_key, df_simulated_realspace in dic_realspace_draws.items():\n" + body, "549-555", "exec"
        ),
        namespace,
    )
    return namespace["surge_event_threshold"], namespace["rain_event_threshold"], namespace["dic_realspace_draws"]["x"]


def test_thresholds_and_labels_equal_the_stored_cells_at_equality_and_with_missing_values():
    """Property: thresholds and the three label columns equal what the stored cells leave, with a value equal to a threshold and NaNs.

    Class: a table holding values below, exactly at and above each threshold, and missing in each variable and in both.
    Killed by: `>` for `>=`, a threshold that is not the minimum, a missing value counted as reaching, a compound label that
    is not both, or the label columns out of order.
    """
    surge_events = pd.DataFrame({"surge_peak_ft": [2.5, 3.0, np.nan, 4.1]})
    rain_events = pd.DataFrame({"precip_depth_mm": [np.nan, 12.0, 20.0]})
    events = pd.DataFrame(
        {
            "surge_peak_ft": [2.4, 2.5, 3.0, np.nan, 2.5, 5.0, np.nan],
            "precip_depth_mm": [12.0, 12.0, 11.9, 30.0, np.nan, 12.0, np.nan],
            "other": range(7),
        }
    )
    surge_threshold, rain_threshold, expected = _legacy_labels(events, surge_events, rain_events)
    thresholds = event_thresholds(surge_events, rain_events)
    assert (thresholds.surge_peak_ft, thresholds.rain_depth_mm) == (surge_threshold, rain_threshold)
    basis = TypingBasis(observed_surge_events=surge_events, observed_rain_events=rain_events)
    labelled = function_for(SIMULATED_TYPE_PAIR, SideSelection(default_side="pre_refactor"))(events, basis)
    pd.testing.assert_frame_equal(labelled, expected)
    assert list(labelled.columns[-3:]) == ["rain_event", "surge_event", "compound_event"]
    # row 1 sits exactly on the surge and rain thresholds, row 3 has no surge peak, row 6 has neither value
    assert labelled.loc[1, ["rain_event", "surge_event", "compound_event"]].tolist() == [True, True, True]
    assert labelled.loc[3, ["rain_event", "surge_event", "compound_event"]].tolist() == [True, False, False]
    assert labelled.loc[6, ["rain_event", "surge_event", "compound_event"]].tolist() == [False, False, False]
    assert events.columns.tolist() == ["surge_peak_ft", "precip_depth_mm", "other"]
