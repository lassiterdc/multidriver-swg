"""Reviewer test of the four registrations and of the histogram title's draw kind, against the stored legacy text.

The stored text of `_utils.py` (lines 597-717, as the reviewer test of the figures runs it) is the reference. The
registered callables are called on fixtures built here, and what they return is compared with what the stored functions
return on the same arguments, so a registration that computed something else, or a title that ignored the draw kind,
turns a test red.
"""

from __future__ import annotations

import itertools

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import pytest
from matplotlib.figure import Figure

from multidriver_swg.generator_validation import figures
from multidriver_swg.generator_validation.routes import resolve_routes
from multidriver_swg.generator_validation.shared_tests import TauTestResult
from tests.generator_validation.test_figures_review import _legacy_namespace
from tests.registrations import generator_validation as registrations

UNITS = {
    "_utils.py:597-604": "quantile_of_nearest_value",
    "_utils.py:605-660": "common_density_percentiles",
    "_utils.py:661-717": "statistic_histogram_figure",
    "_utils.py:747-856": "copula_fit_tau_evaluation",
}


@pytest.fixture(scope="module")
def legacy() -> dict:
    return _legacy_namespace()


def _samples(seed: int = 5) -> dict:
    rng = np.random.default_rng(seed)
    return {
        "sample1": pd.Series(rng.normal(size=20)),
        "sample2": pd.Series(rng.normal(size=20)),
        "taus": pd.Series(rng.normal(0.1, 0.15, size=40)),
    }


def _tables(seed: int = 11, n_obs: int = 35, n_sim: int = 120):
    rng = np.random.default_rng(seed)
    base = rng.normal(size=(n_obs, 1))
    observed = pd.DataFrame(
        {
            "a": base[:, 0] + rng.normal(scale=0.5, size=n_obs),
            "b": base[:, 0] * 0.4 + rng.normal(size=n_obs),
            "c": rng.normal(size=n_obs),
        }
    )
    return observed, pd.DataFrame(rng.normal(size=(n_sim, 3)), columns=list(observed.columns))


def test_each_of_the_four_units_has_a_registered_callable_under_its_own_key():
    """Property: the registration module holds one callable per unit key, the one named for that unit.

    Killed by: a missing registration (the equivalence test errors at setup) or a callable bound to another unit.
    """
    table = registrations._REGISTERED_UNITS
    for unit, name in UNITS.items():
        assert table[unit] is getattr(registrations, name), unit


def test_the_nearest_value_registration_returns_what_the_stored_lookup_returns_for_each_probe(legacy):
    """Property: every probe's value equals the stored `get_quantile_from_value` on the same series and value.

    Class: inside, on a member, beyond both ends, and ties. Killed by: a different rank method, a different tie rule,
    or a probe computed with the new module's own rank.
    """
    sample = _samples()["sample1"]
    got = registrations.quantile_of_nearest_value(None, {"gv_samples": {"sample1": sample}})
    tied = pd.Series([1.0, 2.0, 2.0, 3.0, 5.0])
    lookup = legacy["get_quantile_from_value"]
    expected = {
        "inside": lookup(sample, float(sample.median())),
        "member": lookup(sample, float(sample.iloc[7])),
        "below": lookup(sample, float(sample.min()) - 1.0),
        "above": lookup(sample, float(sample.max()) + 1.0),
        "tied": lookup(tied, 2.0),
        "between_tied": lookup(tied, 3.9),
    }
    assert list(got.index) == list(expected)
    assert got.to_dict() == pytest.approx(expected, rel=1e-12)
    assert got["above"] == 1.0


@pytest.mark.parametrize("percentile", [98, 80])
def test_the_density_registration_returns_the_stored_common_percentiles_at_each_percentile(legacy, percentile):
    """Property: z_max, diff_min and diff_max at each percentile equal the stored `compute_common_percentiles`.

    Killed by: pooling the pairs differently, swapping the lower and upper difference percentile, or a percentile of
    the observed densities alone.
    """
    observed, simulated = _tables()
    got = registrations.common_density_percentiles(None, {"gv_copula_obs": observed, "gv_copula_sim": simulated})
    expected = legacy["compute_common_percentiles"](observed, simulated, num_levels=20, percentile=percentile)
    assert got[f"z_max_{percentile}"] == pytest.approx(expected["z_max"], rel=1e-9)
    assert got[f"diff_min_{percentile}"] == pytest.approx(expected["diff_min"], rel=1e-9)
    assert got[f"diff_max_{percentile}"] == pytest.approx(expected["diff_max"], rel=1e-9)


def _legacy_title(legacy, taus, sim_type, observations=30, samples=40):
    figure, axis = plt.subplots(1, 1)
    legacy["plot_obs_vs_montecarlo_simulated_statstic"](
        varname_test="Kendall Tau",
        s_mc_simulated_stat=taus,
        val_obs_stat=0.1,
        pvalue=0.3,
        string_two_sided_test_result="reject",
        alpha=0.05,
        n_obs=observations,
        n_mc_sims=samples,
        fig_maintitle="a title",
        ax=axis,
        fig=figure,
        clearfigs=False,
        sim_type=sim_type,
    )
    title = axis.get_title()
    plt.close(figure)
    return title


def _panel_title(taus, **kwargs):
    figure = Figure()
    axis = figure.subplots(1, 1)
    result = TauTestResult(columns=("a", "b"), observed_tau=0.1, simulated_taus=taus, p_value=0.3, result="reject")
    figures._histogram_panel(axis, result, 0.05, 30, 40, "a title", **kwargs)
    return axis.get_title()


@pytest.mark.parametrize("draw_kind", ["monte_carlo", "bootstrap"])
def test_the_histogram_title_states_the_wording_of_the_draw_kind_the_stored_helper_states(legacy, draw_kind):
    """Property: the panel's title equals the stored helper's title for the same draw kind, and the kinds differ.

    Killed by: a title fixed to one wording (the state before the ruling), or the two kinds swapped.
    """
    taus = _samples()["taus"]
    assert _panel_title(taus, draw_kind=draw_kind) == _legacy_title(legacy, taus, draw_kind)
    other = "bootstrap" if draw_kind == "monte_carlo" else "monte_carlo"
    assert _panel_title(taus, draw_kind=draw_kind) != _panel_title(taus, draw_kind=other)


def test_an_unrecognised_draw_kind_is_refused_and_the_default_is_the_bootstrap_wording():
    """Property: a draw kind other than the two is refused; omitted, the title is the bootstrap one."""
    taus = _samples()["taus"]
    with pytest.raises(ValueError):
        _panel_title(taus, draw_kind="resample")
    assert _panel_title(taus) == _panel_title(taus, draw_kind="bootstrap")


def test_the_pair_figure_hands_its_draw_kind_to_its_histogram_panel(legacy):
    """Property: the third panel of a pair figure carries the title of the draw kind the figure was given."""
    observed, simulated = _tables()
    taus = _samples()["taus"]
    result = TauTestResult(columns=("a", "b"), observed_tau=0.1, simulated_taus=taus, p_value=0.3, result="reject")
    top = figures.colour_scale_top(observed, simulated)
    titles = {}
    for kind in ("monte_carlo", "bootstrap"):
        figure = figures.pair_figure(
            observed, simulated, result, alpha=0.05, samples=40, title="a title", colour_top=top, draw_kind=kind
        )
        titles[kind] = figure.axes[2].get_title()
        assert titles[kind] == _legacy_title(legacy, taus, kind, observations=len(observed), samples=40)
    assert titles["monte_carlo"] != titles["bootstrap"]


def test_the_comparison_of_a_simulated_table_charts_a_bootstrap_as_the_stored_branch_without_a_fitted_copula_does():
    """Property: with no fitted copula the stored evaluation draws `bootstrap`, and so does the comparison.

    Killed by: the comparison charting its resampled histogram with the Monte-Carlo wording.
    """
    observed, simulated = _tables()
    titles = []
    figures.pairwise_realspace_comparison(
        observed,
        simulated,
        generator=np.random.default_rng(0),
        alpha=0.05,
        samples=20,
        title="t",
        routes=resolve_routes({"tau_statistic": "kendall_tau_b"}),
        save=lambda figure, name: titles.append(figure.axes[2].get_title()),
    )
    assert len(titles) == len(list(itertools.combinations(observed.columns, 2)))
    assert all("bootstrapped samples" in title and "Monte-Carlo" not in title for title in titles)


def test_the_histogram_registration_charts_each_call_with_the_wording_of_its_draw_kind():
    """Property: the registered histogram unit's figures take the wording of the draw kind each call names.

    Killed by: a registration that drops the draw kind it passes, which would make every title one wording.
    """
    data = registrations.statistic_histogram_figure(None, {"gv_samples": _samples()})
    kinds = ["Monte-Carlo", "bootstrapped", "Monte-Carlo", "bootstrapped", "Monte-Carlo"]
    for number, kind in enumerate(kinds):
        title = str(data[f"open{number}__ax0__title"].values)
        assert kind in title, (number, title)
    assert "Monte-Carlo" in str(data["saved0__ax0__title"].values)
