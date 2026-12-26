"""The two fit views over records the fitting system writes, and the divergence ledger entries of the two fit views."""

from __future__ import annotations

import json
import tomllib
from pathlib import Path
from typing import Any

import numpy as np
import pytest
import seaborn
from matplotlib.figure import Figure

from multidriver_swg.dispatch import SideSelection
from multidriver_swg.interactive_decision_support.adapters.fits import LAG_SUPPORTS, MARGINALS
from multidriver_swg.interactive_decision_support.figures import marginal as marginal_module
from multidriver_swg.interactive_decision_support.figures._density import density_curve
from multidriver_swg.marginal_distribution_fitting import candidate_fitting
from multidriver_swg.marginal_distribution_fitting.gof_calibration import (
    LEGACY_SCREEN_ROUTE,
    PARAMETRIC_BOOTSTRAP_ROUTE,
)
from multidriver_swg.run_configuration.main_configuration import MarginalDistributionFittingConfiguration
from multidriver_swg.run_configuration.seed_propagation import seed_keyring

REPO_ROOT = Path(__file__).resolve().parents[2]
EVENT_CLASS = "surge"


@pytest.fixture(autouse=True)
def _three_families(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fit a few families only: every chain kind is still crossed with each, and the whole grid takes minutes."""
    families = {name: candidate_fitting.FAMILY_VOCABULARY[name] for name in ("norm", "gamma", "genextreme")}
    monkeypatch.setattr(candidate_fitting, "FAMILY_VOCABULARY", families)


def _records(tmp_path: Path, route: str, *, bound: float | None = None) -> dict[str, Any]:
    """The two records the fit rows read, the candidate record written by the fitting rule itself.

    `bound` is the guaranteed bound the event set publishes: below the sample it is shifted to, above it reflected about.
    """
    values = 3.0 + np.random.default_rng(11).gamma(3.0, 1.5, size=24)
    event_set: dict[str, Any] = {
        "events": [
            {"id": f"e{index}", "class": EVENT_CLASS, "statistics": {"peak": float(value)}}
            for index, value in enumerate(values)
        ]
    }
    if bound is not None:
        event_set["guaranteed_lower_bounds"] = {EVENT_CLASS: {"peak": bound}}
    path = tmp_path / "event_set.json"
    path.write_text(json.dumps(event_set), encoding="utf-8")
    record = candidate_fitting.fit_candidates(
        path,
        MarginalDistributionFittingConfiguration(
            "real-space-likelihood", route, (0.05, 0.1), bootstrap_replicates=9, calibration_finalists=1
        ),
        SideSelection(),
        seed_keyring(5, "marginal_distribution_fitting", {}),
    )
    return {"candidate_marginals.json": record, "event_set.json": event_set}


@pytest.mark.parametrize(("bound", "step"), [(1.5, "shift"), (20.0, "reflect")])
def test_every_chain_kind_the_fitting_rule_publishes_draws_its_four_panels(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, bound: float, step: str
) -> None:
    records = _records(tmp_path, LEGACY_SCREEN_ROUTE, bound=bound)
    entry = records["candidate_marginals.json"]["classes"][EVENT_CLASS]["statistics"]["peak"]
    chains = {tuple(item["chain"]) for item in entry["candidates"]}
    assert {("identity",), ("boxcox",), (step,), (step, "boxcox")} <= chains
    drawn: dict[str, list[dict]] = {}
    original = marginal_module.marginal

    def recording(*args: Any, **kwargs: Any) -> str:
        record: dict = {}
        text = original(*args, record=record, **kwargs)
        drawn[kwargs["title"]] = record["panels"]
        return text

    monkeypatch.setattr(marginal_module, "marginal", recording)

    figures = marginal_module.render_marginals(records)

    offered = MARGINALS.candidates(records)
    assert len(figures) == len(offered) == len(drawn) > 0
    for identifier, panels in drawn.items():
        fitted = next(line for line in panels[1]["lines"] if line["label"] == "fitted")
        assert np.all(np.diff(fitted["x"]) >= 0), identifier
        assert np.all((fitted["y"] >= 0) & (fitted["y"] <= 1) & np.isfinite(fitted["y"])), identifier
        assert np.all(np.diff(fitted["y"]) >= -1e-12), identifier
        assert np.isfinite(panels[2]["lines"][0]["y"]).all(), identifier


def test_a_fit_whose_cumulative_values_are_all_one_still_gets_its_figure() -> None:
    """A published candidate the legacy screen would never have drawn; one such fit must not fail the whole page.

    The values are those the fitting rule publishes for `weibull_max_fixed_loc` after a Box-Cox power on this sample.
    """
    values = 3.0 + np.random.default_rng(11).gamma(3.0, 1.5, size=24)
    candidate = {
        "fit_identifier": "surge.peak.weibull_max_fixed_loc.boxcox",
        "family": "weibull_max",
        "chain": ["boxcox"],
        "chain_constants": {"boxcox_exponent": 0.5700291613950295, "boxcox_shift": 0.0},
        "parameters": [1.0, 2.056084472335166, 1.0],
        "bound": None,
        "interval": [-1.7542962145177012, "inf"],
    }
    records = {
        "candidate_marginals.json": {"classes": {EVENT_CLASS: {"statistics": {"peak": {"candidates": [candidate]}}}}},
        "event_set.json": {
            "events": [
                {"id": f"e{index}", "class": EVENT_CLASS, "statistics": {"peak": float(value)}}
                for index, value in enumerate(values)
            ]
        },
    }

    assert len(marginal_module.render_marginals(records)) == 1


@pytest.mark.parametrize(
    ("route", "names"),
    [
        (LEGACY_SCREEN_ROUTE, ("cvm_pvalue", "ks_pvalue")),
        (PARAMETRIC_BOOTSTRAP_ROUTE, ("p_value",)),
    ],
)
def test_a_calibrated_candidates_p_values_are_columns_of_its_row(
    tmp_path: Path, route: str, names: tuple[str, ...]
) -> None:
    """DR-10: the metric columns hold the calibration p-values, in the form the fitting rule writes them."""
    records = _records(tmp_path, route)
    entry = records["candidate_marginals.json"]["classes"][EVENT_CLASS]["statistics"]["peak"]
    calibrated = [item for item in entry["candidates"] if item["calibration"] is not None]
    assert calibrated
    rows = {candidate.identifier: candidate.metrics for candidate in MARGINALS.candidates(records)}

    for item in calibrated:
        block = item["calibration"]
        published = block["p_values"] if route == LEGACY_SCREEN_ROUTE else block
        columns = rows[item["fit_identifier"]]
        for name in names:
            assert published[name] in [value for column, value in columns.items() if column.endswith(name)], name


@pytest.mark.parametrize(("declared", "offered"), [({"lag": {}}, {"lag"}), ({}, set()), (None, set())])
def test_the_lag_page_offers_only_declared_lag_statistics(declared: dict | None, offered: set[str]) -> None:
    fit = {"fit_identifier": "x"}
    records = {
        "candidate_marginals.json": {
            "classes": {"rain": {"statistics": {name: {"candidates": [fit]} for name in ("depth", "lag")}}}
        },
        "event_set.json": {"events": []}
        if declared is None
        else {"events": [], "lag_declarations": {"rain": declared}},
    }

    assert {candidate.key[1] for candidate in LAG_SUPPORTS.candidates(records)} == offered


@pytest.mark.parametrize("bw_adjust", [0.4, 0.6])
def test_the_density_curve_equals_seaborns(bw_adjust: float) -> None:
    sample = np.random.default_rng(3).gamma(2.0, 1.3, size=40)
    axes = Figure().subplots()
    seaborn.kdeplot(sample, bw_adjust=bw_adjust, ax=axes)
    grid, density = axes.lines[0].get_data()

    curve = density_curve(sample, bw_adjust)
    assert curve is not None
    computed_grid, computed = curve

    np.testing.assert_allclose(computed_grid, grid, rtol=1e-9)
    np.testing.assert_allclose(computed, density, rtol=1e-9)


@pytest.mark.parametrize(
    ("unit", "described"),
    [
        ("_utils.py:1065-1197", "multidriver_swg.interactive_decision_support.adapters.fits:fits_of"),
        ("_utils.py:1239-1256", "multidriver_swg.marginal_distribution_fitting.acceptance:match_selection"),
    ],
)
def test_a_ledger_entry_fingerprints_the_production_function_its_new_code_names(unit: str, described: str) -> None:
    """A fingerprint that leaves out the described function never flags the entry when that function changes."""
    ledger = tomllib.loads((REPO_ROOT / "src/multidriver_swg/divergence_ledger.toml").read_text(encoding="utf-8"))
    (entry,) = [item for item in ledger["departure"] if item["unit"] == unit]
    module, _, function = described.partition(":")
    assert f"{module.rsplit('.', 1)[1]}.{function}" in entry["new_code"]

    assert described in entry["fingerprint"]["functions"]
