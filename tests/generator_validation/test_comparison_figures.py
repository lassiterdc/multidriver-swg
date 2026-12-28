"""Check the comparison figures of `_b7.1:117-312`: the charted quantities on known inputs and every figure's report."""

from __future__ import annotations

import itertools
from collections import Counter
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
from matplotlib.figure import Figure

from multidriver_swg.generator_validation import cells as cells_module
from multidriver_swg.generator_validation import comparison_figures as figures_module
from multidriver_swg.generator_validation.cells import build_cell_generators, build_cells
from multidriver_swg.generator_validation.comparison_figures import (
    COMPARISON_FIGURES_CONTRIBUTOR,
    ComparisonFigureError,
    ReportFigure,
    contour_density,
    contour_figure,
    distribution_chart,
    distribution_figure,
    distribution_panel,
)
from multidriver_swg.generator_validation.inputs import ValidationInputs, read_inputs
from multidriver_swg.generator_validation.routes import resolve_routes
from multidriver_swg.generator_validation.rule import ValidationJob, run_validation
from multidriver_swg.run_configuration.seed_propagation import seed_keyring
from tests.generator_validation.fixtures import write_complete_run

RULINGS = {
    "_utils.py:421-434": {431: "LICENSED"},
    "_utils.py:597-604": {598: "OBLIGED"},
    "_utils.py:718-746": {723: "OBLIGED", 733: "LICENSED"},
    "_utils.py:857-921": {902: "OBLIGED"},
}


@pytest.fixture
def fast_run(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cells_module, "TAU_SAMPLES", 19)
    monkeypatch.setattr(cells_module, "CELL_REPLICATES", 1)


@pytest.fixture
def loaded(tmp_path: Path) -> ValidationInputs:
    return read_inputs(write_complete_run(tmp_path / "run"))


def _expected_names(inputs: ValidationInputs) -> Counter[str]:
    """The report names the fixture's classes and statistic pairs determine, derived without the contributor."""
    names: Counter[str] = Counter()
    for event_class in inputs.classes:
        names[f"simulated_vs_observed_{event_class}"] += 1
        for first, second in itertools.combinations(inputs.modelled_statistics[event_class], 2):
            names[f"contours_{event_class}_{first}_vs_{second}"] += 1
    return names


def _contribute(inputs: ValidationInputs, seed: int = 51) -> tuple[ReportFigure, ...]:
    routes = resolve_routes({"tau_statistic": "kendall_tau_b"})
    generators = build_cell_generators(seed_keyring(seed, "generator_validation", {}), build_cells(inputs))
    rows, items = COMPARISON_FIGURES_CONTRIBUTOR.contribute(ValidationJob(inputs, routes), generators)
    assert rows == []
    return items


@pytest.mark.equivalence(unit="_b7.1_qaqc_simulated_events.py:117-312", system="generator-validation")
def test_every_distribution_and_pair_contour_figure_reaches_the_caller_save(
    loaded: ValidationInputs, tmp_path: Path, fast_run: None
) -> None:
    """Names derived from the fixture's classes and pairs, not from the contributor, each reach the caller's save."""
    saved: list[tuple[Figure, str]] = []
    run_validation(
        loaded,
        tmp_path / "validation_results.json",
        resolve_routes({"tau_statistic": "kendall_tau_b"}),
        seed_keyring(52, "generator_validation", {}),
        save=lambda figure, name: saved.append((figure, name)),
    )
    assert all(isinstance(figure, Figure) for figure, _name in saved)
    # No name carries a directory: the caller chooses where each figure goes.
    assert all("/" not in name and "\\" not in name for _figure, name in saved)
    saved_names = [name for _figure, name in saved]
    assert len(saved_names) == len(set(saved_names))
    comparison = Counter(name for name in saved_names if name.startswith(("simulated_vs_observed_", "contours_")))
    assert comparison == _expected_names(loaded)


def test_an_omitted_contour_would_fail_the_derived_name_check(
    loaded: ValidationInputs, fast_run: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A helper that drew no figure for a pair leaves that pair's derived name missing from the report."""
    real = figures_module.pairwise_realspace_comparison

    def drop_surge(observed, simulated, **kwargs):
        if "surge_volume" in observed.columns:
            return ()
        return real(observed, simulated, **kwargs)

    monkeypatch.setattr(figures_module, "pairwise_realspace_comparison", drop_surge)
    reported = Counter(item.name for item in _contribute(loaded))
    assert _expected_names(loaded) - reported == Counter({"contours_surge_surge_peak_vs_surge_volume": 1})


def test_a_pair_the_helper_cannot_estimate_is_still_drawn_from_its_exact_values(
    loaded: ValidationInputs, fast_run: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """When the Gaussian 2-D density is undefined the same class-carrying name is drawn from the exact pair values."""

    def singular(*_args, **_kwargs):
        raise np.linalg.LinAlgError("singular")

    monkeypatch.setattr(figures_module, "pairwise_realspace_comparison", singular)
    items = _contribute(loaded)
    assert Counter(item.name for item in items) == _expected_names(loaded)
    assert all(isinstance(item.figure, Figure) for item in items)


def test_a_single_observed_row_pair_still_reports_its_contour_name(
    loaded: ValidationInputs, fast_run: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Too few values for any Gaussian density (one row) must not crash the run or omit the pair's contour."""
    observed_frame = figures_module.observed_frame

    def one_row(inputs, event_class):
        frame = observed_frame(inputs, event_class)
        return frame.dropna().iloc[:1] if event_class == "surge" else frame

    monkeypatch.setattr(figures_module, "observed_frame", one_row)
    reported = Counter(item.name for item in _contribute(loaded))
    assert reported == _expected_names(loaded)


def test_the_distribution_panel_charts_density_histograms_on_common_bins() -> None:
    panel = distribution_panel([0.0, 1.0], [1.0, 2.0], statistic="x", bins=2)
    assert panel.bin_edges == (0.0, 1.0, 2.0)
    assert panel.observed_density == (0.5, 0.5)
    assert panel.simulated_density == (0.0, 1.0)
    assert (panel.observed_count, panel.simulated_count) == (2, 2)
    assert len(panel.kde_x) == len(panel.observed_kde) == len(panel.simulated_kde)
    assert panel.kde_x[0] == 0.0 and panel.kde_x[-1] == 2.0
    # Each histogram integrates to one over its bins.
    widths = np.diff(panel.bin_edges)
    assert float(np.dot(panel.observed_density, widths)) == pytest.approx(1.0)


def test_missing_and_non_finite_values_are_left_out_of_counts_and_densities() -> None:
    panel = distribution_panel([0.0, np.nan, 1.0, np.inf], pd.Series([1.0, 2.0, None]), statistic="x", bins=2)
    assert (panel.observed_count, panel.simulated_count) == (2, 2)
    assert panel.bin_edges == (0.0, 1.0, 2.0)
    assert panel.observed_density == (0.5, 0.5)


def test_a_constant_or_empty_sample_charts_zero_density_not_an_error() -> None:
    constant = distribution_panel([3.0, 3.0], [3.0], statistic="x", bins=4)
    assert constant.bin_edges[0] == 2.5 and constant.bin_edges[-1] == 3.5
    assert not any(constant.observed_kde) and not any(constant.simulated_kde)
    empty = distribution_panel([], [], statistic="x")
    assert empty.bin_edges == () and empty.observed_density == () and empty.kde_x == ()
    assert isinstance(distribution_figure(figures_module.DistributionChart("rain", (constant, empty))), Figure)


def test_the_distribution_chart_holds_one_panel_per_modelled_statistic(loaded: ValidationInputs) -> None:
    chart = distribution_chart(loaded, "combined")
    assert [panel.statistic for panel in chart.panels] == list(loaded.modelled_statistics["combined"])
    with pytest.raises(ComparisonFigureError, match="hail"):
        distribution_chart(loaded, "hail")


def test_the_contour_density_is_each_sample_count_over_its_total_and_bin_area() -> None:
    observed = pd.DataFrame({"a": [0.0, 1.0], "b": [0.0, 1.0]})
    simulated = pd.DataFrame({"a": [1.0, 0.0], "b": [0.0, 1.0]})
    density = contour_density(observed, simulated, first="a", second="b", bins=2)
    assert density.x_edges == density.y_edges == (0.0, 0.5, 1.0)
    assert density.observed_density == ((2.0, 0.0), (0.0, 2.0))
    assert density.simulated_density == ((0.0, 2.0), (2.0, 0.0))
    assert density.observed_points == ((0.0, 0.0), (1.0, 1.0))


def test_a_collinear_pair_is_drawn_and_a_missing_column_is_refused() -> None:
    line = pd.DataFrame({"a": [1.0, 2.0, 3.0], "b": [2.0, 4.0, 6.0]})
    figure = contour_figure(contour_density(line, line, first="a", second="b"), title="t")
    assert isinstance(figure, Figure)
    with pytest.raises(ComparisonFigureError, match="column"):
        contour_density(line, line, first="a", second="c")
