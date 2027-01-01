"""Compare each simulated statistic with its observed one, per copula source, drawing the resamples from a generator.

For each copula source of a simulated table this keeps the statistics that source's rows all hold and, for each, asks
whether the simulated and observed samples could come from one distribution. The answer is the battery of seven
two-sample tests the generator-validation package owns, run on `n_bootstrap` pairs of resamples of the observed size
and once on the full samples, with two figures: one histogram per test of the bootstrapped p-values, and a histogram of
the full samples with the full-sample tests written under it.

NOTHING IS SAVED AND NOTHING IS DRAWN FROM GLOBAL STATE. The figures are returned as matplotlib figures with the file
names a caller would save them under, and no folder is created. Every resample is drawn from the generator the caller
passes, so two calls given generators of one seed return the same results. The legacy cell resampled from numpy's
global state and saved its figures as it went; that cell is reproduced as the pre-refactor side of the pair in
`legacy_comparison`.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass

import matplotlib.patches as mpatches
import numpy as np
import pandas as pd
from matplotlib.figure import Figure
from scipy import stats

from multidriver_swg.combined_event_identification.predicates import CURRENT_LABEL_COLUMNS, LABEL_COLUMNS
from multidriver_swg.generator_validation.routes import DEFAULT_ROUTES, ValidationRoutes
from multidriver_swg.generator_validation.shared_tests import two_sample_tests
from multidriver_swg.pairs import pair_side

# The columns of the simulated table that tag an event and are not statistics to compare.
TAG_COLUMNS = (*dict.fromkeys((*LABEL_COLUMNS, *CURRENT_LABEL_COLUMNS)), "copula_source")
SOURCE_COLUMN = "copula_source"
OBSERVED_NAME = "observed"
SIMULATED_NAME = "simulated"
HISTOGRAM_BINS = 30
P_VALUE_BINS = 21


@dataclass(frozen=True)
class StatisticComparison:
    """The comparison of one statistic of one source.

    - `bootstrap_results` — one row per test per resample: `Test`, `p-value`, `Conclusion` and `samp_id`.
    - `full_sample_results` — the battery run once on the full observed and simulated samples.
    - `bootstrap_figure`, `bootstrap_figure_name` — the figure of bootstrapped p-values and the name to save it under.
    - `histogram_figure`, `histogram_figure_name` — the histogram of the full samples and the name to save it under.
    """

    statistic: str
    bootstrap_results: pd.DataFrame
    full_sample_results: pd.DataFrame
    bootstrap_figure: Figure
    bootstrap_figure_name: str
    histogram_figure: Figure
    histogram_figure_name: str


@dataclass(frozen=True)
class SourceComparison:
    """The comparison of one copula source: its simulated table, of statistic columns only, and each statistic's result."""

    source: str
    table: pd.DataFrame
    statistics: tuple[StatisticComparison, ...]


def _density_line(values):
    """The grid and the kernel density of one sample: Scott's bandwidth, 200 points, three bandwidths beyond the data."""
    data = np.asarray(values, dtype=float)
    kde = stats.gaussian_kde(data)
    bandwidth = np.sqrt(kde.covariance.squeeze())
    grid = np.linspace(data.min() - bandwidth * 3, data.max() + bandwidth * 3, 200)
    return grid, kde(grid)


def _bootstrap_figure(results: pd.DataFrame, alpha: float, title: str) -> Figure:
    """One histogram of the bootstrapped p-values per test, in two rows, with the share of rejections in each title."""
    tests = results["Test"].unique()
    columns = (len(tests) + 1) // 2
    figure = Figure(figsize=(15, 8))
    axes = figure.subplots(2, columns).flatten()
    edges = np.linspace(0, 1, P_VALUE_BINS)
    for index, test in enumerate(tests):
        axis = axes[index]
        values = results[results["Test"] == test]["p-value"]
        rejected = (values < alpha).sum() / len(values) * 100
        axis.hist(values, bins=edges)
        axis.axvspan(0, alpha, color="red", alpha=0.2)
        axis.axvspan(alpha, 1, color="green", alpha=0.2)
        axis.set_title(f"{test}\n{rejected:.2f}% rejected", fontsize=12, pad=20)
        axis.set_xlabel("p-value")
        axis.set_ylabel("Frequency")
        axis.set_xlim(0, 0.25 if test == "Anderson-Darling" else 1)
    for unused in range(len(tests), len(axes)):
        figure.delaxes(axes[unused])
    axes[0].legend(
        handles=[
            mpatches.Patch(color="red", alpha=0.2, label="Reject"),
            mpatches.Patch(color="green", alpha=0.2, label="Fail to Reject"),
        ],
        loc="upper left",
    )
    figure.suptitle(title, fontsize=16)
    figure.tight_layout()
    return figure


def _histogram_figure(observed: pd.Series, simulated: pd.Series, name: str, results: pd.DataFrame, description: str):
    """The two full samples as density histograms with a density line each, and the full-sample tests written under them."""
    figure = Figure(dpi=250, figsize=(7, 7))
    axis = figure.subplots()
    edges = np.linspace(min(observed.min(), simulated.min()), max(observed.max(), simulated.max()), HISTOGRAM_BINS + 1)
    for sample, colour in ((observed, "blue"), (simulated, "green")):
        axis.hist(
            sample, bins=edges, color=colour, alpha=0.3, label=sample.name, density=True, align="left", rwidth=0.8
        )
    for sample, colour in ((observed, "blue"), (simulated, "green")):
        grid, density = _density_line(sample)
        axis.plot(grid, density, color=colour, label=sample.name)
    text = "".join(f"{row['Test']}: {row['p-value']:.2f} ({row['Conclusion']})\n" for _, row in results.iterrows())
    axis.text(0.2, -0.3, text, ha="left", va="center", transform=axis.transAxes, fontsize=8)
    axis.set_title(f"{name} ")
    axis.set_xlabel(name, fontsize=12)
    axis.set_ylabel("Density", fontsize=12)
    axis.legend()
    figure.suptitle(description, fontsize=16)
    figure.tight_layout()
    return figure


def _compare_statistic(
    source: str,
    statistic: str,
    observed: pd.Series,
    simulated: pd.Series,
    alpha: float,
    n_bootstrap: int,
    generator: np.random.Generator,
    routes: ValidationRoutes,
    test_generator: np.random.Generator | None,
) -> StatisticComparison:
    observed = observed.dropna().rename(OBSERVED_NAME)
    simulated = simulated.rename(SIMULATED_NAME)
    per_sample = len(observed)
    frames = []
    for sample_id in range(n_bootstrap):
        first = observed.sample(n=per_sample, replace=True, random_state=generator)
        second = simulated.sample(n=per_sample, replace=True, random_state=generator)
        frames.append(
            two_sample_tests(first, second, alpha=alpha, routes=routes, generator=test_generator).assign(
                samp_id=sample_id
            )
        )
    bootstrap = pd.concat(frames).reset_index(drop=True)
    full = two_sample_tests(observed, simulated, alpha=alpha, routes=routes, generator=test_generator)
    description = f"{OBSERVED_NAME} vs. {SIMULATED_NAME}"
    title = f"{statistic}\n2-sample test results {description}\nn-per-sample: {per_sample} | n samples: {n_bootstrap}\n"
    prefix = f"{source}_comparison_"
    return StatisticComparison(
        statistic=statistic,
        bootstrap_results=bootstrap,
        full_sample_results=full,
        bootstrap_figure=_bootstrap_figure(bootstrap, alpha, title),
        bootstrap_figure_name=f"{description}_{statistic}_{prefix}.png",
        histogram_figure=_histogram_figure(observed, simulated, statistic, full, description),
        histogram_figure_name=f"{statistic}_{prefix}{description}_histogram.png",
    )


@pair_side(pair="dependence-modelling.source-comparison", side="current")
def compare_sources(
    simulated: pd.DataFrame,
    observed_by_source: Mapping[str, pd.DataFrame],
    alpha: float,
    n_bootstrap: int,
    generator: np.random.Generator,
    *,
    routes: ValidationRoutes = DEFAULT_ROUTES,
    test_generator: np.random.Generator | None = None,
) -> tuple[SourceComparison, ...]:
    """Compare every statistic of every copula source of `simulated` with the observed one, in the order the sources appear.

    `simulated` holds one row per simulated event with a `copula_source` column; the statistics of a source are the columns
    all of its rows hold, tags excepted. `observed_by_source` maps each source to the table of its observed events, which
    must hold each of those statistics. Each statistic is resampled `n_bootstrap` times from `generator` at the size of the
    observed sample, and the figures are returned unsaved. `routes` is the caller's resolved `ValidationRoutes` record,
    passed to every `two_sample_tests` call with the keyword-only `generator` of `test_generator`, kept apart from the
    input `generator` that draws the samples.
    """
    if not isinstance(generator, np.random.Generator):
        raise TypeError(
            f"compare_sources takes the numpy.random.Generator the calling rule constructed, and was given "
            f"{type(generator).__name__}"
        )
    if test_generator is not None and test_generator is generator:
        raise ValueError(
            "compare_sources takes a test generator distinct from the generator that draws the samples, and was given "
            "the input generator"
        )
    if isinstance(n_bootstrap, bool) or not isinstance(n_bootstrap, int) or n_bootstrap < 1:
        raise ValueError(f"n_bootstrap is {n_bootstrap!r}: the comparison needs a positive whole number of resamples")
    if not 0.0 <= alpha <= 1.0:
        raise ValueError(f"alpha is {alpha!r}: a significance level lies between 0 and 1")
    comparisons = []
    for source in simulated[SOURCE_COLUMN].unique():
        if source not in observed_by_source:
            raise ValueError(f"copula source {source!r} has simulated events and no observed events to compare with")
        subset = simulated[simulated[SOURCE_COLUMN] == source].dropna(axis=1).reset_index(drop=True)
        statistics = [column for column in subset.columns if column not in TAG_COLUMNS]
        missing = [column for column in statistics if column not in observed_by_source[source].columns]
        if missing:
            raise ValueError(f"the observed events of source {source!r} hold no column for the statistics {missing}")
        results = tuple(
            _compare_statistic(
                source,
                column,
                observed_by_source[source][column],
                subset[column],
                alpha,
                n_bootstrap,
                generator,
                routes,
                test_generator,
            )
            for column in statistics
        )
        comparisons.append(SourceComparison(source, subset[statistics], results))
    return tuple(comparisons)
