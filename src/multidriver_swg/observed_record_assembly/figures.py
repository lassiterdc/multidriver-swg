"""The figures of the observed-record assembly: the one module of this subpackage that imports a plotting library.

The computing modules of the subpackage hold data and import no plotting library; this module draws it. A figure function
returns the figure it draws and saves nothing, so the caller decides whether to save it, and where. A function that
draws a figure the legacy code saved under a fixed file name returns that name beside the figure.
"""

from __future__ import annotations

import enum

import numpy as np
import pandas as pd
from matplotlib import patches as mpatches
from matplotlib.figure import Figure
from scipy import stats

from multidriver_swg.observed_record_assembly.calendar import RejectedPeriod
from multidriver_swg.observed_record_assembly.source_inputs import (
    RAIN_RATE_UNIT,
    DeliveredProduct,
    rain_depth_per_step,
)

__all__ = [
    "RainQuantity",
    "comparison_file_names",
    "distribution_pair_figure",
    "pair_description",
    "pvalue_distribution_figure",
    "radar_rainfall_figure",
    "rejected_period_figure",
    "rejected_periods_all_figure",
    "sample_comparison_figure",
    "two_sample_title",
]


class RainQuantity(enum.Enum):
    """The quantity a rainfall figure draws: the rain rate in millimetres per hour, or the rain depth in each step."""

    RATE = "rate"
    DEPTH = "depth"


_Y_AXIS_LABELS = {RainQuantity.RATE: "precipitation intensity", RainQuantity.DEPTH: "precipitation depth"}


def radar_rainfall_figure(
    product: DeliveredProduct, first_year: str = "2015", quantity: RainQuantity = RainQuantity.RATE
) -> Figure:
    """The rain of a delivered radar rainfall product, from `first_year` on, drawn as a line.

    `product` holds one rate column in millimetres per hour. With `quantity` `RATE`, the default, that column is the line
    and the y axis reads `precipitation intensity`; with `DEPTH` the line is the depth of rain in millimetres that fell
    in each step (`rain_depth_per_step`) and the y axis reads `precipitation depth`. The figure is 6 by 4 inches at 300
    dpi, its tick labels are blank and its x axis is labelled `date time`, as the chart of the legacy cell is. The figure
    is not registered with any plotting backend, so building it leaves no global plotting state behind.
    """
    quantity = RainQuantity(quantity)
    rate_columns = [column for column, unit in product.declaration.units.items() if unit == RAIN_RATE_UNIT]
    if len(rate_columns) != 1:
        raise ValueError(f"a radar rainfall product holds one {RAIN_RATE_UNIT} column, not {rate_columns}")
    series = product.values[rate_columns[0]] if quantity is RainQuantity.RATE else rain_depth_per_step(product)
    figure = Figure(dpi=300, figsize=(6, 4))
    axes = figure.subplots()
    series.loc[first_year:].plot(ax=axes)
    axes.set_xticklabels("")
    axes.set_yticklabels("")
    axes.set_xlabel("date time")
    axes.set_ylabel(_Y_AXIS_LABELS[quantity])
    return figure


def rejected_period_figure(period: RejectedPeriod) -> tuple[Figure, str]:
    """The figure of one rejected period, and the file name it is kept under: the valid days of the period, counted by month.

    The bars count, for each calendar month the period reaches, the days of it that hold data. The title names the period's
    first and last dates and its missing-day count, and the file name is `rejected_time_periods_{first}_to_{last}.png`.
    The legacy cell saved the figure with `bbox_inches="tight"`; a caller that saves this one passes the same keyword.
    """
    figure = Figure()
    axes = figure.subplots()
    _valid_days_by_month(period.valid_days).plot.bar(ax=axes)
    first, last = period.begin_date.date(), period.end_date.date()
    axes.set_title(f"Valid Date Observation Count by Month\n{first} to {last} (n_missing = {period.n_missing})")
    return figure, f"rejected_time_periods_{first}_to_{last}.png"


def rejected_periods_all_figure(periods: list[RejectedPeriod]) -> tuple[Figure, str]:
    """The figure of every rejected period together, and its file name: the valid days of all the periods, counted by month.

    A list with no period is refused, since there is nothing to count. The file name is `rejected_time_periods_all.png`,
    and the legacy cell saved the figure with `bbox_inches="tight"`.
    """
    if not periods:
        raise ValueError("a figure of all rejected periods needs at least one period")
    figure = Figure()
    axes = figure.subplots()
    _valid_days_by_month(pd.concat([period.valid_days for period in periods])).plot.bar(ax=axes)
    axes.set_title("Valid Date Observation Count by Month\nfor all rejected time periods")
    return figure, "rejected_time_periods_all.png"


def _valid_days_by_month(valid_days: pd.Series) -> pd.Series:
    """How many valid days fall in each calendar month, summed over every year the series reaches."""
    return valid_days.groupby(valid_days.index.month).sum()


def pvalue_distribution_figure(draws: pd.DataFrame, alpha: float, *, title: str | None = None) -> Figure:
    """One histogram of the bootstrapped p-values of each test of `draws`, with its rejection rate in the panel's title.

    `draws` has the columns `Test` and `p-value`, one row per test per resample, as `TwoSampleComparison.draw_table`
    states. The panels are two rows of the tests in order, 20 equal bins on 0 to 1, the part left of `alpha` shaded red
    and the rest green; the Anderson-Darling panel is cut at 0.25 because its p-values cap there. An unused panel is
    removed and the first carries the legend. `title` is the figure's super title. The figure is 15 by 8 inches and is
    returned, not saved.
    """
    unique_tests = draws["Test"].unique()
    figure = Figure(figsize=(15, 8))
    axes = figure.subplots(2, (len(unique_tests) + 1) // 2).flatten()
    bin_edges = np.linspace(0, 1, 21)
    for position, test_name in enumerate(unique_tests):
        panel = axes[position]
        test_data = draws[draws["Test"] == test_name]
        rejection_rate = len(test_data[test_data["p-value"] < alpha]) / len(test_data) * 100
        panel.hist(test_data["p-value"], bins=bin_edges)
        panel.axvspan(0, alpha, color="red", alpha=0.2)
        panel.axvspan(alpha, 1, color="green", alpha=0.2)
        panel.set_title(f"{test_name}\n{rejection_rate:.2f}% rejected", fontsize=12, pad=20)
        panel.set_xlabel("p-value")
        panel.set_ylabel("Frequency")
        panel.set_xlim(0, 1)
        if test_name == "Anderson-Darling":
            panel.set_xlim(0, 0.25)
    for unused in range(len(unique_tests), len(axes)):
        figure.delaxes(axes[unused])
    axes[0].legend(
        handles=[
            mpatches.Patch(color="red", alpha=0.2, label="Reject"),
            mpatches.Patch(color="green", alpha=0.2, label="Fail to Reject"),
        ],
        loc="upper left",
    )
    if title is not None:
        figure.suptitle(title, fontsize=16)
    figure.tight_layout()
    return figure


def pair_description(first: pd.Series, second: pd.Series) -> str:
    """`"{first name} vs. {second name}"` when both samples are named, and the empty text otherwise."""
    if first.name is not None and second.name is not None:
        return f"{first.name} vs. {second.name}"
    return ""


def two_sample_title(
    dataset_name: str,
    first: pd.Series,
    second: pd.Series,
    n_bootstrap: int,
    n_per_sample: int,
    supplementary_text: str | None = None,
) -> str:
    """The super title of a comparison's p-value figure: the statistic, the pair of samples and the resample counts, then any supplementary text."""
    title = (
        f"{dataset_name}\n2-sample test results {pair_description(first, second)}\n"
        f"n-per-sample: {n_per_sample} | n samples: {n_bootstrap}"
    )
    if supplementary_text is not None:
        title += f"\n{supplementary_text}"
    return title


def comparison_file_names(directory: str, dataset_name: str, description: str, prefix: str = "") -> tuple[str, str]:
    """The legacy file names of a comparison's p-value figure and of its histogram, under `directory`.

    `description` is `pair_description` of the two samples and `prefix` the legacy file name prefix. The names are the
    ones the legacy comparison saved under; a caller that saves the figures uses them.
    """
    return (
        f"{directory}{description}_{dataset_name}_{prefix}.png",
        f"{directory}{dataset_name}_{prefix}{description}_histogram.png",
    )


def _density_line(values: pd.Series) -> tuple[np.ndarray, np.ndarray]:
    """The grid and the Gaussian kernel density of one sample, with Scott's bandwidth, on 200 points from three bandwidths below the least value to three above the greatest."""
    data = np.asarray(values, dtype=float)
    kde = stats.gaussian_kde(data)
    bandwidth = np.sqrt(kde.covariance.squeeze())
    grid = np.linspace(data.min() - bandwidth * 3, data.max() + bandwidth * 3, 200)
    return grid, kde(grid)


def sample_comparison_figure(
    first: pd.Series,
    second: pd.Series,
    dataset_name: str,
    full_results: pd.DataFrame,
    *,
    bins: int | np.ndarray = 30,
    include_kde: bool = True,
    supplementary_text: str | None = None,
) -> Figure:
    """The histogram of two full samples, with the full-sample tests written under it.

    `full_results` has the columns `Test`, `p-value` and `Conclusion` of the two full samples, as
    `TwoSampleComparison.full_table` states. Both samples are drawn as density histograms on shared bins, from
    `bins` equal bins between the samples' joint least and greatest value when it is a count, and each with a kernel
    density line when `include_kde`. The title is `"{dataset_name} {supplementary_text}"`, which reads `None` for a
    comparison with no supplementary text, as the legacy title does. The figure is 7 by 7 inches at 250 dpi and is
    returned, not saved.
    """
    figure = Figure(dpi=250, figsize=(7, 7))
    axes = figure.subplots()
    if isinstance(bins, int):
        bin_edges = np.linspace(min(first.min(), second.min()), max(first.max(), second.max()), bins + 1)
    else:
        bin_edges = bins
    for sample, colour in ((first, "blue"), (second, "green")):
        axes.hist(
            sample, bins=bin_edges, color=colour, alpha=0.3, label=sample.name, density=True, align="left", rwidth=0.8
        )
    if include_kde:
        for sample, colour in ((first, "blue"), (second, "green")):
            grid, density = _density_line(sample)
            axes.plot(grid, density, color=colour, label=sample.name)
    text = ""
    for _, row in full_results.iterrows():
        text += f"{row['Test']}: {row['p-value']:.2f} ({row['Conclusion']})\n"
    axes.text(0.2, -0.3, text, ha="left", va="center", transform=axes.transAxes, fontsize=8)
    axes.set_title(f"{dataset_name} {supplementary_text}")
    axes.set_xlabel(dataset_name, fontsize=12)
    axes.set_ylabel("Density", fontsize=12)
    axes.legend()
    figure.suptitle(pair_description(first, second), fontsize=16)
    figure.tight_layout()
    return figure


def distribution_pair_figure(
    first: pd.Series, second: pd.Series, title: str, cvm: tuple[float, str], ranksum: tuple[float, str]
) -> Figure:
    """The histograms of two samples side by side, with their means, medians and two verdicts in the caption.

    `cvm` and `ranksum` are the p-value and verdict of the Cramer-von Mises and the rank-sum test on the two samples,
    as `two_sample_verdict` returns them. The second sample is drawn on the left and the first on the right, each as a
    density histogram on ten bins of the samples' joint range, and the caption states each sample's mean and median
    and the percentage the second differs from the first by. The figure is 7 by 4 inches and is returned, not saved.
    """
    first_mean, second_mean = first.mean(), second.mean()
    means = f"{second.name} mean, {first.name} mean = {second_mean:.1f}, {first_mean:.1f} (perc dif = {(second_mean - first_mean) / first_mean * 100:.0f}%)"
    first_median, second_median = first.median(), second.median()
    medians = f"{second.name} median, {first.name} median = {second_median:.1f}, {first_median:.1f} (perc dif = {(second_median - first_median) / first_median * 100:.0f}%)"
    _, bin_edges = np.histogram(pd.concat([first, second]), density=True, bins=10)
    figure = Figure(figsize=(7, 4))
    axes = figure.subplots(1, 2, sharex=True, sharey=True)
    axes[1].hist(first.dropna(), density=True, bins=bin_edges)
    axes[1].grid(True)
    axes[1].set_title(first.name)
    axes[0].hist(second.dropna(), density=True, bins=bin_edges)
    axes[0].grid(True)
    axes[0].set_title(second.name)
    caption = "{}\n{}\n{}\n{}".format(
        means,
        medians,
        f"CVM: {cvm[1]} that data come from same dist. P-val = {cvm[0]:.3f}",
        f"Ranksum: {ranksum[1]} that data come from same dist. P-val = {ranksum[0]:.3f}",
    )
    figure.text(0.5, -0.13, caption, ha="center")
    figure.suptitle(title)
    figure.tight_layout()
    return figure
