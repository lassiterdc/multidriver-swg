"""The figures of the observed-record assembly: the one module of this subpackage that imports a plotting library.

The computing modules of the subpackage hold data and import no plotting library; this module draws it. A figure function
returns the figure it draws and saves nothing, so the caller decides whether to save it, and where. A function that
draws a figure the legacy code saved under a fixed file name returns that name beside the figure.
"""

from __future__ import annotations

import enum

import pandas as pd
from matplotlib.figure import Figure

from multidriver_swg.observed_record_assembly.calendar import RejectedPeriod
from multidriver_swg.observed_record_assembly.source_inputs import (
    RAIN_RATE_UNIT,
    DeliveredProduct,
    rain_depth_per_step,
)

__all__ = ["RainQuantity", "radar_rainfall_figure", "rejected_period_figure", "rejected_periods_all_figure"]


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
