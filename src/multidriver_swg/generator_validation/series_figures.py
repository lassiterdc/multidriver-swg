"""The synthesized-series charts of `_b7.1:354-749`, drawn from the aligned series and handed to the caller's save.

Seven legacy chart units are translated to current functions whose charted quantities are computed as values first
and drawn from those values, so a test checks the values on a known input:

- `_b7.1:354-454`: `quantile_bands` computes the sorted quantile curves across aligned events at each elapsed-time
  step, and `envelope_figure` draws the quantile band from them with optional overlaid lines.
- `_b7.1:461-587`: `rescaling_envelopes` builds the rainfall, surge and water-level envelope panels of one event
  class (and donor), and `rescaling_figure` draws them as stacked panels.
- `_b7.1:588-635`: `rain_rescaling_chart` adds the longest and most-intense rainfall rescaling curves to the
  rainfall envelope, and `rain_rescaling_figure` draws the band with a separate line panel.
- `_b7.1:636-691`: `surge_rescaling_chart` builds the surge envelope, and `surge_rescaling_figure` draws it.
- `_b7.1:692-702`: `donor_reuse_chart` counts the assigned simulated events rescaled from each donor of an event
  class, and `donor_reuse_figure` draws the concentration bar chart.
- `_b7.1:703-720`: `most_rescaled_series` reads the aligned series of one assigned event of the most-used donor
  (rainfall for this unit), and `most_rescaled_series_figure` draws it with the event's realized statistics.
- `_b7.1:721-749`: the same donor-reuse bar chart for the surge family and `most_rescaled_series` for its surge
  series, beside the surge envelope of `_b7.1:636-691`.

The legacy charts overlaid each donor's observed event series and the rescaling thresholds. Neither is a published
input the validation rule reads (the rule's declared reads publish no observed event series, so the series
contributor emits `outside_band_share` not computed with that reason), so the current charts draw the assigned
simulated events' aligned series and carry no observed-event line or threshold line; the observed-only curves are
replaced by the assigned event series of the most-used donor, named in the chart title. Every chart is a
`ReportFigure` carrying a bare report name and no directory, and reaches the caller's save through the rule body's
`save`: no function of this package chooses a path. The charts make no random draw and depend on no global random
state. The contributor registered by the validation rule returns the series statistic rows together with these
report items, so on a complete run both the rows and every figure reach the caller's record and save.
"""

from __future__ import annotations

import math
import re
from dataclasses import dataclass

import numpy as np
import pandas as pd
from matplotlib import colormaps
from matplotlib.cm import ScalarMappable
from matplotlib.colors import Normalize
from matplotlib.figure import Figure

from multidriver_swg.generator_validation.comparison_figures import ReportFigure
from multidriver_swg.generator_validation.inputs import ValidationInputs
from multidriver_swg.generator_validation.routes import DEFAULT_ROUTES
from multidriver_swg.generator_validation.series import (
    SERIES_NAMES,
    SERIES_UNITS,
    SeriesEvent,
    align_event_series,
    align_series,
    rows_for_series,
    series_events,
)

#: The logical series the multi-panel rescaling figure of `_b7.1:461-587` shows, in legacy panel order.
RESCALING_PANEL_SERIES: tuple[str, ...] = ("rainfall", "surge", "waterlevel")

#: The axis labels of the legacy series charts.
SERIES_YLABELS: dict[str, str] = {
    "rainfall": "mm per hour",
    "surge": "surge (m)",
    "tide": "tide (m)",
    "waterlevel": "water level (surge + tide) (m)",
}

QUANTILE_COLOUR_MAP = "coolwarm_r"


class SeriesFigureError(ValueError):
    """A series chart, its charted quantities, its inputs or its contributor this module refuses."""


@dataclass(frozen=True)
class PlotLine:
    """One named line plotted over or beside a quantile band: its legend name, elapsed steps and values."""

    name: str
    step_hours: tuple[float, ...]
    values: tuple[float, ...]
    event_key: str | None = None


@dataclass(frozen=True)
class QuantileBands:
    """The quantile band curves of one aligned event table across elapsed time.

    `curves[rank][step]` is the `rank`-th smallest value across the aligned events at that step, with missing
    steps zero-filled as the legacy envelope charts fill them; `levels[rank]` is the normalized quantile position
    in `[0, 1]` the colour map uses.
    """

    step_hours: tuple[float, ...]
    levels: tuple[float, ...]
    curves: tuple[tuple[float, ...], ...]
    event_count: int


@dataclass(frozen=True)
class EnvelopePanel:
    """One panel of a series envelope chart: its series, axis label, band, optional lines and colour bar flag."""

    series: str
    ylabel: str
    bands: QuantileBands
    lines: tuple[PlotLine, ...] = ()
    colourbar: bool = False


@dataclass(frozen=True)
class RescalingEnvelopes:
    """The multi-panel rescaling envelope chart of one event class (and donor) from `_b7.1:461-587`."""

    event_class: str
    donor: str | None
    events: int
    panels: tuple[EnvelopePanel, ...]


@dataclass(frozen=True)
class RainRescalingChart:
    """The rainfall rescaling envelope and its longest and most-intense curves from `_b7.1:588-635`."""

    event_class: str
    donor: str | None
    bands: QuantileBands
    longest: PlotLine | None
    most_intense: PlotLine | None


@dataclass(frozen=True)
class SurgeRescalingChart:
    """The surge rescaling envelope of one event class (and donor) from `_b7.1:636-691`."""

    event_class: str
    donor: str | None
    bands: QuantileBands


@dataclass(frozen=True)
class DonorReuseChart:
    """The donor-reuse concentration counts of one event class from `_b7.1:692-702` and `_b7.1:721-749`."""

    event_class: str
    donor_counts: tuple[tuple[str, int], ...]
    assigned_events: int
    observed_events: int


@dataclass(frozen=True)
class RescaledEventSeries:
    """The aligned series of one assigned event and its realized summary from `_b7.1:703-720` and `721-749`."""

    event_class: str
    series: str
    event_key: str
    donor: str | None
    donor_events: int | None
    step_hours: tuple[float, ...]
    values: tuple[float, ...]
    realized: tuple[tuple[str, float | None], ...]


def _require_inputs(inputs: object) -> ValidationInputs:
    if not isinstance(inputs, ValidationInputs):
        raise SeriesFigureError(f"inputs {inputs!r} is {type(inputs).__name__}: the charts take ValidationInputs")
    return inputs


def _require_event_class(inputs: ValidationInputs, event_class: object) -> str:
    if not isinstance(event_class, str) or not event_class.strip():
        raise SeriesFigureError(f"event class {event_class!r}: non-empty text")
    if event_class not in inputs.classes:
        raise SeriesFigureError(f"event class {event_class!r} is not one of the published classes {inputs.classes}")
    return event_class


def _require_donor(donor: object) -> str | None:
    if donor is not None and (not isinstance(donor, str) or not donor.strip()):
        raise SeriesFigureError(f"donor {donor!r}: non-empty text or None")
    return donor


def _require_series(series: object) -> str:
    if not isinstance(series, str) or series not in SERIES_NAMES:
        raise SeriesFigureError(f"series {series!r}: one of {', '.join(SERIES_NAMES)}")
    return series


def _ordered_classes(inputs: ValidationInputs) -> tuple[str, ...]:
    classes = tuple(inputs.classes)
    if classes:
        return classes
    return tuple(dict.fromkeys(event.event_class for event in inputs.observed_events))


def _selected_events(inputs: ValidationInputs, event_class: str, donor: str | None) -> list[SeriesEvent]:
    events = [event for event in series_events(inputs) if event.event_class == event_class]
    if donor is None:
        return events
    return [event for event in events if donor in event.donors]


def _step_hours(index: object) -> tuple[float, ...]:
    """Return each elapsed-time index value in hours, refusing a non-timedelta index."""
    if not isinstance(index, pd.Index):
        raise SeriesFigureError(f"index {index!r} is {type(index).__name__}: it is a pandas index of elapsed time")
    hours: list[float] = []
    for stamp in index:
        try:
            delta = pd.Timedelta(stamp)
        except (TypeError, ValueError) as error:
            raise SeriesFigureError(f"index value {stamp!r} is not elapsed time: {error}") from error
        if pd.isna(delta):
            raise SeriesFigureError(f"index value {stamp!r} is not elapsed time")
        hours.append(float(delta / pd.Timedelta(hours=1)))
    return tuple(hours)


def _finite_pairs(series: pd.Series) -> tuple[tuple[float, ...], tuple[float, ...]]:
    """Return the finite elapsed steps and values of one aligned series, in order."""
    steps = _step_hours(series.index)
    numbers = pd.to_numeric(series, errors="coerce").to_numpy(dtype=float)
    kept_steps: list[float] = []
    kept_values: list[float] = []
    for step, value in zip(steps, numbers, strict=True):
        number = float(value)
        if math.isfinite(number):
            kept_steps.append(step)
            kept_values.append(number)
    return tuple(kept_steps), tuple(kept_values)


def quantile_bands(aligned: pd.DataFrame) -> QuantileBands:
    """Compute the sorted quantile band curves of an aligned event table (`_b7.1:354-454`).

    `aligned` holds one column per aligned event and one row per elapsed-time step, as `series.align_series`
    returns. Missing and non-finite entries are zero-filled at each step, the values across events are sorted
    ascending, and the resulting per-rank curves carry their normalized quantile position in `[0, 1]`.
    """
    if not isinstance(aligned, pd.DataFrame):
        raise SeriesFigureError(f"aligned {aligned!r} is {type(aligned).__name__}: it is an aligned events DataFrame")
    if aligned.empty or aligned.shape[1] == 0:
        return QuantileBands((), (), (), 0)
    steps = _step_hours(aligned.index)
    numeric = aligned.apply(pd.to_numeric, errors="coerce").to_numpy(dtype=float)
    filled = np.nan_to_num(numeric, nan=0.0, posinf=0.0, neginf=0.0)
    sorted_values = np.sort(filled, axis=1)
    count = int(aligned.shape[1])
    levels = (0.0,) if count == 1 else tuple(rank / (count - 1) for rank in range(count))
    curves = tuple(
        tuple(float(sorted_values[position, rank]) for position in range(len(steps))) for rank in range(count)
    )
    return QuantileBands(step_hours=steps, levels=levels, curves=curves, event_count=count)


def _cmap():
    return colormaps.get_cmap(QUANTILE_COLOUR_MAP)


def _style_axis(axis, *, ylabel: str) -> None:
    axis.set_xlabel("hours")
    axis.set_ylabel(ylabel)


def _draw_bands(axis, bands: QuantileBands, cmap) -> None:
    """Draw the filled quantile bands of `bands` on `axis`; a single event is drawn as one curve."""
    if not bands.step_hours or not bands.curves:
        axis.text(0.5, 0.5, "no aligned series", ha="center", va="center", transform=axis.transAxes)
        return
    x = np.asarray(bands.step_hours, dtype=float)
    if len(bands.curves) == 1:
        axis.plot(x, np.asarray(bands.curves[0], dtype=float), color=cmap(0.5))
        return
    for rank in range(1, len(bands.curves)):
        axis.fill_between(
            x,
            np.asarray(bands.curves[rank - 1], dtype=float),
            np.asarray(bands.curves[rank], dtype=float),
            color=cmap(bands.levels[rank]),
            alpha=1.0,
        )


def _draw_lines(axis, lines: tuple[PlotLine, ...], cmap) -> None:
    if len(lines) <= 2:
        colours = [cmap(0.0), cmap(1.0)][: len(lines)]
    else:
        colours = [cmap(float(value)) for value in np.linspace(0.0, 1.0, len(lines))]
    for line, colour in zip(lines, colours, strict=True):
        axis.plot(
            np.asarray(line.step_hours, dtype=float),
            np.asarray(line.values, dtype=float),
            linewidth=1,
            color=colour,
            label=line.name,
        )
    axis.legend()


def _add_quantile_colorbar(figure: Figure, axis) -> None:
    mappable = ScalarMappable(norm=Normalize(vmin=0.0, vmax=1.0), cmap=_cmap())
    mappable.set_array([])
    figure.colorbar(mappable, ax=axis, label="quantile")


def envelope_figure(
    bands: QuantileBands,
    *,
    title: str,
    ylabel: str,
    lines: tuple[PlotLine, ...] = (),
    separate_lines: bool = False,
    colourbar: bool = False,
) -> Figure:
    """Draw one quantile band chart from `bands` (`_b7.1:354-454`).

    With `separate_lines` the band takes the top axis and `lines` share a lower axis with its own legend; otherwise
    `lines` are drawn over the band on one axis. `colourbar` adds the normalized-quantile colour bar.
    """
    if not isinstance(bands, QuantileBands):
        raise SeriesFigureError(f"bands {bands!r} is {type(bands).__name__}: it is QuantileBands")
    if not isinstance(title, str) or not title.strip():
        raise SeriesFigureError(f"title {title!r}: non-empty text")
    if not isinstance(ylabel, str) or not ylabel.strip():
        raise SeriesFigureError(f"ylabel {ylabel!r}: non-empty text")
    plot_lines = tuple(lines)
    for line in plot_lines:
        if not isinstance(line, PlotLine):
            raise SeriesFigureError(f"line {line!r} is {type(line).__name__}: it is a PlotLine")
    cmap = _cmap()
    if separate_lines:
        figure = Figure(figsize=(8, 10))
        band_axis, line_axis = figure.subplots(2, 1)
    else:
        figure = Figure(figsize=(8, 5))
        band_axis = figure.subplots(1, 1)
        line_axis = band_axis
    _draw_bands(band_axis, bands, cmap)
    band_axis.set_title(title)
    _style_axis(band_axis, ylabel=ylabel)
    if plot_lines:
        _draw_lines(line_axis, plot_lines, cmap)
    if separate_lines:
        _style_axis(line_axis, ylabel=ylabel)
    if colourbar:
        _add_quantile_colorbar(figure, band_axis)
    figure.tight_layout()
    return figure


def rescaling_envelopes(inputs: object, event_class: object, donor: object = None) -> RescalingEnvelopes:
    """Build the rainfall, surge and water-level envelope panels of one event class and donor (`_b7.1:461-587`).

    The selected events are the event class's assigned simulated events, restricted to those that name `donor`
    when a donor is given and all of the class's events when `donor` is None. Each panel's bands come from its
    aligned event table; a series no selected event publishes has no panel.
    """
    loaded = _require_inputs(inputs)
    name = _require_event_class(loaded, event_class)
    selected_donor = _require_donor(donor)
    events = _selected_events(loaded, name, selected_donor)
    keys = [event.slot_key for event in events]
    panels: list[EnvelopePanel] = []
    if keys:
        for series in RESCALING_PANEL_SERIES:
            table = align_series(loaded.synthetic_forcing, keys, series)
            bands = quantile_bands(table)
            if not bands.step_hours:
                continue
            panels.append(
                EnvelopePanel(
                    series=series,
                    ylabel=SERIES_YLABELS.get(series, SERIES_UNITS.get(series, series)),
                    bands=bands,
                    colourbar=series == "surge",
                )
            )
    return RescalingEnvelopes(event_class=name, donor=selected_donor, events=len(keys), panels=tuple(panels))


def rescaling_figure(envelopes: RescalingEnvelopes) -> Figure:
    """Draw the stacked rescaling envelope panels from `envelopes` (`_b7.1:461-587`)."""
    if not isinstance(envelopes, RescalingEnvelopes):
        raise SeriesFigureError(f"envelopes {envelopes!r} is {type(envelopes).__name__}: it is a RescalingEnvelopes")
    panels = envelopes.panels
    rows = max(len(panels), 1)
    figure = Figure(figsize=(10, 4.5 * rows))
    axes = figure.subplots(rows, 1, squeeze=False).ravel()
    cmap = _cmap()
    if panels:
        for axis, panel in zip(axes, panels, strict=True):
            _draw_bands(axis, panel.bands, cmap)
            _style_axis(axis, ylabel=panel.ylabel)
            axis.set_title(panel.series)
            if panel.lines:
                _draw_lines(axis, panel.lines, cmap)
            if panel.colourbar:
                _add_quantile_colorbar(figure, axis)
    else:
        axes[0].text(0.5, 0.5, "no aligned series", ha="center", va="center", transform=axes[0].transAxes)
    donor = f" from donor {envelopes.donor}" if envelopes.donor is not None else ""
    figure.suptitle(f"{envelopes.event_class} rescaled series envelopes{donor} (n={envelopes.events})")
    figure.tight_layout(rect=(0, 0, 1, 0.96))
    return figure


def rain_rescaling_chart(inputs: object, event_class: object, donor: object = None) -> RainRescalingChart:
    """Build the rainfall rescaling envelope and its longest and most-intense curves (`_b7.1:588-635`).

    The longest curve is the selected event with the most finite aligned steps, and the most-intense curve the one
    with the highest finite value; either is None when no selected event publishes a finite rainfall series. Ties
    keep the first event in the published table order.
    """
    loaded = _require_inputs(inputs)
    name = _require_event_class(loaded, event_class)
    selected_donor = _require_donor(donor)
    events = _selected_events(loaded, name, selected_donor)
    keys = [event.slot_key for event in events]
    empty = QuantileBands((), (), (), 0)
    if not keys:
        return RainRescalingChart(name, selected_donor, empty, None, None)
    table = align_series(loaded.synthetic_forcing, keys, "rainfall")
    bands = quantile_bands(table)
    published: list[tuple[str, tuple[float, ...], tuple[float, ...]]] = []
    for key in keys:
        aligned = align_event_series(loaded.synthetic_forcing, key, "rainfall")
        if aligned is None:
            continue
        steps, values = _finite_pairs(aligned)
        if steps:
            published.append((key, steps, values))
    if not published:
        return RainRescalingChart(name, selected_donor, bands, None, None)
    longest_key, longest_steps, longest_values = max(published, key=lambda item: len(item[1]))
    intense_key, intense_steps, intense_values = max(published, key=lambda item: max(item[2]))
    longest = PlotLine(
        name="longest rescaling",
        step_hours=longest_steps,
        values=longest_values,
        event_key=longest_key,
    )
    most_intense = PlotLine(
        name="most intense rescaling",
        step_hours=intense_steps,
        values=intense_values,
        event_key=intense_key,
    )
    return RainRescalingChart(name, selected_donor, bands, longest, most_intense)


def rain_rescaling_figure(chart: RainRescalingChart) -> Figure:
    """Draw the rainfall rescaling envelope with its longest and most-intense lines (`_b7.1:588-635`)."""
    if not isinstance(chart, RainRescalingChart):
        raise SeriesFigureError(f"chart {chart!r} is {type(chart).__name__}: it is a RainRescalingChart")
    lines = tuple(line for line in (chart.longest, chart.most_intense) if line is not None)
    donor = f" from donor {chart.donor}" if chart.donor is not None else ""
    title = (
        f"Rescaled and shifted rainfall of {chart.event_class} events{donor} (n_rescalings = {chart.bands.event_count})"
    )
    return envelope_figure(
        chart.bands,
        title=title,
        ylabel=SERIES_YLABELS["rainfall"],
        lines=lines,
        separate_lines=True,
        colourbar=True,
    )


def surge_rescaling_chart(inputs: object, event_class: object, donor: object = None) -> SurgeRescalingChart:
    """Build the surge rescaling envelope of one event class and donor (`_b7.1:636-691`)."""
    loaded = _require_inputs(inputs)
    name = _require_event_class(loaded, event_class)
    selected_donor = _require_donor(donor)
    events = _selected_events(loaded, name, selected_donor)
    keys = [event.slot_key for event in events]
    if not keys:
        return SurgeRescalingChart(name, selected_donor, QuantileBands((), (), (), 0))
    table = align_series(loaded.synthetic_forcing, keys, "surge")
    return SurgeRescalingChart(name, selected_donor, quantile_bands(table))


def surge_rescaling_figure(chart: SurgeRescalingChart) -> Figure:
    """Draw the surge rescaling envelope from `chart` (`_b7.1:636-691`)."""
    if not isinstance(chart, SurgeRescalingChart):
        raise SeriesFigureError(f"chart {chart!r} is {type(chart).__name__}: it is a SurgeRescalingChart")
    donor = f" from donor {chart.donor}" if chart.donor is not None else ""
    title = (
        f"Rescaled and shifted surge of {chart.event_class} events{donor} (n_rescalings = {chart.bands.event_count})"
    )
    return envelope_figure(
        chart.bands,
        title=title,
        ylabel=SERIES_YLABELS["surge"],
        separate_lines=False,
        colourbar=False,
    )


def donor_reuse_chart(inputs: object, event_class: object) -> DonorReuseChart:
    """Count the assigned simulated events rescaled from each donor of `event_class` (`_b7.1:692-702`).

    Counts are the events whose replay token names each donor, with an event naming a donor under both drivers
    counted once for that donor; they are ordered by descending count and then donor text. `observed_events` is the
    number of published observed events of the class.
    """
    loaded = _require_inputs(inputs)
    name = _require_event_class(loaded, event_class)
    events = [event for event in series_events(loaded) if event.event_class == name]
    counts: dict[str, int] = {}
    for event in events:
        for donor in event.donors:
            counts[donor] = counts.get(donor, 0) + 1
    ordered = tuple(sorted(counts.items(), key=lambda item: (-item[1], item[0])))
    observed = sum(1 for event in loaded.observed_events if event.event_class == name)
    return DonorReuseChart(
        event_class=name,
        donor_counts=ordered,
        assigned_events=len(events),
        observed_events=observed,
    )


def donor_reuse_figure(chart: DonorReuseChart) -> Figure:
    """Draw the donor-reuse concentration bar chart from `chart` (`_b7.1:692-702`)."""
    if not isinstance(chart, DonorReuseChart):
        raise SeriesFigureError(f"chart {chart!r} is {type(chart).__name__}: it is a DonorReuseChart")
    figure = Figure(figsize=(8, 5))
    axis = figure.subplots(1, 1)
    if chart.donor_counts:
        donors = [donor for donor, _count in chart.donor_counts]
        counts = [count for _donor, count in chart.donor_counts]
        positions = np.arange(len(donors))
        axis.bar(positions, counts)
        axis.set_xticks(positions, donors)
    else:
        axis.text(0.5, 0.5, "no donor identified", ha="center", va="center", transform=axis.transAxes)
    axis.set_xlabel("donor")
    axis.set_ylabel("simulated events")
    axis.set_title(
        f"# of times {chart.event_class} events were rescaled from each donor\n"
        f"({len(chart.donor_counts)} donors, {chart.assigned_events} assigned events; "
        f"{chart.observed_events} observed {chart.event_class} events)"
    )
    figure.tight_layout()
    return figure


def most_rescaled_series(
    inputs: object, event_class: object, series: object = "rainfall"
) -> RescaledEventSeries | None:
    """Build the aligned series of one assigned event of the most-used donor (`_b7.1:703-720`, `721-749`).

    The most-used donor is the donor the largest number of the class's assigned events name, with ties ordered by
    donor text; when no assigned event names a donor, the class's first event publishing `series` is taken. Among
    the chosen donor's events the first in published table order that publishes the series is charted. Returns None
    when no candidate publishes a finite series. `realized` carries the event's realized statistic values sorted by
    name.
    """
    loaded = _require_inputs(inputs)
    name = _require_event_class(loaded, event_class)
    chosen_series = _require_series(series)
    events = [event for event in series_events(loaded) if event.event_class == name]
    counts: dict[str, int] = {}
    for event in events:
        for donor in event.donors:
            counts[donor] = counts.get(donor, 0) + 1
    if counts:
        donor = sorted(counts.items(), key=lambda item: (-item[1], item[0]))[0][0]
        donor_events: int | None = counts[donor]
        candidates = [event for event in events if donor in event.donors]
    else:
        donor = None
        donor_events = None
        candidates = events
    realized_by_key = {simulated.slot_key: dict(simulated.statistics) for simulated in loaded.simulated_events}
    for event in candidates:
        aligned = align_event_series(loaded.synthetic_forcing, event.slot_key, chosen_series)
        if aligned is None:
            continue
        steps, values = _finite_pairs(aligned)
        if not steps:
            continue
        realized = tuple(sorted(realized_by_key.get(event.slot_key, {}).items()))
        return RescaledEventSeries(
            event_class=name,
            series=chosen_series,
            event_key=event.slot_key,
            donor=donor,
            donor_events=donor_events,
            step_hours=steps,
            values=values,
            realized=realized,
        )
    return None


def most_rescaled_series_figure(chart: RescaledEventSeries) -> Figure:
    """Draw the most-rescaled event's aligned series and realized summary (`_b7.1:703-720`, `721-749`)."""
    if not isinstance(chart, RescaledEventSeries):
        raise SeriesFigureError(f"chart {chart!r} is {type(chart).__name__}: it is a RescaledEventSeries")
    figure = Figure(figsize=(8, 4.5))
    axis = figure.subplots(1, 1)
    axis.plot(np.asarray(chart.step_hours, dtype=float), np.asarray(chart.values, dtype=float), color="black")
    _style_axis(axis, ylabel=SERIES_YLABELS.get(chart.series, SERIES_UNITS.get(chart.series, chart.series)))
    title = f"{chart.series} series of {chart.event_class} event {chart.event_key}"
    if chart.donor is not None:
        title += f"\nrescaled from donor {chart.donor}"
        if chart.donor_events is not None:
            title += f" ({chart.donor_events} events)"
    details = ", ".join(
        f"{name} = {float(value):.2f}"
        for name, value in chart.realized
        if value is not None and not isinstance(value, bool) and math.isfinite(float(value))
    )
    if details:
        title += f"\n{details}"
    axis.set_title(title)
    figure.tight_layout()
    return figure


def _name_part(value: str, *, fallback: str) -> str:
    """Sanitize a class or donor text into a bare report-name component carrying no directory separator."""
    cleaned = re.sub(r"[^A-Za-z0-9_.-]", "_", value)
    return cleaned or fallback


def series_report_items(inputs: object) -> tuple[ReportFigure, ...]:
    """Build every series chart report item in deterministic order, each with its bare report name.

    For each published event class: the rescaling envelope panels, rainfall and surge envelope charts of each donor
    group (all class events when no event names a donor; one group per donor otherwise), the donor-reuse bar chart,
    and the most-rescaled rainfall and surge event series charts a published series supports.
    """
    loaded = _require_inputs(inputs)
    items: list[ReportFigure] = []
    for event_class in _ordered_classes(loaded):
        class_events = [event for event in series_events(loaded) if event.event_class == event_class]
        donors = sorted({donor for event in class_events for donor in event.donors})
        groups: list[str | None] = list(donors) if donors else [None]
        class_part = _name_part(event_class, fallback="class")
        for donor in groups:
            suffix = f"_donor_{_name_part(donor, fallback='donor')}" if donor is not None else ""
            envelopes = rescaling_envelopes(loaded, event_class, donor)
            if envelopes.panels:
                items.append(ReportFigure(rescaling_figure(envelopes), f"rescaled_envelopes_{class_part}{suffix}"))
            rain = rain_rescaling_chart(loaded, event_class, donor)
            if rain.bands.step_hours:
                items.append(ReportFigure(rain_rescaling_figure(rain), f"rain_rescaling_{class_part}{suffix}"))
            surge = surge_rescaling_chart(loaded, event_class, donor)
            if surge.bands.step_hours:
                items.append(ReportFigure(surge_rescaling_figure(surge), f"surge_rescaling_{class_part}{suffix}"))
        reuse = donor_reuse_chart(loaded, event_class)
        items.append(ReportFigure(donor_reuse_figure(reuse), f"donor_reuse_counts_{class_part}"))
        rain_event = most_rescaled_series(loaded, event_class, "rainfall")
        if rain_event is not None:
            items.append(
                ReportFigure(most_rescaled_series_figure(rain_event), f"most_rescaled_rain_event_{class_part}")
            )
        surge_event = most_rescaled_series(loaded, event_class, "surge")
        if surge_event is not None:
            items.append(
                ReportFigure(most_rescaled_series_figure(surge_event), f"most_rescaled_surge_event_{class_part}")
            )
    return tuple(items)


class SeriesContributor:
    """The completed series contributor: the series statistic rows and the series chart report items.

    It contributes `rows_for_series` under the job's resolved routes (the named default routes when the job carries
    none) and every report item `series_report_items` builds, in that order, so the rule body writes the rows
    through its one writer and hands each figure to the caller's save with its bare name.
    """

    def contribute(
        self, inputs: object, generators: object
    ) -> tuple[list[dict[str, object]], tuple[ReportFigure, ...]]:
        loaded = getattr(inputs, "inputs", inputs)
        routes = getattr(inputs, "routes", None)
        if not isinstance(loaded, ValidationInputs):
            raise SeriesFigureError(
                f"contributor inputs {loaded!r} is {type(loaded).__name__}: it is a ValidationInputs"
            )
        if routes is None:
            routes = DEFAULT_ROUTES
        rows = rows_for_series(loaded, routes)
        return rows, series_report_items(loaded)


SERIES_CONTRIBUTOR = SeriesContributor()


__all__ = [
    "QUANTILE_COLOUR_MAP",
    "RESCALING_PANEL_SERIES",
    "SERIES_CONTRIBUTOR",
    "SERIES_YLABELS",
    "DonorReuseChart",
    "EnvelopePanel",
    "PlotLine",
    "QuantileBands",
    "RainRescalingChart",
    "RescaledEventSeries",
    "RescalingEnvelopes",
    "SeriesContributor",
    "SeriesFigureError",
    "SurgeRescalingChart",
    "donor_reuse_chart",
    "donor_reuse_figure",
    "envelope_figure",
    "most_rescaled_series",
    "most_rescaled_series_figure",
    "quantile_bands",
    "rain_rescaling_chart",
    "rain_rescaling_figure",
    "rescaling_envelopes",
    "rescaling_figure",
    "series_report_items",
    "surge_rescaling_chart",
    "surge_rescaling_figure",
]
