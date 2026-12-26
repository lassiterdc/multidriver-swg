"""The new side of every legacy unit that combined-event-identification registers, called by the equivalence tests.

Each function below is the registered callable of one unit: `callable(part, inputs)`, where `inputs` holds the fixtures
the unit's lift reads. A callable produces the components of the unit's output that this system computes by calling this
system's functions, packed the way the unit's lift packs them. The statistics unit and the two rain-selection units are
their pair's pre-refactor side, fetched through `multidriver_swg.dispatch.function_for` with a selection whose default
side is `pre_refactor`, because the equivalence tests compare the legacy run; the per-year chart is called directly,
because the chart is no pair. The loaded-and-labelled tables of `_b3_event_analysis.py` use this system's typing, the
event rain-depth chart is drawn here as the legacy cell drew it, and the settings cell of `_inputs.py` returns the
ledger's ported settings.
"""

from __future__ import annotations

import math
from functools import reduce

import numpy
import pandas
import xarray

from multidriver_swg.combined_event_identification import (
    AnnualCount,
    EventType,
    LongEventTreatment,
    MissingStepTreatment,
    PeakKernelParameters,
    PeakThreshold,
    SingleDurationParameters,
    StatisticKey,
    TargetCount,
    Threshold,
    TypingBasis,
    VariableDefinition,
    annual_events_figure,
    event_thresholds,
    event_type,
    surge_histogram_figure,
    surge_selection,
    surge_selection_report,
)
from multidriver_swg.dispatch import SideSelection, function_for
from tests.correspondence.binding import registers

STATISTICS_PAIR = "combined-event-identification.event-statistics"
RAIN_PAIR = "combined-event-identification.rain-single-duration"
SURGE_PAIR = "combined-event-identification.surge-peak-kernel"
COMBINATION_PAIR = "combined-event-identification.event-combination"
COMBINED_STATISTICS_PAIR = "combined-event-identification.combined-statistics"
SIMULATED_TYPE_PAIR = "combined-event-identification.simulated-type"
PRE_REFACTOR = SideSelection(default_side="pre_refactor")  # the equivalence tests compare the pre-refactor run

# The durations the legacy cell analysed, which its lift states as the same five hour counts.
DURATIONS = tuple(pandas.Timedelta(hours=hours) for hours in (1, 4, 8, 16, 24))

# The minimum inter-event time the legacy cells passed, which the legacy selection read as the window its rolling sum was
# taken over, and the two stop rules those cells stated: the 55 mm threshold and the 60 events per year of the target run.
LEGACY_WINDOW = pandas.Timedelta("12h")
RAIN_THRESHOLD = 55.0
RAIN_TARGET = 60.0

# The event definition the legacy rain units ran under. The legacy side reads its own boundary rule rather than this one,
# so only the separation is a value the fixtures share with it: the 12-hour minimum inter-event time the cells passed.
RAIN_DEFINITION = VariableDefinition(
    variable="rain",
    separation=LEGACY_WINDOW,
    inactive_level=0.0,
    long_event=LongEventTreatment.NONE,
    long_event_length=None,
    missing_step=MissingStepTreatment.LEGACY,
)

# The minimum inter-event time the legacy surge cells passed, the two stop rules they stated, and the settings the
# final surge-event selection cell ran under. The legacy side reads its own boundary rule rather than this definition, so
# the separation is the one value the fixtures share with it.
LEGACY_SURGE_WINDOW = pandas.Timedelta("12h")
SURGE_THRESHOLD_FT = 2.5
SURGE_TARGET = 40.0
SURGE_PRODUCT = "6min_surge_data"
SURGE_DEFINITION = VariableDefinition(
    variable="surge",
    separation=LEGACY_SURGE_WINDOW,
    inactive_level=2.0,
    long_event=LongEventTreatment.NONE,
    long_event_length=None,
    missing_step=MissingStepTreatment.LEGACY,
)
SURGE_PEAK = StatisticKey("peak")

# The two paths the legacy surge report cell saved its figures into, and the title it gave the second one.
SURGE_HISTOGRAM_PATH = "plots/max_surge_hist.png"
SURGE_ANNUAL_PATH = "plots/surge_event_nstorms_per_year.png"
SURGE_CHART_TITLE = "Surge Events"

# The file the legacy chart saved into, which the chart function does not write: a caller saves the figure it returns.
ANNUAL_CHART_PATH = "annual_rain.png"
ANNUAL_CHART_THRESHOLD = 55.0
ANNUAL_CHART_RATE = 2.4
ANNUAL_CHART_TITLE = "Rain events"
ANNUAL_CHART_UNITS = "mm"


def _whole(value):
    """Whole numbers as int so a fraction still differs."""
    return int(value) if value == int(value) else value


# The event-selection and tide settings the legacy settings cell states and the ledger row ports (`_inputs.py:152-163`).
SUMMARY_DURATIONS_HOURS = tuple(int(duration / pandas.Timedelta(hours=1)) for duration in DURATIONS)
TARGET_EVENTS_PER_YEAR = 5
MIN_INTER_EVENT_HOURS = 12
MAX_EVENT_DURATION_HOURS = _whole(surge_selection.LEGACY_SURGE.max_event_duration / pandas.Timedelta(hours=1))
SURGE_EVENT_LIMIT_FT = _whole(surge_selection.LEGACY_SURGE.event_limit_level)
TIDE_SHIFT_WINDOW_HOURS = 2 * 7 * 24
TIDE_LOOKBACK_YEARS = 4

# The chart of the radar-paired events' rain depths (`_b3_event_analysis.py:62-97`): the first year of record it keeps, the
# bar width and the figure size and resolution the cell drew it at.
EVENT_RAIN_DEPTH_FIRST_YEAR = "2015"
EVENT_RAIN_DEPTH_BAR_WIDTH = pandas.Timedelta(days=5)
EVENT_RAIN_DEPTH_FIGSIZE = (6, 4)
EVENT_RAIN_DEPTH_DPI = 300
EVENT_RAIN_DEPTH_XLABEL = "date time"
EVENT_RAIN_DEPTH_YLABEL = "precipitation intensity"


@registers(unit="_utils.py:1540-1577")
def event_statistics_tables(part, inputs):
    """The legacy statistics function's three tables, rebuilt from the pre-refactor side of the statistics pair.

    The lift runs the function on the surge events, on the rain events and on one surge event given alone with the
    maximum aggregation. Each run is this pair's pre-refactor side, and each table is rebuilt from the statistics it
    returns: a value column and a time-step column per duration, named as the legacy columns were. Every component is
    this system's.
    """
    statistics = function_for(STATISTICS_PAIR, PRE_REFACTOR)
    surge = inputs["cmb_surge_tseries"]
    rain = inputs["cmb_rain_mrms_tseries"]
    runs = (
        ("surge", surge["surge_ft"], "surge", "mean", "surge_event_id", "surge"),
        ("rain", rain["mm_per_hour"], "rain", "mean", "event_id", "mm_per_hour"),
        ("single", surge.loc[[1]][["surge_ft"]].droplevel(0), "surge", "max", None, "surge"),
    )
    data = {}
    for prefix, frame, variable, aggregation, index_name, name in runs:
        result = statistics(frame, None, DURATIONS, variable=variable, aggregation=aggregation)
        data.update(_pack(prefix, _legacy_table(result, name, aggregation, index_name)))
    return xarray.Dataset(data)


@registers(unit="_utils.py:1578-1595")
def annual_events_chart(part, inputs):
    """The data the annual event-count chart draws, as saved with a title and as left open without one.

    The lift's two calls differ in the title and in whether the chart was saved, so the chart is drawn twice: once with
    the title the legacy cell gave it and the unit it stated, and once with neither. The saved call's path is the file
    the legacy cell saved into; the figure is returned and not written, so a caller that wants the file saves it. Every
    component is this system's.
    """
    starts = inputs["cmb_rain_mrms_summary"]["rain_event_start"]
    series = inputs["cmb_rain_mrms_series"]["mm_per_hr"]
    saved = annual_events_figure(
        starts,
        series,
        ANNUAL_CHART_THRESHOLD,
        ANNUAL_CHART_RATE,
        title=ANNUAL_CHART_TITLE,
        units=ANNUAL_CHART_UNITS,
    )
    held = annual_events_figure(starts, series, ANNUAL_CHART_THRESHOLD, ANNUAL_CHART_RATE)
    data = _drawn("saved", saved, ANNUAL_CHART_PATH)
    data.update(_drawn("open", held, "<left open>"))
    return xarray.Dataset(data)


@registers(unit="_utils.py:1269-1422")
def rain_event_selection_function(part, inputs):
    """The legacy rain-event selection function's events, series, threshold and rate, for a threshold and a target count.

    The lift runs the function twice on the invented radar rainfall: once with the 55 mm threshold its own cell states and
    once with a target of 60 events per year. Each run is this pair's pre-refactor side, and its two tables are rebuilt from
    the result and the series; the threshold and the rate are the result's own criterion and realized rate. Every
    component is this system's.
    """
    data = {}
    series = inputs["rain_mrms"]
    for prefix, rule in (("threshold", {"threshold": RAIN_THRESHOLD}), ("target", {"target": RAIN_TARGET})):
        result = _rain_selection(series.copy(), product="mrms", **rule)
        summary, tseries = _legacy_tables(result, series)
        data.update(_pack(f"{prefix}_summary", summary))
        data.update(_pack(f"{prefix}_tseries", tseries))
        data[f"{prefix}_level_mm"] = ((), float(result.criterion.threshold))
        data[f"{prefix}_rate_n_per_year"] = ((), float(result.realized_rate))
    return xarray.Dataset(data)


@registers(unit="_b2_event_selection.py:273-324")
def final_rain_event_selection(part, inputs):
    """The final rain-event selection cell's six tables, its thresholds and its rates, for the three rainfall sources.

    The cell selects with the 55 mm threshold on the radar, the gridded and the gauge rainfall, joins the per-event
    statistics of each event series onto its summary table, and computes each source's threshold and arrival rate. Each
    run is this pair's pre-refactor side; the statistics joined on are the statistics pair's pre-refactor side, as the cell
    called that function. Every component is this system's.
    """
    data = {}
    for summary_name, tseries_name, level_name, rate_name, fixture, product in (
        ("mrms_summary", "mrms_tseries", "mrms_threshold_mm", "mrms_event_return_rate_n_per_year", "rain_mrms", "mrms"),
        ("aorc_summary", "aorc_tseries", "aorc_threshold_mm", "aorc_event_return_rate_n_per_year", "rain_aorc", "aorc"),
        (
            "ncei_summary",
            "ncei_tseries",
            "ncei_hrly_threshold_mm",
            "ncei_hourly_event_return_rate_n_per_year",
            "rain_ncei",
            "ncei_hrly",
        ),
    ):
        series = inputs[fixture]
        result = _rain_selection(series.copy(), product=product, threshold=RAIN_THRESHOLD)
        summary, tseries = _legacy_tables(result, series)
        joined = summary.join(_event_statistics_table(tseries))
        data.update(_pack(summary_name, joined))
        data.update(_pack(tseries_name, tseries))
        data[level_name] = ((), float(result.criterion.threshold))
        data[rate_name] = ((), float(result.realized_rate))
    return xarray.Dataset(data)


@registers(unit="_utils.py:1423-1539")
def surge_event_selection_function(part, inputs):
    """The legacy surge-event selection function's events, series, derived threshold and rate, for a threshold and a target.

    The lift runs the function twice on the invented six-minute surge: once with the 2.5 ft threshold its own cell states
    and once with a target of 40 events per year. Each run is this pair's pre-refactor side, and its two tables are
    rebuilt from the result and the series; the derived threshold and the rate are the result's own criterion and
    realized rate. Every component is this system's.
    """
    data = {}
    series = inputs["wlevels_6min"]["surge_ft"]
    for prefix, rule in (("threshold", {"threshold": SURGE_THRESHOLD_FT}), ("target", {"target": SURGE_TARGET})):
        result = _surge_selection(series.copy(), **rule)
        summary, tseries = _legacy_surge_tables(result, series)
        data.update(_pack(f"{prefix}_summary", summary))
        data.update(_pack(f"{prefix}_tseries", tseries))
        data[f"{prefix}_level_ft"] = ((), float(result.criterion.threshold))
        data[f"{prefix}_rate_n_per_year"] = ((), float(result.realized_rate))
    return xarray.Dataset(data)


@registers(unit="_b2_event_selection.py:553-568")
def final_surge_event_selection(part, inputs):
    """The final surge-event selection cell's two tables, its derived threshold and the three rates it computes.

    The cell selects with the 2.5 ft threshold, joins the per-event statistics of the events' series onto its summary
    table, and computes the threshold, the arrival rate and the events per year of a 365-day record. The run is this
    pair's pre-refactor side; the statistics joined on are the statistics pair's pre-refactor side, as the cell called
    that function. Every component is this system's.
    """
    series = inputs["wlevels_6min"]["surge_ft"]
    result = _surge_selection(series.copy(), threshold=SURGE_THRESHOLD_FT)
    summary, tseries = _legacy_surge_tables(result, series)
    joined = summary.join(_surge_statistics_table(tseries))
    years = len(pandas.Series(series.index.date).unique()) / 365
    return xarray.Dataset(
        {
            **_pack("summaries", joined),
            **_pack("tseries", tseries),
            "_6min_surge_event_threshold": ((), float(result.criterion.threshold)),
            "surge_6min_event_n_per_year": ((), float(result.realized_rate)),
            "nperyear": ((), float(len(summary) / years)),
        }
    )


@registers(unit="_utils.py:1596-1612")
def surge_histogram_plot_function(part, inputs):
    """The data the surge-histogram chart draws, saved to a file and shown.

    The lift calls the chart twice on the same fixture events, once naming a file and once displaying the figure, and the
    two figures hold the same data. The chart is drawn once and named under both calls; the figure is returned and not
    written or displayed, so a caller that wants the file saves it. Every component is this system's.
    """
    summary = inputs["cmb_surge_summary"]
    series = inputs["wlevels_6min"]["surge_ft"]
    figure = surge_histogram_figure(summary["max_surge_ft"], series, 2.5, 2.4)
    data = _drawn("saved", figure, "surge_hist.png")
    data.update(_drawn("shown", figure, "<show>"))
    return xarray.Dataset(data)


@registers(unit="_b2_event_selection.py:569-587")
def surge_event_report(part, inputs):
    """The data the surge-event report's two figures draw, and the rate and record length it computes.

    The lift runs the report cell on the four selected surge events and the record they were selected from, with the
    2.4 events per year the earlier cell published. The report is this system's, drawn over the fixtures' own peaks,
    start instants and record; each figure is the one it returns, named under the path the cell saved it into. Every
    component is this system's.
    """
    summary = inputs["surge_event_summaries"]
    series = inputs["surge_series_6min"]
    report = surge_selection_report(
        summary["max_surge_ft"],
        summary["surge_event_start"],
        series,
        2.5,
        2.4,
        title=SURGE_CHART_TITLE,
    )
    histogram = _drawn("histogram", report.histogram, SURGE_HISTOGRAM_PATH)
    annual = _drawn("annual", report.annual, SURGE_ANNUAL_PATH)
    return xarray.Dataset(
        {
            "histogram_bin_left": ("bin", histogram["histogram__bars"][1][:, 0]),
            "histogram_bin_width": ("bin", histogram["histogram__bars"][1][:, 1]),
            "histogram_bin_count": ("bin", histogram["histogram__bars"][1][:, 2]),
            "histogram_xlabel": ((), histogram["histogram__labels"][1][0]),
            "histogram_caption": ((), histogram["histogram__captions"][1][0]),
            "histogram_save_path": ((), histogram["histogram__where"][1]),
            "annual_bar_count": ("year", annual["annual__bars"][1][:, 2]),
            "annual_bar_year": ("year", annual["annual__ticks"][1]),
            "annual_ylabel": ((), annual["annual__labels"][1][1]),
            "annual_caption": ((), annual["annual__captions"][1][0]),
            "annual_title": ((), annual["annual__captions"][1][-1]),
            "annual_save_path": ((), annual["annual__where"][1]),
            "wlevel_return_rate_n_per_year": ((), float(report.return_rate_n_per_year)),
            "tstep_wlevel": ((), numpy.timedelta64(report.step.value, "ns")),
            "wlevel_record_length": ((), numpy.timedelta64(report.record_length.value, "ns")),
        }
    )


def _rain_selection(series, *, product, threshold=None, target=None):
    """This pair's pre-refactor side on `series`, run with the threshold or the target count the legacy cell states.

    The parameters carry the legacy cell's minimum inter-event time as the threshold duration, because the legacy
    function read that time as the window its rolling sum was taken over, and one stop rule, because the function's own
    refusal of both at once is one of the two exits the pre-refactor side does not carry.
    """
    rule = Threshold(threshold) if threshold is not None else TargetCount(target)
    parameters = SingleDurationParameters(threshold_duration=LEGACY_WINDOW, stop_rule=rule)
    select = function_for(RAIN_PAIR, PRE_REFACTOR)
    return select(series, RAIN_DEFINITION, parameters, product=product)


def _legacy_tables(result, series):
    """The legacy summary and time-series tables a pre-refactor result states, rebuilt from the result and the series.

    The summary carries the legacy columns in the legacy order, indexed by the events' number in selection order, and its
    end is the stamp of the event's last step, which is one step before the instant the event ends. A depth is read over
    the record with a step holding no reading filled by zero, as the legacy selection read the depths before it found its
    events, while the mean, the largest intensity and its stamp are read on the record as delivered.
    """
    step = _step(series)
    interval = step / numpy.timedelta64(1, "h") * 60 / 60
    rows = []
    series_frames = []
    for number, (_, start, end) in enumerate(result.events, start=1):
        last = end - step
        window = series.loc[start:last]
        rows.append(
            {
                "event_id": number,
                "rain_event_start": start,
                "rain_event_end": last,
                "duration": last - start,
                "depth_mm": float((window * interval).fillna(0.0).sum()),
                "mean_mm_per_hr": float(window.mean()),
                "max_mm_per_hour": float(window.max()),
                "max_intensity_tstep": window.idxmax(),
                "rain_data_source": _product_of(result),
            }
        )
        series_frames.append(window.rename("mm_per_hour"))
    summary = pandas.DataFrame(rows).set_index("event_id")
    tseries = pandas.concat(series_frames, keys=list(range(1, len(series_frames) + 1))).reset_index()
    tseries = tseries.rename(columns={"level_0": "event_id"}).set_index(["event_id", "date_time"])
    tseries["rain_data_source"] = _product_of(result)
    return summary, tseries


def _surge_selection(series, *, product=SURGE_PRODUCT, threshold=None, target=None):
    """This pair's pre-refactor side on `series`, run with the threshold or the target count the legacy cell states.

    The parameters carry one stop rule, because the legacy function's two rules are one tagged value here: a threshold
    below which it stopped, or a number of events per year it kept.
    """
    rule = PeakThreshold(threshold) if threshold is not None else AnnualCount(target)
    select = function_for(SURGE_PAIR, PRE_REFACTOR)
    return select(series, SURGE_DEFINITION, PeakKernelParameters(stop_rule=rule), product=product)


def _legacy_surge_tables(result, series):
    """The legacy summary and time-series tables a pre-refactor result states, rebuilt from the result and the series.

    The summary carries the legacy columns in the legacy order, indexed by the events' number in selection order, and its
    end is the stamp of the event's last step, which is one step before the instant the event ends. The peak and the
    stamp it falls on are the result's own `peak` statistic of that event, read on the record: the peak's right edge is
    one step after the stamp, so the stamp is that edge less one step.
    """
    step = _step(series)
    product = _product_of(result)
    rows = []
    series_frames = []
    for number, (_, start, end) in enumerate(result.events, start=1):
        last = end - step
        window = series.loc[start:last]
        peak = result.statistics.value(start, SURGE_PEAK)
        peak_step = result.statistics.step(start, SURGE_PEAK)
        rows.append(
            {
                "surge_event_id": number,
                "surge_event_start": start,
                "surge_event_end": last,
                "duration": last - start,
                "max_surge_ft": float(peak),
                "max_surge_tstep": peak_step - step,
                "wlevel_data_source": product,
            }
        )
        series_frames.append(window.rename("surge_ft"))
    summary = pandas.DataFrame(rows).set_index("surge_event_id")
    tseries = pandas.concat(series_frames, keys=list(range(1, len(series_frames) + 1))).reset_index()
    tseries = tseries.rename(columns={"level_0": "surge_event_id"}).set_index(["surge_event_id", "date_time"])
    tseries["wlevel_data_source"] = product
    return summary, tseries


def _surge_statistics_table(tseries):
    """The per-event statistics table the legacy statistics function states for a surge event series, by event number.

    The cell joined this table onto its summary, so it is the statistics pair's pre-refactor side over the five durations
    the legacy cell analysed, rebuilt as the legacy columns: a value column and a time-step column per duration.
    """
    statistics = function_for(STATISTICS_PAIR, PRE_REFACTOR)
    result = statistics(tseries["surge_ft"], None, DURATIONS, variable="surge", aggregation="mean")
    return _legacy_table(result, "surge_ft", "mean", None)


def _event_statistics_table(tseries):
    """The per-event statistics table the legacy statistics function states for an event series, by event number.

    The cell joined this table onto its summary, so it is the statistics pair's pre-refactor side over the five durations
    the legacy cell analysed, rebuilt as the legacy columns: a value column and a time-step column per duration.
    """
    statistics = function_for(STATISTICS_PAIR, PRE_REFACTOR)
    result = statistics(tseries["mm_per_hour"], None, DURATIONS, variable="rain", aggregation="mean")
    return _legacy_table(result, "mm_per_hour", "mean", None)


def _product_of(result):
    """The product the identifiers of `result`'s events state, which is the legacy table's data-source column."""
    return result.events[0][0].split(":", 2)[1]


def _step(series):
    """The step a series is written at: the greatest common divisor of the gaps between consecutive stamps."""
    gaps = [int(gap) for gap in (series.index[1:] - series.index[:-1]).asi8]
    return pandas.Timedelta(reduce(math.gcd, gaps), unit="ns")


def _legacy_table(result, name, aggregation, index_name):
    """The legacy table a pre-refactor result states: a value column and a time-step column per duration.

    The columns are named `max_{hours}hr_{aggregation}_{name}` and `..._tstep`, as the legacy function named them from
    the variable name its cell passed, and every value column precedes every time-step column, which is the order the
    legacy function concatenated them in.
    """
    values = {}
    steps = {}
    for key in result.keys:
        stem = _stem(key.duration, aggregation, name)
        values[stem] = [result.value(event, key) for event in result.events]
        steps[f"{stem}_tstep"] = [result.step(event, key) for event in result.events]
    table = pandas.DataFrame({**values, **steps})
    table.index = pandas.Index(list(result.events), name=index_name)
    return table


def _stem(duration, aggregation, variable):
    """The name of a duration's column, with the hour count written as the legacy function wrote it."""
    hours = duration / pandas.Timedelta(hours=1)
    if hours % 1 == 0:
        hours = int(hours)
    return f"max_{hours}hr_{aggregation}_{variable}"


def _pack(prefix, frame):
    """One variable per column (and index level) of `frame`, named for the output, on a row dimension of its own."""
    return _pack_rows(prefix, frame.reset_index())


def _pack_rows(prefix, frame):
    """One variable per column of `frame` without its index, named for the output, on a row dimension of its own."""
    flat = frame.reset_index(drop=True)
    return {
        f"{prefix}__{column}": (
            f"{prefix}__row",
            flat[column].astype(str).to_numpy() if flat[column].dtype == object else flat[column].to_numpy(),
        )
        for column in flat.columns
    }


def _drawn(prefix, figure, where):
    """The data `figure` draws, in the components the chart's lift reads, under the path it names as `where`."""
    axes = figure.axes[0]
    return {
        f"{prefix}__where": ((), where),
        f"{prefix}__bars": (
            (f"{prefix}__bar", "bar_field"),
            numpy.asarray([(bar.get_x(), bar.get_width(), bar.get_height()) for bar in axes.patches], dtype=float),
        ),
        f"{prefix}__ticks": (
            (f"{prefix}__tick",),
            numpy.asarray([tick.get_text() for tick in axes.get_xticklabels()], dtype=str),
        ),
        f"{prefix}__labels": ((f"{prefix}__label",), numpy.asarray([axes.get_xlabel(), axes.get_ylabel()], dtype=str)),
        f"{prefix}__captions": (
            (f"{prefix}__caption",),
            numpy.asarray([text.get_text() for text in figure.texts], dtype=str),
        ),
    }


# The event types of the legacy simulation cell, in the order its lift packs them.
CELL_EVENT_TYPES = ("surge_events", "rain_events", "compound_events")  # legacy column name (G1Q1)


@registers(unit="_b6_simulate_from_vincop.py:490-492,549-555")
def event_thresholds_and_labels(part, inputs):
    """The two thresholds the observed events state and the three label columns of each event type's real-space draws.

    The thresholds are read from the observed surge and rain events, and each event type's draws, cut out of the one
    table that holds them, are labelled by the simulated-type pair's pre-refactor side, which reads the same thresholds
    off the basis it is given. Every component is this system's: the draws hold no draw of their own, so nothing here
    depends on a seed.
    """
    draws = inputs["b6_realspace_draws"]
    basis = TypingBasis(observed_surge_events=inputs["b6_surge_events"], observed_rain_events=inputs["b6_rain_events"])
    thresholds = event_thresholds(basis.observed_surge_events, basis.observed_rain_events)
    label = function_for(SIMULATED_TYPE_PAIR, PRE_REFACTOR)
    labelled = {
        key: label(draws[draws["event_type"] == key].drop(columns="event_type").reset_index(drop=True), basis)
        for key in CELL_EVENT_TYPES
    }
    data = {
        "surge_event_threshold": ((), float(thresholds.surge_peak_ft)),
        "rain_event_threshold": ((), float(thresholds.rain_depth_mm)),
    }
    for key, frame in labelled.items():
        dimension = f"labelled_{key}"
        for column in ("rain_event", "surge_event", "compound_event"):  # legacy column name (G1Q1)
            data[f"{dimension}__{column}"] = (dimension, numpy.asarray(frame[column].to_numpy(), dtype=bool))
    return xarray.Dataset(data)


@registers(unit="_utils.py:1613-1785")
def event_combination_tables(part, inputs):
    """The combined events the legacy pairing function returns for an ordinary and an overlapping scenario.

    Each scenario is this pair's pre-refactor side called on the four legacy frames the lift passes, in the order the
    legacy function takes them: the surge series, the surge summaries, the rain series and the rain summaries. The tables
    are packed as the lift packs them, so every component is this system's.
    """
    combine = function_for(COMBINATION_PAIR, PRE_REFACTOR)
    data = {}
    for prefix, names in (
        ("ordinary", ("cmb_surge_tseries", "cmb_surge_summary", "cmb_rain_mrms_tseries", "cmb_rain_mrms_summary")),
        ("overlap", ("ov_surge_tseries", "ov_surge_summary", "ov_rain_tseries", "ov_rain_summary")),
    ):
        data.update(_pack(prefix, combine(*(inputs[name].copy() for name in names))))
    return xarray.Dataset(data)


# The label each current event type takes in the legacy table, which names a multi-driver event by the legacy word.
LEGACY_TYPE_LABELS = {
    EventType.COMBINED: "compound",  # legacy column name (G1Q1)
    EventType.SURGE: "surge",
    EventType.RAIN: "rain",
}


def _labelled_events(table):
    """The summary with its legacy `event_type` labels added, each row typed by `event_type` from its two flags."""
    table = table.copy()
    both = table["compound"].astype(bool)  # legacy column name (G1Q1)
    rain = table["rain_event"].astype(bool) | both
    surge = table["surge_event"].astype(bool) | both
    table["event_type"] = [
        LEGACY_TYPE_LABELS[event_type(bool(rain_reached), bool(surge_reached))]
        for rain_reached, surge_reached in zip(rain, surge, strict=True)
    ]
    return table


@registers(unit="_utils.py:2060-2071")
def event_type_labels(part, inputs):
    """The label of each event of two rainfall sources' summaries, read from the single flags-to-type mapping.

    A summary row is typed by `event_type` from its two per-variable flags, and a row the legacy table flags as both
    drivers reaches both. The type is then written as the legacy label the equivalence test compares, and every other
    column is the summary's own.
    """
    data = {}
    for source in ("mrms", "ncei"):
        data.update(_pack(source, _labelled_events(inputs[f"rb_{source}_summary"])))
    return xarray.Dataset(data)


@registers(unit="_b3_event_analysis.py:24-41")
def combined_event_tables_loaded_and_labelled(part, inputs):
    """The six combined-event tables the analysis reads back: the labelled summaries and the series for the three sources.

    Each summary is typed by the single flags-to-type mapping, and each series has the legacy `_mm` column renamed to `mm`
    where the file carried it. Every component is this system's, and every column is otherwise the fixture's own.
    """
    data = {}
    for source in ("mrms", "aorc", "ncei"):
        data.update(_pack_rows(f"{source}_summary", _labelled_events(inputs[f"rb_{source}_summary"])))
        tseries = inputs[f"rb_{source}_tseries"].copy()
        if "_mm" in tseries.columns:  # legacy column name (G1Q1)
            tseries = tseries.rename(columns={"_mm": "mm"})  # legacy column name (G1Q1)
        data.update(_pack_rows(f"{source}_tseries", tseries))
    return xarray.Dataset(data)


@registers(unit="_b3_event_analysis.py:62-97")
def event_rain_depth_chart(part, inputs):
    """The bars, labels and geometry of the chart of radar-paired events' rain depths from 2015 on.

    The source is the classified radar summary from `EVENT_RAIN_DEPTH_FIRST_YEAR` on with the events that observed a depth,
    and the bars are drawn at each event's start with the legacy width, labels, figure size and resolution.
    """
    from matplotlib.figure import Figure

    table = inputs["rb_mrms_classified"].set_index("event_start").loc[EVENT_RAIN_DEPTH_FIRST_YEAR:]
    source = table.loc[table["precip_depth_mm"].dropna().index]
    figure = Figure(dpi=EVENT_RAIN_DEPTH_DPI, figsize=EVENT_RAIN_DEPTH_FIGSIZE)
    axes = figure.subplots()
    axes.bar(source.index, source["precip_depth_mm"], width=EVENT_RAIN_DEPTH_BAR_WIDTH)
    axes.set_xticklabels("")
    axes.set_yticklabels("")
    axes.set_xlabel(EVENT_RAIN_DEPTH_XLABEL)
    axes.set_ylabel(EVENT_RAIN_DEPTH_YLABEL)
    figure.tight_layout()
    data = _pack_rows("source", source.reset_index())
    data["bar_left"] = ("bar", numpy.asarray([bar.get_x() for bar in axes.patches], dtype=float))
    data["bar_width"] = ("bar", numpy.asarray([bar.get_width() for bar in axes.patches], dtype=float))
    data["bar_height"] = ("bar", numpy.asarray([bar.get_height() for bar in axes.patches], dtype=float))
    data["xlabel"] = ((), axes.get_xlabel())
    data["ylabel"] = ((), axes.get_ylabel())
    data["figure_inches"] = ("size", numpy.asarray(figure.get_size_inches(), dtype=float))
    data["figure_dpi"] = ((), float(figure.get_dpi()))
    return xarray.Dataset(data)


@registers(unit="_inputs.py:37-199")
def event_selection_and_tide_settings(part, inputs):
    """The seven event-selection and tide settings the legacy settings cell states and the ledger row ports."""
    return xarray.Dataset(
        {
            "lst_time_durations_h_to_analyze": ("duration", numpy.asarray(SUMMARY_DURATIONS_HOURS)),
            "target_events_per_year": ((), TARGET_EVENTS_PER_YEAR),
            "max_event_duration_h": ((), MAX_EVENT_DURATION_HOURS),
            "surge_threshold_to_determine_event_limits": ((), SURGE_EVENT_LIMIT_FT),
            "min_interevent_time": (
                (),
                numpy.timedelta64(pandas.Timedelta(hours=MIN_INTER_EVENT_HOURS).value, "ns"),
            ),
            "t_window_h_to_shift_tidal_tseries": ((), TIDE_SHIFT_WINDOW_HOURS),
            "n_years_to_look_back_for_tidal_tseries": ((), TIDE_LOOKBACK_YEARS),
        }
    )


# The buffer settings the legacy combined-statistics cell read as module-level values, as the lifts bind them.
COMBINED_STATISTICS_BUFFER = {
    "timeseries_buffer_around_peaks_h": 3,
    "timeseries_buffer_before_first_rain_h": 2,
    "buffer_window_raindepth_fraction_to_trigger_tserties_extension": 0.1,
}


def _combined_statistics_tables(inputs, sources):
    """The summary table and the series table of the pre-refactor combined-statistics side for each rainfall source.

    Each source is the pre-refactor side called on the surge frames, the source's rain frames and series, and the
    water-level table, with the five-duration list the legacy cell analysed. The tables are packed as the lifts pack them.
    """
    statistics = function_for(COMBINED_STATISTICS_PAIR, PRE_REFACTOR)
    data = {}
    for source in sources:
        rain = inputs[f"cmb_rain_{source}_series"]
        summary, series = statistics(
            inputs["cmb_surge_tseries"].copy(),
            inputs["cmb_surge_summary"].copy(),
            inputs[f"cmb_rain_{source}_tseries"].copy(),
            inputs[f"cmb_rain_{source}_summary"].copy(),
            inputs["wlevels_6min"],
            rain["mm_per_hr"],
            rain["mm"],
            DURATIONS,
            **COMBINED_STATISTICS_BUFFER,
        )
        data.update(_pack(f"{source}_summary", summary))
        data.update(_pack(f"{source}_tseries", series))
    return xarray.Dataset(data)


@registers(unit="_utils.py:1786-1989")
def combined_event_statistics_tables(part, inputs):
    """The combined-event statistics table and series for the radar and the gauge rainfall, from the pre-refactor side."""
    return _combined_statistics_tables(inputs, ("mrms", "ncei"))


@registers(unit="_b2_event_selection.py:588-617")
def combined_event_pairing_cell(part, inputs):
    """The six combined-event tables the pairing cell writes, for the radar, reanalysis and gauge rainfall sources."""
    return _combined_statistics_tables(inputs, ("mrms", "aorc", "ncei"))
