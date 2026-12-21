"""The new side of every legacy unit that observed-record-assembly registers, called by the equivalence tests.

Each function below is the registered callable of one unit: `callable(part, inputs)`, where `inputs` holds the fixtures
the unit's lift reads. A callable produces the components of the unit's output that this system computes by calling this
system's functions, packed the way the unit's lift packs them, and it produces any component another system computes
by reading the inputs directly, naming in its docstring the system that owns that component. A callable that needs a
pair's `pre_refactor` side fetches it through `multidriver_swg.dispatch.function_for` with a selection whose default
side is `pre_refactor`, because the equivalence tests compare the pre-refactor run, and calls every other function
of the system directly.
"""

from __future__ import annotations

import hashlib
import io

import numpy
import pandas
import xarray
from matplotlib.patches import Rectangle
from scipy import stats

from multidriver_swg.combined_event_identification import annual_events_figure
from multidriver_swg.dispatch import SideSelection, function_for
from multidriver_swg.generator_validation.shared_tests import two_sample_tests
from multidriver_swg.observed_record_assembly import (
    OPERATIONS,
    RejectedPeriod,
    adapt_gauge_rainfall,
    adapt_gridded_rainfall,
    adapt_radar_rainfall,
    adapt_water_level_6min,
    adapt_water_level_hourly,
    radar_rainfall_figure,
    rain_depth_per_step,
    rejected_period_coverage,
    rejected_period_figure,
    rejected_periods_all_figure,
    to_record_units,
)
from multidriver_swg.observed_record_assembly.alignment import DeclaredOperation
from multidriver_swg.observed_record_assembly.alignment import apply as apply_operation
from multidriver_swg.observed_record_assembly.figures import (
    comparison_file_names,
    distribution_pair_figure,
    pair_description,
    pvalue_distribution_figure,
    sample_comparison_figure,
    two_sample_title,
)
from multidriver_swg.observed_record_assembly.pooling_licence import (
    annual_count_differences,
    annual_event_counts,
    compare_two_samples,
    mean_is_zero_test,
    resample_picks,
    two_sample_verdict,
)
from multidriver_swg.observed_record_assembly.priority_merge import PrioritySource
from multidriver_swg.observed_record_assembly.source_inputs import (
    DeliveredProduct,
    GapRepresentation,
    ProductDeclaration,
    ProductIdentity,
)
from multidriver_swg.run_configuration.path_resolver import PathKey
from tests.correspondence.binding import registers
from tests.registrations.combined_event_identification import _legacy_table as _statistics_table

RADAR_FIXTURE_KEY = PathKey.parse("fixture.radar.rainfall")
GAUGE_FIXTURE_KEY = PathKey.parse("fixture.gauge.rainfall")
WATER_LEVEL_HOURLY_FIXTURE_KEY = PathKey.parse("fixture.water-level.hourly")
GRIDDED_FIXTURE_KEY = PathKey.parse("fixture.gridded.rainfall")
WATER_LEVEL_6MIN_FIXTURE_KEY = PathKey.parse("fixture.water-level.six-minute")

PRODUCT_CALENDAR_PAIR = "observed-record-assembly.product-calendar"
JOINT_CALENDAR_PAIR = "observed-record-assembly.joint-calendar"
GAUGE_MISSING_HOUR_PAIR = "observed-record-assembly.gauge-missing-hour"
WATER_LEVEL_FILL_PAIR = "observed-record-assembly.water-level-fill"
GAUGE_END_PAD_PAIR = "observed-record-assembly.gauge-end-pad"
PRIORITY_MERGE_PAIR = "observed-record-assembly.priority-merge"
PRE_REFACTOR = SideSelection(default_side="pre_refactor")  # the equivalence tests compare the pre-refactor run

REJECTED_PERIOD_FIGURE_FOLDER = "sim/plots/event_occurence_simulations/"  # the folder the legacy cells save into
LEGACY_SAVE_KEYWORDS = repr(sorted({"bbox_inches": "tight"}.items()))  # the keywords the legacy cells save with


def _identity(key: PathKey, frame: pandas.DataFrame) -> ProductIdentity:
    """The identity of a fixture frame: the given key and the sha256 of the frame's csv text as the version."""
    return ProductIdentity(key, f"sha256:{hashlib.sha256(frame.to_csv().encode()).hexdigest()}")


@registers(unit="_b3_event_analysis.py:42-51")
def radar_rainfall_loading_cell(part, inputs):
    """The bias-corrected, rate and depth series of the radar rainfall file, with their stamps, and the time step.

    The radar adaptor delivers the file; this system computes the three series and the step from the delivered product,
    the depth by `rain_depth_per_step`. Every component is this system's.
    """
    product = adapt_radar_rainfall(inputs["ora_mrms"], _identity(RADAR_FIXTURE_KEY, inputs["ora_mrms"]))
    step_hours = product.declaration.step / pandas.Timedelta(hours=1)
    step_minutes = step_hours * 60
    rate = product.values["rain_mean"].rename("mm_per_hr")
    depth = rain_depth_per_step(product)
    data = {}
    for name, series in (
        ("s_mrms_bias_corrected", product.values["bias_corrected"]),
        ("s_mrms_rainfall_mm_per_hr", rate),
        ("s_mrms_rainfall_mm", depth),
    ):
        data[f"{name}__index"] = (f"{name}__time", numpy.asarray(series.index.to_numpy()))
        data[f"{name}__values"] = (f"{name}__time", series.to_numpy(dtype=float))
        data[f"{name}__name"] = ((), str(series.name))
        data[f"{name}__index_name"] = ((), str(series.index.name))
    data["tstep_mrms"] = ((), float(step_hours))
    data["tstep_mrms_min"] = ((), float(step_minutes))
    return xarray.Dataset(data)


@registers(unit="_b3_event_analysis.py:52-61")
def radar_rainfall_chart_cell(part, inputs):
    """The size of the radar rainfall chart, its axis labels and tick labels, and the line it draws.

    The radar adaptor delivers the file and the radar illustration draws the figure at its default quantity, the rate;
    this system owns every component. The unit's lift binds the fixture's rate as the series the cell draws.
    """
    product = adapt_radar_rainfall(inputs["ora_mrms"], _identity(RADAR_FIXTURE_KEY, inputs["ora_mrms"]))
    figure = radar_rainfall_figure(product)
    axes = figure.axes[0]
    line = axes.lines[0]
    return xarray.Dataset(
        {
            "size": ("dimension", numpy.asarray([*figure.get_size_inches(), figure.get_dpi()], dtype=float)),
            "xlabel": ((), axes.get_xlabel()),
            "ylabel": ((), axes.get_ylabel()),
            "xticklabels": ("xtick", numpy.asarray([t.get_text() for t in axes.get_xticklabels()], dtype=str)),
            "yticklabels": ("ytick", numpy.asarray([t.get_text() for t in axes.get_yticklabels()], dtype=str)),
            "line_y": ("point", numpy.asarray(line.get_ydata(), dtype=float)),
            "n_lines": ((), len(axes.lines)),
        }
    )


def _legacy_calendar(values: pandas.DataFrame, value_columns: tuple[str, ...]) -> pandas.Series:
    """The `pre_refactor` side of the `product-calendar` pair, fetched through the dispatcher, applied to a table."""
    return function_for(PRODUCT_CALENDAR_PAIR, PRE_REFACTOR)(values, value_columns)


def _covered_days(calendar: pandas.Series) -> pandas.DatetimeIndex:
    """The days a calendar marks covered, in order."""
    return calendar.index[calendar.to_numpy(dtype=bool)]


def _read_back(frame: pandas.DataFrame, **read_arguments) -> pandas.DataFrame:
    """The frame as the legacy cell reads it from the csv file the lift writes it to, with the index as a column.

    The lift writes each fixture with `to_csv(index=True)` and the legacy cell reads the file; reading the same csv text
    back with the cell's own arguments reproduces what the cell holds, including the unnamed column the index becomes.
    """
    return pandas.read_csv(io.StringIO(frame.to_csv(index=True)), **read_arguments)


def _pack(data: dict, name: str, table: pandas.DataFrame | pandas.Series) -> None:
    """Add a Series or DataFrame to `data` as one variable per column on its own row dimension, as the lift packs it."""
    dimension = f"{name}__row"
    frame = table.to_frame() if isinstance(table, pandas.Series) else table
    frame = frame.reset_index(drop=True)
    for column in frame.columns:
        values = frame[column]
        kind = pandas.api.types.infer_dtype(values, skipna=True)
        if kind in ("datetime64", "datetime"):
            data[f"{name}__{column}"] = (dimension, pandas.to_datetime(values).to_numpy())
        elif kind in ("integer", "floating", "mixed-integer-float", "decimal"):
            data[f"{name}__{column}"] = (dimension, values.to_numpy(dtype=float))
        elif kind == "boolean":
            data[f"{name}__{column}"] = (dimension, values.to_numpy(dtype=bool))
        else:
            data[f"{name}__{column}"] = (dimension, values.astype(str).to_numpy())


def _pack_dated(data: dict, name: str, series: pandas.Series) -> None:
    """Add a series keyed by calendar days to `data`: the days as timestamps, its values, and its name."""
    data[f"{name}__date"] = (f"{name}__day", pandas.to_datetime(pandas.Index(series.index)).to_numpy())
    data[f"{name}__value"] = (f"{name}__day", series.to_numpy(dtype=str))
    data[f"{name}__name"] = ((), str(series.name))


def _figure_record(figure) -> dict:
    """What a figure holds, as the lift records it: the title, the bar heights and the tick labels of its one axes."""
    axes = figure.axes[0]
    return {
        "title": axes.get_title(),
        "bars": [float(bar.get_height()) for bar in axes.patches],
        "ticks": [tick.get_text() for tick in axes.get_xticklabels()],
    }


@registers(unit="_b2_event_selection.py:88-94")
def dates_with_data_function(part, inputs):
    """The calendar dates from the first to the last of a series, and whether each holds a row of it.

    The legacy function is the `pre_refactor` side of `product-calendar`, fetched through the dispatcher. It reads only
    the index of what it is given, so the series is passed as a one-column table and the column is named as the value
    column. Every component is this system's.
    """
    series = inputs["ora_dated_series"]
    calendar = _legacy_calendar(series.to_frame("reading"), ("reading",))
    return xarray.Dataset(
        {
            "date": ("date", numpy.asarray(calendar.index.to_numpy())),
            "valid": ("date", calendar.to_numpy(dtype=bool)),
        }
    )


@registers(unit="_b6_simulate_from_vincop.py:1-99")
def simulation_script_preamble(part, inputs):
    """The tables, series, dates and copulas the simulation script's preamble loads and builds, and its folders.

    This system computes the three covered-day lists and the combined valid-day index: the radar, gridded and 6-minute
    water-level adaptors deliver the three files, each source's covered days are the days its `pre_refactor`
    `product-calendar` marks covered (labelled `rain` or `wlevel` and named as the script names them), the rainfall day
    list is the union of the radar and gridded lists, and the valid days are those of the `pre_refactor`
    `joint-calendar` over radar, gridded and water level. The rainfall and water-level tables and the two rate series
    are the delivered products' values.

    Components another system computes, read from the inputs directly as the legacy cell reads them:
    the event tables split by type and the combined event series (combined-event-identification); the resampled
    water-level dataset, which the legacy cell reads back from its file, being the output of the water-level step
    change written by the rule of assembly-merge-manifest-and-rules; the three copulas (dependence-modelling); and the
    constants `alpha`, `random_seed`, `n_years_to_simulate`, the legacy generator's type and the folder asked for
    (the legacy simulation script).
    """
    import pyvinecopulib  # imported here: the vine library does its import-time reads outside the lift's audit hook

    radar = adapt_radar_rainfall(inputs["ora_mrms"], _identity(RADAR_FIXTURE_KEY, inputs["ora_mrms"]))
    gridded = adapt_gridded_rainfall(inputs["ora_aorc"], _identity(GRIDDED_FIXTURE_KEY, inputs["ora_aorc"]))
    water_level = adapt_water_level_6min(
        inputs["ora_wl_6min"], _identity(WATER_LEVEL_6MIN_FIXTURE_KEY, inputs["ora_wl_6min"])
    )
    radar_calendar = _legacy_calendar(radar.values, radar.declaration.value_columns)
    gridded_calendar = _legacy_calendar(gridded.values, gridded.declaration.value_columns)
    water_level_calendar = _legacy_calendar(water_level.values, water_level.declaration.value_columns)

    mrms_rain_dates = pandas.Series(data="rain", index=_covered_days(radar_calendar), name="mrms_rain_data")
    aorc_rain_dates = pandas.Series(data="rain", index=_covered_days(gridded_calendar), name="aorc_rain_data")
    idx_valid_rainfall = pandas.concat([mrms_rain_dates, aorc_rain_dates]).index.unique().sort_values()
    all_rain_dates = pandas.Series(data="rain", index=idx_valid_rainfall, name="all_rain_data")
    wlevel_dates = pandas.Series(data="wlevel", index=_covered_days(water_level_calendar), name="wlevel_data")
    joint = function_for(JOINT_CALENDAR_PAIR, PRE_REFACTOR)(
        {"radar": radar_calendar, "gridded": gridded_calendar}, water_level_calendar
    )
    idx_valid_dates = pandas.to_datetime(_covered_days(joint))
    df_valid_dates = pandas.concat([all_rain_dates, wlevel_dates], axis=1)

    events = _read_back(
        inputs["orb_combined_events"],
        parse_dates=["event_start", "event_end", "surge_peak_tstep", "precip_max_intensity_tstep"],
    )
    summaries = {
        "compound_events": events[events["event_type"] == "compound"],
        "rain_events": events[events["event_type"] == "rain"],
        "surge_events": events[events["event_type"] == "surge"],
    }
    data = {
        "n_years_to_simulate": ((), int(numpy.ceil(1.5 * 20))),
        "alpha": ((), 0.05),
        "random_seed": ((), 24),
        "generator_type": ((), type(numpy.random.RandomState(234)).__name__),
        "folders": ("folder", numpy.asarray(["<tmp>/sim/plots/|[('exist_ok', True), ('parents', True)]"], dtype=str)),
        "event_stat_keys": ("event_stat_key", numpy.asarray([], dtype=str)),
        "summary_keys": ("summary_key", numpy.asarray(sorted(summaries), dtype=str)),
    }
    _pack(data, "df_all_events_summary", events)
    _pack(data, "df_surge_events", summaries["surge_events"])
    _pack(data, "df_rain_events", summaries["rain_events"])
    _pack(data, "df_combo_events", summaries["compound_events"])
    _pack(data, "df_combined_tseries", _read_back(inputs["orb_combined_tseries"], parse_dates=["date_time"]))
    _pack(data, "df_rain_tseries", radar.values)
    _pack(data, "df_rainfall", radar.values)
    _pack(data, "df_6min_water_levels", water_level.values)
    _pack(data, "df_valid_dates", df_valid_dates)
    _pack(data, "s_mrms_rainfall_trgt_res_mm_per_hr", radar.values["rain_mean"].rename("mm_per_hr"))
    _pack(data, "s_aorc_rainfall_trgt_res_mm_per_hr", gridded.values["rain_mean"])
    for name, series in (
        ("mrms_rain_dates", mrms_rain_dates),
        ("aorc_rain_dates", aorc_rain_dates),
        ("all_rain_dates", all_rain_dates),
        ("wlevel_dates", wlevel_dates),
    ):
        _pack_dated(data, name, series)
    data["idx_valid_rainfall__index"] = (
        "idx_valid_rainfall__date",
        pandas.to_datetime(pandas.Index(idx_valid_rainfall)).to_numpy(),
    )
    data["idx_valid_dates__index"] = ("idx_valid_dates__date", numpy.asarray(idx_valid_dates.to_numpy()))
    dataset = inputs["orb_wlevel_resampled"]
    data["dataset__date_time"] = ("dataset__step", numpy.asarray(dataset["date_time"].to_numpy()))
    for name in dataset.data_vars:
        data[f"dataset__{name}"] = ("dataset__step", numpy.asarray(dataset[name].values, dtype=float))
    for key in summaries:
        copula = pyvinecopulib.Vinecop.from_json(str(inputs["orb_vinecop_json"][0]))
        data[f"copula__{key}__trunc_lvl"] = ((), int(copula.trunc_lvl))
        data[f"copula__{key}__dim"] = ((), int(copula.dim))
    return xarray.Dataset(data)


@registers(unit="_b6_simulate_from_vincop.py:356-376")
def rejected_periods_cell(part, inputs):
    """The valid-day series of each period that misses many days, and the figure and file name saved for each.

    `rejected_period_coverage` gives the periods and their valid-day series, `rejected_period_figure` the figures and
    their file names, which are saved under the folder the legacy cell names with the keywords it saves with. Every
    component is this system's.
    """
    valid_days = pandas.DatetimeIndex(pandas.to_datetime(inputs["orb_valid_dates"]))
    periods = rejected_period_coverage(inputs["orb_annual_counts"], valid_days)
    data = {"n_series": ((), len(periods)), "n_figures": ((), len(periods))}
    for number, period in enumerate(periods):
        series = period.valid_days
        data[f"series{number}__date"] = (f"series{number}__day", numpy.asarray(series.index.to_numpy()))
        data[f"series{number}__valid"] = (f"series{number}__day", series.to_numpy(dtype=bool))
        data[f"series{number}__name"] = ((), str(series.name))
        figure, file_name = rejected_period_figure(period)
        record = _figure_record(figure)
        tag = f"fig{number:02d}"
        data[f"{tag}__path"] = ((), f"{REJECTED_PERIOD_FIGURE_FOLDER}{file_name}")
        data[f"{tag}__kwargs"] = ((), LEGACY_SAVE_KEYWORDS)
        data[f"{tag}__title"] = ((), record["title"])
        data[f"{tag}__bars"] = (f"{tag}__bar", numpy.asarray(record["bars"], dtype=float))
        data[f"{tag}__ticks"] = (f"{tag}__tick", numpy.asarray(record["ticks"], dtype=str))
    return xarray.Dataset(data)


@registers(unit="_b6_simulate_from_vincop.py:377-383")
def rejected_periods_all_chart_cell(part, inputs):
    """The path, save keywords, title, bar heights and tick labels of the figure over every rejected period.

    The fixture holds one row per day of each period; each period becomes a `RejectedPeriod` whose valid days are its
    flagged rows, and `rejected_periods_all_figure` draws them. The figure reads only the valid days, so the missing-day
    count the period carries is the number of its days not flagged. Every component is this system's.
    """
    periods = []
    for _period, group in inputs["orb_rejected_valid_dates"].groupby("period", sort=True):
        valid_days = pandas.Series(
            group["valid"].to_numpy(dtype=bool),
            index=pandas.DatetimeIndex(pandas.to_datetime(group["date"])),
            name="valid_date",
        )
        periods.append(RejectedPeriod(valid_days.index[0], valid_days.index[-1], int((~valid_days).sum()), valid_days))
    figure, file_name = rejected_periods_all_figure(periods)
    record = _figure_record(figure)
    return xarray.Dataset(
        {
            "path": ((), f"{REJECTED_PERIOD_FIGURE_FOLDER}{file_name}"),
            "kwargs": ((), LEGACY_SAVE_KEYWORDS),
            "title": ((), record["title"]),
            "bars": ("bar", numpy.asarray(record["bars"], dtype=float)),
            "ticks": ("tick", numpy.asarray(record["ticks"], dtype=str)),
        }
    )


def _pack_timed(data: dict, name: str, table: pandas.DataFrame | pandas.Series) -> None:
    """Add a Series or DataFrame to `data` as one float variable per column on its own time-stamp dimension.

    The lift of the loading cell packs its series and tables this way: the time stamps as `{name}__index` and each
    column as `{name}__{column}`, a series being a table of one column named as the series is.
    """
    dimension = f"{name}__time"
    frame = table.to_frame() if isinstance(table, pandas.Series) else table
    data[f"{name}__index"] = (dimension, numpy.asarray(frame.index.to_numpy()))
    for column in frame.columns:
        data[f"{name}__{column}"] = (dimension, frame[column].to_numpy(dtype=float))


def _rate_and_depth_at_radar_step(
    rate: pandas.Series, operation: DeclaredOperation, identity: ProductIdentity
) -> tuple[pandas.Series, pandas.Series]:
    """A rate aligned to the radar step, named `mm_per_hr`, and the depth per step `rain_depth_per_step` gives for it.

    The rate is declared as a product at the operation's target step, so the depth is computed at the one site of that
    arithmetic.
    """
    rate = rate.rename("mm_per_hr")
    declaration = ProductDeclaration(
        identity=identity,
        step=operation.target_step,
        units={"mm_per_hr": "mm/h"},
        status_columns=(),
        time_zone="UTC",
        gap_representation=GapRepresentation.ABSENT_ROW,
    )
    return rate, rain_depth_per_step(DeliveredProduct(declaration, rate.to_frame()))


@registers(unit="_b2_event_selection.py:25-87")
def rainfall_and_water_level_loading_cell(part, inputs):
    """The rainfall series and water-level tables the loading cell builds from the five input files, and its time steps.

    The five adaptors deliver the files; the gauge adaptor takes the `pre_refactor` side of `gauge-missing-hour`, fetched
    through the dispatcher, so a marked hour is the zero the legacy cell makes of it. The two water-level files reach the
    radar step through A-1 and A-2, which take the `pre_refactor` side of `water-level-fill` as `fill`; the gridded file
    reaches it through A-3 and the gauge file through `to_record_units` and A-4, which takes the `pre_refactor` side of
    `gauge-end-pad` as `end_handler`. The depth per step of each rate is `rain_depth_per_step` of it. Every component is
    this system's.
    """
    radar = adapt_radar_rainfall(inputs["ora_mrms"], _identity(RADAR_FIXTURE_KEY, inputs["ora_mrms"]))
    gridded = adapt_gridded_rainfall(inputs["ora_aorc"], _identity(GRIDDED_FIXTURE_KEY, inputs["ora_aorc"]))
    gauge = adapt_gauge_rainfall(
        inputs["ora_hourly_ncei"],
        _identity(GAUGE_FIXTURE_KEY, inputs["ora_hourly_ncei"]),
        marker_handler=function_for(GAUGE_MISSING_HOUR_PAIR, PRE_REFACTOR),
    )
    water_level_6min = adapt_water_level_6min(
        inputs["ora_wl_6min"], _identity(WATER_LEVEL_6MIN_FIXTURE_KEY, inputs["ora_wl_6min"])
    )
    water_level_hourly = adapt_water_level_hourly(
        inputs["ora_wl_hourly"], _identity(WATER_LEVEL_HOURLY_FIXTURE_KEY, inputs["ora_wl_hourly"])
    )
    fill = function_for(WATER_LEVEL_FILL_PAIR, PRE_REFACTOR)
    end_handler = function_for(GAUGE_END_PAD_PAIR, PRE_REFACTOR)

    step_hours = radar.declaration.step / pandas.Timedelta(hours=1)
    gridded_operation, gauge_operation = OPERATIONS["A-3"], OPERATIONS["A-4"]
    aligned_step_hours = gridded_operation.target_step / pandas.Timedelta(hours=1)
    gridded_rate, gridded_depth = _rate_and_depth_at_radar_step(
        apply_operation(gridded_operation, to_record_units(gridded).values["rain_mean"]),
        gridded_operation,
        gridded.declaration.identity,
    )
    gauge_rate, gauge_depth = _rate_and_depth_at_radar_step(
        apply_operation(gauge_operation, to_record_units(gauge).values["HPCP"], end_handler=end_handler),
        gauge_operation,
        gauge.declaration.identity,
    )
    data = {}
    for name, series in (
        ("s_rainfall_ncei_hourly_in", gauge.values["HPCP"]),
        ("s_mrms_bias_corrected", radar.values["bias_corrected"]),
        ("s_mrms_rainfall_mm_per_hr", radar.values["rain_mean"].rename("mm_per_hr")),
        ("s_mrms_rainfall_mm", rain_depth_per_step(radar)),
        (
            "df_hrly_water_levels_mrms_res",
            apply_operation(OPERATIONS["A-1"], to_record_units(water_level_hourly).values, fill=fill),
        ),
        (
            "df_6min_water_levels_mrms_res",
            apply_operation(OPERATIONS["A-2"], to_record_units(water_level_6min).values, fill=fill),
        ),
        ("s_rainfall_ncei_hrly_mrms_res_mm_per_hr", gauge_rate),
        ("s_rainfall_ncei_hrly_mrms_res_mm", gauge_depth),
        ("s_aorc_rainfall_mm_per_hr", gridded_rate),
        ("s_aorc_rainfall_mm", gridded_depth),
    ):
        _pack_timed(data, name, series)
    data["tstep_mrms"] = ((), float(step_hours))
    data["og_tstep_aorc"] = ((), float(gridded.declaration.step / pandas.Timedelta(hours=1)))
    data["tstep_aorc"] = ((), float(aligned_step_hours))
    data["tstep_mrms_min"] = ((), float(step_hours * 60))
    data["tstep_aorc_min"] = ((), float(aligned_step_hours * 60))
    return xarray.Dataset(data)


@registers(unit="_utils.py:1990-2016")
def process_ncei_data(part, inputs):
    """The rate and depth series of the airport hourly precipitation on the radar step, with a year excluded and without.

    The gauge adaptor delivers the file, `to_record_units` puts it in millimetres per hour and UTC, and A-4 takes the
    `pre_refactor` side of `gauge-end-pad` as `end_handler` and drops the years it is given; the lift's input holds no
    marked hour. The depth per step is `rain_depth_per_step` of the rate. Every component is this system's.
    """
    frame = inputs["ou_ncei_hourly"]
    gauge = to_record_units(adapt_gauge_rainfall(frame, _identity(GAUGE_FIXTURE_KEY, frame)))
    end_handler = function_for(GAUGE_END_PAD_PAIR, PRE_REFACTOR)
    operation = OPERATIONS["A-4"]
    data = {}
    for case, exclude in (("included", []), ("excluded", [2014])):
        aligned = apply_operation(operation, gauge.values["HPCP"], end_handler=end_handler, years_to_exclude=exclude)
        rate, depth = _rate_and_depth_at_radar_step(aligned, operation, gauge.declaration.identity)
        for name, series in (("rate", rate), ("depth", depth)):
            data[f"{case}__{name}__index"] = (f"{case}__{name}__time", numpy.asarray(series.index.to_numpy()))
            data[f"{case}__{name}__values"] = (f"{case}__{name}__time", series.to_numpy(dtype=float))
            data[f"{case}__{name}__name"] = ((), str(series.name))
    return xarray.Dataset(data)


def _overlapped_spans(
    combined_series: pandas.DataFrame, preferred: pandas.DataFrame, source: str, added_source: str
) -> list[tuple[str, pandas.Timestamp, pandas.Timestamp]]:
    """The preferred events that a kept added event overlaps, as (source, first stamp, last stamp), in sorted order.

    Read from the combined series, which says which added events were kept, and from the inputs, which give the
    preferred events' original spans, so the key is a function of the callable's own inputs and outputs.
    """
    kept = []
    for _identifier, added_event in combined_series[combined_series["rain_data_source"] == added_source].groupby(
        "event_id"
    ):
        kept.append((added_event["date_time"].min(), added_event["date_time"].max()))
    spans = set()
    for _identifier, preferred_event in preferred.groupby("event_id"):
        if preferred_event["rain_data_source"].iloc[0] != source:
            continue
        first, last = preferred_event["date_time"].min(), preferred_event["date_time"].max()
        if any(first <= kept_last and last >= kept_first for kept_first, kept_last in kept):
            spans.add((source, first, last))
    return sorted(spans)


def _split_overlapped(series: pandas.DataFrame, summaries: pandas.DataFrame, spans: list) -> tuple:
    """The overlapped preferred event's rows of each table and the rest; a summary row is keyed by `event_start`."""
    in_series = numpy.zeros(len(series), dtype=bool)
    in_summaries = numpy.zeros(len(summaries), dtype=bool)
    for source, first, last in spans:
        in_series |= (
            (series["rain_data_source"] == source) & (series["date_time"] >= first) & (series["date_time"] <= last)
        )
        in_summaries |= (summaries["rain_data_source"] == source) & (summaries["event_start"] == first)
    return series[in_series], summaries[in_summaries], series[~in_series], summaries[~in_summaries]


def _renumbered_by_start(series: pandas.DataFrame, summaries: pandas.DataFrame) -> tuple:
    """`event_id` replaced by the event's rank by start time, the map taken from the series and applied to both tables."""
    starts = series.groupby("event_id")["date_time"].min().sort_values(kind="stable")
    ranks = {event_id: rank for rank, event_id in enumerate(starts.index)}
    unmapped = sorted(set(summaries["event_id"]) - set(ranks))
    if unmapped:
        raise ValueError(f"the summary rows carry event ids their time series do not: {unmapped}")
    return series.assign(event_id=series["event_id"].map(ranks)), summaries.assign(
        event_id=summaries["event_id"].map(ranks)
    )


def _priority_merge_cases(inputs) -> tuple[dict, pandas.DataFrame]:
    """The two merge cases packed as the lift packs them, and the full case's combined series.

    Each case merges a radar and a reanalysis event set through the `pre_refactor` side of `priority-merge`, fetched
    through the dispatcher, and splits each combined table into the overlapped radar event's rows and the rest, the
    rest's ids renumbered by start time.
    """
    merge = function_for(PRIORITY_MERGE_PAIR, PRE_REFACTOR)
    cases = {
        "full": ("oea_wl_mrms_tseries", "oea_wl_aorc_tseries", "oea_wl_mrms_summary", "oea_wl_aorc_summary"),
        "partial": (
            "oea_partial_tseries_mrms",
            "oea_partial_tseries_aorc",
            "oea_partial_summary_mrms",
            "oea_partial_summary_aorc",
        ),
    }
    data: dict = {}
    full_series = None
    for case in ("partial", "full"):
        series, added, summaries, added_summaries = (inputs[name] for name in cases[case])
        combined_series, combined_summaries = merge(
            [
                PrioritySource("mrms", summaries.copy(), series.copy()),
                PrioritySource("aorc", added_summaries.copy(), added.copy()),
            ]
        )
        spans = _overlapped_spans(combined_series, series, "mrms", "aorc")
        overlapped_series, overlapped_summaries, rest_series, rest_summaries = _split_overlapped(
            combined_series, combined_summaries, spans
        )
        rest_series, rest_summaries = _renumbered_by_start(rest_series, rest_summaries)
        _pack(data, f"{case}_tseries__overlapped", overlapped_series)
        _pack(data, f"{case}_summaries__overlapped", overlapped_summaries)
        _pack(data, f"{case}_tseries__rest", rest_series)
        _pack(data, f"{case}_summaries__rest", rest_summaries)
        if case == "full":
            full_series = combined_series
    return data, full_series


@registers(unit="_utils.py:2075-2153")
def combine_dataset_according_to_priority(part, inputs):
    """The combined event series and summaries of a full-window and a partial-overlap merge of radar and reanalysis events.

    The merge is the `pre_refactor` side of `priority-merge`, fetched through the dispatcher on a selection whose default
    side is `pre_refactor`, and each returned table is split and renumbered the way the unit's lift splits and
    renumbers it. Every component is this system's.
    """
    data, _full_series = _priority_merge_cases(inputs)
    return xarray.Dataset(data)


@registers(unit="_b3_event_analysis.py:135-220")
def data_source_priority_cell(part, inputs):
    """The same components as the priority combination function, and the full case's combined series on the time axis.

    The cell calls the function on the two cases and ends with the series of the full case indexed by time stamp, which
    the callable reproduces as the lift does. Every component is this system's.
    """
    data, full_series = _priority_merge_cases(inputs)
    axis = full_series.set_index(["date_time"]).to_xarray()
    data["axis__date_time"] = ("axis_row", numpy.asarray(axis["date_time"].to_numpy()))
    for name in axis.data_vars:
        values = axis[name].to_numpy()
        data[f"axis__{name}"] = ("axis_row", values.astype(float) if values.dtype.kind in "fiu" else values.astype(str))
    return xarray.Dataset(data)


# ---- the pooling licence's units ----

STATISTICS_PAIR = "combined-event-identification.event-statistics"
ALPHA = 0.05  # the legacy script's own level (`_b2_event_selection.py`, line 14)
FOLDER_REQUEST = repr(sorted({"parents": True, "exist_ok": True}.items()))  # what the legacy `Path.mkdir` was asked
NO_KEYWORDS = repr(sorted({}.items()))  # the keywords `plt.savefig(path)` is called with
SHOWN = ("<show>", "")  # a figure the legacy code showed and did not save: no path, no keywords
EVENT_STATISTIC_DURATION_HOURS = (1, 2, 4, 8, 16, 24)  # `lst_time_durations_h_to_analyze` of the legacy statistics cell
# The seed of every resample a value test draws: the draws only decide components those tests drop by name.
RESAMPLE_SEED = 1607439588


def _full_figure_record(figure) -> dict:
    """What a figure holds, as every lift of the licence units records it: super title, caption texts and, for each axes, its contents.

    An axes' bars are the (x, width, height) of its rectangles, its lines are each line's y data, and its legend, texts and
    tick labels are their texts.
    """
    suptitle = figure._suptitle.get_text() if figure._suptitle is not None else ""
    axes_records = []
    for axes in figure.axes:
        legend = axes.get_legend()
        axes_records.append(
            {
                "title": axes.get_title(),
                "xlabel": axes.get_xlabel(),
                "ylabel": axes.get_ylabel(),
                "ticks": [tick.get_text() for tick in axes.get_xticklabels()],
                "xlim": [float(value) for value in axes.get_xlim()],
                "bars": [
                    (float(bar.get_x()), float(bar.get_width()), float(bar.get_height()))
                    for bar in axes.patches
                    if isinstance(bar, Rectangle)
                ],
                "lines": [
                    [float(value) for value in numpy.asarray(line.get_ydata(), dtype=float)] for line in axes.lines
                ],
                "texts": [text.get_text() for text in axes.texts],
                "legend": [] if legend is None else [text.get_text() for text in legend.get_texts()],
            }
        )
    return {"suptitle": suptitle, "captions": [text.get_text() for text in figure.texts], "axes": axes_records}


def _save(saved: list, figure, path: str, keywords: str = NO_KEYWORDS) -> None:
    """Keep what `figure` holds under the path and keywords it is saved with, as the lifts keep a saved figure."""
    saved.append((path, keywords, _full_figure_record(figure)))


def _show(saved: list, figure) -> None:
    """Keep what `figure` holds as a shown figure."""
    saved.append((*SHOWN, _full_figure_record(figure)))


def _bar_heights(axes_record: dict) -> list[float]:
    """The heights of an axes' rectangles."""
    return [height for _x, _width, height in axes_record["bars"]]


def _comparison_figures(
    saved: list,
    folders: list,
    first: pandas.Series,
    second: pandas.Series,
    dataset_name: str,
    n_bootstrap: int,
    n_per_sample: int,
    *,
    bins: int = 30,
    include_kde: bool = True,
    directory: str | None = None,
    supplementary_text: str | None = None,
    prefix: str | None = None,
    bootstrap: bool = True,
) -> None:
    """The figures one legacy comparison of two distributions saves or shows, in its order, and the folder it asks for.

    With `bootstrap` the p-value figure comes first and the histogram second; a `directory` is where both are saved,
    named as the legacy comparison named them, and without one both are shown. The resamples draw from a generator
    seeded with `RESAMPLE_SEED`.
    """
    description = pair_description(first, second)
    pvalue_name, histogram_name = comparison_file_names(directory or "", dataset_name, description, prefix or "")
    if directory is not None:
        folders.append(f"{directory}|{FOLDER_REQUEST}")
    if bootstrap:
        comparison = compare_two_samples(
            first,
            second,
            n_bootstrap=n_bootstrap,
            n_per_sample=n_per_sample,
            alpha=ALPHA,
            rng=numpy.random.default_rng(RESAMPLE_SEED),
        )
        figure = pvalue_distribution_figure(
            comparison.draw_table(),
            ALPHA,
            title=two_sample_title(dataset_name, first, second, n_bootstrap, n_per_sample, supplementary_text),
        )
        if directory is not None:
            _save(saved, figure, pvalue_name)
        else:
            _show(saved, figure)
        full = comparison.full_table()
    else:
        full = two_sample_tests(first, second, alpha=ALPHA)
    figure = sample_comparison_figure(
        first, second, dataset_name, full, bins=bins, include_kde=include_kde, supplementary_text=supplementary_text
    )
    if directory is not None:
        _save(saved, figure, histogram_name)
    else:
        _show(saved, figure)


def _pack_comparison_figures(data: dict, saved: list) -> None:
    """The figures of a comparison unit's lift that never depend on the draw, then the draw-dependent components of a p-value figure.

    A figure of several panels is a p-value figure: the test names do not depend on the draw, the panel titles and bars do
    and are named with `draw`, which the test drops. Any other figure is a histogram, whose every component is kept.
    Each unit packs its own bars, because the units' lifts pack them in different shapes.
    """
    for number, (path, keywords, record) in enumerate(saved):
        tag = f"fig{number:02d}"
        axes = record["axes"]
        data[f"{tag}__path"] = ((), path)
        data[f"{tag}__kwargs"] = ((), keywords)
        data[f"{tag}__suptitle"] = ((), record["suptitle"])
        data[f"{tag}__n_axes"] = ((), len(axes))
        data[f"{tag}__xlabels"] = (f"{tag}__axis", numpy.asarray([a["xlabel"] for a in axes], dtype=str))
        data[f"{tag}__ylabels"] = (f"{tag}__axis", numpy.asarray([a["ylabel"] for a in axes], dtype=str))
        data[f"{tag}__xlims"] = ((f"{tag}__axis", "limit"), numpy.asarray([a["xlim"] for a in axes], dtype=float))


@registers(unit="_utils.py:922-990")
def pvalue_distribution_plot(part, inputs):
    """The saved and the shown figure of the bootstrapped p-values of each test: paths, titles, axis labels, x limits, bars and legend.

    `pvalue_distribution_figure` draws both figures from the lift's table of p-values, the first saved under the path the
    lift names with the title it gives, the second shown. Every component is this system's.
    """
    results = inputs["ou_monte_carlo_results"].copy()
    saved: list = []
    _save(saved, pvalue_distribution_figure(results, ALPHA, title="Comparison of tests"), "plots/pvalues.png")
    _show(saved, pvalue_distribution_figure(results, ALPHA))
    data = {"n_figures": ((), len(saved)), "n_tests": ((), int(results["Test"].nunique()))}
    for number, (path, keywords, record) in enumerate(saved):
        tag = f"fig{number:02d}"
        axes = record["axes"]
        data[f"{tag}__path"] = ((), path)
        data[f"{tag}__kwargs"] = ((), keywords)
        data[f"{tag}__suptitle"] = ((), record["suptitle"])
        data[f"{tag}__captions"] = (f"{tag}__caption", numpy.asarray(record["captions"], dtype=str))
        data[f"{tag}__titles"] = (f"{tag}__axis", numpy.asarray([a["title"] for a in axes], dtype=str))
        data[f"{tag}__labels"] = (
            f"{tag}__label",
            numpy.asarray([x for a in axes for x in (a["xlabel"], a["ylabel"])], dtype=str),
        )
        data[f"{tag}__xlims"] = ((f"{tag}__axis", "limit"), numpy.asarray([a["xlim"] for a in axes], dtype=float))
        data[f"{tag}__bars"] = (f"{tag}__bar", numpy.asarray([h for a in axes for h in _bar_heights(a)], dtype=float))
        data[f"{tag}__legend"] = (f"{tag}__entry", numpy.asarray([x for a in axes for x in a["legend"]], dtype=str))
    return xarray.Dataset(data)


@registers(unit="_utils.py:991-1055")
def two_distribution_comparison(part, inputs):
    """The figures and folders of two comparisons of two samples, or the row picks of the comparison's resamples.

    The value part runs the comparison the lift runs: one with its bootstrap saved under a folder, and one with the
    histogram alone, shown. The figures are `pvalue_distribution_figure` and `sample_comparison_figure`, the folder is the
    one the comparison would ask for, and the samples' means and medians are read from the inputs, as the lift reads them.
    What depends on the resamples' draws is packed in components named with `draw`.

    The draw-law part is the new resampling routine's picks: `resample_picks` for the number of draws the test asks,
    seeded from a generator built from the seed the test passes, as two arrays of row picks, one for each sample.
    """
    first, second = inputs["ou_two_samples_a"], inputs["ou_two_samples_b"]
    if part == "draw-law":
        per_resample = 100
        return resample_picks(
            numpy.random.default_rng(int(inputs["seed"])),
            len(first),
            len(second),
            int(inputs["draws"]) // per_resample,
            per_resample,
        )
    first, second = first.copy(), second.copy()
    saved: list = []
    folders: list = []
    _comparison_figures(
        saved,
        folders,
        first,
        second,
        "depth_mm",
        6,
        12,
        bins=10,
        directory="plots/compare/",
        supplementary_text="(threshold = 55.0mm)",
        prefix="threshold_55mm",
    )
    _comparison_figures(saved, folders, first, second, "depth_mm", 6, 12, bins=10, include_kde=False, bootstrap=False)
    data = {
        "n_figures": ((), len(saved)),
        "folders": ("folder", numpy.asarray(folders, dtype=str)),
        "first_mean": ((), float(first.mean())),
        "second_mean": ((), float(second.mean())),
        "first_median": ((), float(first.median())),
        "second_median": ((), float(second.median())),
    }
    _pack_comparison_figures(data, saved)
    for number, (_path, _keywords, record) in enumerate(saved):
        tag = f"fig{number:02d}"
        axes = record["axes"]
        if len(axes) > 1:
            data[f"{tag}__test_names"] = (
                f"{tag}__axis",
                numpy.asarray([a["title"].split("\n")[0] for a in axes], dtype=str),
            )
            data[f"{tag}__draw_titles"] = (f"{tag}__axis", numpy.asarray([a["title"] for a in axes], dtype=str))
            data[f"{tag}__draw_bars"] = (
                (f"{tag}__draw_axis", f"{tag}__draw_bar"),
                numpy.asarray(
                    [[position, height] for position, a in enumerate(axes) for height in _bar_heights(a)],
                    dtype=float,
                ).reshape(-1, 2),
            )
        else:
            data[f"{tag}__title"] = ((), axes[0]["title"])
            data[f"{tag}__bars"] = (f"{tag}__bar", numpy.asarray(_bar_heights(axes[0]), dtype=float))
    return xarray.Dataset(data)


@registers(unit="_utils.py:2017-2025")
def single_test_comparator(part, inputs):
    """The p-value and the verdict of two scipy two-sample tests, on differing samples, identical samples and a loose level.

    `two_sample_verdict` runs each test the lift names on the lift's samples. Every component is this system's.
    """
    first, second = inputs["ou_two_samples_a"].copy(), inputs["ou_two_samples_b"].copy()
    data = {}
    for name, x, y, alpha in (
        ("ranksums_differ", first, second, 0.05),
        ("cvm_differ", first, second, 0.05),
        ("ranksums_identical", first, first, 0.05),
        ("ranksums_loose", first, second, 0.99),
    ):
        test = stats.cramervonmises_2samp if name.startswith("cvm") else stats.ranksums
        p_value, verdict = two_sample_verdict(test, x, y, alpha)
        data[f"{name}__pvalue"] = ((), float(p_value))
        data[f"{name}__result"] = ((), str(verdict))
    return xarray.Dataset(data)


def _distribution_pair(saved: list, first: pandas.Series, second: pandas.Series, title: str, path: str | None) -> tuple:
    """The Cramer-von Mises and the rank-sum verdicts of two samples and, with a `path`, the figure the legacy chart saved there.

    The saved figure is kept with the keywords the legacy chart saved with. The verdicts are those of
    `two_sample_verdict` at the legacy level, which are the legacy function's two returns.
    """
    cvm = two_sample_verdict(stats.cramervonmises_2samp, first, second, ALPHA)
    ranksum = two_sample_verdict(stats.ranksums, first, second, ALPHA)
    if path is not None:
        _save(saved, distribution_pair_figure(first, second, title, cvm, ranksum), path, LEGACY_SAVE_KEYWORDS)
    return cvm[1], ranksum[1]


def _pack_pair_figures(data: dict, saved: list) -> None:
    """The figures of the pair-chart units' lifts: path, keywords, super title, captions and each panel's title."""
    for number, (path, keywords, record) in enumerate(saved):
        tag = f"fig{number:02d}"
        data[f"{tag}__path"] = ((), path)
        data[f"{tag}__kwargs"] = ((), keywords)
        data[f"{tag}__suptitle"] = ((), record["suptitle"])
        data[f"{tag}__captions"] = (f"{tag}__caption", numpy.asarray(record["captions"], dtype=str))
        data[f"{tag}__titles"] = (f"{tag}__axis", numpy.asarray([a["title"] for a in record["axes"]], dtype=str))


@registers(unit="_utils.py:2026-2059")
def two_sample_chart_function(part, inputs):
    """The two verdicts of the two-sample chart function and the data of the figure it saves.

    `two_sample_verdict` gives the verdicts of the Cramer-von Mises and rank-sum tests and `distribution_pair_figure` draws
    the chart, saved under the path the lift names with the keywords the legacy chart saved with; the second call asks for
    no chart and leaves none. Every component is this system's.
    """
    first, second = inputs["ou_two_samples_a"].copy(), inputs["ou_two_samples_b"].copy()
    saved: list = []
    data = {}
    for case, path in (("saved", "plots/distributions/mrms_vs_aorc_depth_mm.png"), ("open", None)):
        cvm_result, ranksum_result = _distribution_pair(saved, first, second, "Comparison of event totals", path)
        data[f"{case}__cmv_result"] = ((), str(cvm_result))
        data[f"{case}__ranksum_result"] = ((), str(ranksum_result))
    data["n_figures"] = ((), len(saved))
    _pack_pair_figures(data, saved)
    for number, (_path, _keywords, record) in enumerate(saved):
        data[f"fig{number:02d}__bars"] = (
            (f"fig{number:02d}__axis", f"fig{number:02d}__bar"),
            numpy.asarray([_bar_heights(a) for a in record["axes"]], dtype=float),
        )
    return xarray.Dataset(data)


@registers(unit="_b2_event_selection.py:393-405")
def mean_is_zero_function(part, inputs):
    """The verdict of the test whether a mean is zero, for a clear mean, no mean, and no mean at a looser level.

    `mean_is_zero_test` gives each verdict. Every component is this system's.
    """
    clear_mean = numpy.asarray([4, 5, 3, 6, 4, 5, 7, 4], dtype=float)
    no_mean = numpy.asarray([2, -3, 1, -1, 3, -2, 0, 1], dtype=float)
    return xarray.Dataset(
        {
            "clear_mean": ((), mean_is_zero_test(clear_mean, 0.05)[1]),
            "no_mean": ((), mean_is_zero_test(no_mean, 0.05)[1]),
            "no_mean_loose": ((), mean_is_zero_test(no_mean, 0.9)[1]),
        }
    )


def _mean_test_line(differences: numpy.ndarray, alpha: float) -> str:
    """The line the legacy test function printed for `differences`: its p-value and whether the mean differs from zero."""
    p_value, verdict = mean_is_zero_test(differences, alpha)
    if verdict == "reject":
        return f"The mean is significantly different from zero (reject H0). p-value = {p_value}"
    return f"The mean is not significantly different from zero (fail to reject H0). p-value = {p_value}"


@registers(unit="_b2_event_selection.py:386-392,406-411")
def annual_event_counts_cells(part, inputs):
    """The yearly event counts of three sources, the count differences of two pairs, and the lines the mean test printed.

    `annual_event_counts` counts each source's event start years and `annual_count_differences` differences them over
    the years both hold an event; the printed lines are the p-value and verdict `mean_is_zero_test` gives for each
    difference at the legacy level. Every component is this system's.
    """
    sources = {name: inputs[f"ora_events_{name}"] for name in ("mrms", "aorc", "ncei")}
    counts = {
        name: annual_event_counts(summary["rain_event_start"], f"{name}_counts") for name, summary in sources.items()
    }
    data = {}
    for name, series in counts.items():
        data[f"{name}_years"] = (f"{name}_year", numpy.asarray(series.index.to_numpy(), dtype=int))
        data[f"{name}_counts"] = (f"{name}_year", numpy.asarray(series.to_numpy(), dtype=int))
        data[f"{name}_series_name"] = ((), str(series.name))
    versus_aorc = annual_count_differences(counts["mrms"], counts["aorc"])
    versus_ncei = annual_count_differences(counts["mrms"], counts["ncei"])
    data["differences_mrms_vs_aorc"] = ("diff_aorc", numpy.asarray(versus_aorc, dtype=float))
    data["differences_mrms_vs_ncei"] = ("diff_ncei", numpy.asarray(versus_ncei, dtype=float))
    printed = [_mean_test_line(versus_aorc, ALPHA), _mean_test_line(versus_ncei, ALPHA)]
    data["printed"] = ("line", numpy.asarray(printed, dtype=str))
    return xarray.Dataset(data)


@registers(unit="_b2_event_selection.py:348-385")
def event_source_comparison_cell(part, inputs):
    """The eleven figures of the event-source comparison cell and the folders it asks for, split into what does and does not depend on the draw.

    The three charts of events per year are `annual_events_figure` of combined-event-identification, which owns that chart,
    saved under the cell's paths with the keywords the legacy chart saved with; the cell's rates are the events selected
    over the years of the series. The four comparisons are this system's: for each of two statistics, the mrms events
    against the gauge events and against the reanalysis events, each a figure of bootstrapped p-values and a histogram.
    """
    summaries = {name: inputs[f"ora_events_{name}"].copy() for name in ("mrms", "aorc", "ncei")}
    series = {name: inputs[f"ora_series_{name}"].copy() for name in summaries}
    directory = "plots/selected/"
    threshold = 55.0
    saved: list = []
    folders: list = []
    for name, title, stem in (
        ("mrms", "MRMS Events", "mrms"),
        ("aorc", "AORC Events", "aorc"),
        ("ncei", "NCEI Hourly Events", "ncei_hrly"),
    ):
        rate = len(summaries[name]) / len(series[name].index.year.unique())
        starts = summaries[name][[column for column in summaries[name].columns if "event_start" in column][0]]
        figure = annual_events_figure(starts, series[name], threshold, rate, title=title)
        _save(saved, figure, f"{directory}rain_event_nstorms_per_year_{stem}.png", LEGACY_SAVE_KEYWORDS)
    for dataset in ("max_1hr_mean_mm_per_hr", "depth_mm"):
        first = summaries["mrms"][dataset].rename("mrms")
        for source, name in (("ncei", "ncei_hrly"), ("aorc", "aorc")):
            second = summaries[source][dataset].rename(name)
            _comparison_figures(
                saved,
                folders,
                first,
                second,
                dataset,
                1000,
                len(summaries["mrms"]),
                directory=directory,
                supplementary_text=f"(threshold = {threshold}mm)",
                prefix=f"threshold_{threshold}mm",
            )
    data = {"folders": ("folder", numpy.asarray(folders, dtype=str)), "n_figures": ((), len(saved))}
    _pack_comparison_figures(data, saved)
    for number, (_path, _keywords, record) in enumerate(saved):
        tag = f"fig{number:02d}"
        data[f"{tag}__captions"] = (f"{tag}__caption", numpy.asarray(record["captions"], dtype=str))
        axes = record["axes"]
        if len(axes) > 1:
            data[f"{tag}__test_names"] = (
                f"{tag}__axis",
                numpy.asarray([a["title"].split("\n")[0] for a in axes], dtype=str),
            )
            data[f"{tag}__draw_titles"] = (f"{tag}__axis", numpy.asarray([a["title"] for a in axes], dtype=str))
            data[f"{tag}__draw_bars"] = (
                (f"{tag}__draw_bar", "bar_field"),
                numpy.asarray([bar for a in axes for bar in a["bars"]], dtype=float).reshape(-1, 3),
            )
        else:
            only = axes[0]
            data[f"{tag}__title"] = ((), only["title"])
            data[f"{tag}__ticks"] = (f"{tag}__tick", numpy.asarray(only["ticks"], dtype=str))
            data[f"{tag}__bars"] = (
                (f"{tag}__bar", "bar_field"),
                numpy.asarray(only["bars"], dtype=float).reshape(-1, 3),
            )
            data[f"{tag}__lines"] = (
                (f"{tag}__line", f"{tag}__point"),
                numpy.asarray(only["lines"], dtype=float).reshape(len(only["lines"]), -1)
                if only["lines"]
                else numpy.zeros((0, 0)),
            )
            data[f"{tag}__texts"] = (f"{tag}__text", numpy.asarray(only["texts"], dtype=str))
            data[f"{tag}__legend"] = (f"{tag}__entry", numpy.asarray(only["legend"], dtype=str))
    return xarray.Dataset(data)


def _pack_table(data: dict, name: str, table: pandas.DataFrame) -> None:
    """Add a table to `data` as one variable per column on its own row dimension, its index first; dates stay dates, numbers numbers, anything else text."""
    dimension = f"{name}__row"
    table = table.reset_index()
    for column in table.columns:
        values = table[column]
        kind = pandas.api.types.infer_dtype(values, skipna=True)
        if kind in ("datetime64", "datetime"):
            data[f"{name}__{column}"] = (dimension, pandas.to_datetime(values).to_numpy())
        elif kind in ("integer", "floating", "mixed-integer-float", "decimal"):
            data[f"{name}__{column}"] = (dimension, values.to_numpy(dtype=float))
        elif kind == "boolean":
            data[f"{name}__{column}"] = (dimension, values.to_numpy(dtype=bool))
        else:
            data[f"{name}__{column}"] = (dimension, values.astype(str).to_numpy())


@registers(unit="_b3_event_analysis.py:228-261,270-296")
def event_statistics_comparison_cells(part, inputs):
    """The statistics tables of three sources, the fourteen figures of their comparison and the lines the cells printed.

    The per-event rain statistics tables are combined-event-identification's: the pre-refactor side of its statistics
    pair, fetched through the dispatcher, over the durations the legacy cell analysed. The comparisons are this system's:
    `two_sample_verdict` for the verdicts and `distribution_pair_figure` for each chart, saved under the paths the cells
    name with the keywords the legacy chart saved with. The line a cell printed when both tests reject is written as the
    legacy cell wrote it.
    """
    statistics = function_for(STATISTICS_PAIR, PRE_REFACTOR)
    durations = tuple(pandas.Timedelta(hours=hours) for hours in EVENT_STATISTIC_DURATION_HOURS)
    summaries = {name: inputs[f"oea_summary_{name}"].copy() for name in ("mrms", "aorc", "ncei")}
    tables = {}
    for name in ("mrms", "aorc", "ncei"):
        series = inputs[f"oea_tseries_{name}"].copy().dropna().drop(columns=["rain_data_source"])
        tables[name] = _statistics_table(
            statistics(series, None, durations, variable="rain", aggregation="mean"), "mm_per_hr", "mean", "event_id"
        )
    directory = "plots/distributions/"
    saved: list = []
    printed: list[str] = []
    first = summaries["mrms"]["depth_mm"].rename("mrms_depth_mm")
    for source, stem in (("ncei", "ncei_hrly"), ("aorc", "aorc")):
        second = summaries[source]["depth_mm"].rename(f"{stem}_depth_mm")
        _distribution_pair(
            saved, first, second, "Comparison of event totals", f"{directory}mrms_vs_{stem}_depth_mm.png"
        )
    for hours in EVENT_STATISTIC_DURATION_HOURS:
        stat = f"max_{hours}hr_mean_mm_per_hr"
        title = f"Comparison of {stat}"
        first = tables["mrms"][stat].dropna().rename(f"mrms_{stat}")
        for source, stem, label in (("ncei", "ncei_hrly", "NCEI"), ("aorc", "aorc", "AORC")):
            second = tables[source][stat].dropna().rename(f"{stem}_{stat}")
            cvm_result, ranksum_result = _distribution_pair(saved, first, second, title, None)
            if cvm_result == ranksum_result and cvm_result == "reject":
                printed.append(
                    f"According to both the cmv and ranksum tests, {stat} in {label} and MRMS do not come from the same distribution"
                )
            _distribution_pair(saved, first, second, title, f"{directory}mrms_vs_{stem}_{stat}.png")
    data = {"printed": ("line", numpy.asarray(printed, dtype=str)), "n_figures": ((), len(saved))}
    for name, table_name in (("mrms", "mrms"), ("aorc", "aorc"), ("ncei", "ncei_hrly")):
        _pack_table(data, f"stats_{table_name}", tables[name])
    _pack_pair_figures(data, saved)
    for number, (_path, _keywords, record) in enumerate(saved):
        data[f"fig{number:02d}__bars"] = (
            f"fig{number:02d}__bar",
            numpy.asarray([value for a in record["axes"] for bar in a["bars"] for value in bar], dtype=float),
        )
    return xarray.Dataset(data)
