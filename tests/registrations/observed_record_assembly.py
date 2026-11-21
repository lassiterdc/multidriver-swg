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

from multidriver_swg.dispatch import SideSelection, function_for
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
from multidriver_swg.observed_record_assembly.source_inputs import (
    DeliveredProduct,
    GapRepresentation,
    ProductDeclaration,
    ProductIdentity,
)
from multidriver_swg.run_configuration.path_resolver import PathKey
from tests.correspondence.binding import registers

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
