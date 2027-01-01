"""The new side of the legacy units that event-occurrence-modelling registers, called by the equivalence tests.

Each function below is the registered callable of one unit: `callable(part, inputs)`, where `inputs` holds the fixtures
the unit's lift reads. A callable produces the components of the unit's output that this system computes by calling this
system's functions, packed the way the unit's lift packs them. A callable that needs a pair's `pre_refactor` side fetches
it through `multidriver_swg.dispatch.function_for` with a selection whose default side is `pre_refactor`, because the
equivalence tests compare the pre-refactor run, and calls every other function of the system directly.

The count units reach the pair `event-occurrence-modelling.simulated-counts` through its `pre_refactor` side, which
draws the legacy 1.5 times the years under the legacy seed; the draw-law part of the bootstrap unit reaches the
`current` side's resampling route, whose generator the test's seed builds. The figure units are single implementations:
`count_histograms` returns the bars of the figure and the callables below add the layout the legacy function fixes
(its panels' labels, colours, size, texts and caption) and pack both the way the lifts pack a drawn figure.

The candidate-supply units reach the pair `event-occurrence-modelling.candidate-keep` and the pair
`event-occurrence-modelling.event-numbering` through their `pre_refactor` sides: the sampling cell keeps its draws through
the legacy filters and samples them with the legacy unseeded `.sample`, in law and not in value, and the distribution cell
numbers its events with the legacy single counter. The comparison figure is packed from `event_statistics_comparison`.
"""

from __future__ import annotations

import textwrap

import numpy
import pandas
import xarray

from multidriver_swg.dispatch import SideSelection, function_for
from multidriver_swg.event_occurrence_modelling import (
    OccurrenceRecord,
    count_histograms,
    event_statistics_comparison,
    monthly_occurrence,
    observed_record,
    resample_record_years,
    rolling_occurrence_counts,
    threshold_problems,
    type_shares,
)
from tests.correspondence.binding import registers

EVENT_RATE_PAIR = "event-occurrence-modelling.event-rate"
SIMULATED_COUNTS_PAIR = "event-occurrence-modelling.simulated-counts"
NUMBERING_PAIR = "event-occurrence-modelling.event-numbering"
CANDIDATE_KEEP_PAIR = "event-occurrence-modelling.candidate-keep"
LEGACY_TYPES = ("surge", "rain", "compound")  # the order the legacy cell visits the types in
SERIES = ("Observed", "Simulated")  # the order the comparison figure draws its two samples in
# The thresholds of the comparison cell (`rain_event_threshold`, `surge_event_threshold`). A lift imports nothing of this
# checkout, so its declaration states them again; the equivalence test is what holds the two statements together.
RAIN_EVENT_THRESHOLD = 40.0
SURGE_EVENT_THRESHOLD = 2.5
PRE_REFACTOR = SideSelection(default_side="pre_refactor")  # the equivalence tests compare the pre-refactor run
NO_LIMIT = 367  # a record year has fewer uncovered days than this, so a limit of it keeps every year
FITTING_LIMIT = 10  # the legacy cell keeps the years with fewer than ten missing days
PLOT_FOLDER = "plots/"
SAVE_KWARGS = repr(sorted({"bbox_inches": "tight"}.items()))  # the keyword arguments of every legacy `savefig`
PIE_FILES = {
    "ncei": "pie_frac_surge_rain_and_combo_6min_wlevel_and_ncei.png",
    "mrms": "pie_frac_surge_rain_and_combo_6min_wlevel_and_mrms.png",
    "aorc": "pie_frac_surge_rain_and_combo_6min_wlevel_and_aorc.png",
}
MONTHLY_FILE = "event_occurance_counts_by_month.png"
MONTH_TITLES = {"compound": "Compound Events", "surge": "Surge Events", "rain": "Rain Events"}

# The known rates, the years configured and the years drawn of the Poisson-draw lift. A lift imports nothing of this
# checkout, so its declaration states them again; the equivalence test is what holds the two statements together.
POISSON_DRAW_RATES = (("compound", 0.5), ("rain", 2.5), ("surge", 1.5))
POISSON_DRAW_OBSERVED_YEARS = 20
POISSON_DRAW_CONFIGURED_YEARS = 20

# The bootstrap cell's configured years (`n_years_of_weather_to_generate`) and its bootstrapped table's caption.
BOOTSTRAP_CONFIGURED_YEARS = 20
BOOTSTRAP_PLOT_PATH = f"plots/event_occurences_simulated_{BOOTSTRAP_CONFIGURED_YEARS}yrs.png"

# The legacy histogram's layout: what each panel is titled and labelled, the colour of each series, the figure's size
# and the position and size of the text it writes.
PANEL_LABELS = {
    "any": ("any", "", "density"),
    "rain": ("rain", "", "count"),
    "surge": ("surge", "Annual event occurances", ""),
    "compound": ("compound", "", ""),
}
SERIES_COLOURS = {"Simulated": "#0000ff", "Observed": "#008000"}
FIGURE_SIZE = (12.0, 8.0, 250.0)  # inches wide, inches high, dots per inch
NOTE_POSITION = [0.97, 0.97]
NOTE_FONT_SIZES = {"any": 10.0, "rain": 9.0, "surge": 9.0, "compound": 9.0}
CAPTION_FONT_SIZE = 12.0
HISTOGRAM_CAPTION = "Simulated and observed annual event occurrences for the invented record."


def _observed_record(counts: pandas.DataFrame, covered_days: int | None = None) -> OccurrenceRecord:
    """An observed record of the frame's rows, carrying only the columns the count units read and the covered days they are given."""
    return OccurrenceRecord("observed", pandas.DataFrame(counts), len(counts), covered_days=covered_days)


@registers(unit="_b6_simulate_from_vincop.py:384-392")
def poisson_rate_function(part, inputs):
    """The estimated rate of each of the three event types, through the `pre_refactor` side of the `event-rate` pair.

    The fixture's annual counts become the rows of an observed record (only its counts, which the rate reads) and the
    days of the fixture's valid-date table that hold every column become its covered days, as the lift passes them. The
    legacy function's name for each type is the type's own column.
    """
    counts = inputs["sim_counts"].reset_index(drop=True).rename(columns={"compound": "combined"})
    covered_days = len(inputs["sim_valid_dates"].dropna())
    record = _observed_record(counts, covered_days)
    legacy_rate = function_for(EVENT_RATE_PAIR, PRE_REFACTOR)
    return xarray.Dataset(
        {
            kind: ((), float(legacy_rate(record, "combined" if kind == "compound" else kind)))
            for kind in ("compound", "rain", "surge")
        }
    )


@registers(unit="_b6_simulate_from_vincop.py:393-398")
def poisson_draw_function(part, inputs):
    """The counts drawn for each of three known rates, through the Poisson route of the `pre_refactor` side of the `simulated-counts` pair.

    The legacy function takes the rate as an argument, so its new side is the route that reads the rate from a record:
    an observed record of one row whose totals over `POISSON_DRAW_OBSERVED_YEARS` years of 365 covered days each give
    exactly the known rates, drawn for 1.5 times `POISSON_DRAW_CONFIGURED_YEARS` years under the pair's literal seed,
    which the `seed` fixture states again.
    """
    totals = {
        "combined" if kind == "compound" else kind: round(rate * POISSON_DRAW_OBSERVED_YEARS)
        for kind, rate in POISSON_DRAW_RATES
    }
    frame = pandas.DataFrame([{**totals, "any": sum(totals.values())}])
    record = _observed_record(frame, 365 * POISSON_DRAW_OBSERVED_YEARS)
    legacy_counts = function_for(SIMULATED_COUNTS_PAIR, PRE_REFACTOR)
    simulated = legacy_counts(record, POISSON_DRAW_CONFIGURED_YEARS, "independent_poisson")
    return xarray.Dataset(
        {
            kind: (
                f"{kind}__year",
                simulated.counts["combined" if kind == "compound" else kind].to_numpy(),
            )
            for kind, _ in POISSON_DRAW_RATES
        }
    )


@registers(unit="_b6_simulate_from_vincop.py:399-455")
def poisson_rates_cell(part, inputs):
    """The three Poisson rates the cell leaves, each read through the `pre_refactor` side of the `event-rate` pair."""
    rates = poisson_rate_function(part, inputs)
    return xarray.Dataset({f"lbda_{kind}": ((), float(rates[kind])) for kind in ("compound", "rain", "surge")})


@registers(unit="_b6_simulate_from_vincop.py:479-488")
def bootstrap_cell(part, inputs):
    """The sampled counts, the counts written and the chart the bootstrap cell leaves; the draw-law part returns the positions drawn.

    The value part runs the `pre_refactor` side of the `simulated-counts` pair on the resampling route: the legacy
    seed over 1.5 times the configured years. The chart is the data `count_histograms` returns for the first
    configured years against the observed table, with the sample-size note and the caption the cell writes.
    The draw-law part draws `inputs["draws"]` years from the `current` side's resampling route under a generator built
    from `inputs["seed"]` and returns the position of the observed row each year was drawn from.
    """
    observed = _observed_record(inputs["sim_observed_occurrences"].rename(columns={"compound": "combined"}))
    if part == "draw-law":
        generator = numpy.random.default_rng(inputs["seed"])
        simulated = resample_record_years(observed, inputs["draws"], generator)
        return simulated.counts["source_year"].to_numpy(dtype=int)
    legacy_counts = function_for(SIMULATED_COUNTS_PAIR, PRE_REFACTOR)
    simulated = legacy_counts(observed, BOOTSTRAP_CONFIGURED_YEARS, "resample_record_years")
    table = (
        simulated.counts[["any", "rain", "surge", "combined"]]
        .rename(columns={"combined": "compound"})
        .reset_index(drop=True)
    )
    table.index.name = "year"
    chart = count_histograms(simulated.counts.iloc[0:BOOTSTRAP_CONFIGURED_YEARS, :], observed.counts)
    chart["panel"] = chart["panel"].replace({"combined": "compound"})
    caption = (
        f"n={BOOTSTRAP_CONFIGURED_YEARS} years of event occurences simulated by sampling with replacement "
        f"{len(observed.counts)} continuous 365-day event counts"
    )
    data = {}
    data.update(_pack("sampled", table))
    data.update(_pack("written", table.iloc[0:BOOTSTRAP_CONFIGURED_YEARS, :]))
    data.update(_figure_without_layout("fig0", chart, BOOTSTRAP_PLOT_PATH, SAVE_KWARGS, caption))
    return xarray.Dataset(data)


@registers(unit="_utils.py:467-573")
def occurrence_histograms(part, inputs):
    """The data the simulated-against-observed occurrence histograms draw, in the three output modes of the legacy function.

    The lift calls the function saved with no note and no caption, saved with both, and shown; the bars are those of
    one `count_histograms` frame and the layout is the function's own, so each figure is packed from the frame and the
    mode's own note, caption, path and keyword arguments.
    """
    chart = count_histograms(
        inputs["sim_occurrences"].rename(columns={"compound": "combined"}),
        inputs["sim_observed_occurrences"].rename(columns={"compound": "combined"}),
    )
    chart["panel"] = chart["panel"].replace({"combined": "compound"})
    calls = (
        ("save", "plots/occurrences_plain.png", SAVE_KWARGS, None, False),
        ("save", "plots/occurrences_counted.png", SAVE_KWARGS, HISTOGRAM_CAPTION, True),
        ("show", "", "", None, False),
    )
    data = {}
    for number, (mode, path, kwargs, caption, counted) in enumerate(calls):
        data.update(_figure_with_layout(f"fig{number}", chart, mode, path, kwargs, caption, counted))
    return xarray.Dataset(data)


def _pack(prefix, frame):
    """One variable per column (and index level) of `frame`, named for the output, on a row dimension of its own."""
    flat = frame.reset_index()
    return {
        f"{prefix}__{column}": (
            f"{prefix}__row",
            numpy.asarray(flat[column].astype(str).tolist(), dtype=str)
            if flat[column].dtype == object
            else flat[column].to_numpy(),
        )
        for column in flat.columns
    }


def _note(chart, panel):
    """The sample-size note a panel carries: the observed years and events the frame states for it."""
    rows = chart[chart["panel"] == panel].iloc[0]
    return f"n 365-day\nobservations = {int(rows['observed_years'])}\nn obs. events = {int(rows['observed_events'])}"


def _bars(chart, panel):
    """The bars of a panel in the order drawn, each as left edge, width and height."""
    rows = chart[chart["panel"] == panel]
    return rows[["left", "width", "height"]].to_numpy(dtype=float).reshape(-1, 3)


def _wrapped(caption):
    """The caption as the legacy function writes it: wrapped at 120 characters and joined by line breaks."""
    return "\n".join(textwrap.wrap(caption, width=120))


def _figure_without_layout(prefix, chart, path, kwargs, caption):
    """The components of a saved figure as the bootstrap lift packs one: path, keyword arguments, caption, and each panel's bars, lines, note and labels."""
    data = {
        f"{prefix}__path": ((), path),
        f"{prefix}__kwargs": ((), kwargs),
        f"{prefix}__captions": (f"{prefix}__caption", numpy.asarray([_wrapped(caption)], dtype=str)),
    }
    for index, panel in enumerate(PANEL_LABELS):
        name = f"{prefix}__ax{index}"
        data[f"{name}__bars"] = ((f"{name}__bar", "bar_field"), _bars(chart, panel))
        data[f"{name}__lines"] = (f"{name}__line", numpy.asarray([], dtype=float))
        data[f"{name}__texts"] = (f"{name}__text", numpy.asarray([_note(chart, panel)], dtype=str))
        data[f"{name}__labels"] = (f"{name}__label", numpy.asarray(PANEL_LABELS[panel], dtype=str))
    return data


def _figure_with_layout(prefix, chart, mode, path, kwargs, caption, counted):
    """The components of one figure as the histogram lift packs it: mode, path, keyword arguments, size, caption, and each panel's bars, colours, limits, notes, labels and legend."""
    captions = []
    if caption is not None:
        wrapped = _wrapped(caption)
        captions.append(f"{wrapped}|{[0.05, -0.02 * len(wrapped.split(chr(10)))]}|{CAPTION_FONT_SIZE}")
    data = {
        f"{prefix}__mode": ((), mode),
        f"{prefix}__path": ((), path),
        f"{prefix}__kwargs": ((), kwargs),
        f"{prefix}__size": (f"{prefix}__size_field", numpy.asarray(FIGURE_SIZE, dtype=float)),
        f"{prefix}__captions": (f"{prefix}__caption", numpy.asarray(captions, dtype=str)),
    }
    for index, panel in enumerate(PANEL_LABELS):
        name = f"{prefix}__ax{index}"
        rows = chart[chart["panel"] == panel]
        notes = [f"{_note(chart, panel)}|{NOTE_POSITION}|{NOTE_FONT_SIZES[panel]}|right|top"] if counted else []
        data[f"{name}__bars"] = ((f"{name}__bar", "bar_field"), _bars(chart, panel))
        data[f"{name}__colours"] = (
            f"{name}__bar",
            numpy.asarray([SERIES_COLOURS[series] for series in rows["series"]], dtype=str),
        )
        data[f"{name}__xlim"] = (
            f"{name}__limit",
            numpy.asarray([rows["x_min"].iloc[0], rows["x_max"].iloc[0]], dtype=float),
        )
        data[f"{name}__texts"] = (f"{name}__text", numpy.asarray(notes, dtype=str))
        data[f"{name}__labels"] = (f"{name}__label", numpy.asarray(PANEL_LABELS[panel], dtype=str))
        data[f"{name}__legend"] = (
            f"{name}__legend_entry",
            numpy.asarray(list(SERIES_COLOURS) if panel == "any" else [], dtype=str),
        )
    return data


def _calendar(valid_dates, first_day):
    """The record-year calendar of the legacy day table: covered where both columns hold data, from `first_day` on."""
    rainfall = valid_dates["all_rain_data"].notna()
    water_level = valid_dates["wlevel_data"].notna()
    calendar = pandas.DataFrame({"covered": rainfall & water_level, "rainfall": rainfall, "water_level": water_level})
    return calendar.loc[first_day:]


def _legacy_start(valid_dates, year_start):
    """The first day of the legacy function's first group: the year start in the year of the first day with both data."""
    return pandas.Timestamp(f"{valid_dates.dropna().index.min().year}-{year_start}")


def _legacy_table(everything, kept, last_day):
    """The legacy yearly count table of the record `kept`, its groups numbered as the years of the record `everything`.

    The legacy table is indexed by `group`, which counts the years from the first; its missing-day counts for rainfall
    and water level are floats because the legacy function fills them row by row. For a group that runs past `last_day`,
    the calendar's last day, the legacy function counts each day after it twice (once as a day the calendar lacks and
    once more as an additional missing day), so the adaptor adds them again; `uncovered_days` counts each once, as the
    legacy `n_missing` does.
    """
    counts = kept.counts
    first_year = everything.counts["first_day"].dt.year.iloc[0]
    begin = counts["first_day"].reset_index(drop=True)
    ends = [pandas.Timestamp(day.year + 1, day.month, day.day) - pandas.Timedelta(days=1) for day in begin]
    beyond = numpy.asarray([max(0, (end - last_day).days) for end in ends], dtype=float)
    return pandas.DataFrame(
        {
            "rain": counts["rain"].to_numpy(),
            "surge": counts["surge"].to_numpy(),
            "compound": counts["combined"].to_numpy(),
            "begin_date": begin.to_numpy(),
            "end_date": ends,
            "any": counts["any"].to_numpy(),
            "n_missing": counts["uncovered_days"].to_numpy(),
            "n_missing_rain": counts["uncovered_rainfall_days"].to_numpy(dtype=float) + beyond,
            "n_missing_wlevel": counts["uncovered_water_level_days"].to_numpy(dtype=float) + beyond,
        },
        index=pandas.Index((begin.dt.year - first_year).to_numpy(dtype="int64"), name="group"),
    )


def _yearly_tables(inputs, year_start):
    """The legacy tables of every group and of the groups kept for fitting, both from `observed_record`."""
    valid_dates = inputs["sim_valid_dates"]
    calendar = _calendar(valid_dates, _legacy_start(valid_dates, year_start))
    events = inputs["sim_events"].assign(event_type=lambda frame: frame["event_type"].replace({"compound": "combined"}))
    everything = observed_record(calendar, events, year_start, NO_LIMIT)
    fitting = observed_record(calendar, events, year_start, FITTING_LIMIT)
    last_day = calendar.index.max()
    return _legacy_table(everything, everything, last_day), _legacy_table(everything, fitting, last_day)


@registers(unit="_b2_event_selection.py:95-108")
def occurrence_count_function(part, inputs):
    """The events starting in each full rolling window, for the rain starts and for the surge starts."""
    data = {}
    calls = (("rain_event_start", inputs["occ_rain_events"]), ("surge_event_start", inputs["occ_surge_events"]))
    for column, events in calls:
        frame = rolling_occurrence_counts(inputs["occ_valid_dates"].copy(), events.copy(), column)
        frame = frame.reset_index(names="date")
        for name in frame.columns:
            data[f"{column}__{name}"] = (f"{column}__row", frame[name].to_numpy())
    return xarray.Dataset(data)


@registers(unit="_b3_event_analysis.py:98-134")
def event_type_pie_charts(part, inputs):
    """The data of the three event-type pie charts, the gauge table's source column and the counts the cell leaves.

    The figures are numbered in the order the legacy cell saves them: the gauge-and-water-level table, the MRMS one,
    then the AORC one. The wedges run from angle 0 in the order of `type_shares`, and each caption states how many of
    the events are combined. The source column and the counts are the gauge-and-water-level table's.
    """
    summaries = {
        "ncei": inputs["pie_ncei_summary"],
        "mrms": inputs["pie_mrms_summary"],
        "aorc": inputs["pie_aorc_summary"],
    }
    data = {}
    for number, (source, summary) in enumerate(summaries.items()):
        shares = type_shares(summary)
        total = int(shares["count"].sum())
        combined = int(shares.loc[shares["event_type"] == "compound", "count"].sum())
        ends = numpy.cumsum(shares["share"].to_numpy()) * 360.0
        starts = numpy.concatenate([[0.0], ends[:-1]])
        prefix = f"pie{number}"
        caption = f"{combined}/{total} ({combined / total * 100:.1f}%) of events exceed both the rainfall and surge thresholds"
        data[f"{prefix}__path"] = ((), f"{PLOT_FOLDER}{PIE_FILES[source]}")
        data[f"{prefix}__kwargs"] = ((), SAVE_KWARGS)
        data[f"{prefix}__wedges"] = ((f"{prefix}__wedge", "angle"), numpy.column_stack([starts, ends]))
        data[f"{prefix}__labels"] = (f"{prefix}__label", numpy.asarray(shares["event_type"].tolist(), dtype=str))
        data[f"{prefix}__ylabel"] = ((), "")
        data[f"{prefix}__captions"] = (f"{prefix}__caption", numpy.asarray([caption], dtype=str))
        if source == "ncei":
            gauge_source = summary["rain_data_source"] + "_and_" + summary["wlevel_data_source"]
            data["ncei_data_source"] = ("ncei_row", numpy.asarray(gauge_source.astype(str).tolist(), dtype=str))
        if source == "aorc":  # the legacy cell leaves the counts of the table it counts last
            data["n_valid_events"] = ((), total)
            data["n_compound"] = ((), combined)
            data["frac_overlapping"] = ((), combined / total)
    return xarray.Dataset(data)


@registers(unit="_b6_simulate_from_vincop.py:100-216")
def yearly_event_tables(part, inputs):
    """The yearly count table of every group for a calendar-year start and for a mid-year start.

    The legacy function starts its groups at the year start in the year of the first day with data in both columns, so the
    calendar is cut there; a day the calendar lacks counts as missing, as the legacy function counts it.
    """
    data = {}
    for prefix, year_start in (("calendar", "01-01"), ("midyear", "07-01")):
        everything, _ = _yearly_tables(inputs, year_start)
        data.update(_pack(prefix, everything))
    return xarray.Dataset(data)


@registers(unit="_b6_simulate_from_vincop.py:217-233")
def observed_count_cell(part, inputs):
    """The yearly counts, the counts of the years kept for fitting, the occurrence table and the valid dates."""
    everything, fitting = _yearly_tables(inputs, "01-01")
    data = _pack("df_obs_annual_event_counts", everything)
    data.update(_pack("df_obs_annual_event_counts_for_fitting", fitting))
    data.update(_pack("df_occurences_obs", fitting.loc[:, ["any", "rain", "surge", "compound"]]))
    dates = inputs["sim_valid_dates"].dropna().index.normalize()
    data["idx_valid_dates"] = ("date", numpy.asarray([str(day.date()) for day in dates], dtype=str))
    return xarray.Dataset(data)


@registers(unit="_b6_simulate_from_vincop.py:456-478")
def monthly_event_chart(part, inputs):
    """The data the monthly event-count chart draws: one bar chart per type, titled and labelled as the legacy chart is."""
    events = inputs["sim_events"].assign(event_type=lambda frame: frame["event_type"].replace({"compound": "combined"}))
    months = monthly_occurrence(events)
    data = {
        "fig0__path": ((), f"{PLOT_FOLDER}{MONTHLY_FILE}"),
        "fig0__kwargs": ((), SAVE_KWARGS),
        "fig0__captions": ("fig0__caption", numpy.asarray([], dtype=str)),
    }
    for index, event_type in enumerate(("compound", "surge", "rain")):
        name = f"fig0__ax{index}"
        heights = months["combined" if event_type == "compound" else event_type].to_numpy(dtype=float)
        bars = numpy.column_stack([numpy.arange(len(heights)) - 0.25, numpy.full(len(heights), 0.5), heights])
        data[f"{name}__bars"] = ((f"{name}__bar", "bar_field"), bars)
        data[f"{name}__lines"] = (f"{name}__line", numpy.asarray([], dtype=float))
        data[f"{name}__texts"] = (f"{name}__text", numpy.asarray([], dtype=str))
        data[f"{name}__labels"] = (
            f"{name}__label",
            numpy.asarray([MONTH_TITLES[event_type], "Month", ""], dtype=str),
        )
    return xarray.Dataset(data)


def _comparison_figure(prefix, key, chart, statistics):
    """The components of the figure comparing one type's observed and simulated events, as the cell's lift packs a saved figure.

    The legacy figure has three columns of panels and as many rows as the statistics need; a panel past the last statistic is
    drawn empty. Each statistic's panel holds the bars of the observed then the simulated histogram, the two density curves
    and the threshold line (the points each draws), the threshold's label then the tests' lines as its texts, and its
    own name as title and horizontal label, with `Density` on the vertical.
    """
    columns = 3
    rows = (len(statistics) + columns - 1) // columns
    data = {
        f"{prefix}__path": ((), f"{PLOT_FOLDER}simulated_vs_observed_{key}.png"),
        f"{prefix}__kwargs": ((), repr([])),
        f"{prefix}__captions": (f"{prefix}__caption", numpy.asarray([f"{key} observed vs. simulated"], dtype=str)),
    }
    for index in range(rows * columns):
        name = f"{prefix}__ax{index}"
        if index < len(statistics):
            panel = chart[chart["statistic"] == statistics[index]]
            bars = panel[panel["element"] == "bar"][["position", "width", "height"]].to_numpy(dtype=float)
            curves = [len(panel[(panel["element"] == "kde") & (panel["series"] == series)]) for series in SERIES]
            thresholds = panel[panel["element"] == "threshold"]
            tests = "".join(panel[panel["element"] == "test"]["text"])
            texts = [*thresholds["text"], tests]
            lines = [*curves, *([2] * len(thresholds))]
            labels = [statistics[index], statistics[index], "Density"]
        else:
            bars, lines, texts, labels = numpy.empty((0, 3)), [], [], ["", "", ""]
        data[f"{name}__bars"] = ((f"{name}__bar", "bar_field"), bars.reshape(-1, 3))
        data[f"{name}__lines"] = (f"{name}__line", numpy.asarray(lines, dtype=float))
        data[f"{name}__texts"] = (f"{name}__text", numpy.asarray(texts, dtype=str))
        data[f"{name}__labels"] = (f"{name}__label", numpy.asarray(labels, dtype=str))
    return data


@registers(unit="_b6_simulate_from_vincop.py:627-745")
def simulated_event_distribution_cell(part, inputs):
    """The simulated event tables the cell writes, its event counter and the comparison figures it saves.

    The simulated counts become a simulated record, and the `pre_refactor` side of the `event-numbering` pair numbers its
    events with the legacy single counter: the k-th event of a type in that order is the k-th row of the type's simulated
    table, which takes the event's year (as the counts' own index labels it) and its counter. Each type in turn is then
    checked against the thresholds, and the cell stops at the first type that fails, as the legacy loop does; a type that
    passes is drawn from `event_statistics_comparison`, the statistics being the columns of its fitted-cdf table once the
    rows with a missing value are dropped.
    """
    occurrences = inputs["sim_occurrences"]
    counts = (
        occurrences.rename(columns={"compound": "combined"})
        .loc[:, ["rain", "surge", "combined"]]
        .reset_index(drop=True)
    )
    counts["any"] = counts.sum(axis=1)
    counts["source_year"] = pandas.array([None] * len(counts), dtype="Int64")
    simulated = OccurrenceRecord(
        "simulated", counts, len(counts), observed_year_count=len(counts), distinct_count_vectors=1
    )
    legacy_ids = function_for(NUMBERING_PAIR, PRE_REFACTOR)(simulated)
    data = {}
    drawn = []  # the types whose comparison figure was saved, in the order saved
    for key in ("surge_events", "rain_events", "compound_events"):
        event_type = key[: -len("_events")]
        suffix = "combined" if event_type == "compound" else event_type
        events = legacy_ids[legacy_ids["event_type"] == suffix].sort_values("event_id")
        table = inputs[f"sim_sim_{suffix}"].copy()
        if len(table) != len(events):
            raise ValueError(f"the simulated {key} table holds {len(table)} rows for {len(events)} simulated events")
        table["year"] = occurrences.index.to_numpy()[events["year"].to_numpy()].astype(int)
        table["event_id"] = events["event_id"].to_numpy().astype(int)
        data.update(_pack(f"written_{key}", table.reset_index(drop=True)))
        if threshold_problems(suffix, table, SURGE_EVENT_THRESHOLD, RAIN_EVENT_THRESHOLD):
            break
        cdf = inputs[f"sim_cdf_{suffix}"]
        statistics = list(cdf.pivot(index="observation_id", columns="data", values="cdf_fit").dropna().columns)
        chart = event_statistics_comparison(
            suffix, inputs[f"sim_obs_{suffix}"], table, statistics, SURGE_EVENT_THRESHOLD, RAIN_EVENT_THRESHOLD
        )
        data.update(_comparison_figure(f"fig{len(drawn)}", key, chart, statistics))
        drawn.append(key)
    data["event_id"] = ((), int(len(legacy_ids)))
    return xarray.Dataset(data)


@registers(unit="_b6_simulate_from_vincop.py:489-489,493-521,556-596")
def event_counts_and_kept_samples(part, inputs):
    """The counts, the fraction invalid, what each type returns and the four count checks of the cell's sampling ranges.

    Each type's labelled draws gain the type's name as `copula_source`, are kept through the `pre_refactor` side of the
    `candidate-keep` pair (the valid rows the legacy filter keeps), and a sample of the type's simulated count of them is
    returned; the legacy `sample` calls take no seed, so the sample is drawn from numpy's global state, in law and not in
    value. The draw-law part returns, for each of `inputs["draws"]` draws under a generator built from `inputs["seed"]`,
    the positions of that sample among the combined rows the filter keeps: uniform, without replacement and in random
    order, which is the law of the pandas call.
    """
    occurrences, draws = inputs["b6_occurrences"], inputs["b6_labelled_draws"]
    legacy_keep = function_for(CANDIDATE_KEEP_PAIR, PRE_REFACTOR)
    to_simulate = {f"{event_type}_events": int(occurrences[event_type].sum()) for event_type in LEGACY_TYPES}

    def labelled(key):
        """The draws of the type, without the label column, numbered from zero as the lift hands them over."""
        return draws[draws["event_type"] == key].drop(columns="event_type").reset_index(drop=True)

    if part == "draw-law":
        pool = len(legacy_keep(labelled("compound_events").assign(copula_source="compound_events"), "combined"))
        generator = numpy.random.default_rng(inputs["seed"])
        sampled = [
            generator.choice(pool, size=to_simulate["compound_events"], replace=False) for _ in range(inputs["draws"])
        ]
        return numpy.stack(sampled)
    data = {
        "n_surge_events": ((), to_simulate["surge_events"]),
        "n_rain_events": ((), to_simulate["rain_events"]),
        "n_combo_events": ((), to_simulate["compound_events"]),
        "n_total_events": ((), int(occurrences["any"].sum())),
    }
    returned = []
    for key in ("surge_events", "rain_events", "compound_events"):
        event_type = key[: -len("_events")]
        everything = labelled(key).assign(copula_source=key)
        data[f"frac_invalid_{key}"] = ((), float(everything.isna().any(axis=1).sum() / len(everything)))
        kept = legacy_keep(everything, "combined" if event_type == "compound" else event_type).sample(to_simulate[key])
        returned.append(kept)
        data[f"n_returned_{key}"] = ((), len(kept))
        data[f"returned_source_{key}"] = ((), str(kept["copula_source"].iloc[0]))
        data[f"returned_columns_{key}"] = (
            f"returned_columns_{key}_axis",
            numpy.asarray(list(kept.columns), dtype=str),
        )
    everything = pandas.concat(returned)
    combined, surge, rain = (everything[f"{label}_event"] for label in ("compound", "surge", "rain"))
    data["chk1"] = ((), bool(int(occurrences["any"].sum()) == len(everything)))
    data["chk2"] = ((), bool(to_simulate["surge_events"] == ((combined == False) & (surge == True)).sum()))  # noqa: E712
    data["chk3"] = ((), bool(to_simulate["rain_events"] == ((combined == False) & (rain == True)).sum()))  # noqa: E712
    data["chk4"] = ((), bool(to_simulate["compound_events"] == (combined == True).sum()))  # noqa: E712
    return xarray.Dataset(data)
