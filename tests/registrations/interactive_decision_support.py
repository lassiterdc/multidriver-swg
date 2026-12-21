"""The new side of the legacy units that interactive-decision-support registers, called by the equivalence tests.

Each function below is the registered callable of one unit: `callable(part, inputs)`, where `inputs` holds the fixtures
the unit's lift reads and the value returned is the one the lift's reduction returns. Ten units ran: the five of
`_utils.py:2154-2328` (plotting positions, the quantile correlation listing, the relationship plots, the correlation
selection and the chosen-pair row) and five cells of `_b3_event_analysis.py:297-657` (the correlations of each event
type, the relationships selected for the surge-only, rain-only and compound events, and the plots and tables written).
The two cells of that file that never ran (lines 544-621 and 658-668) keep their reminders and register nothing.

The numbers are the statistic evidence's. A table of events becomes an event set (one event class, every column a
statistic), `multidriver_swg.interactive_decision_support.statistic_evidence.build_statistic_evidence` builds the
evidence, and the positions and the `legacy` coefficient of each pair are read from it: the positions are the
`cunnane` convention under the `scipy` tie rule, and `legacy` is the complete-case Pearson correlation of those
positions. What the legacy functions add to those numbers is the shape each unit's output is compared in, and it is
written here, on the evidence and not on a second computation of it:

- the listing of correlations keeps the pairs of a surge-related statistic with a statistic that is not, by the
  legacy name patterns (`unimportant` names, in the order the listing is made);
- a selection is a filter of that listing by regular expressions on the two names, sorted by absolute coefficient;
- a chosen pair is looked up in the selection it is chosen from;
- a relationship figure draws the two columns of a pair as positions and as values, with the legacy layout and
  caption, from the evidence's positions and the table's values. The figure's own data (every scatter point, label,
  limit and caption) is what the equivalence compares.
"""

from __future__ import annotations

import io
import re
from dataclasses import dataclass, field

import numpy as np
import pandas as pd
import xarray as xr

from multidriver_swg.interactive_decision_support.statistic_evidence import build_statistic_evidence
from tests.correspondence.binding import registers

EVENT_CLASS = "events"
CONVENTION = "cunnane"
TIE_RULE = "scipy"
METHOD = "legacy"
TARGET = "max_4hr_mean_mm_per_hr"
DROPPED = ["compound", "rain_event", "surge_event", "rain_data_source", "wlevel_data_source", "event_type"]
SUMMARIES = "ids_combined_summaries"
LISTING = "ids_corr_listing"
UNIMPORTANT_EXACT = ("data_source", "event_selection_category")
UNIMPORTANT_PARTS = ("tstep", "start", "end")
SAVE_KEYWORDS = repr(sorted({"bbox_inches": "tight"}.items()))
FOLDER_OF_PLOTS = "<tmp>//plots/"  # the plots folder as the equivalence scrubs the run's own folder from a saved path

# ---- the evidence of a table of events ----


@dataclass(frozen=True)
class _Event:
    identifier: str
    event_class: str
    statistics: dict[str, float | None]


@dataclass(frozen=True)
class _EventSet:
    events: list[_Event] = field(default_factory=list)


@dataclass(frozen=True)
class _Evidence:
    """What the evidence says about one table: each statistic's positions and each pair's coefficient."""

    positions: pd.DataFrame
    coefficients: dict[tuple[str, str], float]


def _evidence(table: pd.DataFrame) -> _Evidence:
    """The evidence of `table`'s events: positions as a frame on the table's own index, and the pairs' coefficients."""
    labels = {str(label): label for label in table.index}
    rows = zip(table.index, table.to_dict("records"), strict=True)
    events = [
        _Event(str(label), EVENT_CLASS, {name: None if pd.isna(value) else float(value) for name, value in row.items()})
        for label, row in rows
    ]
    body = build_statistic_evidence(_EventSet(events))["classes"].get(EVENT_CLASS, {})
    held = body.get("positions", {}).get(CONVENTION, {}).get(TIE_RULE, {})
    series = [
        pd.Series(list(column.values()), index=pd.Index([labels[key] for key in column]), name=name, dtype=float)
        for name, column in held.items()
        if column
    ]
    coefficients: dict[tuple[str, str], float] = {}
    for pair in body.get("pairs", []):
        first, second = pair["statistics"]
        value = pair["coefficients"][METHOD]
        coefficients[(first, second)] = coefficients[(second, first)] = np.nan if value is None else value
    return _Evidence(pd.concat(series, axis=1), coefficients)


def _positions(table: pd.DataFrame) -> pd.DataFrame:
    """The plotting positions of each column on its own non-missing events; an all-missing column has none."""
    return _evidence(table).positions


# ---- the listing of correlations ----


def _is_listed(first: str, second: str) -> bool:
    """Whether the pair is listed: a surge-related statistic against one that is not, neither an unimportant name."""
    names = (first, second)
    if any(name in UNIMPORTANT_EXACT for name in names):
        return False
    if any(part in name for name in names for part in UNIMPORTANT_PARTS):
        return False
    return "surge" in first and "surge" not in second


def _listing(table: pd.DataFrame) -> pd.DataFrame:
    """The listed pairs in the order of the table's columns, with the coefficient and its absolute value."""
    evidence = _evidence(table)
    names = list(evidence.positions.columns)
    pairs = [
        (first, second, evidence.coefficients.get((first, second), np.nan))
        for first in names
        for second in names
        if _is_listed(first, second)
    ]
    listing = pd.DataFrame(
        {
            "var1": [first for first, _, _ in pairs],
            "var2": [second for _, second, _ in pairs],
            "corr": [value for _, _, value in pairs],
        }
    )
    listing["abs_corr"] = listing["corr"].abs()
    return listing


def _select(listing: pd.DataFrame, variable: str, kind: str, filtered: str | None = None) -> pd.DataFrame:
    """The listed pairs naming `variable` and `kind` (regular expressions on either name), less any naming `filtered`."""
    pairs = list(zip(listing["var1"], listing["var2"], strict=True))

    def naming(pattern: str) -> pd.Series:
        return pd.Series(
            [bool(re.search(pattern, first) or re.search(pattern, second)) for first, second in pairs],
            index=listing.index,
        )

    selection = naming(variable) & naming(kind)
    if filtered is not None:
        selection &= ~naming(filtered)
    return listing[selection].sort_values("abs_corr", ascending=False)


def _pair_row(listing: pd.DataFrame, first: str, second: str) -> pd.Series:
    """The row of one chosen pair of `listing`, named for the pair; a pair that is not in it is an error."""
    found = listing[(listing["var1"] == first) & (listing["var2"] == second)]
    if len(found) == 0:
        raise KeyError((first, second))
    row = found.iloc[0]
    return pd.Series([row["corr"], row["abs_corr"]], index=["corr", "abs_corr"], name=(first, second), dtype=float)


def _chosen(rows: list[pd.Series]) -> pd.DataFrame:
    """The chosen pairs as one table indexed by `var1` and `var2`."""
    table = pd.concat(rows, axis=1).T
    table.index.names = ["var1", "var2"]
    return table


# ---- packing a value as the equivalence's dataset ----


def _pack(prefix: str, frame: pd.DataFrame) -> dict:
    """One variable per column (and index level) of `frame`, on a row dimension of its own."""
    flat = frame.reset_index()
    return {
        f"{prefix}__{column}": (
            f"{prefix}__row",
            flat[column].astype(str).to_numpy() if flat[column].dtype == object else flat[column].to_numpy(),
        )
        for column in flat.columns
    }


def _subsets(table: pd.DataFrame) -> dict[str, pd.DataFrame]:
    """The surge-only, rain-only and compound events, less the columns that name how they were selected."""
    return {
        name: table[table["event_type"] == kind].drop(columns=DROPPED)
        for name, kind in (("surge", "surge"), ("rain", "rain"), ("combo", "compound"))
    }


# ---- the relationship figures ----


def _pyplot():
    import matplotlib

    matplotlib.use("agg")
    import matplotlib.pyplot as pyplot

    return pyplot


def _figure_record(figure) -> dict:
    """What a figure holds: its texts and size and, for each axes, titles, labels, limits, patches, lines, points and texts."""
    import matplotlib

    axes_records = []
    for axes in figure.axes:
        legend = axes.get_legend()
        axes_records.append(
            {
                "title": axes.get_title(),
                "labels": [axes.get_xlabel(), axes.get_ylabel()],
                "lims": [float(v) for v in axes.get_xlim()] + [float(v) for v in axes.get_ylim()],
                "patch_meta": [
                    f"{type(b).__name__}|{matplotlib.colors.to_hex(b.get_facecolor(), keep_alpha=True)}"
                    f"|{matplotlib.colors.to_hex(b.get_edgecolor(), keep_alpha=True)}|{b.get_alpha()}|{b.get_fill()}"
                    for b in axes.patches
                ],
                "patch_data": [
                    float(v)
                    for b in axes.patches
                    for v in (
                        [b.get_x(), b.get_y(), b.get_width(), b.get_height()]
                        if isinstance(b, matplotlib.patches.Rectangle)
                        else np.asarray(b.get_path().vertices, dtype=float).ravel()
                    )
                ],
                "lines": [
                    f"{line.get_label()}|{matplotlib.colors.to_hex(line.get_color())}|{line.get_linestyle()}"
                    f"|{[float(v) for v in np.asarray(line.get_xdata(), dtype=float)]}"
                    f"|{[float(v) for v in np.asarray(line.get_ydata(), dtype=float)]}"
                    for line in axes.lines
                ],
                "scatter": [
                    float(v)
                    for c in axes.collections
                    if type(c).__name__ == "PathCollection"
                    for v in np.asarray(c.get_offsets(), dtype=float).ravel()
                ],
                "scatter_colours": [
                    matplotlib.colors.to_hex(c.get_facecolor()[0], keep_alpha=True)
                    for c in axes.collections
                    if type(c).__name__ == "PathCollection" and len(c.get_facecolor())
                ],
                "texts": [t.get_text() for t in axes.texts],
                "legend": [] if legend is None else [t.get_text() for t in legend.get_texts()],
            }
        )
    return {
        "suptitle": figure._suptitle.get_text() if figure._suptitle is not None else "",
        "captions": [
            f"{t.get_text()}|{[float(v) for v in t.get_position()]}|{t.get_horizontalalignment()}" for t in figure.texts
        ],
        "size": [float(v) for v in figure.get_size_inches()] + [float(figure.get_dpi())],
        "axes": axes_records,
    }


# the dimension suffix and whether the values are numbers, of each part of an axes a unit compares
_AXES_PARTS = {
    "labels": ("label", False),
    "lims": ("lim", True),
    "patch_meta": ("patch", False),
    "patch_data": ("patch_point", True),
    "lines": ("line", False),
    "scatter": ("point", True),
    "scatter_colours": ("swatch", False),
    "texts": ("text", False),
    "legend": ("entry", False),
}


def _pack_figure(data: dict, tag: str, figure: dict, parts: tuple[tuple[str, str], ...]) -> None:
    """Add one saved figure to `data` as numbered components; `parts` are (record key, component name) per axes."""
    data[f"{tag}__suptitle"] = ((), figure["suptitle"])
    data[f"{tag}__captions"] = (f"{tag}__caption", np.asarray(figure["captions"], dtype=str))
    data[f"{tag}__size"] = (f"{tag}__size_field", np.asarray(figure["size"], dtype=float))
    for index, panel in enumerate(figure["axes"]):
        name = f"{tag}__ax{index}"
        data[f"{name}__title"] = ((), panel["title"])
        for key, component in parts:
            dimension, numeric = _AXES_PARTS[key]
            data[f"{name}__{component}"] = (
                f"{name}__{dimension}",
                np.asarray(panel[key], dtype=float if numeric else str),
            )


def _draw_relationships(
    selected: pd.DataFrame,
    table: pd.DataFrame,
    saved: list,
    *,
    fig_title: str | None = None,
    titles: pd.Series | None = None,
    names: pd.Series | None = None,
) -> None:
    """Draw each selected pair as its positions beside its values, as the legacy plotter lays them out.

    The positions are the evidence's. A figure kept by name is recorded in `saved` as (path, save keywords, figure) and
    cleared; one with no name stays open, to be read from the open figures.
    """
    pyplot = _pyplot()
    positions = _positions(table)
    for count, (pair, coefficients) in enumerate(selected.iterrows()):
        figure, axes = pyplot.subplots(nrows=1, ncols=2, dpi=150, figsize=(8, 4))
        positions.loc[:, [pair[0], pair[1]]].dropna().plot.scatter(pair[0], pair[1], ax=axes[0])
        table.loc[:, [pair[0], pair[1]]].dropna().plot.scatter(pair[0], pair[1], ax=axes[1])
        figure.text(
            0.5,
            -0.05,
            f"Correlation of empirical quantiles (cunnane plotting position): {coefficients['corr']:.2f}",
            ha="center",
        )
        if titles is not None:
            figure.suptitle(titles.iloc[count])
        if fig_title is not None:
            figure.suptitle(fig_title)
        figure.tight_layout()
        if names is not None:
            saved.append((str(names.iloc[count]), SAVE_KEYWORDS, _figure_record(pyplot.gcf())))
            pyplot.clf()


# ---- the units of `_utils.py` ----


@registers(unit="_utils.py:2154-2197")
def plotting_positions(part, inputs):
    """The plotting positions of each column of a table with missing values and an all-missing column."""
    table = inputs[SUMMARIES]
    numeric = table[table["event_type"] == "surge"][
        ["surge_peak_ft", "precip_depth_mm", "max_4hr_mean_mm_per_hr", "never_measured_mm"]
    ].reset_index(drop=True)
    numeric.loc[[2, 9], "precip_depth_mm"] = np.nan
    numeric.loc[5, "surge_peak_ft"] = np.nan
    return _positions(numeric)


@registers(unit="_utils.py:2198-2283")
def quantile_correlation_listing(part, inputs):
    """The listing of surge-related with rain-related correlations for the surge-only, rain-only and compound events."""
    table = inputs[SUMMARIES]
    data = {}
    for kind in ("surge", "rain", "compound"):
        listing = _listing(table[table["event_type"] == kind].drop(columns=DROPPED))
        for column in listing.columns:
            data[f"{kind}__{column}"] = (f"{kind}__row", listing[column].to_numpy())
    return xr.Dataset(data)


@registers(unit="_utils.py:2284-2309")
def relationship_plots(part, inputs):
    """The figures of the first three listed pairs, left open with a figure title and then saved with names and titles."""
    pyplot = _pyplot()
    pyplot.close("all")
    table = inputs[SUMMARIES]
    events = table[table["event_type"] == "surge"][
        ["surge_peak_ft", "max_16hr_mean_surge", "precip_depth_mm", "max_4hr_mean_mm_per_hr"]
    ].reset_index(drop=True)
    selected = inputs[LISTING].iloc[[0, 1, 4]].set_index(["var1", "var2"])
    selected = selected[selected.index.get_level_values("var1").isin(events.columns)]
    selected = selected[selected.index.get_level_values("var2").isin(events.columns)]
    saved: list = []
    _draw_relationships(selected, events, saved, fig_title="surge_events")
    for number in pyplot.get_fignums():
        saved.append((f"open{number}", "", _figure_record(pyplot.figure(number))))
    pyplot.close("all")
    titles = pd.Series([f"relationship {index}" for index in range(len(selected))])
    names = pd.Series([f"plots/relationship_{index}.png" for index in range(len(selected))])
    _draw_relationships(selected, events, saved, titles=titles, names=names)
    pyplot.close("all")
    data = {
        "n_pairs": ((), len(selected)),
        "asked": ("asked_entry", np.asarray([], dtype=str)),
        "n_saved": ((), len(saved)),
    }
    parts = tuple(
        (key, key) for key in ("labels", "lims", "patch_meta", "patch_data", "lines", "scatter", "texts", "legend")
    )
    for number, (path, keywords, figure) in enumerate(saved):
        tag = f"fig{number:02d}"
        data[f"{tag}__path"] = ((), path)
        data[f"{tag}__kwargs"] = ((), keywords)
        _pack_figure(data, tag, figure, parts)
    return xr.Dataset(data)


@registers(unit="_utils.py:2310-2322")
def correlation_selections(part, inputs):
    """Four selections of the listing: a variable and a kind of statistic, with and without a name filtered out."""
    listing = inputs[LISTING]
    calls = (
        ("surge_no_after", (TARGET, "surge", "after")),
        ("after_only", (TARGET, "after")),
        ("mm_of_peak", ("surge_peak_ft", "mm")),
        ("depth_no_delay", ("precip_depth_mm", "surge", "after")),
    )
    data = {}
    for name, arguments in calls:
        selection = _select(listing, *arguments).reset_index(drop=True)
        for column in selection.columns:
            data[f"{name}__{column}"] = (f"{name}__row", selection[column].to_numpy())
    return xr.Dataset(data)


@registers(unit="_utils.py:2323-2328")
def selected_variable_rows(part, inputs):
    """The rows of two chosen variable pairs, as one table."""
    listing = inputs[LISTING]
    rows = [
        _pair_row(listing, "surge_peak_ft", "precip_depth_mm"),
        _pair_row(listing, "max_16hr_mean_surge", TARGET),
    ]
    flat = _chosen(rows).reset_index()
    return xr.Dataset({column: ("row", flat[column].to_numpy()) for column in flat.columns})


# ---- the cells of `_b3_event_analysis.py` ----

# Each cell's calls, in order: (variable, kind, name filtered out, the pair chosen from that selection or None).
_SURGE_ONLY = (
    (TARGET, "surge", "after", ("surge_peak_ft", TARGET)),
    (TARGET, "after", None, ("max_mean_1hrsurge_peak_after_4hrrain_peak_h", TARGET)),
    ("precip_depth_mm", "surge", "after", ("surge_peak_ft", "precip_depth_mm")),
    ("precip_depth_mm", "after", None, ("max_mean_1hrsurge_peak_after_4hrrain_peak_h", "precip_depth_mm")),
    ("surge_peak_ft", "mm", None, ("surge_peak_ft", "precip_depth_mm")),
)
_RAIN_ONLY = (
    (TARGET, "surge", "after", ("max_16hr_mean_surge", TARGET)),
    (TARGET, "after", None, ("max_mean_1hrsurge_peak_after_16hrrain_peak_h", TARGET)),
    ("precip_depth_mm", "surge", "after", ("surge_peak_ft", "precip_depth_mm")),
    ("precip_depth_mm", "after", None, ("max_mean_1hrsurge_peak_after_16hrrain_peak_h", "precip_depth_mm")),
    ("surge_peak_ft", "mm", None, ("surge_peak_ft", "precip_depth_mm")),
)
_COMPOUND = (
    (TARGET, "surge", "after", ("surge_peak_ft", TARGET)),
    (TARGET, "after", None, ("max_mean_16hrsurge_peak_after_24hrrain_peak_h", TARGET)),
    ("precip_depth_mm", "surge", "after", ("surge_peak_ft", "precip_depth_mm")),
    ("precip_depth_mm", "after", None, ("max_mean_16hrsurge_peak_after_24hrrain_peak_h", "precip_depth_mm")),
    ("surge_peak_ft", "mm", None, ("surge_peak_ft", "precip_depth_mm")),
    ("surge_peak_ft", "after", None, None),
)
_CELLS = {
    "surge": ("Threshold-based surge events", _SURGE_ONLY),
    "rain": ("Threshold-based rain events", _RAIN_ONLY),
    "combo": ("threshold-based surge AND rain events", _COMPOUND),
}


def _relationships_selected(listing: pd.DataFrame, calls) -> tuple[pd.DataFrame, pd.DataFrame, int]:
    """The chosen pairs sorted by absolute coefficient, the last selection made, and how many pairs were chosen."""
    rows: list[pd.Series] = []
    selection = listing
    for variable, kind, filtered, chosen in calls:
        selection = _select(listing, variable, kind, filtered)
        if chosen is not None:
            rows.append(_pair_row(selection, *chosen))
    return _chosen(rows).sort_values("abs_corr", ascending=False), selection, len(rows)


def _selection_value(kind: str, inputs) -> xr.Dataset:
    """The selected table and last listing of one event type's cell, with its subset name and the number chosen."""
    subset, calls = _CELLS[kind]
    selected, last, chosen = _relationships_selected(_listing(_subsets(inputs[SUMMARIES])[kind]), calls)
    data = _pack("selected", selected)
    data.update(_pack("last_listing", last))
    data["event_subset"] = ((), subset)
    data["n_selections"] = ((), chosen)
    return xr.Dataset(data)


@registers(unit="_b3_event_analysis.py:297-331")
def quantile_correlations_of_each_event_type(part, inputs):
    """The three event subsets, their quantile correlation tables and the rain statistic analysed later."""
    data = {"target": ((), TARGET)}
    subsets = _subsets(inputs[SUMMARIES])
    for kind in ("surge", "rain", "combo"):
        data.update(_pack(f"df_{kind}_events", subsets[kind]))
    for kind in ("surge", "rain", "combo"):
        data.update(_pack(f"df_combined_summaries_corrs_of_interest_{kind}", _listing(subsets[kind])))
    return xr.Dataset(data)


@registers(unit="_b3_event_analysis.py:332-394")
def surge_event_relationships_selected(part, inputs):
    """The relationships selected for the surge-only events, sorted by absolute correlation."""
    return _selection_value("surge", inputs)


@registers(unit="_b3_event_analysis.py:395-473")
def rain_event_relationships_selected(part, inputs):
    """The relationships selected for the rain-only events, sorted by absolute correlation."""
    return _selection_value("rain", inputs)


@registers(unit="_b3_event_analysis.py:474-543")
def compound_event_relationships_selected(part, inputs):
    """The relationships selected for the compound events, sorted by absolute correlation."""
    return _selection_value("combo", inputs)


@registers(unit="_b3_event_analysis.py:622-657")
def relationship_plots_and_tables_written(part, inputs):
    """Every saved relationship figure of the three event types and the three selected-relationship tables written."""
    pyplot = _pyplot()
    pyplot.close("all")
    subsets = _subsets(inputs[SUMMARIES])
    saved: list = []
    tables = {}
    for kind, (prefix, title, duplicates) in {
        "surge": ("surge", "surge_events", True),
        "rain": ("rain", "rain_events", True),
        "combo": ("compound", "compound_events", False),
    }.items():
        selected, _, _ = _relationships_selected(_listing(subsets[kind]), _CELLS[kind][1])
        pairs = selected.reset_index()
        names = (
            FOLDER_OF_PLOTS
            + f"{prefix}_abs_corr_"
            + selected["abs_corr"].round(3).astype(str).reset_index(drop=True)
            + "_"
            + pairs["var1"].values
            + "."
            + pairs["var2"].values
            + ".png"
        )
        _draw_relationships(selected, subsets[kind], saved, fig_title=title, names=names)
        tables[f"{prefix}_event_marginals"] = selected.drop_duplicates() if duplicates else selected
    pyplot.close("all")
    data = {"n_saved": ((), len(saved))}
    parts = (
        ("labels", "labels"),
        ("lims", "lims"),
        ("patch_meta", "patches"),
        ("scatter", "scatter"),
        ("scatter_colours", "scatter_colours"),
        ("texts", "texts"),
    )
    for number, (path, keywords, figure) in enumerate(saved):
        tag = f"fig{number:02d}"
        data[f"{tag}__path"] = ((), path)
        data[f"{tag}__kwargs"] = ((), keywords)
        _pack_figure(data, tag, figure, parts)
    for name, table in tables.items():
        buffer = io.StringIO()
        table.to_csv(buffer)
        data.update(_pack(name, pd.read_csv(io.StringIO(buffer.getvalue()))))
    return xr.Dataset(data)
