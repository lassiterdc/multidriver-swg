"""The new side of the legacy units that interactive-decision-support registers, called by the equivalence tests.

Each function below is the registered callable of one unit: `callable(part, inputs)`, where `inputs` holds the fixtures
the unit's lift reads and the value returned is the one the lift's reduction returns. Ten units ran: the five of
`_utils.py:2154-2328` (plotting positions, the quantile correlation listing, the relationship plots, the correlation
selection and the chosen-pair row) and five cells of `_b3_event_analysis.py:297-657` (the correlations of each event
type, the relationships selected for the surge-only, rain-only and compound events, and the plots and tables written).
The two cells of that file that never ran (lines 544-621 and 658-668) keep their reminders and register nothing.

Every number is the statistic evidence's. A table of events becomes an event set (one event class, every column a
statistic), `multidriver_swg.interactive_decision_support.statistic_evidence.build_statistic_evidence` builds the
evidence, and the positions and the `legacy` coefficient of each pair are read from it: the positions are the
`cunnane` convention under the `scipy` tie rule, and `legacy` is the complete-case Pearson correlation of those
positions. Every unit computes its value from the events of `ids_combined_summaries`; the listing fixture the legacy
side of a unit reads is not an input of the new side. What the legacy functions add to the evidence's numbers is the
shape each unit's output is compared in, and it is written here:

- the listing of correlations keeps the pairs of a surge-related statistic with a statistic that is not, by the
  legacy name patterns (`unimportant` names, in the order the listing is made);
- a selection is a filter of that listing by regular expressions on the two names, sorted by absolute coefficient;
- a chosen pair is looked up in the selection it is chosen from;
- a relationship figure is `figures.statistic_pair`'s: the data it records for the pair (the points of each panel and
  the limits of its axes) are mapped to the layout of the legacy figure record (the axis labels are the statistic names,
  the caption is the legacy sentence, and the title, size and caption position are the legacy plotter's). Nothing is
  drawn here.
"""

from __future__ import annotations

import io
import re
from dataclasses import dataclass, field

import numpy as np
import pandas as pd
import xarray as xr

from multidriver_swg.interactive_decision_support import figures
from multidriver_swg.interactive_decision_support.statistic_evidence import build_statistic_evidence
from tests.correspondence.binding import registers

EVENT_CLASS = "events"
CONVENTION = "cunnane"
TIE_RULE = "scipy"
METHOD = "legacy"
TARGET = "max_4hr_mean_mm_per_hr"
DROPPED = ["compound", "rain_event", "surge_event", "rain_data_source", "wlevel_data_source", "event_type"]
SUMMARIES = "ids_combined_summaries"
LISTING = "ids_corr_listing"  # the legacy side's listing input; the new side computes its own from the events
UNIMPORTANT_EXACT = ("data_source", "event_selection_category")
UNIMPORTANT_PARTS = ("tstep", "start", "end")
SAVE_KEYWORDS = repr(sorted({"bbox_inches": "tight"}.items()))
FOLDER_OF_PLOTS = "<tmp>//plots/"  # the plots folder as the equivalence scrubs the run's own folder from a saved path
CAPTION_POSITION = [0.5, -0.05]
TITLE_POSITION = [0.5, 0.98]
LEGACY_SIZE = [8.0, 4.0, 150.0]
PLOTTED_SURGE_STATISTICS = ["surge_peak_ft", "max_16hr_mean_surge", "precip_depth_mm", "max_4hr_mean_mm_per_hr"]
PLOTTED_ROWS = [0, 2, 5]  # the rows of the surge listing the relationship plotter is given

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
    """What the evidence says about one table: each statistic's positions and each pair's coefficients."""

    positions: pd.DataFrame
    held: dict[str, dict[str, float]]
    coefficients: dict[tuple[str, str], dict[str, float | None]]


def _evidence(table: pd.DataFrame) -> _Evidence:
    """The evidence of `table`'s events: positions as a frame on the table's own index, and the pairs' coefficients."""
    labels = {str(label): label for label in table.index}
    rows = zip(table.index, table.to_dict("records"), strict=True)
    events = [
        _Event(str(label), EVENT_CLASS, {name: None if pd.isna(value) else float(value) for name, value in row.items()})
        for label, row in rows
    ]
    body = build_statistic_evidence(_EventSet(events))["classes"].get(EVENT_CLASS, {})
    held = {
        name: column
        for name, column in body.get("positions", {}).get(CONVENTION, {}).get(TIE_RULE, {}).items()
        if column
    }
    series = [
        pd.Series(list(column.values()), index=pd.Index([labels[key] for key in column]), name=name, dtype=float)
        for name, column in held.items()
    ]
    coefficients: dict[tuple[str, str], dict[str, float | None]] = {}
    for pair in body.get("pairs", []):
        first, second = pair["statistics"]
        coefficients[(first, second)] = coefficients[(second, first)] = pair["coefficients"]
    return _Evidence(pd.concat(series, axis=1), held, coefficients)


def _positions(table: pd.DataFrame) -> pd.DataFrame:
    """The plotting positions of each column on its own non-missing events; an all-missing column has none."""
    return _evidence(table).positions


def _legacy_coefficient(evidence: _Evidence, first: str, second: str) -> float:
    value = evidence.coefficients.get((first, second), {}).get(METHOD)
    return np.nan if value is None else value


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
        (first, second, _legacy_coefficient(evidence, first, second))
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


def _legacy_figure(drawn: dict, pair: tuple[str, str], suptitle: str, correlation: float) -> dict:
    """The legacy figure record of a pair, from the data `figures.statistic_pair` recorded for it.

    The points, the limits and the colour of each panel are the landed figure's. The labels are the statistic names,
    the panel titles are empty and the caption is the legacy sentence with the pair's correlation, as the legacy
    plotter lays them out.
    """
    return {
        "suptitle": suptitle,
        "captions": [  # the caption, then the figure title, which the legacy figure keeps among its texts
            f"Correlation of empirical quantiles (cunnane plotting position): {correlation:.2f}"
            f"|{CAPTION_POSITION}|center",
            f"{suptitle}|{TITLE_POSITION}|center",
        ],
        "size": LEGACY_SIZE,
        "axes": [
            {
                "title": "",
                "labels": list(pair),
                "lims": panel["xlim"] + panel["ylim"],
                "patch_meta": [],
                "patch_data": [],
                "lines": [],
                "scatter": panel["scatter"],
                "scatter_colours": [panel["scatter_colour"]],
                "texts": [],
                "legend": [],
            }
            for panel in drawn["panels"]
        ],
    }


def _relationship_figures(selected: pd.DataFrame, table: pd.DataFrame, suptitles: list[str]) -> list[dict]:
    """The legacy figure record of each selected pair, drawn by `figures.statistic_pair` from the evidence of `table`."""
    evidence = _evidence(table)
    records = []
    for count, (pair, coefficients) in enumerate(selected.iterrows()):
        first, second = pair
        shared = [first, second]
        columns = table.loc[:, shared]
        values = tuple({str(label): float(value) for label, value in columns[name].dropna().items()} for name in shared)
        drawn: dict = {}
        figures.statistic_pair(
            first,
            second,
            convention=CONVENTION,
            ties=TIE_RULE,
            positions=(evidence.held[first], evidence.held[second]),
            values=values,
            coefficients=evidence.coefficients[(first, second)],
            record=drawn,
        )
        records.append(_legacy_figure(drawn, (first, second), suptitles[count], coefficients["corr"]))
    return records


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


def _surge_listing(inputs) -> pd.DataFrame:
    """The listing of the surge-only events, from their statistic evidence."""
    return _listing(_subsets(inputs[SUMMARIES])["surge"])


@registers(unit="_utils.py:2284-2309")
def relationship_plots(part, inputs):
    """The figures of three listed pairs, left open with a figure title and then saved with names and titles."""
    table = inputs[SUMMARIES]
    events = table[table["event_type"] == "surge"][PLOTTED_SURGE_STATISTICS].reset_index(drop=True)
    selected = _surge_listing(inputs).iloc[PLOTTED_ROWS].set_index(["var1", "var2"])
    selected = selected[selected.index.get_level_values("var1").isin(events.columns)]
    selected = selected[selected.index.get_level_values("var2").isin(events.columns)]
    saved = []
    for number, figure in enumerate(_relationship_figures(selected, events, ["surge_events"] * len(selected)), start=1):
        saved.append((f"open{number}", "", figure))
    titles = [f"relationship {index}" for index in range(len(selected))]
    for index, figure in enumerate(_relationship_figures(selected, events, titles)):
        saved.append((f"plots/relationship_{index}.png", SAVE_KEYWORDS, figure))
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
    listing = _surge_listing(inputs)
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
    listing = _surge_listing(inputs)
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
        for name, figure in zip(
            names, _relationship_figures(selected, subsets[kind], [title] * len(selected)), strict=True
        ):
            saved.append((name, SAVE_KEYWORDS, figure))
        tables[f"{prefix}_event_marginals"] = selected.drop_duplicates() if duplicates else selected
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
