"""The new side of the legacy units that interactive-decision-support registers, called by the equivalence tests.

Each function below is the registered callable of one unit: `callable(part, inputs)`, where `inputs` holds the fixtures
the unit's lift reads and the value returned is the one the lift's reduction returns. Ten units ran: the five of
`_utils.py:2154-2328` (plotting positions, the quantile correlation listing, the relationship plots, the correlation
selection and the chosen-pair row) and five cells of `_b3_event_analysis.py:297-657` (the correlations of each event
type, the relationships selected for the surge-only, rain-only and combined events, and the plots and tables written).
The two all-events-together cells of that file (lines 544-621 and 658-668) are discarded by ruling Q2, so they register
nothing.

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
- a fitted-distribution figure is `figures.marginal.marginal`'s. The parameters, the transformed sample and the chain
  constants of a fit are marginal-distribution-fitting's own, fitted through `_fit_record`. The legacy figure draws the
  family's untruncated distribution function at the transformed values against positions ranked in the transformed
  domain, so those are the fitted values and positions handed to `marginal`; its caption typo, its figure title of
  scores and support, its size, its paths and the order it fits in are written here, and the scores are the
  pre-refactor side's (`legacy_fit_row`), which the legacy title states;
- a relationship figure is `figures.statistic_pair`'s: the data it records for the pair (the points of each panel and
  the limits of its axes) are mapped to the layout of the legacy figure record (the axis labels are the statistic names,
  the caption is the legacy sentence, and the title, size and caption position are the legacy plotter's). Nothing is
  drawn here.
"""

from __future__ import annotations

import io
import itertools
import re
from dataclasses import dataclass, field, replace
from unittest import mock

import matplotlib
import matplotlib.pyplot
import numpy as np
import pandas as pd
import pyvinecopulib
import seaborn
import xarray as xr
from matplotlib.colors import to_hex
from matplotlib.patches import Rectangle
from scipy.stats import kendalltau

from multidriver_swg.combined_event_identification import surge_selection
from multidriver_swg.combined_event_identification.source_documents import (
    CandidateEntry,
    EventEntry,
    PerSourceEventSets,
    PreSelectionDocument,
    SeriesDocument,
)
from multidriver_swg.dependence_modelling import legacy_fit_tests
from multidriver_swg.dispatch import function_for
from multidriver_swg.event_occurrence_modelling.observed_occurrence import rolling_occurrence_counts
from multidriver_swg.interactive_decision_support import distributions, figures
from multidriver_swg.interactive_decision_support.figures.marginal import gringorten, marginal
from multidriver_swg.interactive_decision_support.figures.source_scatter import source_scatter
from multidriver_swg.interactive_decision_support.figures.vine_gof import vine_gof
from multidriver_swg.interactive_decision_support.statistic_evidence import build_statistic_evidence
from multidriver_swg.marginal_distribution_fitting.candidate_fitting import legacy_fit_row
from multidriver_swg.marginal_distribution_fitting.chain_maps import BoxCox, Reflect, Shift, Standardize, fit_chain
from multidriver_swg.marginal_distribution_fitting.fit_metrics import legacy_metrics
from multidriver_swg.observed_record_assembly.figures import (
    comparison_file_names,
    pair_description,
    pvalue_distribution_figure,
    sample_comparison_figure,
    two_sample_title,
)
from multidriver_swg.observed_record_assembly.pooling_licence import compare_two_samples, two_sample_tests
from multidriver_swg.observed_record_assembly.rules import PreSelectionStatus, compose_licence_pairs
from multidriver_swg.run_configuration.main_configuration import (
    AssemblyProductConfiguration,
    ObservedRecordAssemblyConfiguration,
)
from tests.correspondence.binding import registers
from tests.registrations import dependence_modelling as dependence_registrations
from tests.registrations.combined_event_identification import (
    PRE_REFACTOR,
    STATISTICS_PAIR,
    _legacy_surge_tables,
    _legacy_table,
    _legacy_tables,
    _rain_selection,
    _surge_selection,
)
from tests.registrations.marginal_distribution_fitting import (
    _figure_title,
    _fit_record,
    _Fitted,
    _legacy_chain,
    _legacy_fit_name,
    _spelling,
    _transformation_label,
)
from tests.registrations.observed_record_assembly import PRODUCT_CALENDAR_PAIR as CALENDAR_PAIR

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
    """The surge-only, rain-only and combined events, less the columns that name how they were selected."""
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
    """The listing of surge-related with rain-related correlations for the surge-only, rain-only and combined events."""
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
_COMBINED = (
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
    "combo": ("threshold-based surge AND rain events", _COMBINED),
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
def combined_event_relationships_selected(part, inputs):
    """The relationships selected for the combined events, sorted by absolute correlation."""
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


# ---- the units each lane of the event-views and fit-views run registers, each below its own anchor ----

# lane anchor L1: the threshold sweep units (`_b2_event_selection.py:109-153`, `_b2_event_selection.py:412-552`)

# The legacy surge experiment: its thresholds, the durations it analysed, the level its lift declares as the one that
# bounds an event, its folder, and the step in years by which it moves the start of the hourly record back. The
# declared 1.0 ft is the lift's binding and not the legacy script's value, which is the 2 ft the pre-refactor side carries.
SURGE_THRESHOLDS = np.linspace(3.5, 2.2, 5)
SURGE_DURATIONS = tuple(pd.Timedelta(hours=hours) for hours in (1, 6, 12))
SURGE_EVENT_LIMIT_FT = 1.0
SURGE_FOLDER = "event_selection/plots_rain_and_surge_event_selection/threshold_selection_surge/"
SURGE_MKDIR = f"mkdir|{SURGE_FOLDER}|[('exist_ok', True), ('parents', True)]"
START_YEAR_STEP = 10
# The column list the sweep cell declares for a results table it never fills.
SWEEP_COLUMNS = [
    "thresholds_mm",
    "mrms_event_return_rate_n_per_year",
    "ncei_hrly_event_return_rate_n_per_year",
    "cvm_pval",
    "cvm_result",
    "ranksum_pval",
    "ranksum_result",
]


@registers(unit="_b2_event_selection.py:109-153")
def rain_threshold_sweep(part, inputs):
    """The event summaries, event series, threshold and return rate of each source at every threshold.

    Each count is the rain selection's pre-refactor side, the step `compose_threshold_sweep` runs per source and
    threshold. The cell's column list and the names of its collected results are written here.
    """
    data = {
        "thresholds": ("threshold", np.asarray(RAIN_THRESHOLDS, dtype=float)),
        "columns": ("column", np.asarray(SWEEP_COLUMNS, dtype=str)),
    }
    for product, fixture in RAIN_SOURCES:
        series = inputs[fixture]
        for threshold in RAIN_THRESHOLDS:
            result = _rain_selection(series.copy(), product=product, threshold=float(threshold))
            summary, tseries = _legacy_tables(result, series)
            name = f"{product}__threshold_{threshold:.1f}mm"
            data.update(_pack(f"{name}_event_summary", summary))
            data.update(_pack(f"{name}_event_tseries", tseries))
            data[name] = ((), float(result.criterion.threshold))
            data[f"{name}_event_return_rate"] = ((), float(result.realized_rate))
    return xr.Dataset(data)


def _surge_events(series: pd.Series, product: str, threshold: float) -> tuple[pd.DataFrame, pd.DataFrame]:
    """The legacy summary and series tables of one record's surge events, bounded at the level the unit's lift declares.

    The selection is the surge pair's pre-refactor side. The level that bounds an event is not configuration on that
    side. The lift declares 1.0 ft, which is not the legacy script's value of 2 ft that the side carries, so the
    declared level is put in for the call.
    """
    limit = replace(surge_selection.LEGACY_SURGE, event_limit_level=SURGE_EVENT_LIMIT_FT)
    with mock.patch.object(surge_selection, "LEGACY_SURGE", limit):
        result = _surge_selection(series.copy(), product=product, threshold=float(threshold))
    return _legacy_surge_tables(result, series)


def _covered_years(series: pd.Series) -> float:
    """The years the legacy cell counts a record as holding: its dates with a row, in years of 365 days."""
    return len(pd.Series(series.index.date).unique()) / 365


def _surge_comparison(
    saved: list, asked: list, first: pd.Series, second: pd.Series, dataset: str, prefix: str, **layout
) -> None:
    """The histogram one legacy comparison without resampling saves, from the licence's tests and figure."""
    asked.append(SURGE_MKDIR)  # the cell's comparison asks for its folder each time
    figure = sample_comparison_figure(
        first, second, dataset, two_sample_tests(first, second, alpha=COMPARISON_ALPHA), **layout
    )
    _, name = comparison_file_names(SURGE_FOLDER, dataset, pair_description(first, second), prefix)
    saved.append((name, _figure_components(figure)))


@registers(unit="_b2_event_selection.py:412-552")
def surge_threshold_experiment(part, inputs):
    """The joined summaries, window counts, yearly series and comparison figures of two water level records.

    The finer record is resampled to the hour. Each record's events are the surge selection's pre-refactor side with its
    event statistics joined on, the window counts are `rolling_occurrence_counts` over the pre-refactor calendar, and the
    figures are the licence's two-sample tests and histogram. The tables returned are the last threshold's, as the cell
    leaves them; the folder requests, the captions and the start years are the cell's.
    """
    statistics = function_for(STATISTICS_PAIR, PRE_REFACTOR)
    records = {
        "6min": inputs["ids_wlevels_6min"]["surge_ft"].resample("h").nearest(),
        "hrly": inputs["ids_wlevels_hrly"]["surge_ft"],
    }
    products = {"6min": "6min_surge_data", "hrly": "hourly_surge_data"}
    names = {"6min": "wlevel_6min_resampled_to_hourly", "hrly": "wlevel_hrly"}
    calendars = {
        key: function_for(CALENDAR_PAIR, PRE_REFACTOR)(series.to_frame("reading"), ("reading",))
        for key, series in records.items()
    }
    fine_years = _covered_years(records["6min"])
    saved: list = []
    asked = [f"rmtree|{SURGE_FOLDER}", SURGE_MKDIR]  # the cell empties and makes the folder first
    for threshold in SURGE_THRESHOLDS:
        summaries, windows, per_year = {}, {}, {}
        for key, series in records.items():
            summary, tseries = _surge_events(series, products[key], threshold)
            result = statistics(tseries["surge_ft"], None, SURGE_DURATIONS, variable="surge", aggregation="mean")
            table = _legacy_table(result, "surge_ft", "mean", None)
            summaries[key] = summary.join(table, rsuffix="_right")
            windows[key] = rolling_occurrence_counts(
                calendars[key].to_frame("valid"), summaries[key], "surge_event_start", WINDOW_DAYS
            )
            per_year[key] = windows[key][f"n_events_prev{WINDOW_DAYS}d"].rename(names[key])
        statistic_columns = [column for column in table.columns if "tstep" not in column]
        hourly = records["hrly"]
        last_start = per_year["hrly"].index.min().year - START_YEAR_STEP
        for start_year in np.arange(per_year["6min"].index.min().year, last_start, -START_YEAR_STEP):
            first = per_year["6min"].resample("YE").nearest()
            second = per_year["hrly"][per_year["hrly"].index.year >= start_year].resample("YE").nearest()
            prefix = f"threshold_{threshold:.1f}ft_hrly_data_startyear_{start_year}"
            _surge_comparison(
                saved,
                asked,
                first,
                second,
                "n_per_year",
                prefix,
                bins=np.arange(0, max(first.max(), second.max()) + 1, 1),
                include_kde=False,
                supplementary_text=(
                    f"\n(threshold = {threshold:.1f}ft, hrly data from {start_year} to {second.index.max().year}, "
                    f"6min data from {first.index.min().year} to {first.index.max().year})"
                ),
            )
            since = summaries["hrly"]["surge_event_start"].dt.year >= start_year
            hourly_years = _covered_years(hourly[hourly.index.year >= start_year])
            for dataset in statistic_columns:
                first = summaries["6min"][dataset].rename(names["6min"])
                second = summaries["hrly"][since][dataset].rename(names["hrly"])
                _surge_comparison(
                    saved,
                    asked,
                    first,
                    second,
                    dataset,
                    prefix,
                    bins=30,
                    include_kde=True,
                    supplementary_text=(
                        f"\nthreshold = {threshold:.1f}ft\nhrly data from {start_year} to {hourly.index.max().year}, "
                        f"6min data from {records['6min'].index.min().year} to {records['6min'].index.max().year})"
                        f"\nn and n-per-year for 6min ({len(first):.0f}, {len(first) / fine_years:.2f}) and hourly "
                        f"({len(second):.0f}, {len(second) / hourly_years:.2f}) datasets"
                    ),
                )
    data = {
        "n_yrs_wlevel_6min": ((), int(np.ceil(fine_years))),
        "thresholds": ("threshold", np.asarray(SURGE_THRESHOLDS, dtype=float)),
        "asked": ("asked_entry", np.asarray(asked, dtype=str)),
        "n_saved": ((), len(saved)),
    }
    for key in ("hrly", "6min"):
        data.update(_pack(f"df_{key}_wlevel_event_summaries", summaries[key]))
        data.update(_pack(f"df_valid_and_occurance_{key}", windows[key]))
        data.update(_pack(f"n_per_year_{key}", per_year[key].to_frame()))
    data.update(_pack("s_dataset1", first.to_frame()))
    data.update(_pack("s_dataset2", second.to_frame()))
    for number, (path, figure) in enumerate(saved):
        tag = f"fig{number:02d}"
        data[f"{tag}__path"] = ((), path)
        data[f"{tag}__kwargs"] = ((), repr([]))
        _pack_components(data, tag, figure)
    return xr.Dataset(data)


# lane anchor L2: the licence-pairs unit (`_b2_event_selection.py:154-268`, `_b2_event_selection.py:325-347`)

# The legacy rain sweep the two units read: the thresholds of the sweep cell, and the durations, draw count, level and
# rolling window the comparison cell states.
RAIN_THRESHOLDS = np.linspace(40, 60, 5)
RAIN_DURATIONS = tuple(pd.Timedelta(hours=hours) for hours in (1, 6, 12))
SCATTER_THRESHOLD = 60.0  # the threshold whose event series the scatter cell was run on
COMPARISON_BOOTSTRAPS = 3
COMPARISON_ALPHA = 0.05
WINDOW_DAYS = 365
THRESHOLD_FOLDER = "event_selection/plots_rain_and_surge_event_selection/threshold_selection_rain/"
THRESHOLD_MKDIR = f"mkdir|{THRESHOLD_FOLDER}|[('exist_ok', True), ('parents', True)]"
# The legacy source names of the comparison cell, as (name in the event identifiers, fixture).
RAIN_SOURCES = (("mrms", "ids_rain_mrms"), ("aorc", "ids_rain_aorc"), ("ncei_hrly", "ids_rain_ncei"))
LEGACY_SCATTER_SIZE = [6.4, 4.8, 100.0]
SCATTER_LABELS = ["mm_per_hr_mrms", "mm_per_hr_aorc"]


def _rain_events(inputs, product: str, fixture: str, threshold: float) -> tuple[pd.DataFrame, pd.DataFrame]:
    """The legacy summary and series tables of one source's events, from the rain selection's pre-refactor side."""
    series = inputs[fixture]
    result = _rain_selection(series.copy(), product=product, threshold=float(threshold))
    return _legacy_tables(result, series)


def _figure_components(figure) -> dict:
    """What one figure holds, axes by axes, in the components the comparison cell's lift records."""
    axes_records = []
    for axes in figure.axes:
        legend = axes.get_legend()
        axes_records.append(
            {
                "title": axes.get_title(),
                "labels": [axes.get_xlabel(), axes.get_ylabel()],
                "lims": [float(v) for v in axes.get_xlim()] + [float(v) for v in axes.get_ylim()],
                "patch_meta": [
                    f"{type(b).__name__}|{to_hex(b.get_facecolor(), keep_alpha=True)}"
                    f"|{to_hex(b.get_edgecolor(), keep_alpha=True)}|{b.get_alpha()}|{b.get_fill()}"
                    for b in axes.patches
                ],
                "patch_data": [
                    float(v)
                    for b in axes.patches
                    for v in (
                        [b.get_x(), b.get_y(), b.get_width(), b.get_height()]
                        if isinstance(b, Rectangle)
                        else np.asarray(b.get_xy(), dtype=float).ravel()
                    )
                ],
                "lines": [
                    f"{line.get_label()}|{to_hex(line.get_color())}|{line.get_linestyle()}"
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
                "texts": [
                    f"{t.get_text()}|{[float(v) for v in t.get_position()]}|{float(t.get_fontsize())}"
                    for t in axes.texts
                ],
                "legend": [] if legend is None else [t.get_text() for t in legend.get_texts()],
            }
        )
    suptitle = figure._suptitle.get_text() if figure._suptitle is not None else ""
    return {
        "suptitle": suptitle,
        "size": [float(v) for v in figure.get_size_inches()] + [float(figure.get_dpi())],
        "axes": axes_records,
    }


def _pack_components(data: dict, tag: str, figure: dict) -> None:
    """Add one figure's components to `data` as numbered components named from `tag`."""
    data[f"{tag}__suptitle"] = ((), figure["suptitle"])
    data[f"{tag}__size"] = (f"{tag}__size_field", np.asarray(figure["size"], dtype=float))
    data[f"{tag}__n_axes"] = ((), len(figure["axes"]))
    for index, panel in enumerate(figure["axes"]):
        name = f"{tag}__ax{index}"
        data[f"{name}__title"] = ((), panel["title"])
        for key, dimension, dtype in (
            ("labels", "label", str),
            ("lims", "lim", float),
            ("patch_meta", "patch", str),
            ("patch_data", "patch_point", float),
            ("lines", "line", str),
            ("scatter", "point", float),
            ("texts", "text", str),
            ("legend", "entry", str),
        ):
            data[f"{name}__{key}"] = (f"{name}__{dimension}", np.asarray(panel[key], dtype=dtype))


def _comparison(
    asked: list, saved: list, first: pd.Series, second: pd.Series, dataset: str, n_per_sample: int, threshold, **layout
):
    """The p-value figure and the histogram one legacy comparison saves, from the licence's comparison and figures.

    The figures and file names are the ones the units of `_utils.py:857-921` and `_utils.py:991-1055` register.
    """
    supplementary = f"(threshold = {threshold:.1f}mm)"
    comparison = compare_two_samples(
        first,
        second,
        n_bootstrap=COMPARISON_BOOTSTRAPS,
        n_per_sample=n_per_sample,
        alpha=COMPARISON_ALPHA,
        rng=np.random.default_rng(0),
    )
    pvalue_name, histogram_name = comparison_file_names(
        THRESHOLD_FOLDER, dataset, pair_description(first, second), f"threshold_{threshold:.1f}mm"
    )
    asked.append(THRESHOLD_MKDIR)  # the cell's comparison asks for its folder each time
    title = two_sample_title(dataset, first, second, COMPARISON_BOOTSTRAPS, n_per_sample, supplementary)
    pvalues = pvalue_distribution_figure(comparison.draw_table(), COMPARISON_ALPHA, title=title)
    histogram = sample_comparison_figure(
        first, second, dataset, comparison.full_table(), supplementary_text=supplementary, **layout
    )
    saved.append((pvalue_name, _figure_components(pvalues)))
    saved.append((histogram_name, _figure_components(histogram)))


@registers(unit="_b2_event_selection.py:154-268")
def rain_threshold_comparison(part, inputs):
    """The joined summaries, the window counts and the figures of the source comparison at every threshold.

    Each source's events are the rain selection's pre-refactor side with its event statistics joined on, the window
    counts are `rolling_occurrence_counts` over the pre-refactor calendar, and the comparisons are the licence's. The
    tables are the last threshold's, as the cell leaves them; the folder requests and the save keywords are the cell's.
    """
    statistics = function_for(STATISTICS_PAIR, PRE_REFACTOR)
    calendars = {
        product: function_for(CALENDAR_PAIR, PRE_REFACTOR)(inputs[fixture].to_frame("reading"), ("reading",))
        for product, fixture in RAIN_SOURCES
    }
    years = {product: len(inputs[fixture].index.year.unique()) for product, fixture in RAIN_SOURCES}
    saved: list = []
    asked = [f"rmtree|{THRESHOLD_FOLDER}", THRESHOLD_MKDIR]  # the cell empties and makes the folder first
    for threshold in RAIN_THRESHOLDS:
        summaries, windows, per_year = {}, {}, {}
        for product, fixture in RAIN_SOURCES:
            summary, tseries = _rain_events(inputs, product, fixture, threshold)
            result = statistics(tseries["mm_per_hour"], None, RAIN_DURATIONS, variable="rain", aggregation="mean")
            summaries[product] = summary.join(_legacy_table(result, "mm_per_hour", "mean", None), rsuffix="_right")
            windows[product] = rolling_occurrence_counts(
                calendars[product].to_frame("valid"), summaries[product], "rain_event_start", WINDOW_DAYS
            )
            per_year[product] = windows[product][f"n_events_prev{WINDOW_DAYS}d"]
        first = per_year["mrms"].rename("mrms")
        for product, name in (("aorc", "aorc"), ("ncei_hrly", "ncei_hourly")):
            second = per_year[product].rename(name)
            _comparison(
                asked,
                saved,
                first,
                second,
                "n_per_year",
                years["aorc"],
                threshold,
                bins=np.arange(0, max(first.max(), second.max()) + 1, 1),
                include_kde=False,
            )
        for dataset in ("depth_mm", "max_1hr_mean_mm_per_hour"):
            first = summaries["mrms"][dataset].rename("mrms")
            for product in ("aorc", "ncei_hrly"):
                second = summaries[product][dataset].rename(product)
                _comparison(
                    asked, saved, first, second, dataset, len(summaries["mrms"]), threshold, bins=30, include_kde=True
                )
    data = {
        "n_years_of_mrms": ((), years["mrms"]),
        "n_years_of_aorc": ((), years["aorc"]),
        "asked": ("asked_entry", np.asarray(asked)),
        "n_saved": ((), len(saved)),
    }
    for product, short in (("mrms", "mrms"), ("aorc", "aorc"), ("ncei_hrly", "ncei")):
        data.update(
            _pack(f"df_{product}_rainevent_summary", summaries[product])
            | _pack(f"df_valid_and_occurance_{short}", windows[product])
        )
    for number, (path, figure) in enumerate(saved):
        tag = f"fig{number:02d}"
        data[f"{tag}__path"] = ((), path)
        data[f"{tag}__kwargs"] = ((), repr([]))
        if len(figure["axes"]) > 1:
            data[f"{tag}__suptitle"] = ((), figure["suptitle"])
            data[f"{tag}__n_axes"] = ((), len(figure["axes"]))
            data[f"{tag}__test_names"] = (
                f"{tag}__axis",
                np.asarray([a["title"].split("\n")[0] for a in figure["axes"]], dtype=str),
            )
        else:
            _pack_components(data, tag, figure)
    return xr.Dataset(data)


def _grid_series(values: pd.Series, grid: pd.DatetimeIndex, unit: str) -> SeriesDocument:
    """`values` on `grid` as a source-document series, missing where `values` states nothing."""
    placed = values.reindex(grid)
    return SeriesDocument(
        grid[0],
        pd.Timedelta(grid.freq),
        unit,
        tuple(None if pd.isna(value) else float(value) for value in placed.to_numpy()),
    )


@registers(unit="_b2_event_selection.py:325-347")
def radar_against_gridded_rainfall(part, inputs):
    """The hourly pairs, the radar-step pairs and the two scatter panels, from `compose_licence_pairs` and `source_scatter`.

    Both sources' events are the rain selection's pre-refactor side at the threshold the cell was run at. The
    pre-selection document holds each source's event series on the radar step, the status series holds the
    bias-corrected values, and the licence's pairs are drawn by `source_scatter`. What the legacy cell adds to these is
    written here: its column names, the bias-corrected column beside the hourly pairs, the radar-step pairs before the
    hourly mean, and the layout of its two figures.
    """
    bias = inputs["ids_mrms_bias_corrected"]
    radar_summary, radar_tseries = _rain_events(inputs, "mrms", "ids_rain_mrms", SCATTER_THRESHOLD)
    _, gridded_tseries = _rain_events(inputs, "aorc", "ids_rain_aorc", SCATTER_THRESHOLD)
    radar = radar_tseries.reset_index("event_id")
    gridded = gridded_tseries["mm_per_hour"].droplevel("event_id")
    stamps = inputs["ids_rain_mrms"].index
    grid = pd.date_range(stamps[0], stamps[-1], freq="30min")
    events = CandidateEntry(
        SCATTER_THRESHOLD,
        tuple(
            EventEntry(str(number), row.rain_event_start, row.rain_event_end, {})
            for number, row in radar_summary.iterrows()
        ),
    )
    table = ObservedRecordAssemblyConfiguration(
        n_bootstrap=1,
        n_per_sample=1,
        alpha=COMPARISON_ALPHA,
        products={
            "radar": AssemblyProductConfiguration("radar_rainfall", 1, "ids.equivalence.radar"),
            "gridded": AssemblyProductConfiguration("gridded_rainfall", 2, "ids.equivalence.gridded"),
        },
    )
    payload = compose_licence_pairs(
        PreSelectionDocument(
            rain={
                "radar": _grid_series(radar["mm_per_hour"], grid, "mm/h"),
                "gridded": _grid_series(gridded, grid, "mm/h"),
            },
            surge={},
            covered_day_calendar=tuple(sorted(set(grid.date))),
            rainfall_day_calendar=tuple(sorted(set(grid.date))),
            water_level_day_calendar=tuple(sorted(set(grid.date))),
        ),
        PreSelectionStatus(radar={"radar": _grid_series(bias, grid, "status")}),
        PerSourceEventSets(rain={"radar": events}, surge={}),
        table,
    )
    # The legacy tables list the hours in time order and the events by their number.
    payload["hourly"] = sorted(payload["hourly"], key=lambda row: row["time"])
    payload["event"] = sorted(payload["event"], key=lambda row: int(row["event"]))
    hourly = pd.DataFrame(payload["hourly"])
    hourly_times = pd.DatetimeIndex(hourly["time"])
    pairs = pd.concat(
        [radar["mm_per_hour"].rename(SCATTER_LABELS[0]), gridded.rename(SCATTER_LABELS[1]), radar["event_id"]], axis=1
    ).dropna()
    data = _pack(
        "hourly",
        pd.DataFrame(
            {
                "event_id": hourly["event"].astype(float).to_numpy(),
                SCATTER_LABELS[0]: hourly["radar_rate"].to_numpy(),
                SCATTER_LABELS[1]: hourly["gridded_rate"].to_numpy(),
                "mm_per_hr_bias_corrected": bias.reindex(hourly_times).to_numpy(),
            },
            index=hourly_times.rename("date_time"),
        ),
    )
    data |= _pack("event_pairs", pairs.rename_axis("date_time").reset_index().set_index(["event_id", "date_time"]))
    drawn: dict = {}
    source_scatter(payload, record=drawn)
    data["n_figures"] = ((), len(drawn["panels"]))
    for number, panel in enumerate(drawn["panels"]):
        legacy = {
            "title": "",
            "labels": SCATTER_LABELS,
            "lims": panel["xlim"] + panel["ylim"],
            "patch_meta": [],
            "patch_data": [],
            "lines": [],
            "scatter": panel["scatter"],
            "texts": [],
            "legend": [],
        }
        _pack_components(data, f"fig{number}", {"suptitle": "", "size": LEGACY_SCATTER_SIZE, "axes": [legacy]})
    return xr.Dataset(data)


# lane anchor L3: the marginal-figure units (`__ref_ams_functions.py`, `_b4_selecting_marginals.py`, `_utils.py`)

EVENT_KEYS = ("compound_events", "rain_events", "surge_events")  # the order the legacy tables are built in
FIT_CUTOFF = 0.2  # `cvm_cutoff` and `ks_cutoff` of every legacy cell
FITS_DIRECTORY = "fitting/"
FIT_FIGURE_SIZE = [10.0, 9.0, 400.0]
FIT_SAVE_KEYWORDS = "[('bbox_inches', 'tight'), ('dpi', 400)]"
MKDIR_KEYWORDS = "[('exist_ok', True), ('parents', True)]"
LEGACY_VALUES_TITLE = "Density of Empirical (Gringerton) vs. Fitted CDF Values"


def _fit_figure(record: pd.Series, observations, transformed, positions, title: str) -> list[dict]:
    """The four axes of the legacy figure of one fit, from what `marginal` drew for its values."""
    parameters = [record["loc"], record["scale"]]
    if not np.isnan(record["shape"]):
        parameters.insert(0, record["shape"])
    drawn: dict = {}
    marginal(
        observations,
        transformed,
        positions,
        distributions.cdf(record["distribution"], parameters, transformed),
        family=record["distribution"],
        parameters=parameters,
        statistic=record.name,
        transformed_label=_transformation_label(record),
        title=title,
        record=drawn,
    )
    drawn["panels"][3]["title"] = LEGACY_VALUES_TITLE
    return drawn["panels"]


def _bars(panel: dict) -> list[dict]:
    return [patch for patch in panel["patches"] if patch["rectangle"] is not None]


def _patch_meta(panel: dict) -> list[str]:
    return [
        f"{patch['kind']}|{patch['facecolor']}|{patch['edgecolor']}|{patch['alpha']}|{patch['fill']}"
        for patch in panel["patches"]
    ]


@registers(unit="__ref_ams_functions.py:215-324")
def fitted_distribution_figure(part, inputs):
    """The data of the four panels for a plain, a fully transformed and a shifted fit, and the two saves."""
    data = {}
    saved = []
    cases = (("plain", "plots/plain.png"), ("transformed", "plots/transformed.png"), ("shifted", None))
    for number, (case, path) in enumerate(cases):
        row = inputs[f"ids_fit_{case}"].iloc[0].astype(object)
        record = row.drop("name").rename(row["name"])
        table = inputs[f"ids_table_{case}"]
        steps = []
        if not np.isnan(record["upper_bound"]):
            steps.append(Reflect(record["upper_bound"]))
        if record["scalar_shift"] != 0:
            steps.append(Shift(record["scalar_shift"]))
        if record["normalize"]:
            steps.append(Standardize(record["mean"], record["std"]))
        if record["boxcox"]:
            steps.append(BoxCox(record["lambda"], record["scalar_shift_for_boxcox"]))
        title = _figure_title(record, _Fitted(None, steps))
        panels = _fit_figure(
            record, table["observations_realspace"], table["observations_transformed"], table["cdf_emp"], title
        )
        data[f"call{number}__axes_shape"] = (f"call{number}__dim", np.asarray((2, 2), dtype=int))
        data[f"call{number}__suptitle"] = ((), title)
        data[f"call{number}__size"] = (f"call{number}__size_field", np.asarray(FIT_FIGURE_SIZE))
        for index, panel in enumerate(panels):
            name = f"call{number}__ax{index}"
            polygons = [patch["xy"].ravel() for patch in panel["patches"] if patch["xy"] is not None]
            lines = panel["lines"]
            data[f"{name}__title"] = ((), panel["title"])
            data[f"{name}__labels"] = (f"{name}__label", np.asarray([panel["xlabel"], panel["ylabel"]], dtype=str))
            data[f"{name}__lims"] = (f"{name}__lim", np.asarray(panel["xlim"] + panel["ylim"]))
            data[f"{name}__bars"] = (
                (f"{name}__bar", "bar_field"),
                np.asarray(
                    [
                        (bar["rectangle"][0], bar["rectangle"][2], bar["rectangle"][3], bar["alpha"] or 0.0)
                        for bar in _bars(panel)
                    ],
                    dtype=float,
                ).reshape(-1, 4),
            )
            data[f"{name}__colours"] = (
                f"{name}__bar",
                np.asarray([bar["facecolor"][:7] for bar in _bars(panel)], dtype=str),
            )
            data[f"{name}__patch_meta"] = (f"{name}__patch", np.asarray(_patch_meta(panel), dtype=str))
            data[f"{name}__polygon_data"] = (
                f"{name}__polygon_point",
                np.concatenate(polygons) if polygons else np.empty(0),
            )
            data[f"{name}__line_meta"] = (
                f"{name}__line",
                np.asarray(
                    [f"{line['label']}|{line['colour']}|{line['style']}|{line['x'].size}" for line in lines], dtype=str
                ),
            )
            data[f"{name}__line_data"] = (
                f"{name}__line_point",
                np.concatenate([np.concatenate((line["x"], line["y"])) for line in lines]) if lines else np.empty(0),
            )
            data[f"{name}__texts"] = (f"{name}__text", np.asarray([], dtype=str))
            data[f"{name}__legend"] = (f"{name}__entry", np.asarray(panel["legend"], dtype=str))
        if path is not None:
            saved.append((path, title))
    data["n_saved"] = ((), len(saved))
    for number, (path, title) in enumerate(saved):
        data[f"saved{number}__path"] = ((), path)
        data[f"saved{number}__kwargs"] = ((), FIT_SAVE_KEYWORDS)
        data[f"saved{number}__suptitle"] = ((), title)
    return xr.Dataset(data)


def _fit_tables(inputs) -> tuple[dict, dict, dict]:
    """The summaries, their statistics and the tables of candidate fits of the three event types."""
    suffix = {"surge_events": "surge", "rain_events": "rain", "compound_events": "combined"}
    summaries = {key: inputs[f"ids_marg_summary_{suffix[key]}"] for key in EVENT_KEYS}
    performance = {key: inputs[f"ids_marg_perf_{suffix[key]}"] for key in EVENT_KEYS}
    return summaries, {key: list(table.columns) for key, table in summaries.items()}, performance


def _drawn_fit(summary: pd.DataFrame, row: pd.Series) -> tuple[pd.Series, pd.DataFrame, str, list[dict]]:
    """Fit one row of the table of candidate fits: its record, its table of values, its title and its four axes."""
    sample = summary[row["data"]].dropna()
    spelling = _spelling(row["distribution"], row["fix_loc_to_min"])
    chain = _legacy_chain(row["upper_bound"], row["scalar_shift"], row["normalize"], row["boxcox"])
    record, table, fitted_family = _fit_record(sample, spelling, chain)
    values = sample.sort_values().to_numpy(dtype=float)
    # The legacy transformed sample, which `fit_chain` gives to the bit; the chain map evaluates a power a last place off.
    _, transformed = fit_chain(
        values,
        upper_bound=chain.upper_bound,
        shift=chain.shift,
        standardize=chain.standardize,
        boxcox=chain.boxcox,
    )
    stated = record.copy()
    stated["aic"] = legacy_metrics(legacy_fit_row(values, spelling, chain)).metrics["aic"].value
    title = _figure_title(stated, fitted_family)
    return record, table, title, _fit_figure(record, values, transformed, gringorten(transformed), title)


def _plot_fits(tables, key: str, saved: list, asked: list, name: str | None = None, folder: str | None = None):
    """The legacy plotter over one event type: every admitted fit, or the one `name` names, saved under `folder`.

    Returns the record and table of the last fit drawn, or None.
    """
    summaries, statistics, performance = tables
    directory = f"{FITS_DIRECTORY}plots_{key}/"
    if folder is not None:
        directory = f"{directory}{folder}/"
    asked.append(f"mkdir|{directory}|{MKDIR_KEYWORDS}")
    fitted = None
    fits = performance[key]
    for variable in statistics[key]:
        single = fits[fits["data"] == variable]
        best = single[(single.cvm_pval > FIT_CUTOFF) & (single.ks_pval > FIT_CUTOFF)]
        if len(best) == 0:
            break
        for _, row in best.iterrows():
            fit_name = _legacy_fit_name(row)
            if name is not None and fit_name != name:
                continue
            record, table, title, panels = _drawn_fit(summaries[key], row)
            fitted = record, table
            saved.append((f"{directory}{fit_name}.png", title, panels))
    return fitted


def _pack_fits(data: dict, saved: list, *, scatter: bool) -> None:
    """Add every saved figure as the components the units of the legacy plotter compare.

    The `_utils.py` units also compare the figure's own texts and each axes' scattered points, of which there are none.
    """
    data["n_saved"] = ((), len(saved))
    for number, (path, title, panels) in enumerate(saved):
        tag = f"fig{number:02d}"
        first, _, rest = title.partition("\n")
        data[f"{tag}__path"] = ((), path)
        data[f"{tag}__kwargs"] = ((), FIT_SAVE_KEYWORDS)
        data[f"{tag}__scores_line"] = ((), first)
        data[f"{tag}__suptitle_rest"] = ((), rest)
        data[f"{tag}__size"] = (f"{tag}__size_field", np.asarray(FIT_FIGURE_SIZE))
        if scatter:
            data[f"{tag}__captions"] = (
                f"{tag}__caption",
                np.asarray([f"{title}|{TITLE_POSITION}|center"], dtype=str),
            )
        for index, panel in enumerate(panels):
            name = f"{tag}__ax{index}"
            patches = [
                np.asarray(patch["rectangle"], dtype=float)
                if patch["rectangle"] is not None
                else (patch["vertices"] if scatter else patch["xy"]).ravel()
                for patch in panel["patches"]
            ]
            lines = [
                f"{line['label']}|{line['colour']}|{line['style']}|{line['x'].tolist()}|{line['y'].tolist()}"
                for line in panel["lines"]
            ]
            data[f"{name}__title"] = ((), panel["title"])
            data[f"{name}__labels"] = (f"{name}__label", np.asarray([panel["xlabel"], panel["ylabel"]], dtype=str))
            data[f"{name}__lims"] = (f"{name}__lim", np.asarray(panel["xlim"] + panel["ylim"]))
            data[f"{name}__patch_meta"] = (f"{name}__patch", np.asarray(_patch_meta(panel), dtype=str))
            data[f"{name}__patch_data"] = (
                f"{name}__patch_point",
                np.concatenate(patches) if patches else np.empty(0),
            )
            data[f"{name}__lines"] = (f"{name}__line", np.asarray(lines, dtype=str))
            if scatter:
                data[f"{name}__scatter"] = (f"{name}__point", np.empty(0))
            data[f"{name}__texts"] = (f"{name}__text", np.asarray([], dtype=str))
            data[f"{name}__legend"] = (f"{name}__entry", np.asarray(panel["legend"], dtype=str))


@registers(unit="_b4_selecting_marginals.py:182-188")
def every_admitted_fit_figures(part, inputs):
    """The figures of every admitted candidate fit of the three event types, and the folders asked for."""
    tables = _fit_tables(inputs)
    saved: list = []
    asked: list = []
    for key in EVENT_KEYS:
        _plot_fits(tables, key, saved, asked)
    data = {"asked": ("asked_entry", np.asarray([entry.removeprefix("mkdir|") for entry in asked], dtype=str))}
    _pack_fits(data, saved, scatter=False)
    return xr.Dataset(data)


# The hand-picked fits of each event type's coarse selection cell, in the cell's order.
COARSE_FITS = {
    "surge_events": (
        "surge_peak_ft_cvm-0.89_trns_1_shift_dist-gamma",
        "surge_peak_ft_cvm-0.86_trns_1_shift_dist-weibull_min_fixed_loc",
        "surge_peak_ft_cvm-0.86_notrns_dist-weibull_min_fixed_loc",
        "precip_depth_mm_cvm-0.72_trns_1_ub_dist-genpareto",
        "precip_depth_mm_cvm-0.38_trns_1_ub_dist-genpareto_fixed_loc",
        "max_mean_1hrsurge_peak_after_4hrrain_peak_h_cvm-0.85_notrns_dist-gumbel_l",
        "max_4hr_mean_mm_per_hr_cvm-0.91_notrns_dist-genpareto_fixed_loc",
        "max_4hr_mean_mm_per_hr_cvm-0.76_notrns_dist-genpareto",
        "max_4hr_mean_mm_per_hr_cvm-0.51_notrns_dist-weibull_min_fixed_loc",
    ),
    "rain_events": (
        "surge_peak_ft_cvm-0.96_trns_1_ub_dist-exponpow",
        "precip_depth_mm_cvm-0.96_notrns_dist-weibull_min_fixed_loc",
        "max_mean_1hrsurge_peak_after_16hrrain_peak_h_cvm-0.98_notrns_dist-t",
        "max_4hr_mean_mm_per_hr_cvm-0.96_notrns_dist-chi",
    ),
    "compound_events": (
        "surge_peak_ft_cvm-0.96_trns_1_bxcx_dist-weibull_min_fixed_loc",
        "surge_peak_ft_cvm-0.94_trns_2_shift_bxcx_dist-weibull_min_fixed_loc",
        "surge_peak_ft_cvm-0.94_trns_1_shift_dist-weibull_min_fixed_loc",
        "surge_peak_ft_cvm-0.94_notrns_dist-weibull_min_fixed_loc",
        "precip_depth_mm_cvm-0.91_trns_1_bxcx_dist-weibull_min_fixed_loc",
        "precip_depth_mm_cvm-0.86_notrns_dist-genpareto",
        "precip_depth_mm_cvm-0.85_trns_1_shift_dist-weibull_min_fixed_loc",
        "precip_depth_mm_cvm-0.85_notrns_dist-weibull_min_fixed_loc",
        "precip_depth_mm_cvm-0.83_trns_1_shift_dist-genpareto",
        "max_mean_16hrsurge_peak_after_24hrrain_peak_h_cvm-0.94_notrns_dist-weibull_min",
        "max_mean_16hrsurge_peak_after_24hrrain_peak_h_cvm-0.93_notrns_dist-genextreme",
        "max_4hr_mean_mm_per_hr_cvm-0.97_trns_1_bxcx_dist-t",
        "max_4hr_mean_mm_per_hr_cvm-0.67_trns_1_bxcx_dist-weibull_min_fixed_loc",
        "max_4hr_mean_mm_per_hr_cvm-0.81_notrns_dist-genextreme",
        "max_4hr_mean_mm_per_hr_cvm-0.75_notrns_dist-lognorm",
        "max_4hr_mean_mm_per_hr_cvm-0.65_notrns_dist-gamma",
        "max_4hr_mean_mm_per_hr_cvm-0.7_trns_1_bxcx_dist-weibull_min",
        "max_4hr_mean_mm_per_hr_cvm-0.5_notrns_dist-weibull_min_fixed_loc",
    ),
}


def _covered(tables, key: str, names, folder: str, saved: list, asked: list) -> pd.Series:
    """Draw each named fit of one event type; return which of its statistics a name covers."""
    statistics = tables[1][key]
    covered = pd.Series(data=False, index=statistics).astype(bool)
    for name in names:
        _plot_fits(tables, key, saved, asked, name=name, folder=folder)
        for variable in statistics:
            if variable in name:
                covered.loc[variable] = True
    return covered


def _coarse_selection(key: str, inputs) -> xr.Dataset:
    """One coarse selection cell: the figures of its hand-picked fits and the statistics they account for."""
    saved: list = []
    asked: list = []
    covered = _covered(_fit_tables(inputs), key, COARSE_FITS[key], "slxn_coarse", saved, asked)
    data = {
        "asked": ("asked_entry", np.asarray([entry.removeprefix("mkdir|") for entry in asked], dtype=str)),
        "which_event_key": ((), key),
        "accounted_vars": ("accounted_var", np.asarray(covered.index, dtype=str)),
        "accounted_flags": ("accounted_var", covered.to_numpy(dtype=bool)),
    }
    _pack_fits(data, saved, scatter=False)
    return xr.Dataset(data)


@registers(unit="_b4_selecting_marginals.py:189-208")
def coarse_surge_fit_selection(part, inputs):
    """The hand-picked fits of the surge-only events."""
    return _coarse_selection("surge_events", inputs)


@registers(unit="_b4_selecting_marginals.py:209-221")
def coarse_rain_fit_selection(part, inputs):
    """The hand-picked fits of the rain-only events."""
    return _coarse_selection("rain_events", inputs)


@registers(unit="_b4_selecting_marginals.py:222-249")
def coarse_combined_fit_selection(part, inputs):
    """The hand-picked fits of the combined events."""
    return _coarse_selection("compound_events", inputs)


@registers(unit="_utils.py:1065-1197")
def admitted_fits_and_named_fit(part, inputs):
    """Every admitted fit drawn, then one named fit drawn and returned."""
    tables = _fit_tables(inputs)
    saved: list = []
    asked: list = []
    for key in EVENT_KEYS:
        _plot_fits(tables, key, saved, asked)
    data = {"n_saved_all": ((), len(saved)), "asked": ("asked_entry", np.asarray(asked, dtype=str))}
    _pack_fits(data, saved, scatter=True)  # the legacy unit packs the figures before it draws the named fit
    before = len(saved)
    name = "precip_depth_mm_cvm-0.96_notrns_dist-weibull_min_fixed_loc"
    record, table = _plot_fits(tables, "rain_events", saved, asked, name=name, folder="slxn_final")
    data["named_figures"] = ((), len(saved) - before)
    # The legacy function totals its two relative-difference scores with the built-in `sum`, to the last place.
    observed, fitted = table["observations_realspace"], table["x_fit_at_empirical_cdf_val_realspace"]
    relative = (observed - fitted) / observed
    record["msdi"] = sum(relative**2) / len(observed)
    record["madi"] = sum(abs(relative)) / len(observed)
    scores = {"aic", "cvm_pval", "ks_pval"}
    kept = [field for field in record.index if field not in scores]
    data["fit_index"] = ("fit_field", np.asarray(kept, dtype=str))
    data["fit_values"] = ("fit_field", np.asarray([str(record[field]) for field in kept], dtype=str))
    data["fit_scores"] = ("fit_score", np.asarray([float(record[field]) for field in sorted(scores)]))
    data["table_columns"] = ("table_column", np.asarray(table.columns, dtype=str))
    for column in table.columns:
        data[f"table__{column}"] = ("table_row", table[column].to_numpy())
    return xr.Dataset(data)


@registers(unit="_utils.py:1239-1256")
def hand_picked_fit_coverage(part, inputs):
    """The statistics three lists of named fits cover, and the figures drawn for them."""
    tables = _fit_tables(inputs)
    calls = (
        (
            "surge_events",
            (
                "surge_peak_ft_cvm-0.89_trns_1_shift_dist-gamma",
                "precip_depth_mm_cvm-0.72_trns_1_ub_dist-genpareto",
                "max_mean_1hrsurge_peak_after_4hrrain_peak_h_cvm-0.85_notrns_dist-gumbel_l",
                "max_4hr_mean_mm_per_hr_cvm-0.91_notrns_dist-genpareto_fixed_loc",
            ),
        ),
        (
            "surge_events",
            (
                "surge_peak_ft_cvm-0.86_notrns_dist-weibull_min_fixed_loc",
                "precip_depth_mm_cvm-0.38_trns_1_ub_dist-genpareto_fixed_loc",
            ),
        ),
        (
            "rain_events",
            (
                "surge_peak_ft_cvm-0.96_trns_1_ub_dist-exponpow",
                "no_such_fit_dist-t",
                "max_4hr_mean_mm_per_hr_cvm-0.96_notrns_dist-chi",
            ),
        ),
    )
    saved: list = []
    asked: list = []
    data = {}
    for number, (key, names) in enumerate(calls):
        covered = _covered(tables, key, names, "slxn_coarse", saved, asked)
        data[f"call{number}__vars"] = (f"call{number}__var", np.asarray(covered.index, dtype=str))
        data[f"call{number}__covered"] = (f"call{number}__var", covered.to_numpy(dtype=bool))
    data["asked"] = ("asked_entry", np.asarray(asked, dtype=str))
    _pack_fits(data, saved, scatter=True)
    return xr.Dataset(data)


# lane anchor L4: the dependence units (`_b5_fit_vine_copulas.py:241-291`)


ALPHA = 0.05
# the sample size the lift of lines 253-291 assigns to the four draws of the cell, in place of its 1000 and 500
SHORT_SAMPLES = 50
# each event type of the cell with the setting short-listed for it and the short name of its fixture
SHORT_LISTED = (("surge_events", 0, "surge"), ("rain_events", 7, "rain"), ("compound_events", 1, "compound"))


@registers(unit="_b5_fit_vine_copulas.py:241-252")
def settings_kept_and_saved(part, inputs):
    """The settings whose Kendall's tau and Cramer-von Mises p-values all lie in the legacy interval, held and saved.

    The dependence page publishes these p-values as metric columns a person filters on; the legacy interval filter and
    the csv round trip of its table are the cell's own layout and are written here.
    """
    table = inputs["ids_sensitivity_pvalues"]
    p_values = table[[*table.filter(like="kendall_tau_pvalue").columns, "pvalue"]]
    kept = table[((p_values >= ALPHA) & (p_values <= 1 - ALPHA)).all(axis=1)]
    saved = pd.read_csv(io.StringIO(kept.to_csv()), index_col=0)
    data = {"alpha": ((), ALPHA)}
    data.update(_pack("kept", kept))
    data.update(_pack("saved", saved))
    return xr.Dataset(data)


class _VineFigures:
    """The `plt` the legacy goodness-of-fit functions draw with: a record of what each saved figure holds."""

    def __init__(self):
        self.saved: list[tuple[str, list[dict]]] = []

    @staticmethod
    def _panel(axes) -> dict:
        patches = [
            f"{type(patch).__name__}|{matplotlib.colors.to_hex(patch.get_facecolor(), keep_alpha=True)}|{patch.get_alpha()}"
            f"|{[float(v) for v in (patch.get_x(), patch.get_y(), patch.get_width(), patch.get_height())]}"
            if isinstance(patch, matplotlib.patches.Rectangle)
            else f"{type(patch).__name__}|{[float(v) for v in np.asarray(patch.get_path().vertices, dtype=float).ravel()]}"
            for patch in axes.patches
        ]
        return {
            "xlabel": axes.get_xlabel(),
            "ylabel": axes.get_ylabel(),
            "title": axes.get_title(),
            "observed": sorted(float(line.get_xdata()[0]) for line in axes.lines if line.get_linestyle() == "--"),
            "patches": patches,
            "texts": [text.get_text() for text in axes.texts],
        }

    def subplots(self, *args, **kwargs):
        return matplotlib.pyplot.subplots(*args, **kwargs)

    def savefig(self, path, **kwargs):
        self.saved.append((str(path), [self._panel(axes) for axes in matplotlib.pyplot.gcf().axes]))

    def clf(self):
        matplotlib.pyplot.clf()

    def tight_layout(self, *args, **kwargs):
        matplotlib.pyplot.tight_layout(*args, **kwargs)


def _seaborn_histogram(axes, values, bins):
    """The histogram of the legacy figures, which draw with seaborn where the pre-refactor side uses matplotlib's."""
    seaborn.histplot(values, bins=bins, kde=False, ax=axes)


def _title_pair_panels(event_type: str, observed: pd.DataFrame, simulated: pd.DataFrame, pair_figures: list) -> None:
    """Title each pair figure's observed and simulated panels from the points and titles `vine_gof` drew.

    The legacy pair figure names, per panel, the number of points and their Kendall's tau.
    """
    taus = [
        (first, second, kendalltau(observed[first], observed[second])[0])
        for first, second in itertools.combinations(observed.columns, 2)
    ]
    drawn: dict = {}
    vine_gof(observed, simulated, taus, title=event_type, record=drawn)
    for (_, panels), panel in zip(pair_figures, drawn["panels"], strict=True):
        seen = np.reshape(panel["observed"], (-1, 2))
        cloud = np.reshape(panel["simulated"], (-1, 2))
        observed_tau = panel["title"].rsplit(" ", 1)[1]
        panels[0]["title"] = f"Observed Data (n={len(seen)})\nKendall's Tau: {observed_tau}"
        panels[1]["title"] = f"Simulated Data (n={len(cloud)})\nKendall's Tau: {kendalltau(*cloud.T)[0]:.2f}"


@registers(unit="_b5_fit_vine_copulas.py:253-291")
def short_listed_control_figures(part, inputs):
    """The goodness-of-fit figures of the short-listed setting of each event type, at the lift's sample sizes.

    The draws are dependence-modelling's pre-refactor draw, seeded as the lift seeds it, and the tests behind the
    histograms are its pre-refactor checks. The observed and simulated panels of each pair are titled from `vine_gof`.
    The legacy folders of the figures and the layout of the figure record are written here.
    """
    library = dependence_registrations._Library(int(inputs["seed"]))
    vine = library.vine(pyvinecopulib.Vinecop.from_json(str(inputs["ids_vinecop_json"][0])))
    tables = dependence_registrations._Pandas(
        {
            f"{event_type}_empirical_vs_fitted.csv": inputs[
                f"ids_cdf_long_{'combined' if short == 'compound' else short}"
            ]
            for event_type, _, short in SHORT_LISTED
        }
    )
    recorder = _VineFigures()
    draws: list[pd.DataFrame] = []
    draw = legacy_fit_tests.simulate_from_copula

    def recording_draw(*args, **kwargs):
        draws.append(draw(*args, **kwargs))
        return draws[-1]

    with (
        mock.patch.object(legacy_fit_tests, "pd", tables),
        mock.patch.object(legacy_fit_tests, "simulate_from_copula", recording_draw),
        mock.patch.object(matplotlib.axes.Axes, "hist", _seaborn_histogram),
    ):
        for event_type, control, _ in SHORT_LISTED:
            observed = legacy_fit_tests.format_fitted_cdf_values_for_fitting_copula(event_type)
            draws.clear()
            dependence_registrations._run_with_recorders(
                recorder,
                legacy_fit_tests.create_vinecop_gof_plots,
                df_obs=observed,
                cop_fitted=vine,
                n_for_density_plot=SHORT_SAMPLES,
                n_for_marginal_cdf_comparison=SHORT_SAMPLES,
                n_for_montecarlo_tau_test=SHORT_SAMPLES,
                n_for_montecarlo_cvm_test=SHORT_SAMPLES,
                alpha=ALPHA,
                fldr_plots=f"<tmp>/plots_{event_type}_control_testing/cntrl_idx{control}/",
                event_key=event_type,
            )
            # the pair comparison draws the last sample of the run, the one its density panels show
            pairs = len(observed.columns) * (len(observed.columns) - 1) // 2
            _title_pair_panels(event_type, observed, draws[-1], recorder.saved[-pairs:])

    data = {"n_saved": ((), len(recorder.saved))}
    for number, (path, panels) in enumerate(recorder.saved):
        tag = f"fig{number:03d}"
        data[f"{tag}__path"] = ((), path)
        data[f"{tag}__n_axes"] = ((), len(panels))
        data[f"{tag}__xlabels"] = (f"{tag}__axis", np.asarray([p["xlabel"] for p in panels], dtype=str))
        data[f"{tag}__ylabels"] = (f"{tag}__axis", np.asarray([p["ylabel"] for p in panels], dtype=str))
        data[f"{tag}__observed"] = (f"{tag}__line", np.asarray([v for p in panels for v in p["observed"]], dtype=float))
        titles = [p["title"] for p in panels]
        for group, prefix in (("titles_observed", "Observed Data"), ("titles_simulated", "Simulated Data")):
            data[f"{tag}__{group}"] = (
                f"{tag}__{group}_axis",
                np.asarray([t for t in titles if t.startswith(prefix)], dtype=str),
            )
        for index, panel in enumerate(panels):
            name = f"{tag}__ax{index}"
            data[f"{name}__patches"] = (f"{name}__patch", np.asarray(panel["patches"], dtype=str))
            data[f"{name}__texts"] = (f"{name}__text", np.asarray(panel["texts"], dtype=str))
    return xr.Dataset(data)
