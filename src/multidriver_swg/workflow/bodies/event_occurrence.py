"""The `event_occurrence_counts` and `event_occurrence_candidates` row bodies, and their figure pages.

`event_occurrence_counts` reads the joint, rainfall and water-level covered-day calendars of `observed_record.json`
(through their readers in `event_frequency_assessment.artifact`) and the observed events of `event_set.json` (through
`read_event_set`), builds the observed occurrence record through `observed_record`, draws the simulated record through
the selected side of `event-occurrence-modelling.simulated-counts`, numbers the simulated events' slots through the
selected side of `event-occurrence-modelling.event-numbering`, reads the per-type observed rates through the selected
side of `event-occurrence-modelling.event-rate`, and writes the two records and the slot table through their DR-4
writers.
Its figure page carries the simulated-against-observed count histograms, the monthly charts and the type shares of
the observed events, and the observed rates table.

`event_occurrence_candidates` reads the slot table through `read_slot_table`, the joint models through
`read_joint_models`, the accepted marginals document and the event set; for each fitted class it rebuilds that
class's marginal maps through `marginal_maps`, builds the simulated-side typing predicate from the selected side of
`combined-event-identification.simulated-type` and the event set's resolved criteria, calls `supply_candidates` to
draw and keep the class's pool, and writes the pools and the rejected draws through their DR-4 writers. A slot type
the joint models do not hold is refused with `OccurrenceRowError` naming each such type, before any output is
written. Its figure page carries each type's pool counts and, where the event set states both observed thresholds and
every plotted statistic has a sample, the observed-versus-simulated comparison chart of
`event_statistics_comparison`: the type's surge-peak statistic is passed under the name the chart function marks
the surge threshold on (`surge_peak_ft`), no rain statistic is the event's rain depth the rain threshold is measured
on, and the chart draws the threshold row as a vertical line and each two-sample test's result as panel text.

The pre-refactor side of `combined-event-identification.simulated-type` is fed through `legacy_typing`, and the
pre-refactor side of `event-occurrence-modelling.candidate-keep` filters the labelled draws through the supply's
`keep` argument.

`rejected_draws.json` carries the per-type counts `supply_candidates` returns (`drawn`, `invalid`, `other_type`) and
the vectors it rejected: the invalid vectors and the valid vectors of another type, in draw order. The counts add up:
`drawn == kept + invalid + other_type`.

An upstream stub writes a zero-byte input file. A body treats a zero-byte declared input as an upstream row that
computed nothing, writes its declared outputs empty and returns no `SeedOrigin`, so a stub-graph run does not stop
at either row.

Not established: that the pre-refactor simulated-count draw's `ceil(1.5 x configured years)` record fits any
consumer that assumes the configured synthetic-year count; the writer's configured-year check is applied on the
current side alone because the legacy draw deliberately oversimulates.
"""

from __future__ import annotations

import html
import json
import math
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pandas as pd
from matplotlib.figure import Figure

from multidriver_swg.boundary_condition_output.output_sisters import LEGACY_EVENT_TYPE
from multidriver_swg.combined_event_identification.configuration import RAIN, SURGE
from multidriver_swg.combined_event_identification.criterion import AllOf, AnyOf, Pair, read_criterion
from multidriver_swg.combined_event_identification.event_set import EventSetDocument, read_event_set
from multidriver_swg.combined_event_identification.pairing import EventType
from multidriver_swg.combined_event_identification.predicates import TypingBasis
from multidriver_swg.combined_event_identification.statistics import PEAK, StatisticKey
from multidriver_swg.dependence_modelling.artifact import JointModelArtifact
from multidriver_swg.dependence_modelling.fit import read_joint_models
from multidriver_swg.event_frequency_assessment.artifact import (
    covered_day_calendar,
    rainfall_day_calendar,
    water_level_day_calendar,
)
from multidriver_swg.event_frequency_assessment.multivariate import marginal_maps
from multidriver_swg.event_occurrence_modelling import (
    CandidatePool,
    RejectedDraws,
    count_histograms,
    monthly_occurrence,
    observed_record,
    read_slot_table,
    supply_candidates,
    type_shares,
    write_candidate_pools,
    write_occurrence_record,
    write_rejected_draws,
    write_slot_table,
)
from multidriver_swg.event_occurrence_modelling.candidate_supply import SURGE_STATISTIC, event_statistics_comparison
from multidriver_swg.event_occurrence_modelling.event_slots import EVENT_TYPE
from multidriver_swg.event_occurrence_modelling.occurrence_record import COUNT_COLUMNS, EVENT_TYPES
from multidriver_swg.event_occurrence_modelling.record_years import CALENDAR_COLUMNS
from multidriver_swg.pairs import CURRENT, PRE_REFACTOR
from multidriver_swg.run_configuration.seed_propagation import SeedOrigin, seed_keyring
from multidriver_swg.workflow.bodies.legacy_typing import legacy_typing
from multidriver_swg.workflow.bodies.settings import DeclaredSettings, declared_settings
from multidriver_swg.workflow.stubs import run_stub_body

if TYPE_CHECKING:
    from multidriver_swg.workflow.rule_bodies import RuleContext

OBSERVED_RECORD_FILE = "observed_record.json"
EVENT_SET_FILE = "event_set.json"
OBSERVED_OCCURRENCE_FILE = "observed_occurrence.json"
SIMULATED_OCCURRENCE_FILE = "simulated_occurrence.json"
EVENT_SLOTS_FILE = "event_slots.json"
OCCURRENCE_FIGURES_FILE = "occurrence_figures.html"
JOINT_MODEL_FILE = "joint_model.json"
ACCEPTED_MARGINALS_FILE = "accepted_marginals.json"
CANDIDATE_POOLS_FILE = "candidate_pools.json"
REJECTED_DRAWS_FILE = "rejected_draws.json"
CANDIDATE_FIGURES_FILE = "candidate_figures.html"

SIMULATED_COUNTS_PAIR = "event-occurrence-modelling.simulated-counts"
EVENT_NUMBERING_PAIR = "event-occurrence-modelling.event-numbering"
EVENT_RATE_PAIR = "event-occurrence-modelling.event-rate"
CANDIDATE_KEEP_PAIR = "event-occurrence-modelling.candidate-keep"
SIMULATED_TYPE_PAIR = "combined-event-identification.simulated-type"

SVG_SALT = "multidriver-swg-event-occurrence"
SERIES_COLOURS = {"Observed": "#008000", "Simulated": "#0000ff"}
PANEL_ORDER = ("any", *EVENT_TYPES)
MONTHLY_ORDER = EVENT_TYPES[::-1]
CRITERION = Pair | AnyOf | AllOf


class OccurrenceRowError(ValueError):
    """An event-occurrence row whose inputs, settings or selected pair sides it cannot honour."""


def _upstream_is_stub(inputs: Mapping[str, Path]) -> bool:
    """Whether any declared input is a zero-byte file an upstream stub left."""
    return any(Path(path).stat().st_size == 0 for path in inputs.values())


def _text_setting(settings: DeclaredSettings, name: str) -> str:
    """The non-empty text setting `name`, refused naming the setting otherwise."""
    value = settings.key(name)
    if not isinstance(value, str) or not value:
        raise OccurrenceRowError(f"the run's setting {name!r} is {value!r}: it is non-empty text")
    return value


def _whole_setting(settings: DeclaredSettings, name: str) -> int:
    """The positive whole-number setting `name`, refused naming the setting otherwise."""
    value = settings.key(name)
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise OccurrenceRowError(f"the run's setting {name!r} is {value!r}: it is a positive whole number")
    return value


def _number_setting(settings: DeclaredSettings, name: str) -> float:
    """The finite non-negative number setting `name`, refused naming the setting otherwise."""
    value = settings.key(name)
    if isinstance(value, bool) or not isinstance(value, int | float) or not math.isfinite(float(value)) or value < 0:
        raise OccurrenceRowError(f"the run's setting {name!r} is {value!r}: it is a finite number of at least 0")
    return float(value)


def _route_setting(settings: DeclaredSettings, name: str) -> str | None:
    """The optional route-name setting `name`: `None` when absent, else non-empty text refused by name."""
    value = settings.key(name)
    if value is None:
        return None
    if not isinstance(value, str) or not value:
        raise OccurrenceRowError(f"the run's setting {name!r} is {value!r}: it is a route name or absent")
    return value


def _row_paths(context: RuleContext, settings: DeclaredSettings) -> tuple[dict[str, Path], dict[str, Path]]:
    """The row's declared inputs and outputs keyed by their declared names."""
    rule = settings.rule
    inputs = dict(zip(rule.reads, context.inputs, strict=True))
    outputs = dict(zip(rule.outputs, context.outputs, strict=True))
    return inputs, outputs


def _ensure_output_directories(outputs: Mapping[str, Path]) -> None:
    """Create each declared output's parent directory, which the DR-4 writers do not create."""
    for output in outputs.values():
        output.parent.mkdir(parents=True, exist_ok=True)


def _observed_calendar(record_path: Path) -> pd.DataFrame:
    """The daily calendar `observed_record.json` states: each of the three columns true on its own covered days."""
    covered = {
        "covered": covered_day_calendar(record_path),
        "rainfall": rainfall_day_calendar(record_path),
        "water_level": water_level_day_calendar(record_path),
    }
    days = pd.DatetimeIndex(sorted(set().union(*covered.values())))
    frame = pd.DataFrame(
        {column: days.isin(pd.DatetimeIndex(covered[column])) for column in CALENDAR_COLUMNS}, index=days
    )
    return frame.astype(bool)


def _observed_event_frame(document: EventSetDocument) -> pd.DataFrame:
    """The observed events as the frame `observed_record` counts: each event's class and its start."""
    starts = [pd.Timestamp(event.start) if event.start is not None else pd.NaT for event in document.events]
    return pd.DataFrame(
        {
            "event_type": pd.Series([event.event_class for event in document.events], dtype=object),
            "event_start": pd.Series(starts, dtype="datetime64[ns]"),
        }
    )


# ---------------------------------------------------------------------------------------------------------------
# Figure pages
# ---------------------------------------------------------------------------------------------------------------


def _inline_svg(figure: Figure) -> str:
    """The deterministic SVG text of `figure`, without its XML declaration so the page embeds it inline.

    The SVG writer is imported here and not at module level: loading the workflow bodies must not load
    `interactive_decision_support.figures` (test_views::test_loading_the_table_the_engine_and_the_rule_bodies_imports_no_adapter_and_no_figure_module).
    """
    from multidriver_swg.interactive_decision_support.figures._svg import svg_text

    text = svg_text(figure, SVG_SALT)
    return text.split("\n", 1)[1] if text.startswith("<?xml") else text


def _figure_page(title: str, figures: Sequence[tuple[str, Figure]], body: str = "") -> str:
    """A self-contained HTML page embedding each titled figure's SVG inline, and then `body`."""
    parts = [
        "<!DOCTYPE html>",
        '<html lang="en"><head><meta charset="utf-8">',
        f"<title>{html.escape(title)}</title></head><body>",
        f"<h1>{html.escape(title)}</h1>",
    ]
    for heading, figure in figures:
        parts.append(f"<section><h2>{html.escape(heading)}</h2>")
        parts.append(_inline_svg(figure))
        parts.append("</section>")
    if body:
        parts.append(body)
    parts.append("</body></html>")
    return "\n".join(parts) + "\n"


def _count_histogram_figure(simulated: Any, observed: Any) -> Figure:
    """The simulated-against-observed count histograms of the system's four panels."""
    columns = list(COUNT_COLUMNS)
    chart = count_histograms(simulated.counts.loc[:, columns], observed.counts.loc[:, columns])
    figure = Figure(figsize=(12.0, 8.0), dpi=100)
    axes = figure.subplots(2, 2)
    for axes_for_panel, panel in zip(axes.flat, PANEL_ORDER, strict=True):
        rows = chart[chart["panel"] == panel]
        for series, colour in SERIES_COLOURS.items():
            part = rows[rows["series"] == series]
            if part.empty:
                continue
            axes_for_panel.bar(
                part["left"], part["height"], width=part["width"], align="edge", color=colour, label=series
            )
        if not rows.empty:
            axes_for_panel.set_xlim(float(rows["x_min"].iloc[0]), float(rows["x_max"].iloc[0]))
        axes_for_panel.set_title(panel)
    axes.flat[0].legend()
    figure.tight_layout()
    return figure


def _monthly_figure(events: pd.DataFrame) -> Figure | None:
    """The monthly event counts of each type, or `None` when the event set holds no event."""
    months = monthly_occurrence(events)
    if months.empty:
        return None
    figure = Figure(figsize=(10.0, 8.0), dpi=100)
    axes = figure.subplots(len(MONTHLY_ORDER), 1)
    for axes_for_type, event_type in zip(axes, MONTHLY_ORDER, strict=True):
        axes_for_type.bar(months.index.to_numpy(), months[event_type].to_numpy())
        axes_for_type.set_title(event_type)
        axes_for_type.set_xlabel("month")
        axes_for_type.set_ylabel("events")
    figure.tight_layout()
    return figure


def _type_shares_figure(events: pd.DataFrame) -> Figure | None:
    """The pie chart of the observed event types' shares, or `None` when the event set holds no event."""
    if events.empty:
        return None
    shares = type_shares(events)
    figure = Figure(figsize=(6.0, 4.5), dpi=100)
    axes = figure.subplots()
    axes.pie(shares["share"], labels=shares["event_type"], autopct="%1.1f%%")
    axes.set_title("Event type shares")
    figure.tight_layout()
    return figure


def _rates_table(rates: Mapping[str, float]) -> str:
    """The observed per-type rates as an HTML table."""
    rows = "".join(
        f"<tr><th>{html.escape(event_type)}</th><td>{rate:.6g}</td></tr>" for event_type, rate in rates.items()
    )
    return (
        "<section><h2>Observed event rates</h2>"
        "<table><thead><tr><th>Event type</th><th>Events per record year</th></tr></thead>"
        f"<tbody>{rows}</tbody></table></section>"
    )


def _occurrence_figures_page(observed: Any, simulated: Any, events: pd.DataFrame, rates: Mapping[str, float]) -> str:
    """The occurrence figure page: count histograms, monthly charts, type shares and the rates table."""
    figures: list[tuple[str, Figure]] = [
        ("Simulated and observed annual event counts", _count_histogram_figure(simulated, observed))
    ]
    monthly = _monthly_figure(events)
    if monthly is not None:
        figures.append(("Monthly event counts", monthly))
    shares = _type_shares_figure(events)
    if shares is not None:
        figures.append(("Event type shares", shares))
    return _figure_page("Event occurrence figures", figures, _rates_table(rates))


def _pool_counts_figure(pool: CandidatePool) -> Figure:
    """The bar chart of one type's candidate pool counts: drawn, kept, invalid and of another type."""
    figure = Figure(figsize=(6.0, 4.0), dpi=100)
    axes = figure.subplots()
    labels = ("drawn", "kept", "invalid", "other type")
    values = (pool.drawn, len(pool.vectors), pool.invalid, pool.other_type)
    axes.bar(labels, values)
    axes.set_title(f"{pool.event_type} candidate pool")
    axes.set_ylabel("vectors")
    figure.tight_layout()
    return figure


def _observed_thresholds(document: EventSetDocument) -> tuple[float, float] | None:
    """The `(surge peak, rain depth)` observed thresholds the event set publishes, or `None` when either is absent."""
    predicates = document.predicates
    observed = predicates.get("observed") if isinstance(predicates, Mapping) else None
    if not isinstance(observed, Mapping):
        return None
    surge, rain = observed.get("surge_peak_ft"), observed.get("rain_depth_mm")
    if isinstance(surge, bool) or not isinstance(surge, int | float):
        return None
    if isinstance(rain, bool) or not isinstance(rain, int | float):
        return None
    return float(surge), float(rain)


def _observed_class_frame(document: EventSetDocument, event_class: str, statistics: Sequence[str]) -> pd.DataFrame:
    """The observed events of `event_class` as one frame with a column for each of `statistics`."""
    events = [event for event in document.events if event.event_class == event_class]
    data: dict[str, Any] = {"event_id": [event.identifier for event in events]}
    for name in statistics:
        data[name] = [event.statistics.get(name) for event in events]
    frame = pd.DataFrame(data)
    for name in statistics:
        frame[name] = pd.to_numeric(frame[name], errors="coerce").astype(float)
    return frame


def _plottable_statistics(observed: pd.DataFrame, simulated: pd.DataFrame, statistics: Sequence[str]) -> list[str]:
    """Each named statistic whose observed and simulated samples both hold two distinct finite values."""
    chosen: list[str] = []
    for name in statistics:
        obs = pd.Series(observed[name]).dropna()
        sim = pd.Series(simulated[name]).dropna()
        if len(obs) >= 2 and len(sim) >= 2 and obs.nunique() >= 2 and sim.nunique() >= 2:
            chosen.append(name)
    return chosen


def _comparison_figure(chart: pd.DataFrame, statistics: Sequence[str]) -> Figure:
    """One panel per statistic: histogram bars, KDE curves, the threshold line and the two-sample test results."""
    figure = Figure(figsize=(12.0, 4.0 * len(statistics)), dpi=100)
    axes = figure.subplots(len(statistics), 1, squeeze=False)[:, 0]
    for axes_for_statistic, statistic in zip(axes, statistics, strict=True):
        panel = chart[chart["statistic"] == statistic]
        for series, colour in SERIES_COLOURS.items():
            bars = panel[(panel["element"] == "bar") & (panel["series"] == series)]
            if not bars.empty:
                axes_for_statistic.bar(
                    bars["position"],
                    bars["height"],
                    width=bars["width"],
                    align="edge",
                    alpha=0.4,
                    color=colour,
                    label=series,
                )
            curve = panel[(panel["element"] == "kde") & (panel["series"] == series)]
            if not curve.empty:
                axes_for_statistic.plot(curve["position"], curve["height"], color=colour)
        for _, row in panel[panel["element"] == "threshold"].iterrows():
            axes_for_statistic.axvline(float(row["position"]), linestyle=":", color="grey")
            axes_for_statistic.text(
                float(row["position"]),
                0.98,
                str(row["text"]),
                transform=axes_for_statistic.get_xaxis_transform(),
                ha="center",
                va="top",
                fontsize=8,
            )
        tests = panel[panel["element"] == "test"]
        for position, (_, row) in enumerate(tests.iterrows()):
            axes_for_statistic.text(
                0.02,
                0.98 - 0.08 * position,
                str(row["text"]).rstrip("\n"),
                transform=axes_for_statistic.transAxes,
                ha="left",
                va="top",
                fontsize=8,
            )
        axes_for_statistic.set_title(statistic)
        axes_for_statistic.set_ylabel("density")
    axes[0].legend()
    figure.tight_layout()
    return figure


def _threshold_column_names(event_class: str, statistics: Sequence[str]) -> dict[str, str]:
    """Each surge-peak statistic column mapped to the name `event_statistics_comparison` marks the surge threshold on.

    The chart function places its surge threshold row at `surge_peak_ft` (`SURGE_STATISTIC`). A type's surge-peak
    column is named `peak` (the surge class) or `surge_peak` (a class naming both variables); no joint-model
    statistic is the event's rain depth the rain threshold is measured on (`precip_depth_mm`), so no rain column is
    renamed and the chart draws no rain threshold line.
    """
    names: dict[str, str] = {}
    for name in statistics:
        variable, key = statistic_key_and_variable(name, event_class)
        if variable == SURGE and key == StatisticKey(PEAK):
            names[name] = SURGE_STATISTIC
    return names


def _comparison_chart(
    event_type: str,
    document: EventSetDocument,
    pool: CandidatePool,
    artifact: JointModelArtifact,
    thresholds: tuple[float, float],
) -> Figure | None:
    """The observed-versus-simulated comparison chart of one type, or `None` when no statistic is plottable.

    Both frames and the statistic list carry the surge-peak column under the name the chart function marks the surge
    threshold on, so the threshold row is produced for a real model.
    """
    columns = list(artifact.statistics)
    renamed = _threshold_column_names(event_type, columns)
    statistics = [renamed.get(name, name) for name in columns]
    observed = _observed_class_frame(document, event_type, columns).rename(columns=renamed)
    simulated = pool.vectors.loc[:, columns].rename(columns=renamed)
    if observed.empty or simulated.empty:
        return None
    chosen = _plottable_statistics(observed, simulated, statistics)
    if not chosen:
        return None
    chart = event_statistics_comparison(event_type, observed, simulated, chosen, thresholds[0], thresholds[1])
    return _comparison_figure(chart, chosen)


def _candidate_figures_page(
    models: Mapping[str, JointModelArtifact],
    pools: Mapping[str, CandidatePool],
    document: EventSetDocument,
) -> str:
    """The candidate figure page: each type's pool counts and its observed-versus-simulated comparison chart."""
    thresholds = _observed_thresholds(document)
    figures: list[tuple[str, Figure]] = []
    for event_type in sorted(pools):
        pool = pools[event_type]
        figures.append((f"{event_type} candidate pool", _pool_counts_figure(pool)))
        if thresholds is None:
            continue
        comparison = _comparison_chart(event_type, document, pool, models[event_type], thresholds)
        if comparison is not None:
            figures.append((f"{event_type} observed versus simulated", comparison))
    return _figure_page("Event occurrence candidate figures", figures)


# ---------------------------------------------------------------------------------------------------------------
# The candidate-typing predicate
# ---------------------------------------------------------------------------------------------------------------


def _criterion_keys(criterion: CRITERION) -> list[StatisticKey]:
    """Every statistic key a criterion reads, in its own order and without repeats."""
    if isinstance(criterion, Pair):
        return [criterion.statistic]
    found: list[StatisticKey] = []
    for member in criterion.members:
        for key in _criterion_keys(member):
            if key not in found:
                found.append(key)
    return found


def statistic_key_and_variable(name: str, event_class: str) -> tuple[str | None, StatisticKey | None]:
    """The variable and `StatisticKey` a joint-model statistic name states, or `(None, None)` for another name.

    A name prefixed with its variable (`rain_window_depth_24h`, `surge_peak`) states that variable; an unprefixed
    name (`window_depth_24h`, `peak`) states `event_class`'s variable when that class is rain or surge.
    """
    candidates: list[tuple[str, str | None]] = [(name, None)]
    for variable in (RAIN, SURGE):
        prefix = f"{variable}_"
        if name.startswith(prefix):
            candidates.append((name[len(prefix) :], variable))
    for text, prefix_variable in candidates:
        for parser in (StatisticKey.from_segment, StatisticKey.parse):
            try:
                key = parser(text)
            except ValueError:
                continue
            variable = prefix_variable
            if variable is None and event_class in (RAIN, SURGE):
                variable = event_class
            return variable, key
    return None, None


def _typing_columns(
    event_class: str,
    statistics: Sequence[str],
    rain_criterion: CRITERION,
    surge_criterion: CRITERION,
) -> tuple[dict[str, StatisticKey], dict[str, StatisticKey]]:
    """The column-to-key maps of the two variables for one class's draw frame.

    A criterion key the frame holds no column for gets a NaN column of its own, so the typing reads it as a
    statistic the event states no value for: an unselected verdict, never a comparison against another variable's
    value of the same statistic name.
    """
    rain_columns: dict[str, StatisticKey] = {}
    surge_columns: dict[str, StatisticKey] = {}
    for name in statistics:
        variable, key = statistic_key_and_variable(name, event_class)
        if key is None or variable is None:
            continue
        (rain_columns if variable == RAIN else surge_columns)[name] = key
    for variable, columns, criterion in (
        (RAIN, rain_columns, rain_criterion),
        (SURGE, surge_columns, surge_criterion),
    ):
        present = set(columns.values())
        for key in _criterion_keys(criterion):
            if key in present:
                continue
            column = f"__absent_{variable}_{key.segment}"
            while column in columns:
                column = f"_{column}"
            columns[column] = key
            present.add(key)
    return rain_columns, surge_columns


def _typing_labeller(
    typing_function: Any,
    legacy_typer: Any,
    event_class: str,
    statistics: Sequence[str],
    rain_criterion: CRITERION,
    surge_criterion: CRITERION,
) -> Any:
    """A function that labels one class's real-space draw frame with the selected simulated-side typing function."""
    rain_columns, surge_columns = _typing_columns(event_class, statistics, rain_criterion, surge_criterion)
    basis = TypingBasis(
        rain_criterion=rain_criterion,
        surge_criterion=surge_criterion,
        rain_columns=rain_columns,
        surge_columns=surge_columns,
    )
    needed = tuple(dict.fromkeys([*rain_columns, *surge_columns]))

    def labelled(draws: pd.DataFrame) -> pd.DataFrame:
        frame = draws.copy()
        for column in needed:
            if column not in frame.columns:
                frame[column] = float("nan")
        if legacy_typer is not None:
            return legacy_typer(frame, rain_columns, surge_columns)
        return typing_function(frame, basis)

    return labelled


def _label_predicate(labelled: Any) -> Any:
    """The predicate of the current keep: one type label per row."""
    return lambda draws: labelled(draws)["event_type"].tolist()


def _legacy_keep_rows(keep_function: Any, labelled: Any) -> Any:
    """The legacy keep over a draw batch: label the valid rows, apply the legacy filter, return those draws."""

    def keep(draws: pd.DataFrame, event_type: str) -> pd.DataFrame:
        valid = draws[~draws.isna().any(axis=1)]
        if valid.empty:
            return valid
        table = labelled(valid)
        legacy_flag = f"{LEGACY_EVENT_TYPE[EventType.COMBINED.value]}_event"
        if legacy_flag not in table.columns:
            table = table.assign(**{legacy_flag: table["combined_event"]})
        flags = table[["surge_event", "rain_event", legacy_flag]]
        return valid.loc[keep_function(flags, event_type).index]

    return keep


def _event_set_criteria(document: EventSetDocument) -> tuple[CRITERION, CRITERION]:
    """The resolved rain and surge criteria the event set states."""
    criterion = document.criterion
    if not isinstance(criterion, Mapping):
        raise OccurrenceRowError(
            f"event_set criterion is {criterion!r}: it is one table holding {RAIN!r} and {SURGE!r}"
        )
    missing = [variable for variable in (RAIN, SURGE) if variable not in criterion]
    if missing:
        raise OccurrenceRowError(
            f"event_set criterion holds no {', '.join(missing)} entry: it holds {sorted(criterion)}"
        )
    return (
        read_criterion(criterion[RAIN], path=f"event_set.criterion.{RAIN}"),
        read_criterion(criterion[SURGE], path=f"event_set.criterion.{SURGE}"),
    )


def _read_accepted_marginals(path: Path) -> Mapping[str, Any]:
    """The `accepted_marginals.json` document, refused naming the file when it cannot be read as one object."""
    try:
        document = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
        raise OccurrenceRowError(f"accepted_marginals {str(path)!r} cannot be read as JSON: {error}") from error
    if not isinstance(document, Mapping):
        raise OccurrenceRowError(
            f"accepted_marginals {str(path)!r} holds {type(document).__name__}: it is one JSON object keyed by class"
        )
    return document


# ---------------------------------------------------------------------------------------------------------------
# Row bodies
# ---------------------------------------------------------------------------------------------------------------


def event_occurrence_counts_body(context: RuleContext) -> SeedOrigin | None:
    """Count the observed events, draw the simulated counts, number the slots, and write both records and the page.

    The observed calendar is the three covered-day calendars `observed_record.json` states: each column is true on
    the days its own calendar covers, and the covered column is the joint calendar the observed events are counted
    under. The observed events are the events of `event_set.json`, each counted in the record year of its start day
    when that day is covered. The simulated record is drawn by the side the run selects for
    `event-occurrence-modelling.simulated-counts`; the current side draws through the run's keyed stream and its
    origin is returned, and the pre-refactor side draws under the legacy literal seed and records no run origin.
    The slots are numbered by the selected side of `event-occurrence-modelling.event-numbering`, and the observed
    per-type rates on the page are read through the selected side of `event-occurrence-modelling.event-rate`.
    """
    settings = declared_settings(context)
    inputs, outputs = _row_paths(context, settings)
    if _upstream_is_stub(inputs):
        run_stub_body(context)
        return None
    year_start = _text_setting(settings, "event_occurrence_modelling.year_start")
    missing_day_limit = _whole_setting(settings, "event_occurrence_modelling.missing_day_limit")
    synthetic_years = _whole_setting(settings, "event_occurrence_modelling.synthetic_years")
    count_route = _route_setting(settings, "event_occurrence_modelling.count_route")

    simulate_counts_function = settings.function(SIMULATED_COUNTS_PAIR)
    event_numbering_function = settings.function(EVENT_NUMBERING_PAIR)
    event_rate_function = settings.function(EVENT_RATE_PAIR)
    # `tests/correspondence/pair_scan.py` reads any call written `pair_side(...)` as a decorator registration, so the
    # declared-settings method is bound here before it is called.
    selected_side = settings.pair_side
    counts_side = selected_side(SIMULATED_COUNTS_PAIR)

    calendar = _observed_calendar(inputs[OBSERVED_RECORD_FILE])
    document = read_event_set(inputs[EVENT_SET_FILE])
    events = _observed_event_frame(document)
    observed = observed_record(calendar, events, year_start, missing_day_limit)

    if counts_side == PRE_REFACTOR:
        simulated = simulate_counts_function(observed, synthetic_years, count_route)
        origin: SeedOrigin | None = None
        configured_years: int | None = None
    else:
        keyring = seed_keyring(settings.seed, context.rule_name, {})
        simulated = simulate_counts_function(observed, synthetic_years, count_route, keyring.generator)
        origin = keyring.origin()
        configured_years = synthetic_years

    slots = event_numbering_function(simulated)
    rates = {event_type: float(event_rate_function(observed, event_type)) for event_type in EVENT_TYPES}
    page = _occurrence_figures_page(observed, simulated, events, rates)

    _ensure_output_directories(outputs)
    write_occurrence_record(observed, outputs[OBSERVED_OCCURRENCE_FILE])
    write_occurrence_record(simulated, outputs[SIMULATED_OCCURRENCE_FILE], synthetic_years=configured_years)
    write_slot_table(slots, outputs[EVENT_SLOTS_FILE])
    outputs[OCCURRENCE_FIGURES_FILE].write_text(page, encoding="utf-8")
    return origin


def event_occurrence_candidates_body(context: RuleContext) -> SeedOrigin | None:
    """Draw each fitted type's candidate pool from its joint model, write the pools and rejected draws, and page.

    Each class's marginal maps are rebuilt from `accepted_marginals.json`, its draw frame is typed by the selected
    side of `combined-event-identification.simulated-type` with the event set's resolved criteria, and
    `supply_candidates` draws the pool from the class's object stream `candidates:{type}` of the run's keyring. The
    selected side of `event-occurrence-modelling.candidate-keep` is checked: the supply keeps through the current
    `keep_by_predicate` alone, so a run selecting the pre-refactor side is refused naming the pair and the reason.
    Returns the keyring's origin when at least one class was supplied.
    """
    settings = declared_settings(context)
    inputs, outputs = _row_paths(context, settings)
    if _upstream_is_stub(inputs):
        run_stub_body(context)
        return None
    reserve = _number_setting(settings, "event_occurrence_modelling.reserve")
    draw_limit = _whole_setting(settings, "event_occurrence_modelling.draw_limit")

    # `tests/correspondence/pair_scan.py` reads any call written `pair_side(...)` as a decorator registration, so the
    # declared-settings method is bound here before it is called.
    selected_side = settings.pair_side
    keep_side = selected_side(CANDIDATE_KEEP_PAIR)
    keep_function = settings.function(CANDIDATE_KEEP_PAIR)
    typing_side = selected_side(SIMULATED_TYPE_PAIR)
    typing_function = settings.function(SIMULATED_TYPE_PAIR)

    slots = read_slot_table(inputs[EVENT_SLOTS_FILE])
    models = read_joint_models(inputs[JOINT_MODEL_FILE])
    unmodelled = sorted(set(slots[EVENT_TYPE]) - set(models))
    if unmodelled:
        raise OccurrenceRowError(
            f"the slot table holds slots of {', '.join(unmodelled)}, and the joint models hold no model for every "
            f"slot type: the models hold {', '.join(sorted(models)) or 'none'}"
        )
    accepted_document = _read_accepted_marginals(inputs[ACCEPTED_MARGINALS_FILE])
    event_document = read_event_set(inputs[EVENT_SET_FILE])
    rain_criterion, surge_criterion = _event_set_criteria(event_document)

    legacy_typer = None
    if typing_side != CURRENT:
        legacy_typer = legacy_typing(
            typing_function, event_document.events, rain_criterion, surge_criterion, statistic_key_and_variable
        )

    keyring = seed_keyring(settings.seed, context.rule_name, {})
    pools: dict[str, CandidatePool] = {}
    for event_type in sorted(models):
        artifact = models[event_type]
        maps = marginal_maps(accepted_document, event_type).maps
        labelled = _typing_labeller(
            typing_function, legacy_typer, event_type, artifact.statistics, rain_criterion, surge_criterion
        )
        keep = None if keep_side == CURRENT else _legacy_keep_rows(keep_function, labelled)
        pools.update(
            supply_candidates(
                {event_type: artifact},
                maps,
                _label_predicate(labelled),
                slots,
                reserve,
                draw_limit,
                keyring,
                keep=keep,
            )
        )

    rejected = {
        event_type: RejectedDraws(event_type, pool.drawn, pool.invalid, pool.other_type, pool.rejected_vectors)
        for event_type, pool in pools.items()
    }
    page = _candidate_figures_page(models, pools, event_document)

    _ensure_output_directories(outputs)
    write_candidate_pools(pools, outputs[CANDIDATE_POOLS_FILE])
    write_rejected_draws(rejected, outputs[REJECTED_DRAWS_FILE])
    outputs[CANDIDATE_FIGURES_FILE].write_text(page, encoding="utf-8")
    return keyring.origin() if pools else None


__all__ = ["OccurrenceRowError", "event_occurrence_counts_body", "event_occurrence_candidates_body"]
