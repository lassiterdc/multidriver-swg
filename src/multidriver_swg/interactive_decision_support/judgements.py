"""The closed judgement table and the adapter interface every decision view is driven from.

`JUDGEMENTS` holds one frozen `Judgement` record per § 8 row of the interactive-decision-support master, in the
seed's row order. Each row names the judgement's evidence records, target, entry type, writer, loader, choice-key
fields, address, figure inputs and adapter. The table is data only: it imports only the standard library and
imports no adapter or figure code, so it can be read before any compute system is present.

An adapter and a renderer are each named as `"{module}:{object}"` and resolved by `resolve_adapter` and
`resolve_renderer` only when a view body runs. `None` means none is registered yet; the view plans replace it as they
build each row's adapter and renderer. The adapter offers the row's candidates and comparison units and imports no drawing
code; the renderer turns the row's records into the figure files, a mapping of file name to content. `Candidate` is a
choice the control can emit under a choice key, and `ComparisonUnit` is one candidate or one pair whose figures
the comparison panel shows. Keeping the two outputs separate means comparison cardinality never constrains which
choices are offered.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from importlib import import_module
from operator import attrgetter
from typing import Protocol, runtime_checkable


@dataclass(frozen=True)
class Judgement:
    """One row of the closed judgement table: what it decides, from which evidence, and into what target entry."""

    key: str
    rule: str
    evidence_records: tuple[str, ...]
    target: str
    entry_type: str
    writer: str
    loader: str
    choice_key: tuple[str, ...]
    address: str
    figure_inputs: tuple[str, ...]
    used_by: tuple[str, ...] = ()
    adapter: str | None = None
    renderer: str | None = None


@dataclass(frozen=True)
class Candidate:
    """One item the page control can choose, under the choice key its row declares."""

    key: tuple[str, ...]
    identifier: str
    metrics: Mapping[str, object]
    figure_inputs: Mapping[str, object]


@dataclass(frozen=True)
class ComparisonUnit:
    """One candidate or one pair of candidates whose figure the comparison panel can show.

    `key` is the choice key of the candidates' group, set when the same identifiers can occur under more than one key
    (statistic names recur in every event class); a unit with no key belongs to every group that holds its members.
    """

    members: tuple[str, ...]
    figure_inputs: Mapping[str, object]
    key: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        """Refuse a comparison unit that is not one candidate or one pair."""
        if len(self.members) not in (1, 2):
            raise ValueError(
                f"a comparison unit holds one or two candidate identifiers, not {len(self.members)}: {self.members!r}"
            )


@runtime_checkable
class CandidateAdapter(Protocol):
    """The two-method interface a row's adapter satisfies: choice candidates separate from comparison units."""

    def candidates(self, records: Mapping[str, object]) -> Sequence[Candidate]:
        """Return the choice candidates the row's evidence records offer."""
        ...

    def comparison_units(self, records: Mapping[str, object]) -> Sequence[ComparisonUnit]:
        """Return the comparison units the row's panel can show."""
        ...


JUDGEMENTS: tuple[Judgement, ...] = (
    Judgement(
        key="thresholds",
        rule="ids_thresholds",
        evidence_records=("threshold_sweep.json",),
        target="main configuration, that system's selection table",
        entry_type="that system's per-variable threshold field",
        writer="that system's table update",
        loader="combined_event_identification.configuration",
        choice_key=("variable",),
        address="the variable's threshold field",
        figure_inputs=("source", "threshold", "events", "events_per_year"),
        used_by=(
            "per_source_event_selection",
            "event_frequency_fit",
            "combined_event_identification",
            "event_occurrence_candidates",
            "simulated_event_typing",
        ),
        adapter="multidriver_swg.interactive_decision_support.adapters.thresholds:ADAPTER",
        renderer="multidriver_swg.interactive_decision_support.figures.threshold_sweep:render_threshold_sweep",
    ),
    Judgement(
        key="pooling",
        rule="ids_pooling",
        evidence_records=("licence.json", "licence_pairs.json"),
        target="selection document pooling",
        entry_type="PoolingRuling",
        writer="run-configuration-and-provenance write interface",
        loader="load_selection",
        choice_key=("statistic",),
        address="pooling.{statistic}",
        figure_inputs=("source", "hourly_rain_rate", "event_rain_rate"),
        used_by=("observed_record_assembly",),
        adapter="multidriver_swg.interactive_decision_support.adapters.pooling:ADAPTER",
        renderer="multidriver_swg.interactive_decision_support.figures.source_scatter:render_pooling",
    ),
    Judgement(
        key="exclusion",
        rule="ids_exclusion",
        evidence_records=("event_set.json",),
        target="main configuration exclusions",
        entry_type="exclusions.percent_missing, exclusions.events",
        writer="that system's table update",
        loader="combined_event_identification.configuration",
        choice_key=("run",),
        address="the whole exclusions table",
        figure_inputs=("event", "variable", "missing_fraction"),
        used_by=(
            "marginal_distribution_fitting",
            "event_occurrence_counts",
            "marginal_acceptance",
            "dependence_modelling",
            "event_occurrence_candidates",
            "event_frequency_labelling",
            "generator_validation",
        ),
        adapter="multidriver_swg.interactive_decision_support.adapters.exclusion:ADAPTER",
        renderer="multidriver_swg.interactive_decision_support.figures.missing_fraction:render_missing_fraction",
    ),
    Judgement(
        key="statistics",
        rule="ids_statistics",
        evidence_records=("statistic_evidence.json",),
        target="selection document selection, statistic segment",
        entry_type=(
            "the statistic set per event class; each member checked under its own class, the set's constraints "
            "left to load_selection"
        ),
        writer="run-configuration-and-provenance write interface",
        loader="load_selection",
        choice_key=("event class",),
        address="statistics.{event class}, a table owed by run-configuration-and-provenance",
        figure_inputs=("plotting_positions", "values"),
        used_by=("marginal_acceptance",),
        adapter="multidriver_swg.interactive_decision_support.adapters.statistics:ADAPTER",
        renderer="multidriver_swg.interactive_decision_support.figures.statistic_pair:render_statistics",
    ),
    Judgement(
        key="marginals",
        rule="ids_marginals",
        evidence_records=("candidate_marginals.json", "event_set.json"),
        target="selection document selection",
        entry_type="FitIdentifier list",
        writer="run-configuration-and-provenance write interface",
        loader="load_selection",
        choice_key=("event class", "statistic"),
        address="the selection identifier whose event class and statistic components equal the choice key",
        figure_inputs=("observations", "family", "chain", "parameters", "bound"),
        used_by=("marginal_acceptance",),
        adapter="multidriver_swg.interactive_decision_support.adapters.fits:MARGINALS",
        renderer="multidriver_swg.interactive_decision_support.figures.marginal:render_marginals",
    ),
    Judgement(
        key="lag-supports",
        rule="ids_lag_supports",
        evidence_records=("candidate_marginals.json", "event_set.json"),
        target="selection document lag_supports",
        entry_type="LagSupportRequest",
        writer="run-configuration-and-provenance write interface",
        loader="load_selection",
        choice_key=("event class", "lag statistic"),
        address="lag_supports entry keyed by event class and lag statistic",
        figure_inputs=("observations", "family", "chain", "parameters", "bound"),
        used_by=("marginal_acceptance",),
        adapter="multidriver_swg.interactive_decision_support.adapters.fits:LAG_SUPPORTS",
        renderer="multidriver_swg.interactive_decision_support.figures.marginal:render_lag_supports",
    ),
    Judgement(
        key="dependence",
        rule="ids_dependence",
        evidence_records=("dependence_diagnostics.json",),
        target="selection document dependence",
        entry_type="DependenceSelection",
        writer="run-configuration-and-provenance write interface",
        loader="load_selection",
        choice_key=("event class",),
        address="dependence entry of the event class",
        figure_inputs=("simulated_sample", "observed_pseudo_observations"),
        used_by=("dependence_modelling",),
        adapter="multidriver_swg.interactive_decision_support.adapters.dependence:ADAPTER",
        renderer="multidriver_swg.interactive_decision_support.figures.vine_gof:render_vine_gof",
    ),
    Judgement(
        key="frequency",
        rule="ids_frequency",
        evidence_records=("exceedance_fits.json",),
        target="selection document frequency",
        entry_type="FrequencySelection",
        writer="run-configuration-and-provenance write interface",
        loader="load_selection",
        choice_key=("statistic", "duration"),
        address="frequency.{statistic}.{duration}",
        figure_inputs=("family", "parameters", "fitted_sample"),
        used_by=("combined_event_identification", "event_frequency_labelling"),
        adapter="multidriver_swg.interactive_decision_support.adapters.frequency:ADAPTER",
        renderer="multidriver_swg.interactive_decision_support.figures.frequency:render_frequency",
    ),
)


def _resolve(row: Judgement, field: str, path: str | None) -> object | None:
    """Import and return the object `path` names, or `None` when the row names none; `field` is the row's field it came from.

    The path is `"{module}:{object}"`, with dotted attributes allowed after the colon. This is the one place the
    grammar is stated, so the adapter and the renderer of a row cannot read it differently.
    """
    if path is None:
        return None
    module_name, separator, attribute = path.partition(":")
    if not separator or not module_name or not attribute:
        raise ValueError(f"judgement {row.key!r} names {field} {path!r}: expected 'module:object'")
    module = import_module(module_name)
    return attrgetter(attribute)(module)


def resolve_adapter(row: Judgement) -> object | None:
    """Import and return the adapter object `row.adapter` names on call, or `None` when the row names none.

    Nothing imports an adapter at module load time; a row with no adapter yet resolves to `None`.
    """
    return _resolve(row, "adapter", row.adapter)


def resolve_renderer(row: Judgement) -> Callable[[Mapping[str, object]], Mapping[str, str | bytes]] | None:
    """Import and return the renderer `row.renderer` names on call, or `None` when the row names none.

    The renderer is called with the row's parsed records and returns the figure files by name. Nothing imports a
    renderer, and so no drawing code, at module load time.
    """
    return _resolve(row, "renderer", row.renderer)  # type: ignore[return-value]
