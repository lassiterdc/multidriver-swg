"""The closed judgement table and the adapter interface every decision view is driven from.

`JUDGEMENTS` holds one frozen `Judgement` record per § 8 row of the interactive-decision-support master, in the
seed's row order. Each row names the judgement's evidence records, target, entry type, writer, loader, choice-key
fields, address, figure inputs and adapter. The table is data only: it imports only the standard library and
imports no adapter or figure code, so it can be read before any compute system is present.

An adapter is named as `"{module}:{object}"` and resolved by `resolve_adapter` only when a view body runs. `None`
means no adapter is registered yet; the view plans replace it as they build each row's adapter. `Candidate` is a
choice the control can emit under a choice key, and `ComparisonUnit` is one candidate or one pair whose figures
the comparison panel shows. Keeping the two outputs separate means comparison cardinality never constrains which
choices are offered.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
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
    adapter: str | None = None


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
        adapter="multidriver_swg.interactive_decision_support.adapters.statistics:ADAPTER",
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
    ),
)


def resolve_adapter(row: Judgement) -> object | None:
    """Import and return the adapter object `row.adapter` names on call, or `None` when the row names none.

    The path is `"{module}:{object}"`, with dotted attributes allowed after the colon. Nothing imports an
    adapter at module load time; a row with no adapter yet resolves to `None`.
    """
    if row.adapter is None:
        return None
    module_name, separator, attribute = row.adapter.partition(":")
    if not separator or not module_name or not attribute:
        raise ValueError(f"judgement {row.key!r} names adapter {row.adapter!r}: expected 'module:object'")
    module = import_module(module_name)
    return attrgetter(attribute)(module)
