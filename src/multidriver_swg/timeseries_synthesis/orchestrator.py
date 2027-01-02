"""The candidate orchestrator: one attempt loop over every candidate of a run, in two input modes, and the join of the sibling's slot assignment.

`synthesize(run_inputs, configuration, keyring)` is the run. It first calls `admission.preflight` once for each form and
arm the inputs declare and once for each `PreflightGroup` a type or candidate carries, before any computation or draw. Each candidate (the stochastic mode: each type's pool in pool
order; the return-level mode: each vector or configured entry in catalog order) is then admitted by `admission.admit`,
the only admission implementation, and walks its unit sequence.

A unit the route marks inapplicable is a skip, counted and consuming none of the limit; every other unit is one attempt.
The candidate stops at the first pass, an empty sequence or the policy's `attempt_limit`. Under the donor route
`legacy_two_search` the sequence is the two independent driver searches of `donors` and then the coupled composition of
the paired unit. The candidate's executed-attempt stream holds, in time order, every executed driver rescaling and every
executed composition, and skips are not in it. A driver's own rescalings are bounded by its neighbour count K (its order
holds K donors), and compositions alone count against `attempt_limit`. After a failed composition under the current
policy `donors.next_coupled_unit` advances the driver the gate's attribution names, and both drivers under the
pre-refactor policy or when the failure is attributed to neither. The stream's last executed attempt is terminal, and its
kind is `none` (an empty stream), `failed_driver`, `passing_driver` or `composition`. A candidate with an empty stream is
rejected `empty_attempt_sequence`; one with an executed attempt and no passing composition is rejected `no_valid_attempt`
with the terminal attempt's reason, null when the terminal attempt is a passing driver rescaling.

Under the pre-refactor policy a unit that raises `SnapshotGuardReached` ends the run with `SynthesisRunFailure` naming the
guard: no row, no table and no series are published. In the stochastic mode, after each type, the type's acceptance mask
goes to `candidate_supply.assign` and the mapping it returns is joined: an assigned candidate takes its slot key and its
forcing is emitted under it, an admissible unassigned candidate gets a row and no forcing, and a rejected candidate a row,
no slot and no forcing. A `CandidateShortfall` ends the run with a failure record of every candidate of that type, by
evaluation key, and nothing is published. The return-level mode calls no assignment, and every admissible input is
`emitted` under its design-event identifier. Rows and forcing are produced once, at the emission boundary
(`publisher.publish`), after the identities are known.

The orchestrator owns the loop, the stop rule, the retry state, the replay token and the row of each candidate. How a
unit is composed is the candidate's `compose` callable: a catalog entry is composed by `design_storm_candidate`, which
binds `attempt.attempt`, and a donor unit by the callable the caller binds to the run's routes. Nothing here imports the
publication system or writes a file.

Not established: that a candidate's `compose` is honest about what it drew, that a donor's own rescaling (`rescale`)
classifies it correctly, or that the run's pools and slots agree beyond their lengths.
"""

from __future__ import annotations

import dataclasses
import enum
import math
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

import numpy
import pandas

from multidriver_swg.event_occurrence_modelling.candidate_supply import CandidatePool, CandidateShortfall, assign
from multidriver_swg.event_occurrence_modelling.event_slots import EVENT_NUMBER, EVENT_TYPE, YEAR
from multidriver_swg.pairs import pair_side
from multidriver_swg.timeseries_synthesis import donors, forms
from multidriver_swg.timeseries_synthesis.acceptance import LEGACY_ATTAINMENT_ONLY, AcceptancePolicy
from multidriver_swg.timeseries_synthesis.admission import (
    CONTRIBUTIONS,
    Admitted,
    ContributionRegistry,
    PreflightContext,
    PreflightError,
    PreflightInputs,
    PreflightMode,
    Refusal,
    _resolve,
    admit,
    preflight,
)
from multidriver_swg.timeseries_synthesis.attempt import AttemptResult, CompositionSelections, attempt
from multidriver_swg.timeseries_synthesis.candidate_table import (
    ADMISSIBLE_UNASSIGNED,
    ASSIGNED,
    CANDIDATE_REASONS,
    EMITTED,
    EMPTY_ATTEMPT_SEQUENCE,
    KIND_COMPOSITION,
    KIND_FAILED_DRIVER,
    KIND_NONE,
    KIND_PASSING_DRIVER,
    NO_VALID_ATTEMPT,
    REJECTED,
    CandidateRow,
    DriverSearch,
    ReplayToken,
    StatisticRecord,
)
from multidriver_swg.timeseries_synthesis.decisions import DECISIONS, DecisionRegistry
from multidriver_swg.timeseries_synthesis.design_storms import DesignStormEntry
from multidriver_swg.timeseries_synthesis.gate import NTR, RAIN, GateInput
from multidriver_swg.timeseries_synthesis.publisher import (
    ENTRY_COMPOSITION,
    ENTRY_DRIVER_RESCALING,
    ENTRY_SKIP,
    DiagnosticEntry,
    PublishedEvent,
    SynthesisOutputs,
    publish,
)
from multidriver_swg.timeseries_synthesis.rain import RESCALING_NOT_CONVERGED
from multidriver_swg.workers import map_forked

if TYPE_CHECKING:
    from multidriver_swg.run_configuration import SeedKeyring
    from multidriver_swg.run_configuration.main_configuration import TimeseriesSynthesisConfiguration

__all__ = [
    "Candidate",
    "CandidateOutcome",
    "FailureRecord",
    "PreflightGroup",
    "RunInputs",
    "SnapshotGuardReached",
    "Skipped",
    "StochasticType",
    "SynthesisRunFailure",
    "design_storm_candidate",
    "slot_key",
    "synthesize",
]

FAILURE_SNAPSHOT_GUARD = "snapshot_guard"
FAILURE_CANDIDATE_SHORTFALL = "candidate_shortfall"
_ONE_UNIT_ROUTE = "single_unit"
_DRIVERS = donors.DRIVERS


class SnapshotGuardReached(RuntimeError):  # noqa: N818  (the name the design gives the condition)
    """Raised by a unit's composition under the pre-refactor policy when one of its snapshot guards is reached; `guard` names it."""

    def __init__(self, guard: str) -> None:
        self.guard = guard
        super().__init__(f"the pre-refactor snapshot guard {guard!r} was reached")


@dataclass(frozen=True)
class Skipped:
    """What a unit's composition returns when the route marks the unit inapplicable: a skip, not an attempt."""

    drivers: tuple[str, ...] = ()


@dataclass(frozen=True)
class CandidateOutcome:
    """One candidate's outcome in a failure record: its evaluation key, outcome, candidate reason and terminal attempt reason."""

    key: str | tuple[str, int]
    outcome: str
    reason: str | None
    terminal_reason: str | None


@dataclass(frozen=True)
class FailureRecord:
    """The record a failed run carries.

    `kind` is `snapshot_guard` (`detail` names the guard and `candidates` is empty) or `candidate_shortfall` (`detail` is
    the sibling's refusal, `event_type` the type, and `candidates` every candidate of that type by evaluation key).
    """

    kind: str
    detail: str
    event_type: str | None = None
    candidates: tuple[CandidateOutcome, ...] = ()


class SynthesisRunFailure(RuntimeError):  # noqa: N818  (the name the design gives the failure)
    """A run that ended without publishing: its `record` is the failure record."""

    def __init__(self, record: FailureRecord) -> None:
        self.record = record
        super().__init__(f"the synthesis run failed ({record.kind}): {record.detail}")


Compose = Callable[[Any], "AttemptResult | Skipped"]


@dataclass(frozen=True)
class PreflightGroup:
    """What one set of candidates is preflighted with and resolves its selections from: its inputs, decisions and checks."""

    inputs: PreflightInputs
    decisions: DecisionRegistry = DECISIONS
    contributions: ContributionRegistry = CONTRIBUTIONS


@dataclass(frozen=True)
class Candidate:
    """One candidate to evaluate: the form and arm it composes under, its gate input, its provenance and its units.

    The key is `design_event_id` for a return-level input; a stochastic candidate is keyed by its type and position in the
    type's pool, which `StochasticType` supplies. `compose(unit)` composes one unit and returns its `AttemptResult` or
    `Skipped`. A linear candidate (a return-level input or the route `one_event_both_drivers`) walks `units`. A split
    candidate (`route` is `legacy_two_search`) states `orders` (a mapping from `rain` and `ntr` to the driver's donor
    order, or a callable that takes the candidate's generator and returns it) and `rescale`, each driver's own rescaling
    of a donor, and `compose` is given the paired `donors.DonorUnit`. `attributes` are the variable attributes the
    emitted event carries. A candidate whose decisions differ from the module-wide ones carries its own `preflight`.
    """

    form: str
    arm: str
    input: GateInput
    provenance_record_id: str
    provenance_record_sha256: str
    compose: Compose
    design_event_id: str | None = None
    observed_event_dataset_id: str | None = None
    route: str = _ONE_UNIT_ROUTE
    units: Sequence[Any] = ()
    orders: (
        Mapping[str, Sequence[str | int]] | Callable[[numpy.random.Generator], Mapping[str, Sequence[str | int]]] | None
    ) = None
    rescale: Mapping[str, Callable[[str | int], donors.Attempt]] | None = None
    attributes: Mapping[str, str | int | float] = field(default_factory=dict)
    preflight: PreflightGroup | None = None

    @property
    def split(self) -> bool:
        """Whether the candidate walks two driver searches."""
        return self.route == donors.LEGACY_TWO_SEARCH


@dataclass(frozen=True)
class StochasticType:
    """One event type of the stochastic mode: its candidate pool and slots, and its candidates in pool order."""

    event_type: str
    pool: CandidatePool
    slots: pandas.DataFrame
    candidates: Sequence[Candidate]
    preflight: PreflightGroup | None = None


@dataclass(frozen=True)
class RunInputs:
    """What a run is handed: the preflight inputs, the policy, the candidates of one mode, and the settings of the output.

    Exactly one of `stochastic` and `return_level` is non-empty. `preflight` holds one `PreflightInputs` for each form
    and arm a candidate composes under, and every candidate's form and arm is one of them. `units` maps each modelled
    statistic to the unit its artifact declares. `diagnostic_record` turns on the opt-in diagnostic frame.
    """

    preflight: Sequence[PreflightInputs]
    policy: AcceptancePolicy
    units: Mapping[str, str]
    stochastic: Sequence[StochasticType] = ()
    return_level: Sequence[Candidate] = ()
    preflight_mode: PreflightMode = PreflightMode.STOCHASTIC
    diagnostic_record: bool = False
    dataset_attributes: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        """Freeze the sequences and refuse a run of neither mode or both."""
        for name in ("preflight", "stochastic", "return_level"):
            object.__setattr__(self, name, tuple(getattr(self, name)))
        if bool(self.stochastic) == bool(self.return_level):
            raise ValueError(
                "a run holds the candidates of exactly one input mode: stochastic types or return-level inputs"
            )
        if not self.preflight and not all(
            holder.preflight is not None for holder in (*self.stochastic, *self.return_level)
        ):
            raise ValueError("a run states the preflight inputs of every form and arm its candidates compose under")


def slot_key(slot: Mapping[str, Any]) -> str:
    """The key of an assigned slot: its event type, year and event number."""
    return f"{slot[EVENT_TYPE]}_{int(slot[YEAR])}_{int(slot[EVENT_NUMBER])}"


def design_storm_candidate(
    entry: DesignStormEntry,
    input: GateInput,  # noqa: A002
    selections: CompositionSelections,
    *,
    provenance_record_id: str,
    provenance_record_sha256: str,
    observed_event_dataset_id: str | None = None,
    attributes: Mapping[str, str | int | float] | None = None,
) -> Candidate:
    """The return-level candidate of a catalog entry: one unit, the entry, composed through `attempt.attempt`."""
    if entry.form_name is None:
        raise ValueError(f"entry {entry.design_event_id!r} has no form")
    return Candidate(
        form=entry.form_name,
        arm=entry.arm,
        input=input,
        provenance_record_id=provenance_record_id,
        provenance_record_sha256=provenance_record_sha256,
        compose=lambda unit: attempt(unit, input, selections),
        design_event_id=entry.design_event_id,
        observed_event_dataset_id=observed_event_dataset_id,
        units=(entry,),
        attributes=dict(attributes or {}),
    )


# ---- the walk of one candidate ----


@dataclass
class _Entry:
    """One stream entry: a skip, an executed driver rescaling or an executed composition."""

    kind: str
    driver: str | None = None
    drivers: tuple[str, ...] = ()
    donor: Any = None
    position: int | None = None
    passed: bool | None = None
    reason: str | None = None
    attribution: str | None = None
    result: AttemptResult | None = None
    unit: Any = None
    positions: Mapping[str, tuple[int | None, Any]] = field(default_factory=dict)


@dataclass
class _Walk:
    """What walking one candidate left: its stream, and for a split route the final state of the coupled search."""

    stream: list[_Entry] = field(default_factory=list)
    state: donors.CoupledState | None = None

    @property
    def executed(self) -> list[_Entry]:
        return [entry for entry in self.stream if entry.kind != ENTRY_SKIP]


def _plain(value: object) -> Any:
    """`value` as the JSON-native structure a token holds: dataclasses and mappings recursed, anything else non-native as text."""
    if value is None or isinstance(value, bool | int | str):
        return value
    if isinstance(value, float | numpy.floating):
        return float(value) if math.isfinite(value) else str(value)
    if isinstance(value, numpy.integer):
        return int(value)
    if isinstance(value, enum.Enum):
        return _plain(value.value)
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return {f.name: _plain(getattr(value, f.name)) for f in dataclasses.fields(value)}
    if isinstance(value, Mapping):
        return {str(key): _plain(item) for key, item in value.items()}
    if isinstance(value, Sequence | set | frozenset) and not isinstance(value, bytes):
        return [_plain(item) for item in value]
    return str(value)


def _gate_attribution(result: AttemptResult, policy: AcceptancePolicy) -> str | None:
    """The driver a failed composition is attributed to for the retry, or None when both continue (the pre-refactor policy, or unattributed)."""
    if policy.route == LEGACY_ATTAINMENT_ONLY:
        return None
    return result.attribution if result.attribution in _DRIVERS else None


def _composed(entry_unit: Any, result: AttemptResult | Skipped) -> _Entry:
    """The stream entry of a composed unit; a `Skipped` is a skip."""
    if isinstance(result, Skipped):
        only = result.drivers[0] if len(result.drivers) == 1 else None
        return _Entry(ENTRY_SKIP, driver=only, drivers=result.drivers, unit=entry_unit)
    return _Entry(
        ENTRY_COMPOSITION,
        passed=result.passed,
        reason=result.reason,
        attribution=result.attribution,
        result=result,
        unit=entry_unit,
    )


def _compose(candidate: Candidate, unit: Any, policy: AcceptancePolicy) -> AttemptResult | Skipped:
    try:
        return candidate.compose(unit)
    except SnapshotGuardReached as guard:
        if policy.route != LEGACY_ATTAINMENT_ONLY:
            raise
        raise SynthesisRunFailure(FailureRecord(FAILURE_SNAPSHOT_GUARD, guard.guard)) from guard


def _walk_linear(candidate: Candidate, policy: AcceptancePolicy) -> _Walk:
    walk = _Walk()
    attempts = 0
    for unit in candidate.units:
        result = _compose(candidate, unit, policy)
        entry = _composed(unit, result)
        walk.stream.append(entry)
        if entry.kind == ENTRY_SKIP:
            continue
        attempts += 1
        if entry.passed or attempts >= policy.attempt_limit:
            break
    return walk


def _walk_split(candidate: Candidate, policy: AcceptancePolicy, generator: numpy.random.Generator) -> _Walk:
    if candidate.orders is None or candidate.rescale is None:
        raise ValueError("a legacy_two_search candidate states the donor orders and each driver's own rescaling")
    orders = candidate.orders(generator) if callable(candidate.orders) else candidate.orders
    walk = _Walk()

    def wrap(driver: str) -> Callable[[str | int], donors.Attempt]:
        raw = candidate.rescale[driver]  # pyright: ignore[reportOptionalSubscript]
        order = tuple(orders[driver])

        def call(donor: str | int) -> donors.Attempt:
            outcome = raw(donor)
            position = order.index(donor) + 1
            if outcome is donors.Attempt.INAPPLICABLE:
                walk.stream.append(_Entry(ENTRY_SKIP, driver=driver, drivers=(driver,), donor=donor, position=position))
            else:
                passed = outcome is donors.Attempt.PASSED
                walk.stream.append(
                    _Entry(
                        ENTRY_DRIVER_RESCALING,
                        driver=driver,
                        donor=donor,
                        position=position,
                        passed=passed,
                        reason=None if passed else RESCALING_NOT_CONVERGED,
                    )
                )
            return outcome

        return call

    state = donors.start_coupled(orders, {driver: wrap(driver) for driver in _DRIVERS})
    while state.unit is not None:
        unit = state.unit
        result = _compose(candidate, unit, policy)
        if isinstance(result, Skipped):
            raise ValueError("a paired unit is composed, never skipped: a skip is a driver's own rescaling")
        entry = _composed(unit, result)
        entry.positions = {
            driver: (state.searches[driver].position, state.searches[driver].donor) for driver in _DRIVERS
        }
        walk.stream.append(entry)
        if entry.passed or state.compositions >= policy.attempt_limit:
            break
        assert entry.reason is not None
        state = donors.next_coupled_unit(state, entry.reason, _gate_attribution(result, policy))  # pyright: ignore[reportArgumentType]
    walk.state = state
    return walk


# ---- one candidate's evaluation ----


@dataclass(frozen=True)
class _Evaluation:
    """A candidate's evaluation before its identity is known: the outcome facts and everything its row and token need."""

    candidate: Candidate
    key_fields: Mapping[str, Any]
    admissible: bool
    candidate_reason: str | None
    terminal_reason: str | None
    earlier_counts: Mapping[str, int]
    skips: Mapping[str, int]
    statistics: Mapping[str, StatisticRecord]
    token: ReplayToken | None
    forcing: pandas.DataFrame | None
    diagnostics: tuple[dict[str, Any], ...]

    @property
    def key(self) -> str | tuple[str, int]:
        if self.key_fields.get("design_event_id") is not None:
            return self.key_fields["design_event_id"]
        return (self.key_fields["event_type"], self.key_fields["candidate_index"])


def _statistics(candidate: Candidate, forcing: pandas.DataFrame | None) -> dict[str, StatisticRecord]:
    records = {}
    for statistic in candidate.input.statistics:
        realized = None
        if forcing is not None:
            value = float(statistic.recompute(forcing))
            realized = value if math.isfinite(value) else None
        records[statistic.name] = StatisticRecord(statistic.target, realized)
    return records


def _unit_identity(unit: Any) -> Any:
    if isinstance(unit, DesignStormEntry):
        return unit.design_event_id
    return _plain(unit)


def _composition_body(entry: _Entry) -> dict[str, Any]:
    assert entry.result is not None
    composition = entry.result.composition
    return {
        "unit": _unit_identity(entry.unit),
        "outcomes": _plain(composition.outcomes),
        "patterns": _plain(composition.patterns),
        "catalog_sha256": composition.catalog_sha256,
        "window_extent": _plain(composition.window_extent),
        "surge_source_route": composition.surge_source_route,
    }


def _token(candidate: Candidate, walk: _Walk, terminal: _Entry | None) -> ReplayToken:
    executed = walk.executed
    earlier: dict[str, int] = {}
    for entry in executed[:-1]:
        assert entry.reason is not None or entry.passed
        if entry.reason is not None:
            earlier[entry.reason] = earlier.get(entry.reason, 0) + 1
    compositions = [entry for entry in executed if entry.kind == ENTRY_COMPOSITION]
    last = compositions[-1] if compositions else None
    body: dict[str, Any] = {
        "event_form": candidate.form,
        "arm": candidate.arm,
        "route": candidate.route,
        "attempt_index": len(executed),
    }
    if terminal is None:
        kind = KIND_NONE
    elif terminal.kind == ENTRY_COMPOSITION:
        kind = KIND_COMPOSITION
        body.update(_composition_body(terminal))
    else:
        kind = KIND_PASSING_DRIVER if terminal.passed else KIND_FAILED_DRIVER
        body.update({"driver": terminal.driver, "donor": terminal.donor, "position": terminal.position})
    searches: dict[str, DriverSearch] = {}
    if walk.state is not None:
        for driver in _DRIVERS:
            search = walk.state.searches[driver]
            if kind == KIND_COMPOSITION and terminal is not None:
                position, donor = terminal.positions[driver]
            elif terminal is not None and terminal.driver == driver:
                position, donor = terminal.position, terminal.donor
            else:
                position, donor = search.position, search.donor
            searches[driver] = DriverSearch(search.cursor, search.attempts, search.skips, position, donor)
    last_pair = (
        None
        if last is None
        else {"unit": _unit_identity(last.unit), "positions": _plain({d: p for d, (p, _) in last.positions.items()})}
    )
    return ReplayToken(
        terminal_kind=kind,
        searches=searches,
        compositions=len(compositions),
        earlier_failures=earlier,
        last_composition=last_pair,
        body=body,
    )


def _diagnostics(walk: _Walk) -> tuple[dict[str, Any], ...]:
    entries = []
    position = 0
    for ordinal, entry in enumerate(walk.stream, start=1):
        if entry.kind != ENTRY_SKIP:
            position += 1
        entries.append(
            {
                "ordinal": ordinal,
                "entry_kind": entry.kind,
                "executed_position": None if entry.kind == ENTRY_SKIP else position,
                "driver": entry.driver,
                "passed": entry.passed,
                "reason": entry.reason,
                "attribution": entry.attribution if entry.kind == ENTRY_COMPOSITION else None,
                "units": {"unit": _unit_identity(entry.unit)}
                if entry.kind == ENTRY_COMPOSITION
                else {"donor": entry.donor, "position": entry.position},
            }
        )
    return tuple(entries)


def _prepare(
    candidate: Candidate, key_fields: Mapping[str, Any], selections: Mapping[str, Any], keyring: SeedKeyring
) -> _Evaluation | numpy.random.Generator | None:
    """Admit a candidate: the evaluation of a refused one, else the generator its walk draws donor orders from, if any.

    Runs in the run's own process in candidate order, because the keyring records every stream it builds.
    """
    admitted_input = (
        candidate.input
        if candidate.design_event_id is None
        else dataclasses.replace(candidate.input, return_level=True)
    )
    admitted = admit(admitted_input, candidate.form, selections)
    if isinstance(admitted, Refusal):
        if admitted.reason not in CANDIDATE_REASONS:
            raise ValueError(f"admission refused with {admitted.reason!r}, which is no candidate reason")
        return _Evaluation(
            candidate, key_fields, False, admitted.reason, None, {}, {}, _statistics(candidate, None), None, None, ()
        )
    assert isinstance(admitted, Admitted)
    if not candidate.split:
        return None
    label = key_fields.get("design_event_id") or f"{key_fields['event_type']}:{key_fields['candidate_index']}"
    return keyring.object_generator(f"donor_orders:{label}")


def _evaluate_admitted(
    candidate: Candidate,
    key_fields: Mapping[str, Any],
    generator: numpy.random.Generator | None,
    policy: AcceptancePolicy,
) -> _Evaluation:
    """Walk an admitted candidate's unit sequence under the stop rule, and state its outcome, counts, token and statistics."""
    if candidate.split:
        assert generator is not None
        walk = _walk_split(candidate, policy, generator)
    else:
        walk = _walk_linear(candidate, policy)
    executed = walk.executed
    terminal = executed[-1] if executed else None
    passed = terminal is not None and terminal.kind == ENTRY_COMPOSITION and bool(terminal.passed)
    token = _token(candidate, walk, terminal)
    final = terminal.result.composition.forcing if terminal is not None and terminal.result is not None else None
    skips = {driver: sum(1 for e in walk.stream if e.kind == ENTRY_SKIP and driver in e.drivers) for driver in _DRIVERS}
    earlier = dict(token.earlier_failures)
    if passed:
        reason, terminal_reason = None, None
    elif terminal is None:
        reason, terminal_reason = EMPTY_ATTEMPT_SEQUENCE, None
    else:
        reason, terminal_reason = NO_VALID_ATTEMPT, terminal.reason
    return _Evaluation(
        candidate,
        key_fields,
        passed,
        reason,
        terminal_reason,
        earlier,
        skips,
        _statistics(candidate, final),
        token,
        final if passed else None,
        _diagnostics(walk),
    )


def _evaluate(
    candidate: Candidate,
    key_fields: Mapping[str, Any],
    selections: Mapping[str, Any],
    policy: AcceptancePolicy,
    keyring: SeedKeyring,
) -> _Evaluation:
    """Admit and walk one candidate."""
    made = _prepare(candidate, key_fields, selections, keyring)
    return made if isinstance(made, _Evaluation) else _evaluate_admitted(candidate, key_fields, made, policy)


def _evaluate_all(
    items: Sequence[tuple[Candidate, Mapping[str, Any], Mapping[str, Any]]],
    policy: AcceptancePolicy,
    keyring: SeedKeyring,
    cpus: int,
) -> list[_Evaluation]:
    """Evaluate each `(candidate, key_fields, selections)`, in order, walking the admitted ones over `cpus` processes."""
    prepared = [_prepare(candidate, key_fields, selections, keyring) for candidate, key_fields, selections in items]
    admitted = [index for index, made in enumerate(prepared) if not isinstance(made, _Evaluation)]

    def walk(position: int) -> _Evaluation:
        index = admitted[position]
        candidate, key_fields, _ = items[index]
        # The candidate holds closures over the observed record, which stay in the process that built them.
        return dataclasses.replace(_evaluate_admitted(candidate, key_fields, prepared[index], policy), candidate=None)

    walked = iter(map_forked(walk, len(admitted), cpus))
    return [
        made if isinstance(made, _Evaluation) else dataclasses.replace(next(walked), candidate=candidate)
        for (candidate, _, _), made in zip(items, prepared, strict=True)
    ]


def _row(evaluation: _Evaluation, outcome: str, identity: str | None) -> CandidateRow:
    candidate = evaluation.candidate
    return CandidateRow(
        event_form=candidate.form,
        arm=candidate.arm,
        candidate_outcome=outcome,
        provenance_record_id=candidate.provenance_record_id,
        provenance_record_sha256=candidate.provenance_record_sha256,
        emission_identity=identity,
        candidate_reason=evaluation.candidate_reason,
        terminal_reason=evaluation.terminal_reason,
        earlier_counts=evaluation.earlier_counts,
        rain_skip_count=evaluation.skips.get(RAIN, 0),
        ntr_skip_count=evaluation.skips.get(NTR, 0),
        statistics=evaluation.statistics,
        observed_event_dataset_id=candidate.observed_event_dataset_id,
        not_applicable_fields=tuple(forms.form(candidate.form).not_applicable[candidate.arm]),
        token=evaluation.token,
        **evaluation.key_fields,
    )


def _event(evaluation: _Evaluation, key: str) -> PublishedEvent:
    candidate = evaluation.candidate
    assert evaluation.forcing is not None
    return PublishedEvent(key, candidate.form, candidate.arm, evaluation.forcing, candidate.attributes)


def _diagnostic_entries(evaluations: Iterable[_Evaluation]) -> list[DiagnosticEntry]:
    entries = []
    for evaluation in evaluations:
        for record in evaluation.diagnostics:
            entries.append(DiagnosticEntry(**record, **evaluation.key_fields))
    return entries


def _failure_outcomes(evaluations: Sequence[_Evaluation]) -> tuple[CandidateOutcome, ...]:
    return tuple(
        CandidateOutcome(
            e.key, ADMISSIBLE_UNASSIGNED if e.admissible else REJECTED, e.candidate_reason, e.terminal_reason
        )
        for e in evaluations
    )


@pair_side(pair="timeseries-synthesis.fill_and_extend", side="current")
@pair_side(pair="timeseries-synthesis.finalising_cell", side="current")
def synthesize(
    run_inputs: RunInputs,
    configuration: TimeseriesSynthesisConfiguration | None,
    keyring: SeedKeyring,
    *,
    cpus: int = 1,
) -> SynthesisOutputs:
    """Run synthesis: preflight once, evaluate every candidate through the attempt loop, join the assignment, and publish.

    `cpus` is how many processes the candidates are evaluated over; the outputs are the same for every count.

    Raises `admission.PreflightError` before any computation or draw when the configuration or inputs are refused, and
    `SynthesisRunFailure` for a reached pre-refactor snapshot guard or a candidate shortfall (nothing is published then).
    """
    if not isinstance(run_inputs, RunInputs):
        raise TypeError(f"run_inputs is a RunInputs, not {type(run_inputs).__name__}")
    module_wide = [PreflightGroup(inputs) for inputs in run_inputs.preflight]
    groups = {
        id(group): group
        for group in (
            *module_wide,
            *(holder.preflight for holder in (*run_inputs.stochastic, *run_inputs.return_level)),
        )
        if group is not None
    }
    refusals = []
    for group in groups.values():
        try:
            preflight(
                configuration,
                group.inputs,
                run_inputs.preflight_mode,
                decisions=group.decisions,
                contributions=group.contributions,
            )
        except PreflightError as error:
            refusals.extend(error.refusals)
    if refusals:
        raise PreflightError(refusals)
    resolved = {
        key: _resolve(PreflightContext(configuration, group.inputs, run_inputs.preflight_mode, group.decisions))[0]
        for key, group in groups.items()
    }
    by_form = {(group.inputs.form, group.inputs.arm): resolved[id(group)] for group in module_wide}
    policy = run_inputs.policy

    def selected(candidate: Candidate, group: PreflightGroup | None) -> Mapping[str, Any]:
        chosen = by_form if group is None else {(group.inputs.form, group.inputs.arm): resolved[id(group)]}
        try:
            return chosen[(candidate.form, candidate.arm)]
        except KeyError:
            raise ValueError(
                f"a candidate composes under form {candidate.form!r} arm {candidate.arm!r}, which no preflight input states"
            ) from None

    evaluations: list[_Evaluation] = []
    rows: list[CandidateRow] = []
    events: list[PublishedEvent] = []
    for group in run_inputs.stochastic:
        if len(group.candidates) != len(group.pool.vectors):
            raise ValueError(
                f"type {group.event_type!r} holds {len(group.candidates)} candidates for a pool of {len(group.pool.vectors)}"
            )
        results = _evaluate_all(
            [
                (
                    candidate,
                    {"event_type": group.event_type, "candidate_index": index},
                    selected(candidate, candidate.preflight or group.preflight),
                )
                for index, candidate in enumerate(group.candidates)
            ],
            policy,
            keyring,
            cpus,
        )
        mask = [result.admissible for result in results]
        try:
            assigned = assign(group.pool, group.slots, mask)
        except CandidateShortfall as shortfall:
            raise SynthesisRunFailure(
                FailureRecord(FAILURE_CANDIDATE_SHORTFALL, str(shortfall), group.event_type, _failure_outcomes(results))
            ) from shortfall
        slots_by_candidate = {int(row["candidate"]): slot_key(row) for row in assigned.to_dict(orient="records")}
        for index, result in enumerate(results):
            if not result.admissible:
                rows.append(_row(result, REJECTED, None))
            elif index in slots_by_candidate:
                rows.append(_row(result, ASSIGNED, slots_by_candidate[index]))
                events.append(_event(result, slots_by_candidate[index]))
            else:
                rows.append(_row(result, ADMISSIBLE_UNASSIGNED, None))
        evaluations.extend(results)
    items = []
    for candidate in run_inputs.return_level:
        if candidate.design_event_id is None:
            raise ValueError("a return-level candidate is keyed by its design-event identifier")
        items.append(
            (candidate, {"design_event_id": candidate.design_event_id}, selected(candidate, candidate.preflight))
        )
    for (candidate, _, _), result in zip(items, _evaluate_all(items, policy, keyring, cpus), strict=True):
        assert candidate.design_event_id is not None
        evaluations.append(result)
        if result.admissible:
            rows.append(_row(result, EMITTED, candidate.design_event_id))
            events.append(_event(result, candidate.design_event_id))
        else:
            rows.append(_row(result, REJECTED, None))
    return publish(
        events,
        rows,
        run_inputs.units,
        diagnostic_record=run_inputs.diagnostic_record,
        diagnostic_entries=_diagnostic_entries(evaluations),
        dataset_attributes=run_inputs.dataset_attributes,
    )
