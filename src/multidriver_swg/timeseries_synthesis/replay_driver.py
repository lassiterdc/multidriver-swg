"""The replay driver: table-assisted replay of one statistics row from its replay token, drawing nothing in any kind.

`replay(row, inputs)` takes a `CandidateRow` and the bound inputs the token never carries (`ReplayInputs`: the run's
acceptance policy, the neighbour count K, each driver's deterministic donor support, the gate input, the composition
selections, each driver's own rescaling and the composition of a donor unit) and returns a `ReplayResult` or a
`ReplayRefusal`.

Its first step, before it reads any token or dispatches on any form, arm or kind, is the absence rule: a row whose
token is None was rejected at admission and ran no attempt, for every event form and arm, so replay looks up no handler,
parses nothing, executes nothing and returns the row's published candidate reason. A row with a token goes on: the
`(event_form, arm)` pair must have a registered rebuild handler (an unregistered pair is refused, naming the form and
the arm), the token is checked against the bound contract, and the replay then acts by the token's terminal kind:

- `none` is validated, not trusted (a = 0 for both drivers, n = 0, every earlier-failure count 0, and per driver
  s = c <= K), then returns `empty_attempt_sequence` and executes nothing.
- `failed_driver` and `passing_driver` rescale the terminal driver's recorded donor alone, with no pair and no forcing,
  and reproduce its recorded failure (`rescaling_not_converged`) or pass.
- `composition` recomposes the last composition through its pair's rebuild handler with every recorded outcome injected.
- `archive` applies only the archive arm (each accepted donor within its driver's support, each attempt index from 1
  to K) and hands the accepted donors and the tide offset to the legacy routes through the same handler.

The bound contract has two parts. Token-local arithmetic is checked from the token alone: every counter a non-negative
integer, the per-driver `a + s = c <= K`, the counters by kind, the composition count n and the earlier-failure tally
E. Validations against the independently bound inputs are K, the policy's `attempt_limit` and route, and each recorded
donor's membership in its driver's support. A token passing both is plausible, not proven.

This module registers the rebuild handlers of the `(sampled_components, stochastic)` and `(legacy_components, legacy)`
pairs, which rebuild a donor unit and hand it to `inputs.compose`; the handlers of the pairs a catalog entry composes
are registered by `attempt.py`.

Not established: that `inputs.compose` and `inputs.rescale` draw nothing (the caller binds them with every outcome
injected), that the exact tally of E and every transition are right (they are checked only against a supplied complete
history), or that a last-composition pair recorded in the token is replayed (it is provenance only).
"""

from __future__ import annotations

from collections.abc import Callable, Collection, Mapping
from dataclasses import dataclass
from typing import Any

from multidriver_swg.timeseries_synthesis import donors, forms
from multidriver_swg.timeseries_synthesis.acceptance import LEGACY_ATTAINMENT_ONLY, AcceptancePolicy
from multidriver_swg.timeseries_synthesis.attempt import AttemptResult, CompositionOutcomes, CompositionSelections
from multidriver_swg.timeseries_synthesis.candidate_table import (
    ATTEMPT_REASONS,
    EMPTY_ATTEMPT_SEQUENCE,
    KIND_ARCHIVE,
    KIND_COMPOSITION,
    KIND_FAILED_DRIVER,
    KIND_NONE,
    KIND_PASSING_DRIVER,
    CandidateRow,
    ReplayToken,
)
from multidriver_swg.timeseries_synthesis.gate import GateInput
from multidriver_swg.timeseries_synthesis.outcomes import LagDraw, TideFailure, TideOffset
from multidriver_swg.timeseries_synthesis.rain import RESCALING_NOT_CONVERGED
from multidriver_swg.timeseries_synthesis.replay import ReplayError, rebuild_handler, register_rebuild
from multidriver_swg.timeseries_synthesis.scenario import MeanSeaLevelTerm
from multidriver_swg.timeseries_synthesis.timing import LagToken

__all__ = [
    "DONOR_PAIRS",
    "ReplayInputs",
    "ReplayRefusal",
    "ReplayResult",
    "replay",
]

_DRIVERS = donors.DRIVERS

# The pairs whose unit is a donor unit: the stochastic arm of the sampled form and the legacy form's one arm.
DONOR_PAIRS: tuple[tuple[str, str], ...] = (
    (forms.SAMPLED_COMPONENTS, "stochastic"),
    (forms.LEGACY_COMPONENTS, "legacy"),
)

ComposeDonor = Callable[[Any, CompositionOutcomes], AttemptResult]
RescaleDonor = Callable[["str | int"], donors.Attempt]


@dataclass(frozen=True)
class ReplayInputs:
    """What a replay is bound to and the token never carries.

    `policy` is the run's frozen acceptance policy (its `attempt_limit` and its route, the pre-refactor policy being
    `legacy_attainment_only`). `n_neighbors` is K. `support` maps each driver to the donors its route can yield, as
    recomputed from the bound vector, pool and route (`donors.declared_support(...).donors`). `input` and `selections`
    bind the composition of a catalog entry (its pair's handler recomposes through `attempt.attempt`). `rescale` maps
    each driver to its own rescaling of a donor. `compose(unit, outcomes)` composes a donor unit with the recorded
    outcomes injected; for an archive token it hands the accepted donors and the tide offset to the legacy routes. A
    field a replay does not read stays None, and a replay that needs it is refused, naming it.
    """

    policy: AcceptancePolicy
    n_neighbors: int | None = None
    support: Mapping[str, Collection[str | int]] | None = None
    input: GateInput | None = None
    selections: CompositionSelections | None = None
    rescale: Mapping[str, RescaleDonor] | None = None
    compose: ComposeDonor | None = None


@dataclass(frozen=True)
class ReplayResult:
    """What a replay reproduced.

    `kind` is the token's terminal kind, or None for a row with no token. `reason` is the terminal attempt's reason (a
    composition's or a rescaling's primary reason), `empty_attempt_sequence` for kind `none`, the row's published
    candidate reason for a row with no token, and None for a pass. `passed` is whether the replayed terminal attempt
    passed, and None when nothing was replayed. `attempt` is the recomposed `AttemptResult` of a composition, and
    `outcome` the donor rescaling's `Attempt` of a driver-terminal kind. `rebuilt` is what the pair's handler returned
    for an archive token (the legacy routes' result).
    """

    kind: str | None
    reason: str | None
    passed: bool | None = None
    attempt: AttemptResult | None = None
    outcome: donors.Attempt | None = None
    rebuilt: Any = None

    @property
    def replayed(self) -> bool:
        """Whether anything was executed: false for a row with no token and for kind `none`."""
        return self.kind not in (None, KIND_NONE)


@dataclass(frozen=True)
class ReplayRefusal:
    """A row or token the replay refuses before it returns anything: `field` names what failed and `message` why."""

    field: str
    message: str
    form: str
    arm: str


class _Refused(Exception):  # noqa: N818  (carried to `replay`, which returns it as a `ReplayRefusal`)
    def __init__(self, field: str, message: str) -> None:
        super().__init__(message)
        self.field = field
        self.message = message


# ---- the rebuild handlers of the donor pairs ----


def _rebuild_donor(unit: Any, input: GateInput | None, compose: ComposeDonor, outcomes: CompositionOutcomes):  # noqa: A002
    """Rebuild a donor unit from its token's donor identities and recorded outcomes; nothing is drawn."""
    return compose(unit, outcomes)


register_rebuild(forms.SAMPLED_COMPONENTS, "stochastic", _rebuild_donor)
register_rebuild(forms.LEGACY_COMPONENTS, "legacy", _rebuild_donor)


# ---- decoding the recorded outcomes ----


def _mapping(value: object, field: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        raise _Refused(field, f"{field} is {value!r}: it is an object")
    return value


def _tide(value: object) -> TideOffset | TideFailure | None:
    if value is None:
        return None
    plain = _mapping(value, "outcomes.tide")
    try:
        if "rejected_offsets" in plain:
            return TideFailure(tuple(plain["rejected_offsets"]), plain.get("exhausted", True))
        return TideOffset(plain["start_offset"])
    except (KeyError, TypeError, ValueError) as error:
        raise _Refused("body.outcomes", f"a recorded outcome cannot be read: {error!r}") from error


def _lag(value: object) -> LagToken | LagDraw | None:
    if value is None:
        return None
    plain = _mapping(value, "outcomes.lag")
    if "sample_identity" in plain:
        key = plain["lag_key"]
        return LagDraw(
            plain["value"],
            plain["method"],
            tuple(key) if isinstance(key, list) else key,
            plain["sample_identity"],
            plain.get("fit_identifier"),
        )
    return LagToken(plain["method"], plain["lag"], plain["tag"])


def _term(value: object) -> MeanSeaLevelTerm | None:
    if value is None:
        return None
    plain = _mapping(value, "outcomes.msl_term")
    return MeanSeaLevelTerm(
        value=plain["value"],
        route=plain["route"],
        settings=tuple((str(name), number) for name, number in plain["settings"]),
        source_digest=plain["source_digest"],
        reference_time=plain["reference_time"],
        datum=plain["datum"],
        epoch=plain["epoch"],
        units=plain["units"],
    )


def _outcomes(body: Mapping[str, Any]) -> CompositionOutcomes:
    """The recorded outcomes of the token's body as typed values; one that cannot be read is refused."""
    plain = _mapping(body.get("outcomes") or {}, "body.outcomes")
    try:
        return CompositionOutcomes(
            tide=_tide(plain.get("tide")),
            lag=_lag(plain.get("lag")),
            msl_term=_term(plain.get("msl_term")),
            surge_shape_digest=plain.get("surge_shape_digest"),
        )
    except _Refused:
        raise
    except (KeyError, TypeError, ValueError) as error:
        raise _Refused("body.outcomes", f"a recorded outcome cannot be read: {error!r}") from error


# ---- the bound contract ----


def _need(value: Any, field: str) -> Any:
    if value is None:
        raise _Refused(f"inputs.{field}", f"the replay reads inputs.{field} and none is bound")
    return value


def _is_split(token: ReplayToken) -> bool:
    return bool(token.searches) or token.body.get("route") == donors.LEGACY_TWO_SEARCH


def _check_driver(driver: str, search: Any, support: Mapping[str, Collection[str | int]], k: int) -> None:
    """Per driver: `a + s = c <= K`, and a recorded donor position within the support and at most c."""
    name = f"searches.{driver}"
    if search.attempts + search.skips != search.cursor:
        raise _Refused(
            f"{name}.cursor",
            f"{name}: attempts {search.attempts} + skips {search.skips} is not the cursor {search.cursor}",
        )
    if search.cursor > k:
        raise _Refused(f"{name}.cursor", f"{name}: cursor {search.cursor} exceeds the neighbour count {k}")
    if (search.position is None) != (search.donor is None):
        raise _Refused(name, f"{name}: a recorded donor and its position are both present or both absent")
    if search.donor is not None:
        if search.donor not in support[driver]:
            raise _Refused(f"{name}.donor", f"{name}: donor {search.donor!r} is outside the {driver} driver's support")
        if not 1 <= search.position <= search.cursor:
            raise _Refused(
                f"{name}.position", f"{name}: position {search.position} is not within 1 and the cursor {search.cursor}"
            )


def _check_bound(row: CandidateRow, token: ReplayToken, inputs: ReplayInputs) -> None:
    """Apply the integer checks and the counter and tally arithmetic of the bound contract to a token that is not an archive."""
    kind = token.terminal_kind
    limit = inputs.policy.attempt_limit
    pre_refactor = inputs.policy.route == LEGACY_ATTAINMENT_ONLY
    n = token.compositions
    if n is None:
        raise _Refused("n", "the replay token records no composition count n")
    tally = dict(token.earlier_failures)
    for reason in tally:
        if reason not in ATTEMPT_REASONS:
            raise _Refused(f"E[{reason}]", f"E names {reason!r}, which is none of the attempt reasons")
    earlier = sum(tally.values())
    split = _is_split(token)
    if kind in (KIND_FAILED_DRIVER, KIND_PASSING_DRIVER) and not split:
        raise _Refused("searches", f"a {kind} token records the drivers' searches, and this token records none")
    attempts = dict.fromkeys(_DRIVERS, 0)
    if split:
        k = _need(inputs.n_neighbors, "n_neighbors")
        support = _need(inputs.support, "support")
        for driver in _DRIVERS:
            search = token.searches.get(driver)
            if search is None:
                raise _Refused(f"searches.{driver}", f"a split route's token records the {driver} driver's search")
            _check_driver(driver, search, support, k)
            attempts[driver] = search.attempts
    if not 0 <= n <= limit:
        raise _Refused("n", f"n {n} is not within 0 and the policy's attempt limit {limit}")
    executed = sum(attempts.values())
    if kind == KIND_NONE:
        for driver in _DRIVERS:
            if attempts[driver] != 0:
                raise _Refused(
                    f"searches.{driver}.attempts",
                    f"kind none has a = 0 for both drivers, and {driver} has a = {attempts[driver]}",
                )
        if n != 0:
            raise _Refused("n", f"kind none has n = 0, not {n}")
        for reason, count in tally.items():
            if count != 0:
                raise _Refused(f"E[{reason}]", f"kind none has every earlier-failure count 0, and {reason} is {count}")
        if split:
            for driver in _DRIVERS:
                search = token.searches[driver]
                if search.skips != search.cursor:
                    raise _Refused(f"searches.{driver}.skips", f"kind none has s = c for the {driver} driver")
        return
    if kind == KIND_COMPOSITION and n < 1:
        raise _Refused("n", "kind composition has n >= 1")
    if n >= 1 and split:
        for driver in _DRIVERS:
            if attempts[driver] < 1:
                raise _Refused(
                    f"searches.{driver}.attempts", f"n >= 1 needs a >= 1 for both drivers, and {driver} has a = 0"
                )
        if pre_refactor and n > 1:
            raise _Refused("n", f"the pre-refactor policy has n <= 1, not {n}")
        if not pre_refactor and n > executed - 1:
            raise _Refused("n", f"under the current retry n <= a_rain + a_ntr - 1 = {executed - 1}, not {n}")
    if kind in (KIND_FAILED_DRIVER, KIND_PASSING_DRIVER):
        if pre_refactor and n != 0:
            raise _Refused("n", f"a driver-terminal token under the pre-refactor policy has n = 0, not {n}")
        driver = token.body.get("driver")
        if driver not in _DRIVERS:
            raise _Refused("body.driver", f"the terminal driver is one of {list(_DRIVERS)}, not {driver!r}")
        search = token.searches[driver]
        if search.attempts < 1:
            raise _Refused(f"searches.{driver}.attempts", f"the terminal driver {driver} has a >= 1")
        position = token.body.get("position")
        if position is None or position != search.position or token.body.get("donor") != search.donor:
            raise _Refused(f"body.{driver}", "the terminal donor and position are those the driver's search records")
        if search.donor is None or position > search.cursor:
            raise _Refused(f"body.{driver}", "the terminal position is at most the driver's cursor")
        wanted = RESCALING_NOT_CONVERGED if kind == KIND_FAILED_DRIVER else None
        if row.terminal_reason != wanted:
            raise _Refused(
                "terminal_reason", f"a {kind} token has terminal reason {wanted!r}, not {row.terminal_reason!r}"
            )
        floor = n
    else:
        floor = n - 1
    ceiling = executed + n - 1
    if earlier < floor or earlier > ceiling:
        raise _Refused("E", f"sum(E) is {earlier} and the contract holds it within {floor} and {ceiling}")


def _check_archive(token: ReplayToken, inputs: ReplayInputs) -> Mapping[str, Any]:
    """An archive token carries no counter: check each accepted donor within its driver's support and each index from 1 to K."""
    k = _need(inputs.n_neighbors, "n_neighbors")
    support = _need(inputs.support, "support")
    accepted = _mapping(token.body.get("accepted"), "body.accepted")
    donors_by_driver: dict[str, Any] = {}
    for driver in _DRIVERS:
        record = _mapping(accepted.get(driver), f"body.accepted.{driver}")
        donor, index = record.get("donor"), record.get("index")
        if donor not in support[driver]:
            raise _Refused(f"body.accepted.{driver}.donor", f"donor {donor!r} is outside the {driver} driver's support")
        if isinstance(index, bool) or not isinstance(index, int) or not 1 <= index <= k:
            raise _Refused(f"body.accepted.{driver}.index", f"index {index!r} is not an integer from 1 to K = {k}")
        donors_by_driver[driver] = donor
    return donors_by_driver


# ---- the replay by kind ----


def _donor_unit(token: ReplayToken, inputs: ReplayInputs) -> donors.DonorUnit:
    """The paired donor unit of a composition token, each donor checked against its driver's support."""
    support = _need(inputs.support, "support")
    if _is_split(token):
        unit = donors.DonorUnit(
            rain=token.searches["rain"].donor,  # pyright: ignore[reportArgumentType]
            ntr=token.searches["ntr"].donor,  # pyright: ignore[reportArgumentType]
        )
        recorded = token.body.get("unit")
        if recorded is not None and recorded != {"rain": unit.rain, "ntr": unit.ntr}:
            raise _Refused("body.unit", "the recorded unit is not the pair of the drivers' terminal donors")
        return unit
    recorded = _mapping(token.body.get("unit"), "body.unit")
    if "rain" not in recorded or "ntr" not in recorded:
        raise _Refused("body.unit", "the recorded donor unit names a rain donor and an NTR donor")
    unit = donors.DonorUnit(rain=recorded["rain"], ntr=recorded["ntr"])
    for driver in _DRIVERS:
        if getattr(unit, driver) not in support[driver]:
            raise _Refused(
                f"body.unit.{driver}", f"donor {getattr(unit, driver)!r} is outside the {driver} driver's support"
            )
    return unit


def _same_reason(row: CandidateRow, reason: str | None) -> None:
    if row.terminal_reason != reason:
        raise _Refused(
            "terminal_reason", f"the replay reproduces reason {reason!r} and the row publishes {row.terminal_reason!r}"
        )


def _recompose(
    row: CandidateRow, token: ReplayToken, inputs: ReplayInputs, handler: Callable[..., Any]
) -> ReplayResult:
    outcomes = _outcomes(token.body)
    if (row.event_form, row.arm) in DONOR_PAIRS:
        unit = _donor_unit(token, inputs)
        result = handler(unit, inputs.input, _need(inputs.compose, "compose"), outcomes)
    else:
        selections = _need(inputs.selections, "selections")
        recorded_sha = token.body.get("catalog_sha256")
        if recorded_sha is not None and recorded_sha != selections.catalog.sha256:
            raise _Refused("body.catalog_sha256", "the bound catalog is not the one the token recomposes from")
        unit = selections.catalog.entry(token.body.get("unit"))  # pyright: ignore[reportArgumentType]
        result = handler(unit, _need(inputs.input, "input"), selections, outcomes)
    if not isinstance(result, AttemptResult):
        raise _Refused("handler", f"the rebuild handler returned {type(result).__name__}, not an AttemptResult")
    _same_reason(row, result.reason)
    return ReplayResult(KIND_COMPOSITION, result.reason, result.passed, attempt=result)


def _replay_driver(row: CandidateRow, token: ReplayToken, inputs: ReplayInputs) -> ReplayResult:
    driver, donor = token.body["driver"], token.body["donor"]
    rescale = _need(inputs.rescale, "rescale")
    outcome = rescale[driver](donor)
    passing = token.terminal_kind == KIND_PASSING_DRIVER
    if outcome is donors.Attempt.INAPPLICABLE or (outcome is donors.Attempt.PASSED) != passing:
        raise _Refused(
            "body.donor",
            f"the {driver} driver's rescaling of donor {donor!r} is {outcome.value}, and the token records "
            f"{'a pass' if passing else 'a failure'}",
        )
    return ReplayResult(token.terminal_kind, None if passing else RESCALING_NOT_CONVERGED, passing, outcome=outcome)


def replay(row: CandidateRow, inputs: ReplayInputs) -> ReplayResult | ReplayRefusal:
    """Replay `row` from its token against the bound `inputs`, drawing nothing; a row or token the contract refuses is returned as a `ReplayRefusal`.

    A row with no token ran no attempt and returns its published candidate reason with no handler looked up and nothing
    parsed or executed. Otherwise the pair's rebuild handler is looked up, the token is checked against the bound
    contract, and the replay acts by terminal kind as the module docstring states.
    """
    if row.token is None:
        return ReplayResult(None, row.candidate_reason)
    token = row.token
    try:
        try:
            handler = rebuild_handler(row.event_form, row.arm)
        except ReplayError as error:
            raise _Refused("event_form", str(error)) from error
        for name, recorded in (("event_form", row.event_form), ("arm", row.arm)):
            if token.body.get(name, recorded) != recorded:
                raise _Refused(f"body.{name}", f"the token names {name} {token.body[name]!r} and the row {recorded!r}")
        kind = token.terminal_kind
        if kind == KIND_ARCHIVE:
            accepted = _check_archive(token, inputs)
            tide = _tide(_mapping(token.body.get("outcomes") or {}, "body.outcomes").get("tide"))
            compose = _need(inputs.compose, "compose")
            rebuilt = handler(accepted, inputs.input, compose, CompositionOutcomes(tide=tide))
            return ReplayResult(kind, None, rebuilt=rebuilt)
        _check_bound(row, token, inputs)
        if kind == KIND_NONE:
            return ReplayResult(kind, EMPTY_ATTEMPT_SEQUENCE)
        if kind == KIND_COMPOSITION:
            return _recompose(row, token, inputs, handler)
        return _replay_driver(row, token, inputs)
    except _Refused as refused:
        return ReplayRefusal(refused.field, refused.message, row.event_form, row.arm)
    except ValueError as error:
        return ReplayRefusal("recomposition", f"the bound inputs refuse the rebuild: {error}", row.event_form, row.arm)
