"""The donor decision: which observed events a simulated event borrows its series from, and in what order they are tried.

A simulated event is rescaled from an observed donor. The decision `donor` offers two routes, each yielding an ordered
sequence of retry units, a unit being the donors that compose one attempt, so a retry never splits a pairing its route
makes.

`legacy_two_search` is the legacy method. The rain driver and the NTR driver each rank the observed events of their own
source with scikit-learn's `StandardScaler` and `NearestNeighbors` exactly as the legacy function ranks them, then
order the `n_neighbors` nearest by a draw without replacement weighted by one over the rank. Each driver advances through
its own order to the first donor whose own rescaling passes (`first_valid`), and the route pairs the first passing rain
donor with the first passing NTR donor whatever their two positions: rain passing at position 2 and NTR at position 1
give the unit (rain 2, NTR 1), never (rain 2, NTR 2). A donor the route marks inapplicable is a skip, counted apart from
the attempts and consuming no bound. After a failed composition `next_coupled_unit` advances only the driver the failure
is attributed to, and both drivers when it is attributed to neither.

`one_event_both_drivers` takes one donor for both drivers: one nearest-neighbour search over every statistic the vector
carries, standardised with numpy (a column without variance is scaled by 1), the nearest events first and ties kept in
pool order, each unit one observed event.

Both routes state their deterministic draw support and sequence-length bound (`declared_support`), which is what a
supplied outcome is checked against. A drawing function takes the generator its caller built from the run's seed
interface and builds none of its own; a supplied outcome is validated and used with no draw.

The legacy function mutates the frame it is given (it resets its index in place) and draws with no seed. This module
mutates nothing and draws from the generator it is handed.

Not established: that a donor's own rescaling passes (the caller supplies it as `rescale`), that the scripted
attribution of a failure is right, or that a pool holds at least `n_neighbors` events (scikit-learn refuses a smaller
one).
"""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from types import MappingProxyType

import numpy
import pandas

from multidriver_swg.pairs import pair_side
from multidriver_swg.run_configuration.routes import RouteEntry
from multidriver_swg.timeseries_synthesis.admission import DONOR_DECISION
from multidriver_swg.timeseries_synthesis.decisions import DECISIONS, Decision, RouteDeclaration
from multidriver_swg.timeseries_synthesis.outcomes import DonorSequence, OutcomeError, ensure_outcome, is_absent

__all__ = [
    "DRIVERS",
    "LEGACY_TWO_SEARCH",
    "ONE_EVENT_BOTH_DRIVERS",
    "TRACE_ROLES",
    "Attempt",
    "CoupledState",
    "DonorSearchError",
    "DonorUnit",
    "DrawSupport",
    "DriverSearch",
    "DriverSpace",
    "ObservedDonorIndex",
    "RescalingUnit",
    "TraceDonor",
    "declared_support",
    "driver_orders",
    "first_valid",
    "legacy_two_search",
    "next_coupled_unit",
    "observed_rescaling_units",
    "one_event_both_drivers",
    "one_event_units",
    "rank_weights",
    "ranked_neighbours",
    "read_observed_donor_index",
    "start_coupled",
]

LEGACY_TWO_SEARCH = "legacy_two_search"
ONE_EVENT_BOTH_DRIVERS = "one_event_both_drivers"
DRIVERS = ("rain", "ntr")
_NEIGHBOUR_COUNT = "n_neighbors"


class DonorSearchError(ValueError):
    """A search the donor routes refuse: a bad neighbour count, columns the pool lacks, or an unknown driver."""


class Attempt(Enum):
    """What one donor's own rescaling came to: it passed, it failed, or the route marks the donor inapplicable (a skip)."""

    PASSED = "passed"
    FAILED = "failed"
    INAPPLICABLE = "inapplicable"


@dataclass(frozen=True)
class DonorUnit:
    """The donors that compose one attempt: one rain donor and one NTR donor (the same event under the one-event route)."""

    rain: str | int
    ntr: str | int


@dataclass(frozen=True)
class DriverSpace:
    """The observed events one driver searches: a table indexed by event id, and the columns the search compares."""

    pool: pandas.DataFrame
    columns: tuple[str, ...]

    def __post_init__(self) -> None:
        """Refuse an empty column list and a column the pool lacks."""
        columns = tuple(self.columns)
        if not columns:
            raise DonorSearchError("a search compares at least one column")
        missing = [column for column in columns if column not in self.pool.columns]
        if missing:
            raise DonorSearchError(f"the pool lacks the search columns {missing}")
        object.__setattr__(self, "columns", columns)


@dataclass(frozen=True)
class DriverSearch:
    """One driver's search through its own order.

    `position` is the one-based position of the donor the search stopped at, `donor` is that donor, `cursor` is the index
    of the next donor to try, and `attempts` and `skips` count the rescalings executed and the donors passed over as
    inapplicable, over every call that advanced this driver. A search that ran out of donors has `donor` None and
    `exhausted` True.
    """

    driver: str
    order: tuple[str | int, ...]
    cursor: int
    position: int | None
    donor: str | int | None
    attempts: int
    skips: int
    exhausted: bool


@dataclass(frozen=True)
class CoupledState:
    """Where the coupled retry stands: each driver's search, the compositions formed, and the failures that advanced it.

    `unit` is the paired unit the searches currently hold, None when a driver that had to continue ran out of donors
    (`exhausted_drivers` names it). `compositions` is the candidate's global attempt count: it counts the paired units
    formed, never the skips or a driver's own rescalings.
    """

    rescale: Mapping[str, Callable[[str | int], Attempt]]
    searches: Mapping[str, DriverSearch]
    compositions: int
    transitions: tuple[tuple[str, str | None], ...] = field(default=())

    @property
    def exhausted_drivers(self) -> tuple[str, ...]:
        """The drivers whose search found no passing donor."""
        return tuple(driver for driver in DRIVERS if self.searches[driver].exhausted)

    @property
    def unit(self) -> DonorUnit | None:
        """The paired unit of the two searches' donors, or None while a driver has none."""
        rain, ntr = (self.searches[driver].donor for driver in DRIVERS)
        if rain is None or ntr is None:
            return None
        return DonorUnit(rain=rain, ntr=ntr)


@dataclass(frozen=True)
class DrawSupport:
    """The donors a route can yield for each driver, and the most units its sequence can hold."""

    donors: Mapping[str, frozenset[str | int]]
    max_units: int


def rank_weights(count: int) -> numpy.ndarray:
    """The weights of the legacy draw: one over the rank, normalised, for ranks one to `count`."""
    ranks = numpy.arange(1, count + 1, dtype=float)
    weights = 1.0 / ranks
    return weights / weights.sum()


def _require_search(observed: pandas.DataFrame, data_cols: Sequence[str], n_neighbors: int) -> list[str]:
    """The search columns as a list, refusing none, a column `observed` lacks and a neighbour count that is not a positive int."""
    columns = list(data_cols)
    if not columns:
        raise DonorSearchError("a search compares at least one column")
    missing = [column for column in columns if column not in observed.columns]
    if missing:
        raise DonorSearchError(f"the observed events lack the search columns {missing}")
    _require_count(n_neighbors)
    return columns


def _require_count(n_neighbors: object) -> None:
    """Refuse a neighbour count that is not a positive integer (a bool is not one)."""
    if isinstance(n_neighbors, bool) or not isinstance(n_neighbors, int | numpy.integer) or n_neighbors < 1:
        raise DonorSearchError(f"decision 'donor', field {_NEIGHBOUR_COUNT!r}: a positive integer, not {n_neighbors!r}")


def _require_drivers(names: object, field: str) -> None:
    """Refuse a mapping whose keys are not exactly the two drivers, naming `field`."""
    if not isinstance(names, Mapping) or set(names) != set(DRIVERS):
        keys = sorted(names, key=str) if isinstance(names, Mapping) else names
        raise DonorSearchError(f"decision 'donor', field {field!r}: it names the drivers {list(DRIVERS)}, not {keys!r}")


def _require_finite(frame: pandas.DataFrame, columns: Sequence[str], field: str) -> numpy.ndarray:
    """The `columns` of `frame` as floats, refusing a missing or infinite value, naming `field` and the column."""
    values = frame[list(columns)].to_numpy(dtype=float)
    bad = ~numpy.isfinite(values).all(axis=0)
    if bad.any():
        named = [column for column, flag in zip(columns, bad, strict=True) if flag]
        raise DonorSearchError(f"decision 'donor', field {field!r}: columns {named} hold a missing or infinite value")
    return values


def _table(labels: numpy.ndarray, index: pandas.Index, n_neighbors: int) -> pandas.DataFrame:
    return pandas.DataFrame(labels, index=index, columns=[f"nbr_{rank}" for rank in range(n_neighbors)])


def ranked_neighbours(
    observed: pandas.DataFrame, simulated: pandas.DataFrame, data_cols: Sequence[str], n_neighbors: int
) -> pandas.DataFrame:
    """The `n_neighbors` nearest observed events of each simulated row, nearest first, ranked as the legacy function ranks them.

    The observed columns are standardised with `StandardScaler` fitted on the observed events, and the neighbours come
    from `NearestNeighbors` with `algorithm="auto"`; the result holds observed event ids (the index of `observed`) under
    the columns `nbr_0` to `nbr_{n_neighbors - 1}`, indexed like `simulated`. Ties between equally near events are
    ordered as scikit-learn orders them.
    """
    from sklearn.neighbors import NearestNeighbors
    from sklearn.preprocessing import StandardScaler

    columns = _require_search(observed, data_cols, n_neighbors)
    scaler = StandardScaler()
    scaler.fit(observed[columns])
    searcher = NearestNeighbors(n_neighbors=n_neighbors, algorithm="auto")
    searcher.fit(scaler.transform(observed[columns]))
    _, indices = searcher.kneighbors(scaler.transform(simulated[columns]))
    return _table(numpy.asarray(observed.index)[indices], simulated.index, n_neighbors)


@pair_side(pair="timeseries-synthesis.donor-search", side="pre_refactor")
def legacy_two_search(
    observed: pandas.DataFrame,
    simulated: pandas.DataFrame,
    data_cols: Sequence[str],
    n_neighbors: int,
    *,
    generator: numpy.random.Generator,
) -> pandas.DataFrame:
    """One driver's search of the legacy method: the ranked neighbours of each simulated row, put in rank-weighted draw order.

    Each row's `n_neighbors` nearest observed events (`ranked_neighbours`) are reordered by a draw without replacement
    in which the event of rank r is taken with probability proportional to 1 / r among those left. The draw is made
    through `generator`, one exponential race per row, which has exactly that law and draws the whole table at once.
    """
    ranked = ranked_neighbours(observed, simulated, data_cols, n_neighbors)
    arrival = generator.exponential(size=ranked.shape) / rank_weights(n_neighbors)
    order = numpy.argsort(arrival, axis=1, kind="stable")
    return pandas.DataFrame(
        numpy.take_along_axis(ranked.to_numpy(), order, axis=1), index=ranked.index, columns=ranked.columns
    )


@pair_side(pair="timeseries-synthesis.donor-search", side="current")
def one_event_both_drivers(
    observed: pandas.DataFrame, simulated: pandas.DataFrame, data_cols: Sequence[str], n_neighbors: int
) -> pandas.DataFrame:
    """The nearest observed events of each simulated row over every statistic in `data_cols`, nearest first, ties in pool order.

    Each column is standardised by the observed mean and standard deviation, a column with no variance by 1, and the
    events are ordered by Euclidean distance with a stable sort, so equally near events keep the order the pool holds
    them in. Nothing is drawn: the units of the route are the nearest events in order.
    """
    columns = _require_search(observed, data_cols, n_neighbors)
    pool = _require_finite(observed, columns, "observed")
    targets = _require_finite(simulated, columns, "simulated")
    centre = pool.mean(axis=0)
    scale = pool.std(axis=0)
    scale = numpy.where(scale == 0.0, 1.0, scale)
    standard_pool = (pool - centre) / scale
    standard_targets = (targets - centre) / scale
    labels = numpy.asarray(observed.index)
    nearest = numpy.empty((len(targets), n_neighbors), dtype=labels.dtype)
    for row, target in enumerate(standard_targets):
        distance = ((standard_pool - target) ** 2).sum(axis=1)
        nearest[row] = labels[numpy.argsort(distance, kind="stable")[:n_neighbors]]
    return _table(nearest, simulated.index, n_neighbors)


def declared_support(route: str, ranked: Mapping[str, Sequence[str | int]], n_neighbors: int) -> DrawSupport:
    """The draw support and sequence-length bound of `route` for the neighbours `ranked` names per driver.

    Under `legacy_two_search` each driver can yield any of its own `n_neighbors` nearest events and the coupled sequence
    holds at most `2 * n_neighbors - 1` units, because every unit after the first advances at least one driver and a
    driver's position never exceeds `n_neighbors`. Under `one_event_both_drivers` the one search serves both drivers and
    the sequence holds at most `n_neighbors` units.
    """
    if route not in (LEGACY_TWO_SEARCH, ONE_EVENT_BOTH_DRIVERS):
        raise DonorSearchError(
            f"{route!r} is not a donor route; the routes are {[LEGACY_TWO_SEARCH, ONE_EVENT_BOTH_DRIVERS]}"
        )
    _require_count(n_neighbors)
    _require_drivers(ranked, "ranked")
    for driver in DRIVERS:
        if len(ranked[driver]) != n_neighbors:
            raise DonorSearchError(
                f"decision 'donor', field 'ranked': the {driver} list holds {len(ranked[driver])} donors, not {n_neighbors}"
            )
    donors = {driver: frozenset(ranked[driver]) for driver in DRIVERS}
    bound = 2 * n_neighbors - 1 if route == LEGACY_TWO_SEARCH else n_neighbors
    return DrawSupport(MappingProxyType(donors), bound)


def _supplied_order(
    driver: str, outcome: object, expected: frozenset[str | int], n_neighbors: int
) -> tuple[str | int, ...]:
    """The order a supplied outcome holds for one driver, refusing a type, a position or a donor the support does not admit."""
    ensure_outcome(outcome, "donor", DonorSequence)
    assert isinstance(outcome, DonorSequence)
    donors = tuple(unit.unit for unit in outcome.units)
    for position, unit in enumerate(outcome.units, start=1):
        if unit.attempt_index != position:
            raise OutcomeError(
                "donor",
                "attempt_index",
                f"the {driver} order names attempt index {unit.attempt_index} at position {position}: the index is the position",
            )
        if unit.unit not in expected:
            raise OutcomeError(
                "donor",
                "unit",
                f"donor {unit.unit!r} is outside the {driver} driver's draw support {sorted(expected, key=str)}",
            )
    if len(donors) != n_neighbors or set(donors) != set(expected):
        raise OutcomeError(
            "donor",
            "units",
            f"the {driver} order holds {list(donors)}: it holds each of the {n_neighbors} nearest donors once",
        )
    return donors


def driver_orders(
    spaces: Mapping[str, DriverSpace],
    target: pandas.DataFrame,
    n_neighbors: int,
    *,
    generator: numpy.random.Generator,
    outcome: Mapping[str, DonorSequence] | None = None,
) -> dict[str, tuple[str | int, ...]]:
    """One donor order per driver for the one simulated row `target`, drawn under `legacy_two_search` or supplied.

    An absent `outcome` draws each driver's order through `generator`. A supplied `outcome` maps each driver to the order
    it records as a `DonorSequence` (unit i at attempt index i); it must name each of the driver's `n_neighbors` nearest
    donors once, and it is used with no draw.
    """
    _require_count(n_neighbors)
    if len(target) != 1:
        raise DonorSearchError(f"orders are drawn for one simulated row, not {len(target)}")
    _require_drivers(spaces, "spaces")
    if is_absent(outcome):
        return {
            driver: tuple(
                legacy_two_search(
                    spaces[driver].pool, target, spaces[driver].columns, n_neighbors, generator=generator
                ).iloc[0]
            )
            for driver in DRIVERS
        }
    assert outcome is not None
    if not isinstance(outcome, Mapping) or set(outcome) != set(DRIVERS):
        raise OutcomeError(
            "donor", "outcome", f"an outcome is a map of the drivers {list(DRIVERS)} to their orders, not {outcome!r}"
        )
    orders = {}
    for driver in DRIVERS:
        space = spaces[driver]
        ranked = ranked_neighbours(space.pool, target, space.columns, n_neighbors)
        orders[driver] = _supplied_order(driver, outcome[driver], frozenset(ranked.iloc[0]), n_neighbors)
    return orders


def first_valid(
    driver: str,
    order: Sequence[str | int],
    rescale: Callable[[str | int], Attempt],
    *,
    cursor: int = 0,
    attempts: int = 0,
    skips: int = 0,
) -> DriverSearch:
    """Advance one driver from `cursor` to the first donor of `order` whose own rescaling passes.

    `rescale(donor)` returns what that donor's rescaling came to. `INAPPLICABLE` is a skip, `FAILED` an attempt that moves
    on and `PASSED` an attempt that stops the search; `attempts` and `skips` start from the counts a previous call left.
    A search that reaches the end of `order` with no passing donor is exhausted.
    """
    if driver not in DRIVERS:
        raise DonorSearchError(f"the drivers are {list(DRIVERS)}, not {driver!r}")
    order = tuple(order)
    while cursor < len(order):
        donor = order[cursor]
        cursor += 1
        result = rescale(donor)
        if result is Attempt.INAPPLICABLE:
            skips += 1
            continue
        attempts += 1
        if result is Attempt.PASSED:
            return DriverSearch(driver, order, cursor, cursor, donor, attempts, skips, exhausted=False)
        if result is not Attempt.FAILED:
            raise DonorSearchError(f"a rescaling returns an Attempt, not {result!r}")
    return DriverSearch(driver, order, cursor, None, None, attempts, skips, exhausted=True)


def start_coupled(
    orders: Mapping[str, Sequence[str | int]], rescale: Mapping[str, Callable[[str | int], Attempt]]
) -> CoupledState:
    """Begin the coupled retry: each driver's first passing donor, paired, with one composition counted when both exist."""
    _require_drivers(orders, "orders")
    _require_drivers(rescale, "rescale")
    searches = {driver: first_valid(driver, orders[driver], rescale[driver]) for driver in DRIVERS}
    state = CoupledState(MappingProxyType(dict(rescale)), MappingProxyType(searches), 0)
    return _counted(state)


def next_coupled_unit(state: CoupledState, failure: str, attribution: str | None) -> CoupledState:
    """The state after a failed composition: the implicated driver or drivers continue to their next passing donor.

    A failure attributed to one driver advances only that driver and the other keeps its donor; a failure attributed to
    neither (`attribution` None) advances both. Positions never move back. When a driver that must continue has no
    further passing donor the returned state holds no `unit`, and names that driver in `exhausted_drivers`.
    """
    if not isinstance(failure, str) or not failure.strip():
        raise DonorSearchError(f"a failure is named by its non-empty reason, not {failure!r}")
    if attribution is not None and attribution not in DRIVERS:
        raise DonorSearchError(f"a failure is attributed to one of {list(DRIVERS)} or to none, not {attribution!r}")
    if state.unit is None:
        raise DonorSearchError("no composition failed: a driver of the state has no donor")
    continuing = DRIVERS if attribution is None else (attribution,)
    searches = dict(state.searches)
    for driver in continuing:
        previous = searches[driver]
        searches[driver] = first_valid(
            driver,
            previous.order,
            state.rescale[driver],
            cursor=previous.cursor,
            attempts=previous.attempts,
            skips=previous.skips,
        )
    advanced = CoupledState(
        state.rescale, MappingProxyType(searches), state.compositions, (*state.transitions, (failure, attribution))
    )
    return _counted(advanced)


def _counted(state: CoupledState) -> CoupledState:
    """`state` with one more composition counted when it holds a unit."""
    if state.unit is None:
        return state
    return CoupledState(state.rescale, state.searches, state.compositions + 1, state.transitions)


def one_event_units(
    observed: pandas.DataFrame,
    target: pandas.DataFrame,
    data_cols: Sequence[str],
    n_neighbors: int,
    *,
    outcome: DonorSequence | None = None,
) -> tuple[DonorUnit, ...]:
    """The retry units of `one_event_both_drivers` for the one simulated row `target`: the nearest events, each serving both drivers.

    A supplied `outcome` is validated against the route's draw support (each unit one of the `n_neighbors` nearest
    events, attempt indices one to the length, no more units than `n_neighbors`) and its units are returned as given.
    """
    if len(target) != 1:
        raise DonorSearchError(f"units are formed for one simulated row, not {len(target)}")
    nearest = tuple(one_event_both_drivers(observed, target, data_cols, n_neighbors).iloc[0])
    if is_absent(outcome):
        return tuple(DonorUnit(rain=event, ntr=event) for event in nearest)
    ensure_outcome(outcome, "donor", DonorSequence)
    assert outcome is not None
    support = declared_support(ONE_EVENT_BOTH_DRIVERS, dict.fromkeys(DRIVERS, nearest), n_neighbors)
    if len(outcome.units) > support.max_units:
        raise OutcomeError(
            "donor",
            "units",
            f"the outcome holds {len(outcome.units)} units and the route's sequence holds at most {support.max_units}",
        )
    for position, unit in enumerate(outcome.units, start=1):
        if unit.attempt_index != position:
            raise OutcomeError(
                "donor",
                "attempt_index",
                f"the outcome names attempt index {unit.attempt_index} at position {position}: the index is the position",
            )
        if unit.unit not in support.donors["rain"]:
            raise OutcomeError(
                "donor", "unit", f"donor {unit.unit!r} is outside the route's draw support {sorted(nearest, key=str)}"
            )
    return tuple(DonorUnit(rain=unit.unit, ntr=unit.unit) for unit in outcome.units)


DECISIONS.register(
    Decision(
        DONOR_DECISION,
        (
            RouteDeclaration(
                entry=RouteEntry(
                    DONOR_DECISION,
                    LEGACY_TWO_SEARCH,
                    legacy_two_search,
                    (
                        "The rain search and the NTR search are independent, so a rain donor and an NTR donor from different observed storms are paired.",
                    ),
                ),
                outcome_type=DonorSequence,
                parameters={_NEIGHBOUR_COUNT: int},
                role_signature=DRIVERS,
            ),
            RouteDeclaration(
                entry=RouteEntry(DONOR_DECISION, ONE_EVENT_BOTH_DRIVERS, one_event_both_drivers),
                outcome_type=DonorSequence,
                parameters={_NEIGHBOUR_COUNT: int},
                applicability="one search over every statistic the vector carries; each unit is one observed event serving both drivers",
            ),
        ),
    )
)


# ---- the observed donor index and the observed_event_rescaling temporal structure ----

TRACE_ROLES = ("rain", "surge")


@dataclass(frozen=True)
class ObservedDonorIndex:
    """The observed donor index `observed_event_rescaling` reads: its dataset identifier, the digest of its event set and, for each event, the trace roles it fills."""

    identifier: str
    digest: str
    events: Mapping[str, tuple[str, ...]]

    def __post_init__(self) -> None:
        """Refuse a blank identifier or digest, and an event that fills no role or a role outside `rain` and `surge`."""
        for name in ("identifier", "digest"):
            if not isinstance(getattr(self, name), str) or not getattr(self, name):
                raise DonorSearchError(f"the donor index {name} is {getattr(self, name)!r}: it is non-empty text")
        events = {}
        for event, roles in self.events.items():
            roles = tuple(roles)
            if not roles or any(role not in TRACE_ROLES for role in roles):
                raise DonorSearchError(f"donor event {event!r} roles {roles!r} are among {list(TRACE_ROLES)}")
            events[event] = roles
        object.__setattr__(self, "events", MappingProxyType(events))

    def eligible(self, role: str) -> tuple[str, ...]:
        """The events that fill `role`, in identifier order."""
        return tuple(sorted(event for event, roles in self.events.items() if role in roles))


def read_observed_donor_index(path: str | Path) -> ObservedDonorIndex:
    """Read `observed_donor_index.json` (schema 1): the dataset identifier, the event set digest and the rows of `id` and `roles`."""
    try:
        document = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError) as error:
        raise DonorSearchError(f"the donor index {str(path)!r} cannot be read: {error}") from error
    if not isinstance(document, dict) or document.get("schema") != 1 or not isinstance(document.get("events"), list):
        raise DonorSearchError(f"the donor index {str(path)!r} is not a schema 1 document with an events list")
    events: dict[str, tuple[str, ...]] = {}
    for row in document["events"]:
        if not isinstance(row, dict) or not isinstance(row.get("id"), str) or not isinstance(row.get("roles"), list):
            raise DonorSearchError(f"the donor index {str(path)!r} holds a row that is not an id with a roles list")
        if row["id"] in events:
            raise DonorSearchError(f"the donor index {str(path)!r} repeats the event {row['id']!r}")
        events[row["id"]] = tuple(row["roles"])
    return ObservedDonorIndex(document.get("observed_event_dataset_id"), document.get("event_set_digest"), events)  # pyright: ignore[reportArgumentType]


@dataclass(frozen=True)
class TraceDonor:
    """The donor event a trace is rescaled from and the role the trace fills."""

    event_identifier: str
    role: str


@dataclass(frozen=True)
class RescalingUnit:
    """One attempt under `observed_event_rescaling`: the donor index it read (identifier and digest) and the donor of each trace."""

    donor_index_identifier: str
    donor_index_digest: str
    traces: tuple[TraceDonor, ...]

    def donor(self, role: str) -> str:
        """The donor event of the trace that fills `role`."""
        for trace in self.traces:
            if trace.role == role:
                return trace.event_identifier
        raise DonorSearchError(
            f"the unit holds no trace for role {role!r}; its roles are {[t.role for t in self.traces]}"
        )


def observed_rescaling_units(
    index: ObservedDonorIndex,
    roles: Sequence[str],
    generator: numpy.random.Generator,
    count: int,
    *,
    recorded: Sequence[Mapping[str, str]] | None = None,
) -> tuple[RescalingUnit, ...]:
    """The retry units of one return-level event under `observed_event_rescaling`: up to `count`, each a donor per role.

    Each role's donors are the index events that fill it, in a draw without replacement from `generator` (built from the
    run's seed interface and keyed on the design event identifier, so no other event moves it); unit `i` takes the `i`-th
    donor of every role, and the units are as many as the shortest role order. `recorded` (a replay) is a sequence of
    `{role: event}` mappings, validated against the index and used with no draw.
    """
    if not roles or len(set(roles)) != len(roles) or any(role not in TRACE_ROLES for role in roles):
        raise DonorSearchError(f"the trace roles {list(roles)} are among {list(TRACE_ROLES)}, each once")
    if recorded is not None:
        units = []
        for chosen in recorded:
            traces = []
            for role in roles:
                event = chosen.get(role)
                if event is None or role not in index.events.get(event, ()):
                    raise DonorSearchError(
                        f"the recorded donor {event!r} does not fill role {role!r} in index {index.identifier!r}"
                    )
                traces.append(TraceDonor(event, role))
            units.append(RescalingUnit(index.identifier, index.digest, tuple(traces)))
        return tuple(units)
    orders = {}
    for role in roles:
        eligible = index.eligible(role)
        if not eligible:
            raise DonorSearchError(f"donor index {index.identifier!r} holds no event that fills role {role!r}")
        orders[role] = [eligible[i] for i in generator.permutation(len(eligible))]
    length = min(count, *(len(order) for order in orders.values()))
    return tuple(
        RescalingUnit(
            index.identifier,
            index.digest,
            tuple(TraceDonor(orders[role][position], role) for role in roles),
        )
        for position in range(length)
    )
