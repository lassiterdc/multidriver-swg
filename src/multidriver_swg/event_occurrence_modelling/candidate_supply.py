"""The candidate supply: each event slot's vectors drawn from its type's joint model, and their assignment to the slots.

For each type, `candidate_pool` draws vectors in batches from the type's joint model through
`dependence_modelling.sampling.sample`, sends each batch through `adapter.to_real_space`, and keeps a vector when every
coordinate is valid and `predicate` gives it the type being supplied (`keep_by_predicate`). It stops once the kept vectors
number `ceil(slots * (1 + reserve))`, the type's slots and a reserve for a downstream rejection, and returns them in draw
order as a `CandidatePool` with the rejected vectors and the counts it drew, found invalid and found to belong to
another type. A type that does not reach that size within `draw_limit` vectors is refused with `CandidateShortfall`,
naming the type, its slots, the vectors kept and the vectors drawn. The pool holds exactly the target: the vectors a
last batch drew past the one that completed it are not counted, so `drawn` is the number of vectors drawn up to and
including the last kept one.

`supply_candidates` supplies every type of a slot table, each type from its own object stream of the run's seed keyring
(`candidates:{type}`), so changing one type's reserve moves no other type's draws. `assign` gives the k-th slot of a
type, ordered by year and then number, the k-th accepted candidate of the type's pool; `k` is a position in the type's
whole slot sequence and never an event number, which restarts at one in each year. A mask accepting fewer candidates than
the type has slots is refused with `CandidateShortfall`, naming the type and the shortfall.

The marginal maps, the type predicate, the joint models and the keyring are arguments: this module imports none of the
systems that produce them. Every function that draws takes its generator as a required argument and holds no seed.

`legacy_keep` is the pre-refactor side of the pair `event-occurrence-modelling.candidate-keep`: the keep filters of the
legacy script (`_b6:564`, `_b6:567`, `_b6:570`) on a table of labelled draws, whose surge-only and rain-only filters
read as `((type == True) & combined) == False` by operator precedence and so keep every row that is not both. They admit
rows of the other types, which is the licensed correction the current side makes by keeping on the predicate's label.

`event_statistics_comparison` returns the data the legacy figure of simulated against observed event statistics draws for
one type: each statistic's two density histograms, its two kernel density curves, its threshold line and the results of
the battery of two-sample tests its panel writes. `threshold_problems` is the legacy cell's check that a type's simulated
events meet that type's thresholds and no other's. No chart is rendered.

Not established: that the reserve is large enough for the rejections synthesis makes, which `assign` reports as a
shortfall when it is not, or that the predicate's rejection rate is bounded for a joint model: a model whose draws are
rarely of its type reaches the draw limit and is refused.
"""

from __future__ import annotations

import math
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

import numpy as np
import pandas as pd
from scipy.stats import gaussian_kde

from multidriver_swg.combined_event_identification.pairing import EventType
from multidriver_swg.dependence_modelling.adapter import MarginalMap, to_real_space
from multidriver_swg.dependence_modelling.artifact import JointModelArtifact
from multidriver_swg.dependence_modelling.sampling import sample
from multidriver_swg.event_occurrence_modelling.event_slots import EVENT_NUMBER, EVENT_TYPE, YEAR
from multidriver_swg.generator_validation.routes import DEFAULT_ROUTES, ValidationRoutes
from multidriver_swg.generator_validation.shared_tests import two_sample_tests
from multidriver_swg.pairs import pair_side

if TYPE_CHECKING:
    from multidriver_swg.run_configuration import SeedKeyring

SURGE_STATISTIC = "surge_peak_ft"
RAIN_STATISTIC = "precip_depth_mm"
CANDIDATE = "candidate"
HISTOGRAM_BINS = 15  # the legacy figure's `nbins`
KDE_GRID = 200  # the points of a kernel density curve (the plotting library's default grid)
KDE_CUT = 3  # how many bandwidths a curve extends beyond the data (the plotting library's default)
SERIES = ("Observed", "Simulated")
COMPARISON_COLUMNS = ("event_type", "statistic", "series", "element", "position", "width", "height", "text")
LEGACY_FILTERS = {
    EventType.SURGE.value: "surge_event",
    EventType.RAIN.value: "rain_event",
    EventType.COMBINED.value: "compound_event",  # legacy column name (DQ-1)
}


class CandidateShortfall(ValueError):  # noqa: N818  (the name the design gives the refusal)
    """A supply or an assignment that falls short: `event_type`, `slots` and `kept` name it, and `drawn` is None for an assignment."""

    def __init__(self, message: str, event_type: str, slots: int, kept: int, drawn: int | None = None):
        self.event_type = event_type
        self.slots = slots
        self.kept = kept
        self.drawn = drawn
        super().__init__(message)


@dataclass(frozen=True, eq=False)
class CandidatePool:
    """One type's kept and rejected vectors in draw order, and the counts of vectors drawn, invalid and of another type.

    `vectors` has one row per kept vector and one column per statistic of the joint model, in real space.
    `rejected_vectors` holds the vectors neither kept nor excluded from the counted prefix: the invalid vectors
    (holding NaN in a coordinate) and the valid vectors of another type, in draw order, with the same statistic
    columns. `drawn` is `len(vectors) + invalid + other_type`, and a supplied pool has
    `len(rejected_vectors) == invalid + other_type`. A pool read back from `candidate_pools.json` carries no rejected
    vectors; `rejected_draws.json` holds them.
    """

    event_type: str
    vectors: pd.DataFrame
    drawn: int
    invalid: int
    other_type: int
    rejected_vectors: pd.DataFrame = field(default_factory=lambda: pd.DataFrame())


def _whole(name: str, value: object, minimum: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int | np.integer) or value < minimum:
        raise ValueError(f"{name} is {value!r}: it is a whole number of at least {minimum}")
    return int(value)


@pair_side(pair="event-occurrence-modelling.candidate-keep", side="current")
def keep_by_predicate(
    draws: pd.DataFrame, event_type: str, predicate: Callable[[pd.DataFrame], Sequence[str]]
) -> pd.DataFrame:
    """The rows of the real-space `draws` that are valid and that `predicate` labels `event_type`, in their order.

    A row is valid when every statistic is defined. `predicate` takes the frame of valid rows and returns one type label
    per row; it is never shown an undefined statistic. The kept rows keep the index they have in `draws`.
    """
    valid = draws[~draws.isna().any(axis=1)]
    if valid.empty:
        return valid
    labels = np.asarray(predicate(valid))
    if labels.shape != (len(valid),):
        raise ValueError(f"the predicate returned {labels.shape} labels for {len(valid)} rows: one label per row")
    return valid[labels == event_type]


@pair_side(pair="event-occurrence-modelling.candidate-keep", side="pre_refactor")
def legacy_keep(draws: pd.DataFrame, event_type: str) -> pd.DataFrame:
    """The legacy keep: the valid rows of the labelled `draws` that the script's filter for `event_type` keeps.

    The columns `surge_event`, `rain_event` and `compound_event` are the legacy labels combined-event-identification
    gives a draw. The surge-only and rain-only filters are written as the script writes them, `(a == True) & b == False`,
    which Python reads as `((a == True) & b) == False`, so they keep every valid row that is not both of that type and
    combined. The combined filter keeps the combined rows.
    """
    if event_type not in LEGACY_FILTERS:
        raise ValueError(f"the event type is {event_type!r}: it is one of {', '.join(map(repr, LEGACY_FILTERS))}")
    valid = draws[~draws.isna().any(axis=1)]
    if event_type == EventType.COMBINED.value:
        return valid[valid["compound_event"] == True]  # noqa: E712  (the legacy filter, as written)
    return valid[(valid[LEGACY_FILTERS[event_type]] == True) & valid["compound_event"] == False]  # noqa: E712


def candidate_pool(
    artifact: JointModelArtifact,
    maps: Mapping[str, MarginalMap],
    predicate: Callable[[pd.DataFrame], Sequence[str]],
    event_type: str,
    slots: int,
    reserve: float,
    draw_limit: int,
    rng: np.random.Generator,
    *,
    keep: Callable[[pd.DataFrame, str], pd.DataFrame] | None = None,
) -> CandidatePool:
    """The pool of `ceil(slots * (1 + reserve))` kept vectors of `event_type`, drawn from `artifact` through `rng`.

    Each batch is one call of the joint model's sampler. A vector is kept when every coordinate is valid under `maps`
    and `predicate` gives it `event_type`. If `draw_limit` vectors are drawn before the target is reached, the supply is
    refused with `CandidateShortfall`. A type with no slot draws nothing and holds an empty pool. `keep`, when given,
    takes a batch and the type and returns the rows kept, in place of `keep_by_predicate`.
    """
    slot_count = _whole("slots", slots, 0)
    limit = _whole("draw_limit", draw_limit, 1)
    if isinstance(reserve, bool) or not isinstance(reserve, int | float | np.number) or not math.isfinite(reserve):
        raise ValueError(f"reserve is {reserve!r}: it is a finite number of at least 0")
    if reserve < 0:
        raise ValueError(f"reserve is {reserve!r}: it is a finite number of at least 0")
    target = math.ceil(round(slot_count * (1 + reserve), 9))
    statistics = list(artifact.statistics)
    parts: list[pd.DataFrame] = []
    rejected_parts: list[pd.DataFrame] = []
    kept = drawn = invalid = other = 0
    batch = max(target, 1)
    while kept < target:
        if drawn >= limit:
            raise CandidateShortfall(
                f"the supply of {event_type} candidates reached the draw limit of {limit}: {slot_count} slots need "
                f"{target} candidates and {kept} were kept of {drawn} vectors drawn",
                event_type,
                slot_count,
                kept,
                drawn,
            )
        count = min(batch, limit - drawn)
        real = to_real_space(sample(artifact, count, rng), artifact.statistics, maps)
        frame = pd.DataFrame(real.values, columns=statistics)
        kept_rows = keep_by_predicate(frame, event_type, predicate) if keep is None else keep(frame, event_type)
        needed = target - kept
        cut = count if len(kept_rows) < needed else int(kept_rows.index[needed - 1]) + 1
        prefix = frame.iloc[:cut]
        taken = kept_rows[kept_rows.index < cut]
        parts.append(taken)
        rejected_parts.append(prefix.drop(index=taken.index))
        invalid_here = int(prefix.isna().any(axis=1).sum())
        kept += len(taken)
        drawn += cut
        invalid += invalid_here
        other += cut - invalid_here - len(taken)
        remaining = target - kept
        batch = math.ceil(remaining * drawn / kept) if kept else 2 * count
        batch = max(batch, 1)
    vectors = pd.concat(parts, ignore_index=True) if parts else pd.DataFrame(columns=statistics, dtype=float)
    rejected_vectors = (
        pd.concat(rejected_parts, ignore_index=True).astype(float)
        if rejected_parts
        else pd.DataFrame(columns=statistics, dtype=float)
    )
    return CandidatePool(event_type, vectors.astype(float), drawn, invalid, other, rejected_vectors)


def supply_candidates(
    models: Mapping[str, JointModelArtifact],
    maps: Mapping[str, MarginalMap],
    predicate: Callable[[pd.DataFrame], Sequence[str]],
    slots: pd.DataFrame,
    reserve: float | Mapping[str, float],
    draw_limit: int,
    keyring: SeedKeyring,
    *,
    keep: Callable[[pd.DataFrame, str], pd.DataFrame] | None = None,
) -> dict[str, CandidatePool]:
    """One pool for each type of `models`, sized from the type's rows of the slot table `slots`.

    `reserve` is one number for every type or a mapping from each type to its own. Each type draws from
    `keyring.object_generator(f"candidates:{type}")`, so a type's pool depends on the run's seed and the type alone:
    changing another type's reserve leaves it byte-identical. A keyring that already built a type's generator is
    refused by the keyring.
    """
    pools = {}
    for event_type, artifact in models.items():
        count = int((slots[EVENT_TYPE] == event_type).sum())
        generator = keyring.object_generator(f"candidates:{event_type}")
        type_reserve = reserve[event_type] if isinstance(reserve, Mapping) else reserve
        pools[event_type] = candidate_pool(
            artifact, maps, predicate, event_type, count, type_reserve, draw_limit, generator, keep=keep
        )
    return pools


def assign(pool: CandidatePool, slots: pd.DataFrame, accepted: Sequence[bool]) -> pd.DataFrame:
    """Give the k-th slot of the pool's type the k-th accepted candidate, the slots ordered by year and then number.

    `slots` is a slot table (or any frame keyed by `event_type`, `year` and `event_number`); only the rows of the pool's
    type are used. `accepted` holds one flag per candidate of the pool. The result has one row per slot of the type, in
    that order, with the slot's three columns, `candidate` (the candidate's position in the pool) and the candidate's
    statistics. Each accepted candidate fills at most one slot. Fewer accepted candidates than slots is refused with
    `CandidateShortfall`, naming the type and the shortfall.
    """
    flags = np.asarray(accepted, dtype=bool)
    if flags.shape != (len(pool.vectors),):
        raise ValueError(f"the mask holds {flags.shape} flags for a pool of {len(pool.vectors)} candidates")
    own = slots[slots[EVENT_TYPE] == pool.event_type].sort_values([YEAR, EVENT_NUMBER], kind="stable")
    chosen = np.flatnonzero(flags)
    if len(chosen) < len(own):
        short = len(own) - len(chosen)
        raise CandidateShortfall(
            f"{len(chosen)} of the {pool.event_type} pool's {len(flags)} candidates are accepted for {len(own)} slots: "
            f"a shortfall of {short}",
            pool.event_type,
            len(own),
            len(chosen),
        )
    result = own.reset_index(drop=True)
    result[CANDIDATE] = chosen[: len(own)]
    return pd.concat([result, pool.vectors.iloc[result[CANDIDATE]].reset_index(drop=True)], axis=1)


def threshold_problems(
    event_type: str, simulated: pd.DataFrame, surge_threshold: float, rain_threshold: float
) -> list[str]:
    """The legacy cell's findings that `simulated` events do not meet their type's thresholds, or meet another type's.

    A rain or combined event must reach the rain threshold and a surge or combined event the surge threshold; a surge
    event must not reach the rain threshold and a rain event must not reach the surge threshold. One message for each
    finding, in the order the cell checks them; an empty list means the events meet every threshold.
    """
    surge, rain = simulated[SURGE_STATISTIC], simulated[RAIN_STATISTIC]
    problems = []
    if event_type in (EventType.COMBINED.value, EventType.RAIN.value) and (rain < rain_threshold).sum() > 0:
        problems.append(
            f"There are {(rain < rain_threshold).sum()} {event_type} that do not meet the rain event threshold."
        )
    if event_type in (EventType.COMBINED.value, EventType.SURGE.value) and (surge < surge_threshold).sum() > 0:
        problems.append(
            f"There are {(surge < surge_threshold).sum()} {event_type} that do not meet the surge event threshold."
        )
    if event_type == "surge" and (rain >= rain_threshold).sum() > 0:
        problems.append(
            f"There are {(rain >= rain_threshold).sum()} {event_type} that also meet the rain event threshold."
        )
    if event_type == "rain" and (surge >= surge_threshold).sum() > 0:
        problems.append(
            f"There are {(surge >= surge_threshold).sum()} {event_type} that also meet the surge event threshold."
        )
    return problems


def _density_curve(values: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """The Gaussian kernel density of `values` (Scott's bandwidth) on a grid of `KDE_GRID` points, as the plotting library draws it."""
    density = gaussian_kde(values)
    bandwidth = density.factor * values.std(ddof=1)
    grid = np.linspace(values.min() - bandwidth * KDE_CUT, values.max() + bandwidth * KDE_CUT, KDE_GRID)
    return grid, density(grid)


def event_statistics_comparison(
    event_type: str,
    observed: pd.DataFrame,
    simulated: pd.DataFrame,
    statistics: Sequence[str],
    surge_threshold: float,
    rain_threshold: float,
    alpha: float = 0.05,
    *,
    routes: ValidationRoutes = DEFAULT_ROUTES,
    test_generator: np.random.Generator | None = None,
) -> pd.DataFrame:
    """The data of the figure comparing one type's observed and simulated events, one panel for each of `statistics`.

    For each statistic, in order, the rows are: the `bar`s of the observed then the simulated density histogram
    (`HISTOGRAM_BINS` bins over the sample's own range: `position` is the left edge, `width` the bin width and `height`
    the density); the `kde` curve of each series (`KDE_GRID` points: `position` is the coordinate and `height` the
    density); one `threshold` row for the surge or rain statistic, at the threshold's `position` with the label the
    panel writes as `text`; and one `test` row for each two-sample test the selected route declares, with its p-value
    as `position` and the line the panel writes as `text`. `routes` is the caller's resolved `ValidationRoutes`
    record and `test_generator` the run-derived test generator passed beside it, keyed apart from the input
    generator of the caller's draws. The observed sample drops its undefined values. No chart is rendered.
    """
    rows: list[tuple] = []
    for statistic in statistics:
        samples = (observed[statistic].dropna().to_numpy(dtype=float), simulated[statistic].to_numpy(dtype=float))
        for series, values in zip(SERIES, samples, strict=True):
            heights, edges = np.histogram(values, bins=HISTOGRAM_BINS, density=True)
            for left, width, height in zip(edges[:-1], np.diff(edges), heights, strict=True):
                rows.append((event_type, statistic, series, "bar", float(left), float(width), float(height), ""))
        for series, values in zip(SERIES, samples, strict=True):
            grid, density = _density_curve(values)
            for position, height in zip(grid, density, strict=True):
                rows.append((event_type, statistic, series, "kde", float(position), np.nan, float(height), ""))
        if statistic == SURGE_STATISTIC:
            label = f"Surge\nevent\nthreshold (ft) = {surge_threshold:.2f}"
            rows.append((event_type, statistic, "", "threshold", float(surge_threshold), np.nan, np.nan, label))
        if statistic == RAIN_STATISTIC:
            label = f"Rain\nevent\nthreshold (mm) = {rain_threshold:.2f}"
            rows.append((event_type, statistic, "", "threshold", float(rain_threshold), np.nan, np.nan, label))
        for _, result in two_sample_tests(
            samples[0], samples[1], alpha=alpha, routes=routes, generator=test_generator
        ).iterrows():
            line = f"{result['Test']}: {result['p-value']:.2f} ({result['Conclusion']})\n"
            rows.append((event_type, statistic, "", "test", float(result["p-value"]), np.nan, np.nan, line))
    return pd.DataFrame(rows, columns=list(COMPARISON_COLUMNS))
