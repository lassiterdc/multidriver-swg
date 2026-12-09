"""The count routes: how many events of each type each simulated year holds, drawn from an observed occurrence record.

Two routes turn an observed `OccurrenceRecord` into a simulated one of exactly the configured number of years, and
each is a `RouteEntry` of this system's own registry, `ROUTES`. `resample_record_years` draws record years uniformly
with replacement and copies the three counts of each drawn year together, so a simulated year keeps the dependence
between types that the year it was drawn from had. `independent_poisson` draws each type's count of each year from a
Poisson distribution at the type's observed rate and loses that dependence, which is the known issue its entry
states and run preparation warns of and reports whenever a run selects the route. `simulate_counts` resolves a route
name (None means `DEFAULT_ROUTE`) and refuses a name the registry does not hold, naming it and the registered names;
`resolve_route` is the one place that resolution is written, so the name a caller records for a run is the name the
draw ran under.

Every function that draws takes the generator as its required argument `rng`; this module holds no seed on the current
side. The pre-refactor side of the pair `event-occurrence-modelling.simulated-counts`, `legacy_simulated_counts`,
reproduces the legacy script's draw: 1.5 times the configured years, under the legacy script's literal seed, for both
routes. That is a licensed correction of the current side, which draws exactly the configured years, so a run that
selects the pre-refactor side reads the legacy counts. `simulate_from_poisson` is the legacy script's own Poisson
draw and is reached from that side only.

`count_histograms` returns the frame the legacy figure of simulated against observed annual counts draws: one row per
bar of each of its four panels, with the panel's axis limits and the observed years and events its sample-size note
states. No chart is rendered; a later rule body that draws the figure reads this frame.

Not established: that the Poisson route's rate describes a record whose years are not independent, or that the
resampled years of a short observed record span the variation of the process they were drawn from. The first is the
known issue; the second is a property of the observed record and no function here can test it.
"""

from __future__ import annotations

from collections.abc import Mapping

import numpy as np
import pandas as pd
from scipy.stats import poisson

from multidriver_swg.event_occurrence_modelling.occurrence_record import (
    COUNT_COLUMNS,
    EVENT_TYPES,
    SIMULATED,
    SOURCE_YEAR,
    OccurrenceRecord,
    OccurrenceRecordError,
    rate,
    rate_over_covered_days,
)
from multidriver_swg.pairs import pair_side
from multidriver_swg.run_configuration.routes import RouteEntry

DECISION = "DR-5"
DEFAULT_ROUTE = "resample_record_years"

# The legacy script's draw: it simulates 1.5 times the years asked for in case some simulated events prove invalid
# (_b6:17), and every random draw of the script names the one seed of _b6:22. Only the pre-refactor side reads them.
LEGACY_OVERSIMULATION = 1.5
LEGACY_SEED = 24

PANELS = ("any", "rain", "surge", "compound")
SERIES = ("Simulated", "Observed")
BAR_FRACTION = 0.85  # the legacy histogram's `rwidth`: the share of a bin its bars fill
AUTOSCALE_MARGIN = (
    0.05  # the margin a plotting library leaves around the extent of the data of an axis left to scale itself
)
HISTOGRAM_COLUMNS = (
    "panel",
    "series",
    "left",
    "width",
    "height",
    "x_min",
    "x_max",
    "observed_years",
    "observed_events",
)


def _simulated(observed: OccurrenceRecord, counts: Mapping[str, np.ndarray], source_years: list) -> OccurrenceRecord:
    """The simulated record of `counts` (one array per type, all of one length), each year tagged with its source year."""
    frame = pd.DataFrame({event_type: np.asarray(counts[event_type], dtype=np.int64) for event_type in EVENT_TYPES})
    frame["any"] = frame[list(EVENT_TYPES)].sum(axis=1)
    frame = frame[list(COUNT_COLUMNS)]
    frame[SOURCE_YEAR] = pd.array(source_years, dtype="Int64")
    return OccurrenceRecord(
        SIMULATED,
        frame,
        len(frame),
        observed_year_count=observed.year_count,
        distinct_count_vectors=int(frame[list(EVENT_TYPES)].drop_duplicates().shape[0]),
    )


def _require_years(observed: OccurrenceRecord, synthetic_years: int) -> None:
    """Refuse an observed record with no year to draw from and a number of synthetic years that is not a positive whole number."""
    if observed.year_count <= 0:
        raise OccurrenceRecordError(f"an observed record of {observed.year_count} year(s) has no year to draw from")
    if isinstance(synthetic_years, bool) or not isinstance(synthetic_years, int | np.integer) or synthetic_years <= 0:
        raise ValueError(f"synthetic_years is {synthetic_years!r}: it is a positive whole number")


def resample_record_years(
    observed: OccurrenceRecord, synthetic_years: int, rng: np.random.Generator
) -> OccurrenceRecord:
    """Draw `synthetic_years` record years uniformly with replacement and copy the three counts of each drawn year together.

    The row positions are drawn with `rng.integers`; the simulated year takes the drawn row's rain, surge and compound
    counts as they stand, so the dependence between the types is the observed record's, and `source_year` is the
    position of the observed row it was drawn from. The record has exactly `synthetic_years` rows.
    """
    _require_years(observed, synthetic_years)
    positions = rng.integers(0, observed.year_count, size=synthetic_years)
    rows = observed.counts.reset_index(drop=True).iloc[positions]
    counts = {event_type: rows[event_type].to_numpy() for event_type in EVENT_TYPES}
    return _simulated(observed, counts, positions.tolist())


def independent_poisson(observed: OccurrenceRecord, synthetic_years: int, rng: np.random.Generator) -> OccurrenceRecord:
    """Draw each type's count of each of `synthetic_years` years from a Poisson distribution at that type's observed rate.

    The rate is `rate(observed, type)`; the three types are drawn one after another from `rng`, rain first, so no
    year's counts depend on another type's. The record draws no record year, so every `source_year` is missing.
    """
    _require_years(observed, synthetic_years)
    counts = {event_type: rng.poisson(rate(observed, event_type), size=synthetic_years) for event_type in EVENT_TYPES}
    return _simulated(observed, counts, [None] * synthetic_years)


ROUTES: dict[str, RouteEntry] = {
    "resample_record_years": RouteEntry(DECISION, "resample_record_years", resample_record_years),
    "independent_poisson": RouteEntry(
        DECISION,
        "independent_poisson",
        independent_poisson,
        (
            "independent_poisson loses the dependence between event types: each type's yearly count is drawn on its "
            "own, so a simulated year holds rain, surge and compound events in combinations that no observed year "
            "need show.",
        ),
    ),
}


def resolve_route(route: str | None) -> RouteEntry:
    """The registered entry named `route`, `DEFAULT_ROUTE`'s when `route` is None, refusing a name the registry does not hold.

    The refusal names the value and the registered names. The returned entry's `name` is the name a record of the run
    states, so a caller that records the route records what was resolved and not what it was given.
    """
    name = DEFAULT_ROUTE if route is None else route
    if name not in ROUTES:
        raise ValueError(
            f"the count route is {route!r}, which the registry does not hold: it is one of "
            f"{', '.join(repr(registered) for registered in ROUTES)}"
        )
    return ROUTES[name]


@pair_side(pair="event-occurrence-modelling.simulated-counts", side="current")
def simulate_counts(
    observed: OccurrenceRecord, synthetic_years: int, route: str | None, rng: np.random.Generator
) -> OccurrenceRecord:
    """The simulated record of exactly `synthetic_years` years, drawn from `observed` under `route` (None: the default route).

    An unknown route is refused, naming it and the registered names. The generator is the caller's: this function
    holds no seed, so two draws from generators built from one seed give equal records.
    """
    return resolve_route(route).function(observed, synthetic_years, rng)


def simulate_from_poisson(lbda: float, n_years_to_simulate: int, random_seed: int, event_type: str) -> pd.Series:
    """The legacy Poisson draw (_b6:394-398): `n_years_to_simulate` counts at rate `lbda` from `random_seed`, named for the type."""
    n_per_year_sim = poisson.rvs(lbda, size=n_years_to_simulate, random_state=random_seed)
    s_sim = pd.Series(n_per_year_sim)
    s_sim.name = event_type
    return s_sim


@pair_side(pair="event-occurrence-modelling.simulated-counts", side="pre_refactor")
def legacy_simulated_counts(observed: OccurrenceRecord, synthetic_years: int, route: str | None) -> OccurrenceRecord:
    """The legacy draw: 1.5 times `synthetic_years` years under the script's literal seed, for either route.

    The Poisson route draws each type at its legacy rate (the type's total over the covered days divided by 365,
    `rate_over_covered_days`) with `simulate_from_poisson`; the resampling route is the pandas resampling of the
    observed rows with replacement. Both draw `ceil(1.5 * synthetic_years)` years where the current side draws
    `synthetic_years`, and both name the legacy seed where the current side takes the caller's generator. An unknown
    route is refused as on the current side, and an observed record without covered days is refused by the legacy
    rate.
    """
    entry = resolve_route(route)
    years = int(np.ceil(LEGACY_OVERSIMULATION * synthetic_years))
    if entry.name == "independent_poisson":
        counts = {
            event_type: simulate_from_poisson(
                rate_over_covered_days(observed, event_type), years, LEGACY_SEED, event_type
            ).to_numpy()
            for event_type in EVENT_TYPES
        }
        return _simulated(observed, counts, [None] * years)
    sampled = (
        observed.counts.reset_index(drop=True)
        .loc[:, list(COUNT_COLUMNS)]
        .sample(n=years, replace=True, random_state=LEGACY_SEED)
    )
    counts = {event_type: sampled[event_type].to_numpy() for event_type in EVENT_TYPES}
    return _simulated(observed, counts, sampled.index.tolist())


def count_histograms(simulated: pd.DataFrame, observed: pd.DataFrame) -> pd.DataFrame:
    """The bars of the figure of simulated against observed annual counts, one row per bar of its four panels.

    `simulated` and `observed` are frames with the columns `any`, `rain`, `surge` and `compound`, one row per year. The
    four panels (`any`, `rain`, `surge`, `compound`) each hold two series, `Simulated` then `Observed`, as density
    histograms over whole-number bins: bins are centred on the whole numbers from the smaller of the two samples'
    minima to the larger of their maxima, and each bin is shared by two bars that together fill `BAR_FRACTION` of it.
    A row gives the bar's `left` edge, `width` and density `height`, the panel's `x_min` and `x_max` (the panel `any`
    scales itself with a margin of `AUTOSCALE_MARGIN` of the extent of its bars; the other three share the axis from
    -0.5 to half a unit above the largest simulated count of the three), and the observed years and events the
    panel's sample-size note states. Rows are in the order the figure draws them: panel, then series, then bin.
    """
    observed = observed.astype(int)
    shared_x_max = max(simulated["rain"].max(), simulated["surge"].max(), simulated["compound"].max()) + 0.5
    rows = []
    for panel in PANELS:
        sim_values, obs_values = simulated[panel], observed[panel].dropna()
        edges = np.arange(min(sim_values.min(), obs_values.min()), max(sim_values.max(), obs_values.max()) + 2) - 0.5
        bin_widths = np.diff(edges)
        bar_width = BAR_FRACTION * bin_widths / len(SERIES)
        # The plotting library centres each series' bars on the bin edge plus an offset (half a bin for bars centred in their bin, less half the room the other series takes) that moves by one bar width per series. It then restates every width as the difference of the first centre plus that width and the first centre, and takes a bar's left edge as its centre less half that width; the same operations in the same order give the same floating-point edges.
        offset = -0.5 * BAR_FRACTION * bin_widths * (1.0 - 1.0 / len(SERIES))
        offset += 0.5 * bin_widths
        bars = []
        for series, values in zip(SERIES, (sim_values, obs_values), strict=True):
            density, _ = np.histogram(values, bins=edges, density=True)
            centre = edges[:-1] + offset
            width = (centre[0] + bar_width) - centre[0]
            bars.append((series, centre - width / 2.0, width, density))
            offset = offset + bar_width
        if panel == "any":
            low = min(left.min() for _, left, _, _ in bars)
            high = max((left + width).max() for _, left, width, _ in bars)
            margin = AUTOSCALE_MARGIN * (high - low)
            x_min, x_max = low - margin, high + margin
        else:
            x_min, x_max = -0.5, shared_x_max
        for series, left, width, height in bars:
            for bar in range(len(left)):
                rows.append(
                    (
                        panel,
                        series,
                        float(left[bar]),
                        float(width[bar]),
                        float(height[bar]),
                        float(x_min),
                        float(x_max),
                        len(obs_values),
                        int(obs_values.sum()),
                    )
                )
    return pd.DataFrame(rows, columns=list(HISTOGRAM_COLUMNS))
