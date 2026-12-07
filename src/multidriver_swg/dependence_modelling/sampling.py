"""Draws from a fitted joint model, unconditional and conditional, in the coordinates of the copula input.

Both operations act on a saved joint model (the object `artifact.read` returns) and return an array of shape
`(n, d)` whose columns follow the model's own ordered statistics. A value is a copula-space coordinate in the
unit interval; the conversion to a statistic's own units is another module's.

THE DRAW SIZE IS AN ARGUMENT AND NO DRAW IS A PREFIX. The caller states how many vectors it wants. A draw of n
vectors is not the first n of a larger draw under one seed, so nothing here draws more than was asked for and
cuts it down, and a caller must never rely on that.

ONE SEED PER LIBRARY CALL. A draw that succeeds makes exactly one call to the vine library, seeded with one integer
taken from the generator the caller passes through the seed helper of this package, and asks the library nothing
before it. No operation has an unseeded default, and the number of vectors asked for never moves the stream the
caller's next call is seeded from. Every call names one thread, so a draw repeats bit for bit wherever it runs.

A REFUSED DRAW LEAVES THE CALLER'S GENERATOR AS IT WAS. The integer a draw takes is put back whenever the draw is
refused, so the next call seeds from the integer the refused call took, and a refusal is not a step of the stream.

A CONDITIONAL DRAW IS EXACT UP TO A TOLERANCE, OR REFUSED. The library conditions only on a set of statistics it can
place last in its sampling order, and whether a set can be placed there depends on the fitted vine. When the library
says the set is not admissible, the draw is refused with the set named and every admissible set named; those sets
are found by one-row calls the library answers or refuses, seeded from a generator of this module's own, which
return nothing to a caller and are not draws. One given statistic is admitted by every vine.

For a set the library admits, it can return a given column that differs from the value asked for, and it draws the
other columns of that row for the value it returned. A returned given value is therefore compared with the value
asked for in normal scores, and the whole draw is refused when any returned value is not finite or lies further
from the asked value than the tolerance below. A draw that is not refused has the asked-for values written into
its given columns, and its other columns were drawn for values within the tolerance of them.
"""

from __future__ import annotations

import itertools
from collections.abc import Mapping

import numpy as np
from scipy.special import ndtri

from multidriver_swg.dependence_modelling.artifact import JointModelArtifact
from multidriver_swg.dependence_modelling.seed import vine_seeds

# Every call of the vine library that draws runs on one thread. The library's draw is the same bit for bit at one
# thread wherever it runs, and a count above one changes the last digits of some vines' draws.
DRAW_THREADS = 1

# The seed of the generator, private to this module, that seeds the one-row calls listing the admissible sets of a
# refused draw. A caller's stream is never read for them, so listing never moves it.
_LISTING_SEED = 0

# The furthest, in normal scores, a returned given value may lie from the value asked for.
NORMAL_SCORE_TOLERANCE = 1e-4

_NOT_ADMISSIBLE = "not admissible"


class SamplingError(ValueError):
    """A draw that is refused, with the reason in its message."""


def _count(n: object) -> int:
    if isinstance(n, bool) or not isinstance(n, int | np.integer) or n < 1:
        raise SamplingError(f"the number of vectors is {n!r}, and a draw is of a whole number of at least one")
    return int(n)


def sample(artifact: JointModelArtifact, n: int, generator: np.random.Generator) -> np.ndarray:
    """`n` vectors drawn from the joint model, one library call seeded with one integer from `generator`.

    The result has shape `(n, d)`, one column per statistic in the order of `artifact.statistics`.
    """
    count = _count(n)
    seeds = vine_seeds(generator)
    return np.asarray(artifact.vinecop().sample(count, seeds=seeds, num_threads=DRAW_THREADS))


def admissible_sets(artifact: JointModelArtifact) -> tuple[tuple[str, ...], ...]:
    """Every set of statistics the model can be conditioned on, each in the model's statistic order.

    The sets are listed by size and then by position, and none is the whole set of statistics, because a draw
    conditioned on every statistic has nothing left to draw. Each is found by one one-row library call seeded from
    this module's own generator, which returns nothing to a caller, so no caller's generator is read.
    """
    names = artifact.statistics
    vine = artifact.vinecop()
    found: list[tuple[str, ...]] = []
    for size in range(1, len(names)):
        for positions in itertools.combinations(range(1, len(names) + 1), size):
            try:
                vine.sample_conditional(
                    np.full((1, size), 0.5),
                    seeds=vine_seeds(np.random.default_rng(_LISTING_SEED)),
                    num_threads=DRAW_THREADS,
                    conditioning_set=list(positions),
                )
            except RuntimeError as error:
                if _NOT_ADMISSIBLE not in str(error):
                    raise
            else:
                found.append(tuple(names[position - 1] for position in positions))
    return tuple(found)


def _given_columns(given: Mapping[str, object], count: int) -> dict[str, np.ndarray]:
    columns: dict[str, np.ndarray] = {}
    for name, value in given.items():
        values = np.asarray(value, dtype=float)
        if values.ndim == 0:
            values = np.full(count, float(values))
        if values.shape != (count,):
            raise SamplingError(
                f"the given values of {name!r} have shape {values.shape}, and a draw of {count} vectors takes one "
                f"value or {count} values"
            )
        if not np.all(np.isfinite(values)) or np.any(values <= 0.0) or np.any(values >= 1.0):
            raise SamplingError(f"the given values of {name!r} are not all strictly between 0 and 1")
        columns[name] = values
    return columns


def _moved_rows(returned: np.ndarray, asked: np.ndarray) -> np.ndarray:
    """Which rows of a given column came back moved: not finite, or further than the tolerance in normal scores.

    The comparison is written so that a value which is not a number counts as moved.
    """
    with np.errstate(invalid="ignore"):
        difference = np.abs(ndtri(returned) - ndtri(asked))
    return ~(difference <= NORMAL_SCORE_TOLERANCE)


def sample_conditional(
    artifact: JointModelArtifact,
    given: Mapping[str, object],
    n: int,
    generator: np.random.Generator,
) -> np.ndarray:
    """`n` vectors of the remaining statistics drawn given the values of `given`, which come back as asked for.

    `given` maps a statistic name to one copula-space value used for every vector or to `n` values, one per
    vector. The result has shape `(n, d)` in the order of `artifact.statistics`, and its given columns equal the
    given values. A set the vine does not admit is refused with the set and every admissible set named. A draw
    whose library result has a given value that is not finite, or further than the tolerance in normal scores
    from the value asked for in any row, is refused whole. Every refusal leaves `generator` as it was.
    """
    count = _count(n)
    names = artifact.statistics
    if not given:
        raise SamplingError("a conditional draw names at least one given statistic; use `sample` for none")
    unknown = [name for name in given if name not in names]
    if unknown:
        raise SamplingError(f"the given statistics {unknown} are not statistics of this model, which has {list(names)}")
    if len(given) >= len(names):
        raise SamplingError(f"a draw given every statistic {list(names)} has nothing left to draw")
    columns = _given_columns(given, count)
    ordered = [name for name in names if name in columns]
    positions = [names.index(name) + 1 for name in ordered]

    state = generator.bit_generator.state if isinstance(generator, np.random.Generator) else None
    seeds = vine_seeds(generator)
    vine = artifact.vinecop()
    try:
        drawn = vine.sample_conditional(
            np.column_stack([columns[name] for name in ordered]),
            seeds=seeds,
            num_threads=DRAW_THREADS,
            conditioning_set=positions,
        )
    except RuntimeError as error:
        generator.bit_generator.state = state
        if _NOT_ADMISSIBLE not in str(error):
            raise
        raise SamplingError(
            f"the set {ordered} is not admissible for this vine, and the admissible sets are "
            f"{[list(found) for found in admissible_sets(artifact)]}"
        ) from error

    result = np.array(drawn)
    moved = np.zeros(count, dtype=bool)
    for name in ordered:
        moved |= _moved_rows(result[:, names.index(name)], columns[name])
    if moved.any():
        generator.bit_generator.state = state
        raise SamplingError(
            f"the library returned a given value of the set {ordered} that is not finite or lies more than "
            f"{NORMAL_SCORE_TOLERANCE} in normal scores from the value asked for in {int(moved.sum())} of {count} "
            "rows, and the other columns of such a row were drawn for the value it returned, so the draw is refused"
        )
    for name in ordered:
        result[:, names.index(name)] = columns[name]
    return result
