"""The chain maps: a fitted family and the transformation chain it was fitted through, as one map from values to probabilities and back.

A marginal is fitted to a sample after a chain of transformations (an upper-bound reflection, a shift, a
standardization, a Box-Cox power), so the fitted family describes the transformed value `y` and not the value `x` a
run works in. `ChainMap` holds the two together: the chain as a tuple of steps applied in order (an empty tuple is no
transformation) and the frozen `scipy.stats` distribution fitted to the transformed sample.

Every chain has an INTERVAL in the transformed domain, the set of `y` the chain can produce from a real value. Each
step carries its own: a reflection about an upper bound `U` takes the values at or below `U` to `y >= 0`, a Box-Cox
power of exponent `lmbda` takes `x + shift > 0` to the half-line above `-1/lmbda` for `lmbda > 0` and below `-1/lmbda`
for `lmbda < 0`, and no bound for `lmbda = 0`, while a shift and a standardization add none. The interval of the chain
is the interval of each step carried through the steps after it and intersected, so a reflection followed by a shift
`s` has the interval `[s, inf)`. The fitted family may put mass outside the interval, and no real value maps there:
`m_out` is that mass, the family's probability outside the interval.

The maps run on the fitted family TRUNCATED to the interval, which is the family renormalised over it. `forward`
takes a real value to the truncated CDF of the value's transformed image, increasing in the value whatever the
chain's orientation (a reflection reverses the order of the transformed values, and the map reverses it back).
`inverse` takes a probability in `[0, 1]` to the real value whose forward image it is, and every probability maps
to a value inside the interval's real-space image, `real_interval`, which is what separates it from the legacy
inverse: `legacy_inverse` takes the quantile of the UNtruncated family and back-transforms it, so a probability
whose quantile lies outside a Box-Cox domain returns the undefined value (`nan`) the legacy `inverse_boxcox` returns,
and a reflected chain reads the probability as the transformed value's own, decreasing in the real value. The two
are the sides of the pair `marginal-distribution-fitting.truncated-inverse`.

`log_abs_derivative` is the logarithm of the absolute derivative of the chain's forward transformation at each
observation, the term the real-space log-likelihood adds to the family's log-density. It is published here and
never derived by a consumer. `fitted_constants` lists the constants the chain fits to the sample, which the
parameter count of a candidate fit adds to the family's own: the Box-Cox exponent and its shift, and the
standardization mean and deviation. The upper bound of a reflection and the amount of a shift are chosen from the
data's bounds and not fitted, and are not listed.

`refuse_rank_on_pre_refactor_side` is the check the pre-run step calls: a run that selects the pre-refactor side of
the copula-input pair and names the `rank` route is refused with the value named, because that side offers only the
legacy table. `require_m_out_within` is the refusal of a fit whose `m_out` exceeds the bound a selection document
carries, which the acceptance rule applies.

Not established: that a fitted family describes the sample it was fitted to, or that the chain's constants were
fitted well. This module maps through the fit it is given; it does not judge it. A family whose own support is
narrower than the interval is mapped on that narrower support, and its `m_out` counts only the mass outside the
interval.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import Any

import numpy as np
from scipy import stats

from multidriver_swg.dispatch import SideSelection, side_for
from multidriver_swg.pairs import PRE_REFACTOR, pair_side

TRUNCATED_INVERSE_PAIR = "marginal-distribution-fitting.truncated-inverse"
COPULA_INPUT_PAIR = "marginal-distribution-fitting.copula-input-values"
RANK_ROUTE = "rank"
FITTED_MARGINAL_ROUTE = "fitted-marginal"


class ChainMapsError(ValueError):
    """A chain, a fit or a probability this module cannot map, or a run it refuses, named in the message."""


def _finite(value: float, label: str) -> float:
    """Return `value` as a float, refusing one that is not a finite number under `label`."""
    if isinstance(value, bool) or not isinstance(value, int | float | np.integer | np.floating):
        raise ChainMapsError(f"{label} is {value!r}: it is a finite number")
    number = float(value)
    if not math.isfinite(number):
        raise ChainMapsError(f"{label} is {value!r}: it is a finite number")
    return number


def _boxcox(base: np.ndarray, exponent: float) -> np.ndarray:
    """The Box-Cox power of `base`, with the limits at 0 and at infinity the interval's endpoints need."""
    with np.errstate(divide="ignore", invalid="ignore", over="ignore"):
        if exponent == 0.0:
            return np.log(base)
        return (np.power(base, exponent) - 1.0) / exponent


def _inverse_boxcox(values: np.ndarray, exponent: float) -> np.ndarray:
    """The base whose Box-Cox power of `exponent` is `values`, `nan` where no positive base has it."""
    with np.errstate(divide="ignore", invalid="ignore", over="ignore"):
        if exponent == 0.0:
            return np.exp(values)
        return np.power(values * exponent + 1.0, 1.0 / exponent)


@dataclass(frozen=True)
class Reflect:
    """The reflection `y = upper_bound - x`, the step for a sample that has an upper bound and no lower one.

    It reverses the order of the values, so a chain holding it is decreasing. Its domain is the values at or
    below `upper_bound`, which it takes to `y >= 0`.
    """

    upper_bound: float

    def __post_init__(self) -> None:
        """Refuse an upper bound that is not a finite number."""
        _finite(self.upper_bound, "the reflection's upper_bound")

    increasing = False

    def forward(self, values: np.ndarray) -> np.ndarray:
        """Return `upper_bound - values`."""
        return self.upper_bound - values

    def inverse(self, values: np.ndarray) -> np.ndarray:
        """Return `upper_bound - values`, the reflection being its own inverse."""
        return self.upper_bound - values

    def forward_interval(self, lower: float, upper: float) -> tuple[float, float]:
        """Return the image of `[lower, upper]` cut at the upper bound, which reverses its ends."""
        return self.upper_bound - min(upper, self.upper_bound), self.upper_bound - lower

    def inverse_interval(self, lower: float, upper: float) -> tuple[float, float]:
        """Return the preimage of `[lower, upper]`, with its ends reversed."""
        return self.upper_bound - upper, self.upper_bound - lower

    def log_abs_derivative(self, values: np.ndarray) -> np.ndarray:
        """Return 0 at every value: the reflection has derivative -1."""
        return np.zeros_like(values)

    def fitted_constants(self) -> tuple[tuple[str, float], ...]:
        """Return no constant: the upper bound is read from the data's bound and not fitted."""
        return ()


@dataclass(frozen=True)
class Shift:
    """The shift `y = x + amount`, which adds no bound to the interval."""

    amount: float

    def __post_init__(self) -> None:
        """Refuse an amount that is not a finite number."""
        _finite(self.amount, "the shift's amount")

    increasing = True

    def forward(self, values: np.ndarray) -> np.ndarray:
        """Return `values + amount`."""
        return values + self.amount

    def inverse(self, values: np.ndarray) -> np.ndarray:
        """Return `values - amount`."""
        return values - self.amount

    def forward_interval(self, lower: float, upper: float) -> tuple[float, float]:
        """Return `[lower, upper]` moved by the amount."""
        return lower + self.amount, upper + self.amount

    def inverse_interval(self, lower: float, upper: float) -> tuple[float, float]:
        """Return `[lower, upper]` moved back by the amount."""
        return lower - self.amount, upper - self.amount

    def log_abs_derivative(self, values: np.ndarray) -> np.ndarray:
        """Return 0 at every value: the shift has derivative 1."""
        return np.zeros_like(values)

    def fitted_constants(self) -> tuple[tuple[str, float], ...]:
        """Return no constant: the amount is chosen from the data's bound and not fitted."""
        return ()


@dataclass(frozen=True)
class Standardize:
    """The standardization `y = (x - mean) / std`, whose two constants are fitted to the sample."""

    mean: float
    std: float

    def __post_init__(self) -> None:
        """Refuse a mean that is not a finite number and a deviation that is not a finite positive number."""
        _finite(self.mean, "the standardization's mean")
        if _finite(self.std, "the standardization's std") <= 0.0:
            raise ChainMapsError(f"the standardization's std is {self.std!r}: it is a finite number above 0")

    increasing = True

    def forward(self, values: np.ndarray) -> np.ndarray:
        """Return `(values - mean) / std`."""
        return (values - self.mean) / self.std

    def inverse(self, values: np.ndarray) -> np.ndarray:
        """Return `values * std + mean`."""
        return values * self.std + self.mean

    def forward_interval(self, lower: float, upper: float) -> tuple[float, float]:
        """Return `[lower, upper]` standardized, infinite ends staying infinite."""
        return (lower - self.mean) / self.std, (upper - self.mean) / self.std

    def inverse_interval(self, lower: float, upper: float) -> tuple[float, float]:
        """Return `[lower, upper]` unstandardized, infinite ends staying infinite."""
        return lower * self.std + self.mean, upper * self.std + self.mean

    def log_abs_derivative(self, values: np.ndarray) -> np.ndarray:
        """Return `-log(std)` at every value."""
        return np.full_like(values, -math.log(self.std))

    def fitted_constants(self) -> tuple[tuple[str, float], ...]:
        """Return the mean and the deviation."""
        return (("mean", self.mean), ("std", self.std))


@dataclass(frozen=True)
class BoxCox:
    """The Box-Cox power `y = ((x + shift) ** exponent - 1) / exponent`, or `log(x + shift)` at exponent 0.

    `shift` moves the sample above 0 before the power, and the power's domain is `x + shift > 0`. Both constants
    are fitted to the sample. The power is increasing for every exponent.
    """

    exponent: float
    shift: float = 0.0

    def __post_init__(self) -> None:
        """Refuse an exponent or a shift that is not a finite number."""
        _finite(self.exponent, "the Box-Cox exponent")
        _finite(self.shift, "the Box-Cox shift")

    increasing = True

    def forward(self, values: np.ndarray) -> np.ndarray:
        """Return the power of `values + shift`, `nan` where that is not above 0."""
        base = values + self.shift
        with np.errstate(invalid="ignore"):
            return _boxcox(np.where(base >= 0.0, base, np.nan), self.exponent)

    def inverse(self, values: np.ndarray) -> np.ndarray:
        """Return the value whose power is `values`, `nan` where `values` is outside the power's range."""
        return _inverse_boxcox(values, self.exponent) - self.shift

    def forward_interval(self, lower: float, upper: float) -> tuple[float, float]:
        """Return the image of `[lower, upper]` cut at the domain `x + shift > 0`."""
        low = max(lower, -self.shift)
        ends = _boxcox(np.array([low + self.shift, upper + self.shift]), self.exponent)
        return float(ends[0]), float(ends[1])

    def inverse_interval(self, lower: float, upper: float) -> tuple[float, float]:
        """Return the preimage of `[lower, upper]`, the base at the range's open end being exactly 0 or infinite."""
        ends = np.array([lower, upper], dtype=float)
        if self.exponent == 0.0:
            bases = np.exp(ends)
        else:
            scaled = np.maximum(ends * self.exponent + 1.0, 0.0)
            with np.errstate(divide="ignore"):
                bases = np.power(scaled, 1.0 / self.exponent)
        return float(bases[0] - self.shift), float(bases[1] - self.shift)

    def log_abs_derivative(self, values: np.ndarray) -> np.ndarray:
        """Return `(exponent - 1) * log(values + shift)`, the derivative of the power being `(values + shift) ** (exponent - 1)`."""
        with np.errstate(divide="ignore", invalid="ignore"):
            return (self.exponent - 1.0) * np.log(values + self.shift)

    def fitted_constants(self) -> tuple[tuple[str, float], ...]:
        """Return the exponent and the shift."""
        return (("boxcox_exponent", self.exponent), ("boxcox_shift", self.shift))


Step = Reflect | Shift | Standardize | BoxCox
Chain = tuple[Step, ...]


@dataclass(frozen=True)
class Interval:
    """A closed interval `[lower, upper]` of the real line whose ends may be infinite."""

    lower: float
    upper: float


def _mass_between(distribution: Any, lower: Any, upper: Any) -> np.ndarray:
    """The probability the family puts between `lower` and `upper`, each a number or an array, taken from the tail the interval lies in.

    A difference of two CDF values near 1 loses the small mass between them, so an interval in the upper half of the
    family is measured by survival functions and one in the lower half by CDFs.
    """
    low, high = np.asarray(lower, dtype=float), np.asarray(upper, dtype=float)
    return np.where(
        low >= float(distribution.median()),
        distribution.sf(low) - distribution.sf(high),
        distribution.cdf(high) - distribution.cdf(low),
    )


@dataclass(frozen=True)
class ChainMap:
    """One accepted fit: the chain it was fitted through and the frozen family fitted to the transformed sample.

    `chain` is the tuple of steps in the order they were applied to the data, and `distribution` is a frozen
    `scipy.stats` continuous distribution. Construction computes the published `interval` (in the transformed
    domain), `real_interval` (the values the chain can map), and `m_out`, and raises `ChainMapsError` for a chain
    that has no value to map (the interval is empty) or a family with no mass inside the interval.
    """

    distribution: Any
    chain: Chain = ()
    interval: Interval = field(init=False)
    real_interval: Interval = field(init=False)
    m_out: float = field(init=False)
    increasing: bool = field(init=False)

    def __post_init__(self) -> None:
        """Compute the interval, its real-space image, the orientation and `m_out`, refusing a chain or fit that has none."""
        if isinstance(self.chain, str) or not isinstance(self.chain, tuple):
            raise ChainMapsError(f"the chain is {self.chain!r}: it is a tuple of steps, empty for no transformation")
        for step in self.chain:
            if not isinstance(step, Reflect | Shift | Standardize | BoxCox):
                raise ChainMapsError(f"the chain holds {step!r}: a step is a Reflect, Shift, Standardize or BoxCox")
        lower, upper = -math.inf, math.inf
        for step in self.chain:
            lower, upper = step.forward_interval(lower, upper)
        if not lower < upper:
            raise ChainMapsError(f"the chain {self.chain!r} maps no value: its interval [{lower}, {upper}] is empty")
        increasing = sum(not step.increasing for step in self.chain) % 2 == 0
        real_lower, real_upper = lower, upper
        for step in reversed(self.chain):
            real_lower, real_upper = step.inverse_interval(real_lower, real_upper)
        mass = float(_mass_between(self.distribution, lower, upper))
        if not mass > 0.0:
            raise ChainMapsError(f"the fitted family has no mass inside the chain's interval [{lower}, {upper}]")
        object.__setattr__(self, "interval", Interval(lower, upper))
        object.__setattr__(self, "real_interval", Interval(real_lower, real_upper))
        object.__setattr__(self, "increasing", increasing)
        object.__setattr__(self, "m_out", float(self.distribution.cdf(lower) + self.distribution.sf(upper)))

    def to_fit_domain(self, values: Any) -> np.ndarray:
        """Return the transformed values the family describes, `nan` for a value outside the chain's domain."""
        transformed = np.asarray(values, dtype=float)
        for step in self.chain:
            transformed = step.forward(transformed)
        return transformed

    def from_fit_domain(self, values: Any) -> np.ndarray:
        """Return the real values whose transformed images are `values`, undoing the steps in reverse order."""
        real = np.asarray(values, dtype=float)
        for step in reversed(self.chain):
            real = step.inverse(real)
        return real

    def forward(self, values: Any) -> np.ndarray:
        """Return the truncated CDF at each real value: 0 at and below the real interval, 1 at and above it.

        The map is increasing in the value for every chain. A value of `nan` returns `nan`.
        """
        real = np.asarray(values, dtype=float)
        lower, upper = self.interval.lower, self.interval.upper
        mass = float(_mass_between(self.distribution, lower, upper))
        result = np.full(real.shape, np.nan)
        result[real <= self.real_interval.lower] = 0.0
        result[real >= self.real_interval.upper] = 1.0
        inside = (real > self.real_interval.lower) & (real < self.real_interval.upper)
        transformed = self.to_fit_domain(real[inside])
        if self.increasing:
            part = _mass_between(self.distribution, lower, transformed)
        else:
            part = _mass_between(self.distribution, transformed, upper)
        result[inside] = np.clip(part / mass, 0.0, 1.0)
        return result

    def inverse(self, probabilities: Any) -> np.ndarray:
        """Return the real value at each probability of the truncated family; every probability maps inside the real interval.

        Raises `ChainMapsError` for a probability outside `[0, 1]`. A probability of `nan` returns `nan`.
        """
        probability = np.asarray(probabilities, dtype=float)
        if np.any((probability < 0.0) | (probability > 1.0)):
            raise ChainMapsError("a probability is outside [0, 1]: the inverse map is defined on probabilities")
        lower, upper = self.interval.lower, self.interval.upper
        mass = float(_mass_between(self.distribution, lower, upper))
        along = probability if self.increasing else 1.0 - probability
        if lower >= float(self.distribution.median()):
            transformed = self.distribution.isf(float(self.distribution.sf(lower)) - along * mass)
        else:
            transformed = self.distribution.ppf(float(self.distribution.cdf(lower)) + along * mass)
        transformed = np.clip(transformed, lower, upper)
        transformed = np.where(along >= 1.0, upper, np.where(along <= 0.0, lower, transformed))
        real = self.from_fit_domain(transformed)
        return np.where(np.isnan(probability), np.nan, real)

    def in_m_out(self, probabilities: Any) -> np.ndarray:
        """Return which probabilities lie in `m_out`: those whose quantile on the UNtruncated family is outside the interval.

        These are the probabilities for which `legacy_inverse` leaves the chain's domain, and the share of simulated
        probabilities that fall here is what a run publishes beside the pre-refactor side. The probability is read
        in the order of the real value, as `forward` and `inverse` read it.
        """
        probability = np.asarray(probabilities, dtype=float)
        along = probability if self.increasing else 1.0 - probability
        below = along < float(self.distribution.cdf(self.interval.lower))
        above = along > 1.0 - float(self.distribution.sf(self.interval.upper))
        return below | above

    def log_abs_derivative(self, values: Any) -> np.ndarray:
        """Return the logarithm of the absolute derivative of the chain's forward transformation at each real value.

        The value is carried through the steps and each step's derivative is read at the value that enters it, so the
        sum is the chain rule's. A value outside the chain's domain gives `nan`.
        """
        current = np.asarray(values, dtype=float)
        total = np.zeros_like(current)
        for step in self.chain:
            total = total + step.log_abs_derivative(current)
            current = step.forward(current)
        return total

    def fitted_constants(self) -> tuple[tuple[str, float], ...]:
        """Return every constant the chain fits to the sample, as `(name, value)` pairs in step order."""
        return tuple(pair for step in self.chain for pair in step.fitted_constants())


def _legacy_inverse_step(step: Step, values: np.ndarray) -> np.ndarray:
    """Undo one step as the legacy back-transformation does: no domain check, so an out-of-domain power is `nan`."""
    if isinstance(step, BoxCox):
        with np.errstate(divide="ignore", invalid="ignore", over="ignore"):
            if step.exponent == 0:
                untransformed = np.exp(values)
            else:
                untransformed = np.power((values * step.exponent) + 1, 1 / step.exponent)
        return untransformed - step.shift
    if isinstance(step, Standardize):
        return values * step.std + step.mean
    if isinstance(step, Shift):
        return values - step.amount
    return values * -1 + step.upper_bound


@pair_side(pair="marginal-distribution-fitting.truncated-inverse", side="pre_refactor")
def legacy_inverse(distribution: Any, chain: Chain, probabilities: Any) -> np.ndarray:
    """Return the legacy inverse: the quantile of the untruncated family, back-transformed through the chain with no domain check.

    A probability whose quantile lies outside a Box-Cox domain returns `nan`, as the legacy `inverse_boxcox`
    returns it, and a reflected chain reads the probability as the transformed value's own.
    """
    values = np.asarray(distribution.ppf(np.asarray(probabilities, dtype=float)), dtype=float)
    for step in reversed(chain):
        values = _legacy_inverse_step(step, values)
    return values


@pair_side(pair="marginal-distribution-fitting.truncated-inverse", side="current")
def truncated_inverse(distribution: Any, chain: Chain, probabilities: Any) -> np.ndarray:
    """Return the inverse on the family truncated to the chain's interval, defined for every probability in `[0, 1]`."""
    return ChainMap(distribution, tuple(chain)).inverse(probabilities)


def fit_boxcox(values: Any) -> tuple[BoxCox, np.ndarray]:
    """Fit the Box-Cox exponent to `values` and return the step and the transformed values.

    A sample with a value at or below 0 is first shifted by `0.0001 + abs(1.0001 * minimum)`, the shift the legacy
    helper adds, so the power's base is positive; the shift is the step's `shift`, and `values` is not changed.
    """
    sample = np.asarray(values, dtype=float)
    shift = 0.0
    if sample.min() <= 0:
        shift = 0.0001 + abs(1.0001 * sample.min())
    transformed, exponent = stats.boxcox(sample + shift)
    return BoxCox(float(exponent), float(shift)), np.asarray(transformed, dtype=float)


def fit_chain(
    values: Any, upper_bound: float | None = None, shift: float = 0.0, standardize: bool = False, boxcox: bool = False
) -> tuple[Chain, np.ndarray]:
    """Apply the legacy order of transformations to `values`, fitting the constants of those that have them.

    The order is the reflection about `upper_bound` (when given), the shift by `shift`, the standardization by the
    mean and population standard deviation of what reaches it (when `standardize`), and the fitted Box-Cox power
    (when `boxcox`). Returns the chain of the steps applied and the transformed values; `values` is not changed.
    """
    current = np.asarray(values, dtype=float).copy()
    chain: list[Step] = []
    if upper_bound is not None:
        chain.append(Reflect(float(upper_bound)))
        current = chain[-1].forward(current)
    chain.append(Shift(float(shift)))
    current = chain[-1].forward(current)
    if standardize:
        chain.append(Standardize(float(np.mean(current)), float(np.std(current))))
        current = chain[-1].forward(current)
    if boxcox:
        step, current = fit_boxcox(current)
        chain.append(step)
    return tuple(chain), current


def refuse_rank_on_pre_refactor_side(selection: SideSelection, copula_input_values: str | None) -> None:
    """Refuse a run that selects the pre-refactor side of the copula-input pair and names the `rank` route.

    The pre-refactor side offers only the legacy unclipped `fitted-marginal` table, so a selection naming `rank`
    asks it for a value it does not offer; the refusal names the value. A run on the current side, a run whose
    selection names `fitted-marginal`, and a run whose selection document names no route value are not refused here:
    an unnamed route value is the document loader's refusal.
    """
    if copula_input_values == RANK_ROUTE and side_for(COPULA_INPUT_PAIR, selection) == PRE_REFACTOR:
        raise ChainMapsError(
            f"the selection document names copula_input.copula_input_values = {RANK_ROUTE!r}, and this run selects "
            f"the pre-refactor side of the pair {COPULA_INPUT_PAIR!r}, which offers only {FITTED_MARGINAL_ROUTE!r}: "
            f"select the current side for that pair, or name {FITTED_MARGINAL_ROUTE!r} in the selection document"
        )


def require_m_out_within(fit: str, m_out: float, bound: float) -> None:
    """Refuse a fit whose `m_out` exceeds `bound`, naming the fit, its `m_out` and the bound.

    The bound is the value the selection document carries for the fit's sample size, which the acceptance rule
    reads from the document's `copula_input.m_out_bound(n)`.
    """
    if m_out > bound:
        raise ChainMapsError(
            f"the fit {fit} puts {m_out} of its probability outside its chain's interval, above the bound {bound}"
        )
