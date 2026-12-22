"""The occurrence conversions: a registry that turns a per-event joint probability into an annual return period and back.

An OCCURRENCE CONVERSION relates the probability `p` that one event of a class exceeds a placed vector to the annual
return period `T` of that exceedance, given the occurrence scale the class carries: a Poisson event rate per year, or a
fixed count of events per year. Each entry of the registry declares

- `name`, the spelling a caller selects it by;
- `inputs`, the names of the occurrence-scale arguments it takes (`("rate",)` or `("count",)`);
- `forward(p, scale)`, the annual return period of a per-event probability `p` in [0, 1];
- `inverse(T, scale)`, the per-event probability `p*` whose annual return period is `T`;
- `domain`, the statement of the values `forward` and `inverse` accept;
- `check(scale)`, which refuses an occurrence scale outside the entry's domain by name;
- `refused_targets`, the target definitions the entry cannot be paired with, refused by name (T-8);
- `error_bound`, the largest absolute error the conversion adds to `p`, which is 0.0 for a closed form.

`poisson_annual` is `T = 1 / (1 - exp(-lambda p))`, with `lambda` the class's event rate: the exceedances of a Poisson
stream of events are a Poisson stream, and `T` is the reciprocal of the probability that a year holds at least one. Its
inverse is `p* = -log1p(-1 / T) / lambda`. `fixed_annual_count` is `T = 1 / (1 - (1 - p)^n)` for `n` events a year, with
the inverse `p* = 1 - (1 - 1 / T)^(1 / n)`. An average-recurrence target is the mean wait between exceedances, a quantity
the annual-occurrence form `poisson_annual` does not state, so that pairing is refused (T-8).

THE INVERSE REFUSES, AND NEVER SNAPS. It refuses a rate or count outside the domain, a period `T` of one or less (no
per-event probability gives an annual period of one or less), and a `p*` that is not strictly inside (0, 1), each naming
the offending value. It never returns an endpoint in place of a refused value.

A further conversion registers beside the two with `register` and no change outside this module.
"""

from __future__ import annotations

import math
from collections.abc import Callable
from dataclasses import dataclass

POISSON_ANNUAL = "poisson_annual"
FIXED_ANNUAL_COUNT = "fixed_annual_count"
AVERAGE_RECURRENCE = "average_recurrence"


class ConversionError(ValueError):
    """An occurrence conversion, scale, probability or period this module refuses, naming the offending value."""


@dataclass(frozen=True)
class Conversion:
    """One occurrence conversion: its name, inputs, forward, inverse, domain, scale check and error bound."""

    name: str
    inputs: tuple[str, ...]
    forward: Callable[[float, float], float]
    inverse: Callable[[float, float], float]
    domain: str
    check: Callable[[object], float]
    refused_targets: tuple[str, ...] = ()
    error_bound: float = 0.0


def _number(value: object, label: str, description: str) -> float:
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise ConversionError(f"{label} is {value!r}: it is {description}")
    try:
        return float(value)
    except OverflowError:
        raise ConversionError(f"{label} is {value!r}: it is {description}") from None


def _probability(probability: object) -> float:
    value = _number(probability, "the joint probability", "a finite number in [0, 1]")
    if not math.isfinite(value) or not 0.0 <= value <= 1.0:
        raise ConversionError(f"the joint probability is {probability!r}: it is a finite number in [0, 1]")
    return value


def _period(period: object) -> float:
    value = _number(period, "the annual return period", "a finite number above 1")
    if not math.isfinite(value) or value <= 1.0:
        raise ConversionError(
            f"the annual return period is {period!r}: it is a finite number above 1, because no per-event probability "
            "gives an annual return period of one year or less"
        )
    return value


def _inside(value: float, name: str, period: float) -> float:
    if not 0.0 < value < 1.0:
        raise ConversionError(
            f"the inverse of the annual return period {period!r} under {name} is {value!r}: it is a per-event "
            "probability strictly inside (0, 1), and no endpoint stands in for it"
        )
    return value


def _check_rate(rate: object) -> float:
    value = _number(rate, "the event rate", "a finite non-negative number")
    if not math.isfinite(value) or value < 0.0:
        raise ConversionError(f"the event rate is {rate!r}: it is a finite non-negative number")
    return value


def _check_count(count: object) -> float:
    message = f"the annual event count is {count!r}: it is a finite positive whole number"
    if isinstance(count, bool) or not isinstance(count, int | float):
        raise ConversionError(message)
    try:
        value = float(count)
    except OverflowError:
        raise ConversionError(message) from None
    if not math.isfinite(value) or value < 1.0 or value != math.floor(value):
        raise ConversionError(message)
    return value


def _poisson_forward(probability: float, rate: float) -> float:
    p = _probability(probability)
    lam = _check_rate(rate)
    denominator = -math.expm1(-lam * p)
    if denominator <= 0.0:
        return math.inf
    return 1.0 / denominator


def _poisson_inverse(period: float, rate: float) -> float:
    t = _period(period)
    lam = _number(rate, "the event rate", "a finite positive number")
    if not math.isfinite(lam) or lam <= 0.0:
        raise ConversionError(f"the event rate is {rate!r}: the inverse of poisson_annual needs a finite positive rate")
    return _inside(-math.log1p(-1.0 / t) / lam, POISSON_ANNUAL, t)


def _fixed_forward(probability: float, count: float) -> float:
    p = _probability(probability)
    n = _check_count(count)
    if p == 1.0:
        return 1.0
    denominator = -math.expm1(n * math.log1p(-p))
    if denominator <= 0.0:
        return math.inf
    return 1.0 / denominator


def _fixed_inverse(period: float, count: float) -> float:
    t = _period(period)
    n = _check_count(count)
    return _inside(-math.expm1(math.log1p(-1.0 / t) / n), FIXED_ANNUAL_COUNT, t)


POISSON_ANNUAL_CONVERSION = Conversion(
    name=POISSON_ANNUAL,
    inputs=("rate",),
    forward=_poisson_forward,
    inverse=_poisson_inverse,
    domain="p in [0, 1], rate finite and non-negative; inverse: T finite above 1, rate finite and positive",
    check=_check_rate,
    refused_targets=(AVERAGE_RECURRENCE,),
)
FIXED_ANNUAL_COUNT_CONVERSION = Conversion(
    name=FIXED_ANNUAL_COUNT,
    inputs=("count",),
    forward=_fixed_forward,
    inverse=_fixed_inverse,
    domain="p in [0, 1], count a positive whole number; inverse: T finite above 1",
    check=_check_count,
)

_REGISTRY: dict[str, Conversion] = {
    POISSON_ANNUAL: POISSON_ANNUAL_CONVERSION,
    FIXED_ANNUAL_COUNT: FIXED_ANNUAL_COUNT_CONVERSION,
}
_DEFAULTS = frozenset(_REGISTRY)


def register(conversion: Conversion) -> None:
    """Add `conversion` to the registry; refuse a name already held and a declaration that is incomplete."""
    if not isinstance(conversion, Conversion):
        raise ConversionError(f"register takes a Conversion, and was given {type(conversion).__name__}")
    if not isinstance(conversion.name, str) or not conversion.name:
        raise ConversionError(f"a conversion is named by non-empty text, not {conversion.name!r}")
    if conversion.name in _REGISTRY:
        raise ConversionError(f"a conversion named {conversion.name!r} is already registered")
    if not conversion.inputs or not all(isinstance(item, str) and item for item in conversion.inputs):
        raise ConversionError(f"conversion {conversion.name!r} declares inputs {conversion.inputs!r}")
    for member in ("forward", "inverse", "check"):
        if not callable(getattr(conversion, member)):
            raise ConversionError(f"conversion {conversion.name!r} declares a {member} that cannot be called")
    if not isinstance(conversion.domain, str) or not conversion.domain:
        raise ConversionError(f"conversion {conversion.name!r} declares domain {conversion.domain!r}")
    if not conversion.error_bound >= 0.0:
        raise ConversionError(f"conversion {conversion.name!r} declares error_bound {conversion.error_bound!r}")
    _REGISTRY[conversion.name] = conversion


def unregister(name: str) -> None:
    """Remove the conversion `name`; the two shipped conversions cannot be removed."""
    if name in _DEFAULTS:
        raise ConversionError(f"the shipped conversion {name!r} cannot be unregistered")
    if name not in _REGISTRY:
        raise ConversionError(f"no conversion named {name!r} is registered; the names are {registered()}")
    del _REGISTRY[name]


def registered() -> tuple[str, ...]:
    """The names of the registered conversions, in registration order."""
    return tuple(_REGISTRY)


def conversion(name: str) -> Conversion:
    """The registered conversion `name`, refusing an unknown name with the registered names."""
    try:
        return _REGISTRY[name]
    except KeyError:
        raise ConversionError(f"no conversion named {name!r} is registered; the names are {registered()}") from None


def require_target(name: str, target: str | None) -> Conversion:
    """The conversion `name`, refused by name when it cannot be paired with the target definition `target` (T-8)."""
    chosen = conversion(name)
    if target is not None and target in chosen.refused_targets:
        raise ConversionError(f"the conversion {name!r} cannot be paired with the {target!r} target definition")
    return chosen


def forward(name: str, probability: float, scale: float, *, target: str | None = None) -> float:
    """The annual return period of the per-event probability `probability` under conversion `name` and `scale`."""
    chosen = require_target(name, target)
    return chosen.forward(probability, scale)


def inverse(name: str, period: float, scale: float, *, target: str | None = None) -> float:
    """The per-event probability whose annual return period is `period` under conversion `name` and `scale`."""
    chosen = require_target(name, target)
    return chosen.inverse(period, scale)


def poisson_annual(probability: float, rate: float) -> float:
    """The `poisson_annual` forward: `1 / (1 - exp(-rate * probability))`, infinite where the denominator is zero."""
    return POISSON_ANNUAL_CONVERSION.forward(probability, rate)


__all__ = [
    "AVERAGE_RECURRENCE",
    "FIXED_ANNUAL_COUNT",
    "FIXED_ANNUAL_COUNT_CONVERSION",
    "POISSON_ANNUAL",
    "POISSON_ANNUAL_CONVERSION",
    "Conversion",
    "ConversionError",
    "conversion",
    "forward",
    "inverse",
    "poisson_annual",
    "register",
    "registered",
    "require_target",
    "unregister",
]
