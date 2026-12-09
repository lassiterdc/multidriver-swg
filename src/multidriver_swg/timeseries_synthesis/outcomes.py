"""The outcome of each drawing decision as a value a later run can supply instead of drawing.

A drawing route takes `outcome=None`: absent means draw, and a supplied outcome is validated by the route's own
decision, where the outcome is consumed, and then used with no draw. This module defines the outcome types and the
two things every consumer needs of them: the test for "absent", and the refusal of an outcome of the wrong type.

A typed failure is an outcome. `TideFailure` records that a decision drew until its pool was exhausted, so replaying it
reproduces the failure with no draw; a consumer that read it as absent would draw again and could succeed where the
recorded run did not.

Each type refuses a malformed value at construction (a non-finite number, a blank identity, a bool where a count is
meant). What it cannot refuse, because the support is the consuming decision's, is a well-formed value outside that
support: a donor outside the pool, an offset that does not cover a segment, a lag outside a fit's range. Those are
refused where the outcome is consumed.
"""

from __future__ import annotations

import math
import numbers
from collections.abc import Iterable
from dataclasses import dataclass

__all__ = [
    "EMPIRICAL_LAG_DRAW",
    "FITTED_LAG_DRAW",
    "DonorSequence",
    "DonorUnitOutcome",
    "LagDraw",
    "OutcomeError",
    "TideFailure",
    "TideOffset",
    "ensure_outcome",
    "is_absent",
]

EMPIRICAL_LAG_DRAW = "empirical_lag_draw"
FITTED_LAG_DRAW = "fitted_lag_draw"


class OutcomeError(ValueError):
    """An outcome the type or the consuming decision refuses; `decision` and `field` name what was refused."""

    def __init__(self, decision: str, field: str, message: str) -> None:
        super().__init__(f"decision {decision!r}, field {field!r}: {message}")
        self.decision = decision
        self.field = field


@dataclass(frozen=True)
class DonorUnitOutcome:
    """One donor unit a retry attempted: which donor, and the one-based index of the attempt that used it."""

    unit: str | int
    attempt_index: int

    def __post_init__(self) -> None:
        """Refuse a blank or boolean unit identity and an attempt index that is not a positive integer."""
        unit = self.unit
        if isinstance(unit, bool) or not isinstance(unit, str | numbers.Integral) or unit == "":
            raise OutcomeError("donor", "unit", f"unit {unit!r} is a non-empty text or an integer identity")
        if not isinstance(unit, str):
            object.__setattr__(self, "unit", int(unit))
        object.__setattr__(self, "attempt_index", _positive_int(self.attempt_index, "donor", "attempt_index"))


@dataclass(frozen=True)
class DonorSequence:
    """The ordered donor units a caller supplies to be attempted in that order."""

    units: tuple[DonorUnitOutcome, ...]

    def __post_init__(self) -> None:
        """Refuse an empty sequence and a member that is not a donor unit outcome."""
        units = tuple(self.units)
        if not units:
            raise OutcomeError("donor", "units", "a donor sequence holds at least one unit")
        for unit in units:
            if not isinstance(unit, DonorUnitOutcome):
                raise OutcomeError("donor", "units", f"member {unit!r} is a DonorUnitOutcome")
        object.__setattr__(self, "units", units)


@dataclass(frozen=True)
class TideOffset:
    """The one start offset a tide decision recorded for a segment."""

    start_offset: int | float

    def __post_init__(self) -> None:
        """Refuse an offset that is not a finite number."""
        object.__setattr__(self, "start_offset", _finite(self.start_offset, "tide", "start_offset"))


@dataclass(frozen=True)
class TideFailure:
    """A tide decision that found no complete segment: the offsets it rejected, and that it had exhausted its pool."""

    rejected_offsets: tuple[int | float, ...]
    exhausted: bool = True

    def __post_init__(self) -> None:
        """Refuse a failure that does not state exhaustion, and a rejected offset that is not a finite number."""
        if self.exhausted is not True:
            raise OutcomeError("tide", "exhausted", "a tide failure records an exhausted pool, so it is True")
        offsets = tuple(_finite(offset, "tide", "rejected_offsets") for offset in self.rejected_offsets)
        object.__setattr__(self, "rejected_offsets", offsets)


@dataclass(frozen=True)
class LagDraw:
    """A lag drawn by one of the two drawing lag methods, with the identities of the entries it was drawn from.

    `fit_identifier` names the fit of a `fitted_lag_draw` and is None for an `empirical_lag_draw`, which reads a sample
    and no fit.
    """

    value: int | float
    method: str
    lag_key: str | tuple[str, ...]
    sample_identity: str
    fit_identifier: str | None

    def __post_init__(self) -> None:
        """Refuse a non-finite value, a method that does not draw, a blank identity, and a fit identifier that disagrees with the method."""
        object.__setattr__(self, "value", _finite(self.value, "lag_supply", "value"))
        if self.method not in (EMPIRICAL_LAG_DRAW, FITTED_LAG_DRAW):
            raise OutcomeError(
                "lag_supply",
                "method",
                f"method {self.method!r} draws no lag; the drawing methods are {[EMPIRICAL_LAG_DRAW, FITTED_LAG_DRAW]}",
            )
        key = self.lag_key
        if isinstance(key, tuple):
            valid_key = bool(key) and all(isinstance(part, str) and part.strip() for part in key)
        else:
            valid_key = isinstance(key, str) and bool(key.strip())
        if not valid_key:
            raise OutcomeError("lag_supply", "lag_key", f"lag key {key!r} is non-empty text or a tuple of such text")
        _identity(self.sample_identity, "sample_identity")
        if self.method == EMPIRICAL_LAG_DRAW:
            if self.fit_identifier is not None:
                raise OutcomeError(
                    "lag_supply", "fit_identifier", f"{EMPIRICAL_LAG_DRAW} reads no fit, so its identifier is None"
                )
        else:
            _identity(self.fit_identifier, "fit_identifier")


def is_absent(outcome: object) -> bool:
    """Whether `outcome` asks the route to draw: only None does, and a typed failure never does."""
    return outcome is None


def ensure_outcome(outcome: object, decision: str, accepted: type | Iterable[type]) -> None:
    """Refuse a supplied outcome that is not an instance of an accepted type, naming `decision` and the value received.

    An absent outcome (None) is accepted: the route draws. A typed failure is checked like any other value, so a
    decision that accepts `TideFailure` lists it among `accepted`, and one that does not refuses it.
    """
    if is_absent(outcome):
        return
    types = (accepted,) if isinstance(accepted, type) else tuple(accepted)
    if not isinstance(outcome, types):
        raise OutcomeError(
            decision,
            "outcome",
            f"outcome {outcome!r} is none of {[t.__name__ for t in types]}; an outcome is supplied as its decision's type",
        )


def _finite(value: object, decision: str, field: str) -> int | float:
    """Return `value` as a plain int or float; any real number type is accepted (a generator returns numpy numbers), a bool or non-finite value is not."""
    if isinstance(value, bool) or not isinstance(value, numbers.Real) or not math.isfinite(value):
        raise OutcomeError(decision, field, f"{value!r} is not a finite number")
    return int(value) if isinstance(value, numbers.Integral) else float(value)


def _positive_int(value: object, decision: str, field: str) -> int:
    """Return `value` as a plain int, refusing a bool, a non-integer and anything below one."""
    if isinstance(value, bool) or not isinstance(value, numbers.Integral) or value < 1:
        raise OutcomeError(decision, field, f"{value!r} is not a positive integer")
    return int(value)


def _identity(value: object, field: str) -> None:
    if not isinstance(value, str) or not value.strip():
        raise OutcomeError("lag_supply", field, f"{value!r} is not a non-empty identity")
