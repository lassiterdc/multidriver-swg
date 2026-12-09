"""The NTR decision: rescaling the observed NTR donor of a candidate to the candidate's NTR peak target.

NTR rescaling is one registered decision, `ntr`, with two routes and no default.

- `additive_offset` adds the difference between the target peak and the donor's peak to every step of the donor
  series. It is the legacy method, and it moves the whole series, the level before the storm included.
- `peak_ratio` multiplies every step of the donor series by the target peak over the donor peak. It is a current
  route, not the legacy method.

A donor series is a one-dimensional sequence of NTR values on one basis: separated NTR under the `sampled_components`
event form and raw NTR under `legacy_components`, as the form registry states. A route does not convert between the
two; the preflight refuses an artifact that declares another basis than the form reads, so a route is handed a series
of the right basis and rescales it as given. The donor may be a numpy array or a pandas series, and the rescaled
series is of the same kind with the same index.

A donor whose own peak is at or below zero is inapplicable to `peak_ratio`: `rescale` returns `NtrDonorInapplicable`
for it, which a donor order treats as a skip and not as an attempt, and `donor_applicable` answers the same question
without rescaling so a replayed donor can be refused. A target peak at or below zero cannot be attained by a positive
factor, so what `peak_ratio` does with one is the run setting `nonpositive_target_handling`, which a run states
explicitly:

- `refuse` rejects the vector at admission (`admission.admit`); a route called with such a target anyway raises.
- `apply_unscaled` returns the donor series unchanged, sample for sample, with the typed marker
  `ntr_target_not_attained_unscaled` and the target peak, the donor peak and the peak of the series returned, so a
  caller can record that the target was not attained and never read the attempt as a pass of NTR peak attainment.

`additive_offset` is the `pre_refactor` side and `peak_ratio` the `current` side of the pair
`timeseries-synthesis.additive_offset`.

Not established: that a donor series is on the basis its event form reads, which the preflight checks from the
artifact's declaration and no route can see in the values, or that the series returned attains the target to more than
floating-point rounding.
"""

from __future__ import annotations

import math
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

import numpy

from multidriver_swg.pairs import pair_side
from multidriver_swg.run_configuration.routes import RouteEntry
from multidriver_swg.timeseries_synthesis.admission import (
    NONPOSITIVE_SETTINGS,
    NONPOSITIVE_TARGET_HANDLING,
    NTR_DECISION,
    PEAK_RATIO_ROUTE,
    REFUSE_NONPOSITIVE,
)
from multidriver_swg.timeseries_synthesis.decisions import (
    DECISIONS,
    Decision,
    RouteDeclaration,
    SelectionPolicy,
)

__all__ = [
    "ADDITIVE_OFFSET_ROUTE",
    "APPLY_UNSCALED",
    "NTR_DECISION_RECORD",
    "NTR_TARGET_NOT_ATTAINED_UNSCALED",
    "NtrDonorInapplicable",
    "NtrError",
    "NtrRescaling",
    "additive_offset",
    "donor_applicable",
    "peak_ratio",
    "rescale",
]

ADDITIVE_OFFSET_ROUTE = "additive_offset"
APPLY_UNSCALED = "apply_unscaled"
NTR_TARGET_NOT_ATTAINED_UNSCALED = "ntr_target_not_attained_unscaled"


class NtrError(ValueError):
    """A donor, target or setting a route refuses; `decision` and `field` name what was refused."""

    def __init__(self, field: str, message: str) -> None:
        super().__init__(f"decision {NTR_DECISION!r}, field {field!r}: {message}")
        self.decision = NTR_DECISION
        self.field = field


@dataclass(frozen=True)
class NtrRescaling:
    """The result of rescaling one donor: the series, the three peaks, and the marker when the target was not attained.

    `series` is the donor rescaled (or, under the unscaled setting, a copy of the donor). `donor_peak` is the peak of
    the donor over its samples, `target_peak` the target asked for and `final_peak` the peak of `series` over the same
    samples. `marker` is None when the route attained the target, and `NTR_TARGET_NOT_ATTAINED_UNSCALED` when the donor
    was applied unscaled.
    """

    series: Any
    donor_peak: float
    target_peak: float
    final_peak: float
    marker: str | None = None


@dataclass(frozen=True)
class NtrDonorInapplicable:
    """A donor the route cannot rescale: its peak is at or below zero. A donor order skips it, and a skip is not an attempt."""

    donor_peak: float


def _peak(donor: Any) -> float:
    """Return the largest value of `donor`, refusing a donor with no finite value and a donor holding an infinity."""
    values = numpy.asarray(donor, dtype=float)
    if values.ndim != 1 or values.size == 0:
        raise NtrError("donor", f"a donor series is a non-empty one-dimensional sequence, not shape {values.shape}")
    if numpy.isinf(values).any():
        raise NtrError("donor", "a donor series holds an infinite value")
    if numpy.isnan(values).all():
        raise NtrError("donor", "a donor series holds no value that is not missing")
    return float(numpy.nanmax(values))


def _as_series(donor: Any) -> Any:
    """Return a list or tuple `donor` as a numeric array and any other donor unchanged, refusing a donor that holds no numbers.

    A donor is numeric when its values are integers or floats. Text, a mapping, a generator, an object array and a
    series of text, booleans or timestamps are refused naming the donor field, so the refusal is this module's and not
    a bare error from the array library.
    """
    try:
        values = numpy.asarray(donor)
    except ValueError as error:
        raise NtrError("donor", f"a donor series is a rectangular sequence of numbers: {error}") from error
    if values.dtype.kind not in "iuf":
        raise NtrError("donor", f"a donor series holds numbers, not {type(donor).__name__} of dtype {values.dtype}")
    return numpy.asarray(donor, dtype=float) if isinstance(donor, list | tuple) else donor


def _target(target_peak: object) -> float:
    """Return `target_peak` as a float, refusing a bool, a non-number, a non-finite number and an integer too large for a float."""
    if isinstance(target_peak, bool) or not isinstance(target_peak, int | float | numpy.floating | numpy.integer):
        raise NtrError("target_peak", f"{target_peak!r} is not a finite number")
    try:
        finite = math.isfinite(target_peak)
    except OverflowError:
        finite = False
    if not finite:
        raise NtrError("target_peak", f"{target_peak!r} is not a finite number")
    return float(target_peak)


@pair_side(pair="timeseries-synthesis.additive_offset", side="pre_refactor")
def additive_offset(donor: Any, target_peak: float) -> NtrRescaling:
    """Add `target_peak` minus the donor's peak to every step of `donor`; every donor is applicable.

    This is the legacy rescaling: the whole series moves by one amount, the pre-storm level included, and the
    returned series peaks at `target_peak` up to floating-point rounding. A target at or below zero is attained like
    any other.
    """
    target = _target(target_peak)
    donor = _as_series(donor)
    peak = _peak(donor)
    series = donor + (target - peak)
    return NtrRescaling(series, peak, target, _peak(series))


@pair_side(pair="timeseries-synthesis.additive_offset", side="current")
def peak_ratio(donor: Any, target_peak: float, nonpositive_target_handling: str) -> NtrRescaling | NtrDonorInapplicable:
    """Multiply every step of `donor` by `target_peak` over the donor's peak, with the stated handling of a nonpositive target.

    A donor peaking at or below zero is returned as `NtrDonorInapplicable`, under either value of the setting. For a
    target above zero the series returned peaks at `target_peak` up to floating-point rounding. For a target at or
    below zero, `refuse` raises `NtrError` and `apply_unscaled` returns a copy of the donor with the marker
    `ntr_target_not_attained_unscaled`.
    """
    if nonpositive_target_handling not in NONPOSITIVE_SETTINGS:
        raise NtrError(
            NONPOSITIVE_TARGET_HANDLING,
            f"{nonpositive_target_handling!r} is not one of {list(NONPOSITIVE_SETTINGS)}",
        )
    target = _target(target_peak)
    donor = _as_series(donor)
    peak = _peak(donor)
    if peak <= 0:
        return NtrDonorInapplicable(peak)
    if target <= 0:
        if nonpositive_target_handling == REFUSE_NONPOSITIVE:
            raise NtrError(
                "ntr_peak_target",
                f"route {PEAK_RATIO_ROUTE!r} cannot scale to {target!r} under "
                f"{NONPOSITIVE_TARGET_HANDLING} = {REFUSE_NONPOSITIVE!r}; admission refuses such a vector",
            )
        return NtrRescaling(donor.copy(), peak, target, peak, NTR_TARGET_NOT_ATTAINED_UNSCALED)
    series = donor * (target / peak)
    return NtrRescaling(series, peak, target, _peak(series))


def donor_applicable(route: str, donor: Any) -> bool:
    """Whether `route` can rescale `donor`: `peak_ratio` needs a peak above zero and `additive_offset` takes any donor.

    A replay that names a donor as the attempted one under `peak_ratio` is refused when this is False for it.
    """
    if route == ADDITIVE_OFFSET_ROUTE:
        _peak(_as_series(donor))
        return True
    if route == PEAK_RATIO_ROUTE:
        return _peak(_as_series(donor)) > 0
    raise NtrError("route", f"{route!r} is not a registered route; the registered routes are {_ROUTE_NAMES}")


def rescale(
    route: str, donor: Any, target_peak: float, parameters: Mapping[str, object] | None = None
) -> NtrRescaling | NtrDonorInapplicable:
    """Rescale `donor` to `target_peak` by the route named `route`, passing the route its declared parameters.

    A parameter the route does not declare, or a declared one left out, is refused naming the field.
    """
    supplied = dict(parameters or {})
    if route == ADDITIVE_OFFSET_ROUTE:
        declared: tuple[str, ...] = ()
    elif route == PEAK_RATIO_ROUTE:
        declared = (NONPOSITIVE_TARGET_HANDLING,)
    else:
        raise NtrError("route", f"{route!r} is not a registered route; the registered routes are {_ROUTE_NAMES}")
    for name in declared:
        if name not in supplied:
            raise NtrError(name, f"route {route!r} declares parameter {name!r} and the call omits it")
    for name in supplied:
        if name not in declared:
            raise NtrError(name, f"route {route!r} declares no parameter {name!r}")
    if route == ADDITIVE_OFFSET_ROUTE:
        return additive_offset(donor, target_peak)
    return peak_ratio(donor, target_peak, str(supplied[NONPOSITIVE_TARGET_HANDLING]))


_ROUTE_NAMES = [ADDITIVE_OFFSET_ROUTE, PEAK_RATIO_ROUTE]

_APPLICABILITY = (
    "the donor is a separated NTR series under the sampled_components form and a raw NTR series under legacy_components; "
    "no route converts between the two"
)

NTR_DECISION_RECORD = DECISIONS.register(
    Decision(
        NTR_DECISION,
        (
            RouteDeclaration(
                entry=RouteEntry(
                    NTR_DECISION,
                    ADDITIVE_OFFSET_ROUTE,
                    additive_offset,
                    (
                        "The offset moves every step of the donor series by one amount, so the level before the "
                        "storm moves with the peak.",
                    ),
                ),
                outcome_type=NtrRescaling,
                applicability=f"every donor; {_APPLICABILITY}",
            ),
            RouteDeclaration(
                entry=RouteEntry(
                    NTR_DECISION,
                    PEAK_RATIO_ROUTE,
                    peak_ratio,
                    (
                        "A donor whose peak is at or below zero is skipped, so the NTR donor pool is smaller than "
                        "the observed record by those events.",
                    ),
                ),
                outcome_type=NtrRescaling,
                parameters={NONPOSITIVE_TARGET_HANDLING: str},
                applicability=f"a donor peaking above zero; {_APPLICABILITY}",
            ),
        ),
        SelectionPolicy.EXPLICIT,
    )
)
