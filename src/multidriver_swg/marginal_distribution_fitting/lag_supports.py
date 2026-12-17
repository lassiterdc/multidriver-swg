"""The lag-support writer: the entries of `lag_supports.json`, in the `samples` and `fits` form the timeseries-synthesis reader parses.

The acceptance rule writes this file as its third output. For each entry of the selection document's `lag_supports`
table it writes the sample of the entry's class and statistic, with its identity and its declarations, and, only where
the entry names a fit, that fit as a `scipy.stats` family and its parameters. A selection that names no lag key gives
one versioned container with empty `samples` and `fits`. This module holds the parts of that writing that need no
selection, record or acceptance state; the acceptance module resolves the entries and judges the fits and calls it.

THE DECLARATIONS. An event set declares a lag statistic in its optional `lag_declarations` table, keyed by event class
and then statistic, each entry holding five statements: `peak_definition`, `sign_convention`, `ntr_basis`, `units` and
`peak_presence_rule`. A statistic with any of the five absent or blank is not a lag (`missing_declarations`). The first
four are copied into the written support's `declarations`, exactly the four fields the reader admits; the peak-presence
rule is checked and not written, because the reader refuses a fifth field and the rule has already acted on the sample
by making the lag of a peakless event missing.

THE SAMPLE IDENTITY is the SHA-256 of the class, the statistic and each contributing event's identifier and value, in
event-set order (`sample_identity`), so two samples with the same events and values share an identity and a changed
value or event changes it. A written fit carries the identity of its sample as `fit_sample_identity`.

THE FIT. A fit entry is a `scipy.stats` family and its parameters, and the reader draws through that family's own
distribution function and support. `rewrite_family` starts from the accepted fit's family and parameters in the
transformed domain and inverts the chain's steps in reverse order, each by its row of this table, which is total over
the step kinds:

- shift (`x = y - amount`): `loc` becomes `loc - amount`, for every family;
- standardization (`x = mean + std * y`): `loc` becomes `mean + std * loc` and `scale` becomes `std * scale`, for every
  family, each `scipy.stats` continuous family being a location-scale family;
- upper-bound reflection about U (`x = U - y`): `loc` becomes `U - loc`, only for a family the vocabulary marks symmetric
  about its location, and no row otherwise;
- Box-Cox of exponent 0 (`x = exp(y) - shift`) on a `norm`: `lognorm` with `s` the normal scale, `loc` equal to minus the
  Box-Cox shift (0 when it has none) and `scale` the exponential of the normal location; the result is no longer
  symmetric. No row for any other exponent, or for exponent 0 on another family.

Two checks follow, both in real-space coordinates (`check_written_family`). SUPPORT: the effective support in the
transformed domain, the intersection of the chain's interval (a reflection's own cut at its upper bound left out: the
reflected sample lies at or below its bound, and a family symmetric about its location written with `loc` equal to
`U - loc` is the same law on that interval) with the fitted family's own support, is carried
through the same inverse steps endpoint by endpoint (infinite endpoints as limits, the two endpoints swapping where a
step reverses order) and must equal the written family's support, infinite bounds exactly and finite bounds to 1e-12
relative; a truncation is detected by this comparison and never by `m_out`, which rounds to 0 for an interval far in the
tails. LAW: the written distribution function equals the chain map's forward map of the accepted fit, to 1e-12 absolute,
at probe points that are the real values at fixed quantiles of the untruncated fitted family. A fit that meets a step
with no row, or fails either check, raises `LagSupportWriteError`.

Not established: that a lag sample or fit describes the lag it is named for beyond the declarations the event set
makes, or that a fit the reader's family form cannot carry should not be carried by extending that form.
"""

from __future__ import annotations

import hashlib
import json
import math
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import numpy as np
from scipy import stats

from multidriver_swg.marginal_distribution_fitting.chain_maps import BoxCox, ChainMap, Reflect, Shift, Standardize

LAG_SUPPORTS_FORMAT = "lag-supports:1"
WRITTEN_DECLARATIONS = ("peak_definition", "sign_convention", "ntr_basis", "units")
PEAK_PRESENCE_RULE = "peak_presence_rule"
REQUIRED_DECLARATIONS = (*WRITTEN_DECLARATIONS, PEAK_PRESENCE_RULE)
LAG_DECLARATIONS_TABLE = "lag_declarations"
PROBE_QUANTILES = (0.001, 0.01, 0.1, 0.5, 0.9, 0.99, 0.999)
BOUND_RELATIVE_TOLERANCE = 1e-12
BOUND_ABSOLUTE_TOLERANCE = 1e-12
LAW_TOLERANCE = 1e-12

LagKey = str | tuple[str, ...]


class LagSupportWriteError(ValueError):
    """A lag declaration table, entry or fit the writer refuses; the message names what failed, and `step` the chain step when one did."""

    def __init__(self, message: str, step: str | None = None) -> None:
        """Keep the failing step beside the message."""
        super().__init__(message)
        self.step = step


def empty_container() -> dict[str, Any]:
    """The container a selection that names no lag key writes: the versioned form with no sample and no fit."""
    return {"format": LAG_SUPPORTS_FORMAT, "samples": [], "fits": []}


def key_as_read(key: LagKey) -> str | list[str]:
    """The key in the form the selection gave it: a scalar key as text and a tuple key as an array, so the two stay two keys."""
    return list(key) if isinstance(key, tuple) else key


def read_lag_declarations(path: str | Path) -> dict[str, dict[str, dict[str, Any]]]:
    """The `lag_declarations` table of the event set at `path`, keyed by class then statistic; empty when the file or the table is absent.

    A zero-byte file is the stub's empty output and declares nothing. Raises `LagSupportWriteError` for a table that is not
    a table of tables of tables.
    """
    try:
        text = Path(path).read_text(encoding="utf-8")
    except OSError as error:
        raise LagSupportWriteError(f"event_set {str(path)!r} cannot be read: {error}") from error
    if not text:
        return {}
    try:
        document = json.loads(text)
    except json.JSONDecodeError as error:
        raise LagSupportWriteError(f"event_set {str(path)!r} cannot be read as JSON: {error}") from error
    raw = document.get(LAG_DECLARATIONS_TABLE) if isinstance(document, dict) else None
    if raw is None:
        return {}
    where = f"event_set {LAG_DECLARATIONS_TABLE!r}"
    if not isinstance(raw, dict):
        raise LagSupportWriteError(f"{where} is {raw!r}: it maps each event class to its statistics")
    table: dict[str, dict[str, dict[str, Any]]] = {}
    for event_class, statistics in raw.items():
        if not isinstance(statistics, dict):
            raise LagSupportWriteError(
                f"{where} class {event_class!r} is {statistics!r}: it maps each statistic to its declarations"
            )
        table[event_class] = {}
        for statistic, declared in statistics.items():
            if not isinstance(declared, dict):
                raise LagSupportWriteError(
                    f"{where} class {event_class!r} statistic {statistic!r} is {declared!r}: it is a table of declarations"
                )
            table[event_class][statistic] = declared
    return table


def missing_declarations(declared: Mapping[str, Any] | None) -> list[str]:
    """The declarations of `REQUIRED_DECLARATIONS` that `declared` lacks or leaves blank, in their order; all five for `None`."""
    declared = declared or {}
    return [
        name for name in REQUIRED_DECLARATIONS if not isinstance(declared.get(name), str) or not declared[name].strip()
    ]


def sample_identity(event_class: str, statistic: str, rows: Sequence[tuple[str, float]]) -> str:
    """The identity of the sample of `statistic` over the events of `event_class`: a SHA-256 of the class, the statistic and each `(event id, value)`."""
    payload = json.dumps(
        [event_class, statistic, [[identifier, value] for identifier, value in rows]], separators=(",", ":")
    )
    return "sha256:" + hashlib.sha256(payload.encode("utf-8")).hexdigest()


def written_declarations(declared: Mapping[str, Any]) -> dict[str, str]:
    """The four declarations the reader admits, copied from the event set's; the peak-presence rule is checked and not written."""
    return {name: declared[name] for name in WRITTEN_DECLARATIONS}


def sample_entry(key: LagKey, identity: str, values: Sequence[float], declared: Mapping[str, Any]) -> dict[str, Any]:
    """The `samples` entry of one lag key."""
    return {
        "key": key_as_read(key),
        "sample_identity": identity,
        "values": [float(value) for value in values],
        "declarations": written_declarations(declared),
    }


def fit_entry(
    key: LagKey,
    fit_identifier: str,
    fit_sample_identity: str,
    family: tuple[str, tuple[float, ...]],
    declared: Mapping[str, Any],
) -> dict[str, Any]:
    """The `fits` entry of one lag key: the identifier, the identity of the fit's sample, the written family and its parameters."""
    distribution, parameters = family
    return {
        "key": key_as_read(key),
        "fit_identifier": fit_identifier,
        "fit_sample_identity": fit_sample_identity,
        "distribution": distribution,
        "parameters": list(parameters),
        "declarations": written_declarations(declared),
    }


def _step_name(step: object) -> str:
    return type(step).__name__.lower()


def rewrite_family(
    chain_map: ChainMap, distribution: str, parameters: Sequence[float], symmetric: bool
) -> tuple[str, tuple[float, ...]]:
    """The real-space family and parameters that reproduce `chain_map`'s accepted fit, or `LagSupportWriteError` for a step with no row.

    `distribution` is the `scipy.stats` name of the family fitted in the transformed domain, `parameters` its shape
    parameters, location and scale in that order, and `symmetric` whether the family is symmetric about its location.
    The chain's steps are inverted in reverse order, each by its row of the table in the module docstring. This checks
    nothing about support or law: `check_written_family` does.
    """
    *shapes, loc, scale = (float(value) for value in parameters)
    for step in reversed(chain_map.chain):
        if isinstance(step, Shift):
            loc = loc - step.amount
        elif isinstance(step, Standardize):
            loc, scale = step.mean + step.std * loc, step.std * scale
        elif isinstance(step, Reflect):
            if not symmetric or not _symmetric_about_location(distribution, shapes, loc, scale):
                raise LagSupportWriteError(
                    f"the reflection has no row for the family {distribution!r}, which is not symmetric about its location",
                    _step_name(step),
                )
            loc = step.upper_bound - loc
        elif isinstance(step, BoxCox):
            if step.exponent != 0.0 or distribution != "norm":
                raise LagSupportWriteError(
                    f"the Box-Cox step of exponent {step.exponent!r} on the family {distribution!r} has no row: only "
                    "exponent 0 on a norm is a lognorm",
                    _step_name(step),
                )
            distribution, shapes, loc, scale, symmetric = "lognorm", [scale], -step.shift, math.exp(loc), False
        else:
            raise LagSupportWriteError(f"the chain step {step!r} has no row", _step_name(step))
    return distribution, (*shapes, loc, scale)


def _uncut_forward_interval(step: Any, lower: float, upper: float) -> tuple[float, float]:
    """The image of `[lower, upper]` under `step`, with a reflection's cut at its upper bound left out."""
    if isinstance(step, Reflect):
        return step.upper_bound - upper, step.upper_bound - lower
    return step.forward_interval(lower, upper)


def _symmetric_about_location(distribution: str, shapes: Sequence[float], loc: float, scale: float) -> bool:
    """Whether the family's density at its parameters is symmetric about `loc`, read at fixed offsets and not from a name."""
    frozen = getattr(stats, distribution)(*shapes, loc, scale)
    offsets = scale * np.array([0.1, 0.5, 1.0, 2.0, 3.0])
    return bool(np.allclose(frozen.pdf(loc + offsets), frozen.pdf(loc - offsets), rtol=1e-9, atol=0.0))


def _same_bound(left: float, right: float) -> bool:
    if math.isinf(left) or math.isinf(right):
        return left == right
    return math.isclose(left, right, rel_tol=BOUND_RELATIVE_TOLERANCE, abs_tol=BOUND_ABSOLUTE_TOLERANCE)


def check_written_family(
    chain_map: ChainMap, distribution: str, parameters: Sequence[float], written: tuple[str, tuple[float, ...]]
) -> None:
    """Refuse, with `LagSupportWriteError`, a written family whose real-space support or distribution function differs from the accepted fit's.

    SUPPORT: the intersection of the chain's interval with the fitted family's own support, carried through the
    inverse steps, must equal the written family's support. The chain's interval is taken WITHOUT the cut a
    reflection makes at its upper bound: a reflected sample lies at or below its bound, which the fit domain states as
    `y >= 0`, and for a family symmetric about its location the written family (location `U - loc`) is the same law on
    that interval, so the cut is no truncation of the fit. LAW: the written distribution function must equal the chain
    map's forward map at the real values of `PROBE_QUANTILES` of the untruncated fitted family, to `LAW_TOLERANCE`; a
    reflected fit with mass past its cut fails here.
    """
    fitted = getattr(stats, distribution)(*parameters)
    written_distribution = getattr(stats, written[0])(*written[1])
    family_low, family_high = (float(bound) for bound in fitted.support())
    interval = (-math.inf, math.inf)
    for step in chain_map.chain:
        interval = _uncut_forward_interval(step, *interval)
    low, high = max(interval[0], family_low), min(interval[1], family_high)
    for step in reversed(chain_map.chain):
        low, high = step.inverse_interval(low, high)
    written_low, written_high = (float(bound) for bound in written_distribution.support())
    if not (_same_bound(low, written_low) and _same_bound(high, written_high)):
        raise LagSupportWriteError(
            f"the accepted fit's real-space support [{low}, {high}] differs from the support [{written_low}, "
            f"{written_high}] of the family {written[0]!r} the reader would draw from: the fit is truncated",
            "support",
        )
    points = chain_map.from_fit_domain(fitted.ppf(np.asarray(PROBE_QUANTILES)))
    points = points[np.isfinite(points)]
    difference = float(np.max(np.abs(chain_map.forward(points) - written_distribution.cdf(points)), initial=0.0))
    if not difference <= LAW_TOLERANCE:
        raise LagSupportWriteError(
            f"the distribution function of the family {written[0]!r} differs from the accepted fit's by {difference} "
            f"at the probe points, above {LAW_TOLERANCE}",
            "law",
        )
