"""The target-indexed return-period intervals: the form registry, its bounds and its JSON document.

`INTERVAL_FORMS` is the name-to-function registry of the interval forms the run publishes. Each form is evaluated on
the stored replicates of a fit with no draw: `target_return_period` is the interval of the point fit's annual period
of a replicate's target-period level, and `target_return_level` is the interval of that level. Adding a form is one
registry entry and one test.

The bounds of every form, and of a label row's interval, are computed by `interval_bound`, the Weibull plot-position
bound the fit library already uses, extended so a supported bound that is an infinite period stays infinite instead of
becoming a difference of infinities.

`write_target_intervals` and `read_target_intervals` are the writer and reader of `univariate_target_intervals.json`.
The document holds one entry per published form, statistic, duration and target, plus the pair entry of the
univariate target-interval pair, computed in every active run whatever `interval_forms` publishes. Bounds are encoded
as a finite number with its unbounded flag false, or as `null` with its unbounded flag true, so no `Infinity` or `NaN`
token is written and the two bounds are never conflated.
"""

from __future__ import annotations

import json
import math
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType
from typing import Any

from multidriver_swg.event_frequency_assessment.fit import INTERVAL_LEVEL, FitError
from multidriver_swg.pairs import pair_side

__all__ = [
    "FORM_AVAILABLE",
    "FORM_BAND_UNAVAILABLE",
    "FORM_UNAVAILABLE",
    "INTERVAL_FORMS",
    "PAIR_ID",
    "SCHEMA_NAME",
    "SCHEMA_VERSION",
    "IntervalError",
    "TargetFormEntry",
    "active_document",
    "form_entries",
    "inactive_document",
    "interval_bound",
    "published_forms",
    "read_target_intervals",
    "target_periods",
    "target_return_level",
    "target_return_period",
    "target_return_period_interval",
    "write_target_intervals",
]

FORM_AVAILABLE = "available"
FORM_BAND_UNAVAILABLE = "band_unavailable"
FORM_UNAVAILABLE = "unavailable"

STATUS_ACTIVE = "active"
STATUS_INACTIVE = "inactive"

PAIR_ID = "event-frequency-assessment.univariate-target-interval"

SCHEMA_NAME = "event-frequency-assessment.univariate-target-intervals"
SCHEMA_VERSION = 1

_TARGET_FIELD = "target_return_periods"


class IntervalError(ValueError):
    """A target-interval request, form, target source or document this module refuses."""


@dataclass(frozen=True)
class TargetFormEntry:
    """One form's evaluation for one statistic, duration and target.

    `status` is `available` when the form's band is published, `band_unavailable` when the point value is published
    without a band because too few replicates support the form, and `unavailable` when the point fit itself refuses
    the target, with the refusal in `reason`. `value` is the point value. `valid`, `unsupported` and `invalid` count
    the replicates the form evaluated, refused and could not evaluate; `unbounded` counts the period form's infinite
    forward values and is `None` for a form that has none.
    """

    status: str
    value: float | None = None
    lower: float | None = None
    upper: float | None = None
    lower_unbounded: bool = False
    upper_unbounded: bool = False
    reason: str | None = None
    valid: int = 0
    unsupported: int = 0
    invalid: int = 0
    unbounded: int | None = None


def interval_bound(values: Sequence[float], p: float) -> float:
    """The `p` bound of `values` under the Weibull plot positions the fit library reads an interval at.

    The supported values are sorted ascending with an infinite value last. With `n` values,
    `h = clip(p (n + 1) - 1, 0, n - 1)`, `j = floor(h)` and `g = h - j`: a bound landing on an order statistic is
    `v[j]`, and one between `v[j]` and `v[j + 1]` is their linear interpolation when both are finite and `+inf` when
    either is infinite, never a difference of infinities.
    """
    if isinstance(p, bool) or not isinstance(p, int | float) or not math.isfinite(float(p)):
        raise IntervalError(f"bound share p is {p!r}: it is a finite number in [0, 1]")
    share = float(p)
    if not 0.0 <= share <= 1.0:
        raise IntervalError(f"bound share p is {share:g}: it is in [0, 1]")
    ordered: list[float] = []
    for value in values:
        if isinstance(value, bool) or not isinstance(value, int | float):
            raise IntervalError(f"interval bound value {value!r} is not a number")
        number = float(value)
        if math.isnan(number):
            raise IntervalError("interval bound value is NaN: a supported replicate states a finite or infinite value")
        ordered.append(number)
    if not ordered:
        raise IntervalError("no supported value: an interval bound is taken over at least one value")
    ordered.sort()
    count = len(ordered)
    h = share * (count + 1) - 1.0
    h = min(max(h, 0.0), float(count - 1))
    lower_index = math.floor(h)
    weight = h - lower_index
    if weight == 0.0 or lower_index >= count - 1:
        return ordered[lower_index]
    if math.isinf(ordered[lower_index]) or math.isinf(ordered[lower_index + 1]):
        return math.inf
    return ordered[lower_index] + weight * (ordered[lower_index + 1] - ordered[lower_index])


def _tail() -> float:
    return (1.0 - INTERVAL_LEVEL) / 2.0


def _banded(
    *,
    value: float,
    values: Sequence[float],
    unsupported: int,
    invalid: int,
    total: int,
    min_valid_share: float,
    unbounded: int | None,
) -> TargetFormEntry:
    """The form entry of `values` at `INTERVAL_LEVEL`, or a point-only entry when the supported share is too low."""
    valid = len(values)
    share = valid / total if total else 0.0
    if not total or not values or share < min_valid_share:
        return TargetFormEntry(
            status=FORM_BAND_UNAVAILABLE,
            value=value,
            valid=valid,
            unsupported=unsupported,
            invalid=invalid,
            unbounded=unbounded,
        )
    tail = _tail()
    lower = interval_bound(values, tail)
    upper = interval_bound(values, 1.0 - tail)
    return TargetFormEntry(
        status=FORM_AVAILABLE,
        value=value,
        lower=lower,
        upper=upper,
        lower_unbounded=math.isinf(lower),
        upper_unbounded=math.isinf(upper),
        valid=valid,
        unsupported=unsupported,
        invalid=invalid,
        unbounded=unbounded,
    )


def _unavailable(reason: str, *, unbounded: int | None) -> TargetFormEntry:
    return TargetFormEntry(status=FORM_UNAVAILABLE, reason=reason, unbounded=unbounded)


def target_return_level(record: Any, target: float) -> TargetFormEntry:
    """The `target_return_level` form: the interval of the replicate levels `x_r(target)`.

    The point value is the point fit's `annual_level(target)`. A point fit that refuses the target publishes an
    `unavailable` entry with the refusal as its reason. A replicate whose own domain refuses the target is counted
    unsupported, a replicate holding no law invalid, and the band is refused below the fit's minimum valid share.
    """
    point = record.fit
    try:
        value = point.annual_level(target)
    except FitError as error:
        return _unavailable(str(error), unbounded=None)
    values: list[float] = []
    unsupported = 0
    invalid = 0
    for replicate in record.replicates:
        if replicate.fit is None:
            invalid += 1
            continue
        try:
            values.append(replicate.fit.annual_level(target))
        except FitError:
            unsupported += 1
    return _banded(
        value=value,
        values=values,
        unsupported=unsupported,
        invalid=invalid,
        total=len(record.replicates),
        min_valid_share=record.min_valid_share,
        unbounded=None,
    )


def target_return_period(record: Any, target: float) -> TargetFormEntry:
    """The `target_return_period` form: the interval of `T_point(x_r(target))` over the valid replicates.

    Each replicate passes through its law's `annual_level(target)` and then the point fit's `annual_period` of that
    level. A step that raises `FitError` counts the replicate unsupported, a replicate holding no law invalid, and an
    infinite forward value counts the replicate `unbounded` and supported. The point value is the point fit's
    `annual_period` of its own `annual_level(target)`, which equals the target up to floating tolerance; a point fit
    that refuses the target publishes an `unavailable` entry with the refusal as its reason.
    """
    point = record.fit
    try:
        value = point.annual_period(point.annual_level(target))
    except FitError as error:
        return _unavailable(str(error), unbounded=0)
    values: list[float] = []
    unsupported = 0
    invalid = 0
    unbounded = 0
    for replicate in record.replicates:
        if replicate.fit is None:
            invalid += 1
            continue
        try:
            level = replicate.fit.annual_level(target)
            period = point.annual_period(level)
        except FitError:
            unsupported += 1
            continue
        if math.isnan(period):
            unsupported += 1
            continue
        if math.isinf(period):
            unbounded += 1
        values.append(period)
    return _banded(
        value=value,
        values=values,
        unsupported=unsupported,
        invalid=invalid,
        total=len(record.replicates),
        min_valid_share=record.min_valid_share,
        unbounded=unbounded,
    )


INTERVAL_FORMS: Mapping[str, Any] = MappingProxyType(
    {
        "target_return_period": target_return_period,
        "target_return_level": target_return_level,
    }
)
"""The registered interval forms, in the order the configuration names them."""


def target_periods(table: Any) -> tuple[float, ...]:
    """The configured target return periods of `table`, refusing a table without the field.

    The target source is read through this one function, so a later source of targets changes here without changing
    the list downstream readers evaluate.
    """
    if table is None:
        raise IntervalError(
            f"field '{_TARGET_FIELD}' is required by an active labelling row and no [event_frequency_assessment] table "
            "is present"
        )
    values = getattr(table, "target_return_periods", None)
    if values is None:
        raise IntervalError(
            f"field '{_TARGET_FIELD}' is absent: an active labelling row evaluates its target intervals at the "
            "configured return periods, and none is configured"
        )
    periods: list[float] = []
    for value in values:
        if (
            isinstance(value, bool)
            or not isinstance(value, int | float)
            or not math.isfinite(float(value))
            or value <= 0
        ):
            raise IntervalError(f"field '{_TARGET_FIELD}' holds {value!r}: every target is a positive finite number")
        periods.append(float(value))
    if not periods:
        raise IntervalError(f"field '{_TARGET_FIELD}' is empty: an active labelling row states at least one target")
    return tuple(periods)


def published_forms(table: Any) -> tuple[str, ...]:
    """The interval forms `table` publishes, refusing a name the registry does not hold."""
    names = tuple(INTERVAL_FORMS) if table is None else tuple(getattr(table, "interval_forms", ()))
    if not names:
        names = tuple(INTERVAL_FORMS)
    for name in names:
        if name not in INTERVAL_FORMS:
            raise IntervalError(
                f"interval_forms names {name!r}, which is not a registered form; the forms are {sorted(INTERVAL_FORMS)}"
            )
    return names


def _participant(participant: Any) -> tuple[str, str, Any]:
    """The statistic segment, duration segment and fit record of a selected fit or a `(statistic, duration, record)`."""
    if hasattr(participant, "statistic") and hasattr(participant, "duration"):
        record = participant.record if hasattr(participant, "record") else participant.fit
        return participant.statistic, participant.duration, record
    statistic, duration, record = participant
    return statistic, duration, record


def _entry_document(statistic: str, duration: str, form: str, target: float, entry: TargetFormEntry) -> dict[str, Any]:
    document: dict[str, Any] = {
        "form": form,
        "statistic": statistic,
        "duration": duration,
        "target": float(target),
        "status": entry.status,
    }
    if entry.status == FORM_UNAVAILABLE:
        document["reason"] = entry.reason
        return document
    document["value"] = float(entry.value) if entry.value is not None else None
    document["valid"] = entry.valid
    document["unsupported"] = entry.unsupported
    document["invalid"] = entry.invalid
    if form == "target_return_period":
        document["unbounded"] = 0 if entry.unbounded is None else entry.unbounded
    if entry.status == FORM_AVAILABLE:
        document["lower"] = None if entry.lower_unbounded else float(entry.lower)
        document["lower_unbounded"] = entry.lower_unbounded
        document["upper"] = None if entry.upper_unbounded else float(entry.upper)
        document["upper_unbounded"] = entry.upper_unbounded
    return document


def form_entries(
    participants: Iterable[Any], forms: Sequence[str], targets: Sequence[float]
) -> tuple[dict[str, Any], ...]:
    """One entry per published form, statistic, duration and target, in the order the participants and forms state."""
    participants = tuple(participants)
    entries: list[dict[str, Any]] = []
    for form in forms:
        if form not in INTERVAL_FORMS:
            raise IntervalError(f"interval form {form!r} is not registered; the forms are {sorted(INTERVAL_FORMS)}")
        function = INTERVAL_FORMS[form]
        for participant in participants:
            statistic, duration, record = _participant(participant)
            for target in targets:
                entry = function(record, float(target))
                entries.append(_entry_document(statistic, duration, form, float(target), entry))
    return tuple(entries)


@pair_side(pair="event-frequency-assessment.univariate-target-interval", side="current")
def target_return_period_interval(
    participants: Iterable[Any],
    targets: Sequence[float],
    *,
    generated: Iterable[Any] = (),
    n_synthetic_years: int | None = None,
    rain_durations: Sequence[Any] = (),
    alpha: float | None = None,
    beta: float | None = None,
    assign_dup_vals_max_return: bool | None = None,
    interval_alpha: float | None = None,
    bootstrap_samples: int | None = None,
    keyring: Any = None,
) -> tuple[dict[str, Any], ...]:
    """The current side of the univariate target-interval pair: its `target_return_period` entries.

    The pair is computed whenever the labelling row runs, whatever `interval_forms` publishes, so a run publishing
    the level form alone still holds the period comparison. The keyword-only arguments keep both sides of the pair on
    one signature and are not read by this side.
    """
    del generated, n_synthetic_years, rain_durations, alpha, beta, assign_dup_vals_max_return, interval_alpha
    del bootstrap_samples, keyring
    return form_entries(participants, ("target_return_period",), targets)


def active_document(
    participants: Iterable[Any], table: Any, *, pair: Mapping[str, Any] | None = None
) -> dict[str, Any]:
    """The active `univariate_target_intervals.json` document: the published form entries and the pair entry."""
    participants = tuple(participants)
    targets = target_periods(table)
    forms = published_forms(table)
    entries = list(form_entries(participants, forms, targets))
    if pair is None:
        pair = {
            "pair": PAIR_ID,
            "side": "current",
            "result": list(target_return_period_interval(participants, targets)),
        }
    return {
        "schema": {"name": SCHEMA_NAME, "version": SCHEMA_VERSION},
        "status": STATUS_ACTIVE,
        "forms": entries,
        "pair": dict(pair),
    }


def inactive_document(reason: str) -> dict[str, Any]:
    """The inactive `univariate_target_intervals.json` document, with the reason the row is inactive."""
    return {
        "schema": {"name": SCHEMA_NAME, "version": SCHEMA_VERSION},
        "status": STATUS_INACTIVE,
        "reason": reason,
        "forms": [],
        "pair": None,
    }


def _refuse_constant(token: str) -> float:
    raise IntervalError(f"the target-interval document holds the non-JSON constant {token!r}; no bound is written so")


def write_target_intervals(path: Path | str, document: Mapping[str, Any]) -> None:
    """Write `document` to `path` as JSON, refusing a non-finite number token."""
    text = json.dumps(document, indent=2, sort_keys=True, allow_nan=False) + "\n"
    Path(path).write_text(text, encoding="utf-8")


def read_target_intervals(path: Path | str) -> dict[str, Any]:
    """Read the target-interval document at `path`, refusing a malformed document or a non-JSON constant."""
    source = Path(path)
    try:
        text = source.read_text(encoding="utf-8")
    except OSError as error:
        raise IntervalError(f"the target-interval document {str(source)!r} cannot be read: {error}") from error
    try:
        document = json.loads(text, parse_constant=_refuse_constant)
    except (json.JSONDecodeError, IntervalError) as error:
        raise IntervalError(f"the target-interval document {str(source)!r} is not valid JSON: {error}") from error
    if not isinstance(document, dict):
        raise IntervalError(
            f"the target-interval document {str(source)!r} is a {type(document).__name__}, not an object"
        )
    schema = document.get("schema")
    if not isinstance(schema, dict) or schema.get("name") != SCHEMA_NAME or schema.get("version") != SCHEMA_VERSION:
        raise IntervalError(
            f"the target-interval document {str(source)!r} states schema {schema!r}: this reader reads "
            f"{SCHEMA_NAME!r} version {SCHEMA_VERSION}"
        )
    status = document.get("status")
    if status == STATUS_INACTIVE:
        if (
            not isinstance(document.get("reason"), str)
            or not document["reason"]
            or document.get("forms") != []
            or document.get("pair") is not None
        ):
            raise IntervalError(
                f"the inactive target-interval document {str(source)!r} states a reason, no forms and no pair"
            )
    elif status == STATUS_ACTIVE:
        if not isinstance(document.get("forms"), list) or not isinstance(document.get("pair"), dict):
            raise IntervalError(
                f"the active target-interval document {str(source)!r} states a forms list and a pair entry"
            )
    else:
        raise IntervalError(
            f"the target-interval document {str(source)!r} states status {status!r}, not {STATUS_ACTIVE!r} or "
            f"{STATUS_INACTIVE!r}"
        )
    return document
