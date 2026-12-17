"""The statistics table: one row per evaluated candidate, with explicit nulls, one unit per column and a replay token in one text column.

`CandidateRow` is the row of one evaluated candidate and `build_table(rows, units)` assembles the wide table from them
after the emission identities are known. `read_table(frame)` parses a frame back into rows. The table is a value this
module owns; it writes no file and imports nothing of the publication system, so the receiving code is that system's.

The columns are the evaluation key (`event_type` and `candidate_index` for a stochastic candidate, `design_event_id` for a
return-level input, vector or configured entry), `emission_identity` (the slot key of an assigned candidate or the
design-event identifier of an emitted one, null for every other row), `event_form`, `arm`, the reason payload
(`candidate_outcome`, `candidate_reason`, `terminal_reason`), one `earlier_{reason}_count` per attempt reason over the
attempts before the terminal one, `rain_skip_count` and `ntr_skip_count`, and for each modelled statistic
`{statistic}__target`, `{statistic}__realized` and `{statistic}__residual`. It also carries `observed_event_dataset_id`,
`not_applicable_fields` with `not_applicable_reason` (the form that declares them), the provenance binding
(`provenance_record_id`, `provenance_record_sha256`) and `replay_token`.

`replay_token` is canonical JSON (sorted keys, no whitespace) with an integer `token_schema` and a `terminal_kind`
(`none`, `failed_driver`, `passing_driver`, `composition`, or `archive` for a decoded legacy archive row). For a split
route the token keeps two kinds of per-driver field apart: the terminal donor positions (`position` and `donor` of each
driver's search) and each driver's `cursor`, `attempts` and `skips`. It also carries the composition count `n`, the
earlier-failure tally `E` and the last-composition pair, which is provenance only. A token this module does not know the
schema of is refused by `read_table` and by `parse_token`.

Each statistic column carries `units` in the per-column attributes this module returns beside the frame, from the units
the caller states for each modelled statistic; no unit is converted.

Not established: that a row's counts and token counters satisfy the bound contract of the replay (the replay driver
checks it against the run's frozen configuration), or that a statistic's realized value is the one the gate recomputed;
the row holds what it is handed after refusing a malformed combination of fields.
"""

from __future__ import annotations

import json
import math
import numbers
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any

import pandas

from multidriver_swg.timeseries_synthesis import forms
from multidriver_swg.timeseries_synthesis.admission import UNSUPPORTED_ROLES
from multidriver_swg.timeseries_synthesis.gate import REASON_ORDER
from multidriver_swg.timeseries_synthesis.rain import RESCALING_NOT_CONVERGED
from multidriver_swg.timeseries_synthesis.tide import TIDE_POOL_EMPTY

__all__ = [
    "ADMISSIBLE_UNASSIGNED",
    "ASSIGNED",
    "ATTEMPT_REASONS",
    "CANDIDATE_REASONS",
    "EMITTED",
    "EMPTY_ATTEMPT_SEQUENCE",
    "MISSING_NTR_SOURCE",
    "NO_VALID_ATTEMPT",
    "REJECTED",
    "TERMINAL_KINDS",
    "TOKEN_SCHEMA",
    "CandidateRow",
    "CandidateTableError",
    "DriverSearch",
    "ReplayToken",
    "StatisticRecord",
    "StatisticsTable",
    "build_table",
    "canonical_text",
    "parse_token",
    "read_table",
]

TOKEN_SCHEMA = 1

ASSIGNED = "assigned"
ADMISSIBLE_UNASSIGNED = "admissible_unassigned"
EMITTED = "emitted"
REJECTED = "rejected"
_STOCHASTIC_OUTCOMES = (ASSIGNED, ADMISSIBLE_UNASSIGNED, REJECTED)
_RETURN_LEVEL_OUTCOMES = (EMITTED, REJECTED)

MISSING_NTR_SOURCE = "missing_ntr_source"
EMPTY_ATTEMPT_SEQUENCE = "empty_attempt_sequence"
NO_VALID_ATTEMPT = "no_valid_attempt"
CANDIDATE_REASONS: tuple[str, ...] = (
    UNSUPPORTED_ROLES,
    MISSING_NTR_SOURCE,
    EMPTY_ATTEMPT_SEQUENCE,
    NO_VALID_ATTEMPT,
)

# Every reason an attempt can fail for: the gate's reasons in primary order, then the two composition failures.
ATTEMPT_REASONS: tuple[str, ...] = (*REASON_ORDER, RESCALING_NOT_CONVERGED, TIDE_POOL_EMPTY)

KIND_NONE = "none"
KIND_FAILED_DRIVER = "failed_driver"
KIND_PASSING_DRIVER = "passing_driver"
KIND_COMPOSITION = "composition"
KIND_ARCHIVE = "archive"
TERMINAL_KINDS: tuple[str, ...] = (KIND_NONE, KIND_FAILED_DRIVER, KIND_PASSING_DRIVER, KIND_COMPOSITION, KIND_ARCHIVE)

_DRIVERS = ("rain", "ntr")
_SEPARATOR = "__"
_TARGET, _REALIZED, _RESIDUAL = "target", "realized", "residual"
_TOKEN_KEYS = {"token_schema", "terminal_kind", "searches", "n", "E", "last_composition", "body"}

_KEY_COLUMNS = ("event_type", "candidate_index", "design_event_id")
_IDENTITY_COLUMNS = ("emission_identity", "event_form", "arm")
_PAYLOAD_COLUMNS = ("candidate_outcome", "candidate_reason", "terminal_reason")
_COUNT_COLUMNS = tuple(f"earlier_{reason}_count" for reason in ATTEMPT_REASONS) + ("rain_skip_count", "ntr_skip_count")
_TAIL_COLUMNS = (
    "observed_event_dataset_id",
    "not_applicable_fields",
    "not_applicable_reason",
    "provenance_record_id",
    "provenance_record_sha256",
    "replay_token",
)
_INTEGER_COLUMNS = ("candidate_index", *_COUNT_COLUMNS)


class CandidateTableError(ValueError):
    """A row, token or table this module refuses; the message names the field concerned."""


def _text(value: object, field_name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise CandidateTableError(f"{field_name} is {value!r}: it is non-empty text")
    return value


def _optional_text(value: object, field_name: str) -> str | None:
    return None if value is None else _text(value, field_name)


def _count(value: object, field_name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, numbers.Integral) or value < 0:
        raise CandidateTableError(f"{field_name} is {value!r}: it is a non-negative integer")
    return int(value)


def _optional_count(value: object, field_name: str) -> int | None:
    return None if value is None else _count(value, field_name)


def _finite(value: object, field_name: str) -> float | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, numbers.Real) or not math.isfinite(value):
        raise CandidateTableError(f"{field_name} is {value!r}: it is a finite number or None")
    return float(value)


def canonical_text(value: object) -> str:
    """Return `value` as canonical JSON: sorted keys, no whitespace, no non-finite number; a value JSON cannot hold is refused."""
    try:
        return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)
    except (TypeError, ValueError) as error:
        raise CandidateTableError(f"the value {value!r} is not canonical JSON: {error}") from error


def _plain(value: object, field_name: str) -> Any:
    """Return `value` as the JSON-native structure it serialises to, so a token compares equal after a round trip."""
    try:
        return json.loads(canonical_text(value))
    except CandidateTableError as error:
        raise CandidateTableError(f"{field_name}: {error}") from None


@dataclass(frozen=True)
class DriverSearch:
    """One driver's search state of a split route: `cursor` (the last position scanned), `attempts` and `skips`, and the terminal donor.

    `position` and `donor` are the terminal donor position and identity for this driver, and are None when the driver's
    search reached no valid donor. The two kinds of field stay apart: a continuation that consumes only skips advances
    `cursor` and `skips` and leaves `position` and `donor` those of the last executed attempt.
    """

    cursor: int
    attempts: int
    skips: int
    position: int | None = None
    donor: str | int | None = None

    def __post_init__(self) -> None:
        """Refuse a counter that is not a non-negative integer, a bool or non-integer position and a blank donor identity."""
        for name in ("cursor", "attempts", "skips"):
            object.__setattr__(self, name, _count(getattr(self, name), name))
        object.__setattr__(self, "position", _optional_count(self.position, "position"))
        donor = self.donor
        if donor is not None and (
            isinstance(donor, bool) or not isinstance(donor, str | numbers.Integral) or donor == ""
        ):
            raise CandidateTableError(f"donor is {donor!r}: it is a non-empty text, an integer or None")
        if donor is not None and not isinstance(donor, str):
            object.__setattr__(self, "donor", int(donor))

    def as_mapping(self) -> dict[str, Any]:
        """The search as the mapping the token serialises."""
        return {
            "cursor": self.cursor,
            "attempts": self.attempts,
            "skips": self.skips,
            "position": self.position,
            "donor": self.donor,
        }


@dataclass(frozen=True)
class ReplayToken:
    """The replay token of a row's terminal attempt.

    `terminal_kind` is one of `TERMINAL_KINDS`. `searches` maps `rain` and `ntr` to the driver's `DriverSearch` for a split
    route and is empty otherwise. `compositions` is the composition count n, and `earlier_failures` the tally E by attempt
    reason; both are None or empty on an `archive` token, which carries no counter. `last_composition` is the last
    composition's pair, provenance only. `body` holds the rest of the token: the route name of each decision, the unit
    identities, the event form, the attempt index and the recorded outcomes. Every mapping is checked to be canonical
    JSON when the token is built.
    """

    terminal_kind: str
    searches: Mapping[str, DriverSearch] = field(default_factory=dict)
    compositions: int | None = None
    earlier_failures: Mapping[str, int] = field(default_factory=dict)
    last_composition: Mapping[str, Any] | None = None
    body: Mapping[str, Any] = field(default_factory=dict)
    token_schema: int = TOKEN_SCHEMA

    def __post_init__(self) -> None:
        """Refuse an unknown schema, kind or driver, a counter that is not a non-negative integer and a body JSON cannot hold."""
        if self.token_schema != TOKEN_SCHEMA or isinstance(self.token_schema, bool):
            raise CandidateTableError(
                f"token_schema {self.token_schema!r} is not known; the known schema is {TOKEN_SCHEMA}"
            )
        if self.terminal_kind not in TERMINAL_KINDS:
            raise CandidateTableError(f"terminal_kind {self.terminal_kind!r} is one of {list(TERMINAL_KINDS)}")
        searches = dict(_mapping(self.searches, "searches"))
        for driver, search in searches.items():
            if driver not in _DRIVERS or not isinstance(search, DriverSearch):
                raise CandidateTableError(f"searches {driver!r} is a DriverSearch of one of {list(_DRIVERS)}")
        object.__setattr__(self, "searches", searches)
        object.__setattr__(self, "compositions", _optional_count(self.compositions, "compositions"))
        failures = {
            _text(reason, "earlier_failures reason"): _count(n, f"earlier_failures[{reason!r}]")
            for reason, n in _mapping(self.earlier_failures, "E").items()
        }
        object.__setattr__(self, "earlier_failures", failures)
        last = (
            None
            if self.last_composition is None
            else _plain(dict(_mapping(self.last_composition, "last_composition")), "last_composition")
        )
        object.__setattr__(self, "last_composition", last)
        object.__setattr__(self, "body", _plain(dict(_mapping(self.body, "body")), "body"))

    def serialise(self) -> str:
        """The token as canonical JSON text."""
        return canonical_text(
            {
                "token_schema": self.token_schema,
                "terminal_kind": self.terminal_kind,
                "searches": {driver: search.as_mapping() for driver, search in self.searches.items()},
                "n": self.compositions,
                "E": self.earlier_failures,
                "last_composition": self.last_composition,
                "body": self.body,
            }
        )


def _mapping(value: object, field_name: str) -> Mapping[Any, Any]:
    if not isinstance(value, Mapping):
        raise CandidateTableError(f"{field_name} is {value!r}: it is an object")
    return value


def parse_token(text: object) -> ReplayToken:
    """Parse canonical-JSON token text into a `ReplayToken`, refusing a schema or terminal kind this module does not know and a key it does not read."""
    if not isinstance(text, str):
        raise CandidateTableError(f"a replay token is text, not {type(text).__name__}")
    try:
        raw = json.loads(text)
    except json.JSONDecodeError as error:
        raise CandidateTableError(f"the replay token is not JSON: {error}") from error
    if not isinstance(raw, dict):
        raise CandidateTableError("the replay token is a JSON object")
    schema = raw.get("token_schema")
    if isinstance(schema, bool) or schema != TOKEN_SCHEMA:
        raise CandidateTableError(f"token_schema {schema!r} is not known; the known schema is {TOKEN_SCHEMA}")
    extra = sorted(set(raw) - _TOKEN_KEYS)
    if extra:
        raise CandidateTableError(f"the replay token carries the unknown keys {extra}")
    searches = raw.get("searches") or {}
    if not isinstance(searches, dict):
        raise CandidateTableError("the replay token's searches is an object")
    try:
        parsed = {driver: DriverSearch(**fields) for driver, fields in searches.items()}
    except TypeError as error:
        raise CandidateTableError(f"the replay token's searches is malformed: {error}") from error
    return ReplayToken(
        terminal_kind=raw.get("terminal_kind"),  # pyright: ignore[reportArgumentType]
        searches=parsed,
        compositions=raw.get("n"),
        earlier_failures=raw.get("E") or {},
        last_composition=raw.get("last_composition"),
        body=raw.get("body") or {},
    )


@dataclass(frozen=True)
class StatisticRecord:
    """One modelled statistic of a row: its target and the value recomputed from the terminal attempt's final series.

    Either is None when never computed. The residual is realized minus target, and None when either is None; attained or
    failed is not published per statistic.
    """

    target: float | None = None
    realized: float | None = None

    def __post_init__(self) -> None:
        """Refuse a value that is not a finite number or None."""
        object.__setattr__(self, "target", _finite(self.target, "target"))
        object.__setattr__(self, "realized", _finite(self.realized, "realized"))

    @property
    def residual(self) -> float | None:
        """Realized minus target, or None when either was never computed."""
        if self.target is None or self.realized is None:
            return None
        return self.realized - self.target


@dataclass(frozen=True)
class CandidateRow:
    """The row of one evaluated candidate.

    The evaluation key is `(event_type, candidate_index)` for a stochastic candidate and `design_event_id` for a
    return-level one, never both and never neither. `emission_identity` is the slot key of an `assigned` row or the
    design-event identifier of an `emitted` one (equal to the evaluation key), and None for every other row. A
    `candidate_reason` is present exactly on a `rejected` row. `earlier_counts` holds the counts of earlier attempts by
    reason (every reason is held, an absent one as zero). `statistics` maps a statistic name to its target and realized value. A field the
    event form declares not applicable is named in `not_applicable_fields`, and the table records the form as the reason.
    `token` is None only for a row whose admission rejection ran no attempt.
    """

    event_form: str
    arm: str
    candidate_outcome: str
    provenance_record_id: str
    provenance_record_sha256: str
    event_type: str | None = None
    candidate_index: int | None = None
    design_event_id: str | None = None
    emission_identity: str | None = None
    candidate_reason: str | None = None
    terminal_reason: str | None = None
    earlier_counts: Mapping[str, int] = field(default_factory=dict)
    rain_skip_count: int = 0
    ntr_skip_count: int = 0
    statistics: Mapping[str, StatisticRecord] = field(default_factory=dict)
    observed_event_dataset_id: str | None = None
    not_applicable_fields: tuple[str, ...] = ()
    token: ReplayToken | None = None

    def __post_init__(self) -> None:
        """Refuse a row whose key, outcome, reason, emission identity, counts, statistics or observed-parent field disagree with the contract."""
        row = forms.form(_text(self.event_form, "event_form"))
        if self.arm not in row.published_variables:
            raise CandidateTableError(
                f"arm {self.arm!r} is not an arm of form {self.event_form!r}; its arms are {list(row.published_variables)}"
            )
        stochastic = self.design_event_id is None
        if stochastic:
            _text(self.event_type, "event_type")
            _count(self.candidate_index, "candidate_index")
        else:
            _text(self.design_event_id, "design_event_id")
            if self.event_type is not None or self.candidate_index is not None:
                raise CandidateTableError(
                    "a return-level row's key is design_event_id alone, so event_type and candidate_index are None"
                )
        allowed = _STOCHASTIC_OUTCOMES if stochastic else _RETURN_LEVEL_OUTCOMES
        if self.candidate_outcome not in allowed:
            raise CandidateTableError(
                f"candidate_outcome {self.candidate_outcome!r} is one of {list(allowed)} for a "
                f"{'stochastic' if stochastic else 'return-level'} candidate"
            )
        rejected = self.candidate_outcome == REJECTED
        if rejected != (self.candidate_reason is not None) or (
            rejected and self.candidate_reason not in CANDIDATE_REASONS
        ):
            raise CandidateTableError(
                f"candidate_reason {self.candidate_reason!r} is one of {list(CANDIDATE_REASONS)} on a rejected row and None otherwise"
            )
        emits = self.candidate_outcome in (ASSIGNED, EMITTED)
        if emits != (self.emission_identity is not None):
            raise CandidateTableError(
                f"emission_identity {self.emission_identity!r} is present on an assigned or emitted row and None on every other"
            )
        if emits:
            _text(self.emission_identity, "emission_identity")
            if self.candidate_outcome == EMITTED and self.emission_identity != self.design_event_id:
                raise CandidateTableError("an emitted row's emission identity is its design-event identifier")
        if self.terminal_reason is not None and self.terminal_reason not in ATTEMPT_REASONS:
            raise CandidateTableError(
                f"terminal_reason {self.terminal_reason!r} is one of {list(ATTEMPT_REASONS)} or None"
            )
        counts = dict.fromkeys(ATTEMPT_REASONS, 0)
        for reason, n in dict(self.earlier_counts).items():
            if reason not in ATTEMPT_REASONS:
                raise CandidateTableError(f"earlier_counts reason {reason!r} is one of {list(ATTEMPT_REASONS)}")
            counts[reason] = _count(n, f"earlier_counts[{reason!r}]")
        object.__setattr__(self, "earlier_counts", counts)
        object.__setattr__(self, "rain_skip_count", _count(self.rain_skip_count, "rain_skip_count"))
        object.__setattr__(self, "ntr_skip_count", _count(self.ntr_skip_count, "ntr_skip_count"))
        statistics = dict(self.statistics)
        for name, record in statistics.items():
            _text(name, "statistic name")
            if _SEPARATOR in name:
                raise CandidateTableError(
                    f"statistic name {name!r} holds {_SEPARATOR!r}, which separates a column's statistic from its part"
                )
            if not isinstance(record, StatisticRecord):
                raise CandidateTableError(f"statistic {name!r} is a StatisticRecord, not {type(record).__name__}")
        object.__setattr__(self, "statistics", statistics)
        _text(self.provenance_record_id, "provenance_record_id")
        _text(self.provenance_record_sha256, "provenance_record_sha256")
        _optional_text(self.observed_event_dataset_id, "observed_event_dataset_id")
        if row.observed_parent == forms.OBSERVED_PARENT_BOUND and self.observed_event_dataset_id is None:
            raise CandidateTableError(
                f"form {row.name!r} binds an observed parent, so observed_event_dataset_id is present"
            )
        if row.observed_parent == forms.OBSERVED_PARENT_NOT_APPLICABLE and self.observed_event_dataset_id is not None:
            raise CandidateTableError(
                f"form {row.name!r} binds no observed parent, so observed_event_dataset_id is None"
            )
        object.__setattr__(
            self,
            "not_applicable_fields",
            tuple(_text(name, "not_applicable_fields entry") for name in self.not_applicable_fields),
        )
        if self.token is not None and not isinstance(self.token, ReplayToken):
            raise CandidateTableError(f"token is a ReplayToken or None, not {type(self.token).__name__}")
        if self.token is None and self.candidate_reason not in (UNSUPPORTED_ROLES, MISSING_NTR_SOURCE):
            raise CandidateTableError(
                "only a row rejected at admission (unsupported_roles, missing_ntr_source) has no replay token"
            )

    @property
    def evaluation_key(self) -> str | tuple[str, int]:
        """The key unique within the run: `(event_type, candidate_index)` or the design-event identifier."""
        if self.design_event_id is not None:
            return self.design_event_id
        assert self.event_type is not None and self.candidate_index is not None
        return (self.event_type, self.candidate_index)


@dataclass(frozen=True)
class StatisticsTable:
    """The built table and its per-column attributes: a mapping from each statistic column to its one declared `units`."""

    frame: pandas.DataFrame
    column_attrs: Mapping[str, Mapping[str, str]]


def _statistic_columns(name: str) -> tuple[str, str, str]:
    return (f"{name}{_SEPARATOR}{_TARGET}", f"{name}{_SEPARATOR}{_REALIZED}", f"{name}{_SEPARATOR}{_RESIDUAL}")


def build_table(rows: Iterable[CandidateRow], units: Mapping[str, str]) -> StatisticsTable:
    """Assemble the statistics table of `rows`, one row per evaluated candidate, with `units` declaring each modelled statistic's unit.

    `units` maps each statistic name to the unit the modelled-statistic artifact declares for it; the three columns of a
    statistic carry that one unit and no unit is converted. A row whose statistics name one `units` does not is refused,
    and a statistic a row lacks is null. Two rows with the same evaluation key are refused.
    """
    rows = list(rows)
    declared = {}
    for name, unit in dict(units).items():
        _text(name, "statistic name")
        if _SEPARATOR in name:
            raise CandidateTableError(f"statistic name {name!r} holds {_SEPARATOR!r}")
        declared[name] = _text(unit, f"unit of statistic {name!r}")
    seen: set[object] = set()
    for row in rows:
        if row.evaluation_key in seen:
            raise CandidateTableError(f"the evaluation key {row.evaluation_key!r} appears on more than one row")
        seen.add(row.evaluation_key)
        unknown = sorted(set(row.statistics) - set(declared))
        if unknown:
            raise CandidateTableError(
                f"row {row.evaluation_key!r} holds the statistics {unknown}, which `units` does not declare"
            )
    statistic_columns = [column for name in declared for column in _statistic_columns(name)]
    columns: dict[str, list[Any]] = {
        name: []
        for name in (
            *_KEY_COLUMNS,
            *_IDENTITY_COLUMNS,
            *_PAYLOAD_COLUMNS,
            *_COUNT_COLUMNS,
            *statistic_columns,
            *_TAIL_COLUMNS,
        )
    }
    for row in rows:
        values: dict[str, Any] = {
            "event_type": row.event_type,
            "candidate_index": row.candidate_index,
            "design_event_id": row.design_event_id,
            "emission_identity": row.emission_identity,
            "event_form": row.event_form,
            "arm": row.arm,
            "candidate_outcome": row.candidate_outcome,
            "candidate_reason": row.candidate_reason,
            "terminal_reason": row.terminal_reason,
            "rain_skip_count": row.rain_skip_count,
            "ntr_skip_count": row.ntr_skip_count,
            "observed_event_dataset_id": row.observed_event_dataset_id,
            "not_applicable_fields": canonical_text(list(row.not_applicable_fields))
            if row.not_applicable_fields
            else None,
            "not_applicable_reason": row.event_form if row.not_applicable_fields else None,
            "provenance_record_id": row.provenance_record_id,
            "provenance_record_sha256": row.provenance_record_sha256,
            "replay_token": None if row.token is None else row.token.serialise(),
        }
        for reason in ATTEMPT_REASONS:
            values[f"earlier_{reason}_count"] = row.earlier_counts.get(reason, 0)
        for name in declared:
            record = row.statistics.get(name, StatisticRecord())
            target_column, realized_column, residual_column = _statistic_columns(name)
            values[target_column] = record.target
            values[realized_column] = record.realized
            values[residual_column] = record.residual
        for column, value in values.items():
            columns[column].append(value)
    data: dict[str, Any] = {}
    for column, values in columns.items():
        if column in _INTEGER_COLUMNS:
            data[column] = pandas.array(values, dtype="Int64")
        elif column in statistic_columns:
            data[column] = pandas.Series([math.nan if value is None else value for value in values], dtype="float64")
        else:
            data[column] = pandas.Series(values, dtype="object")
    frame = pandas.DataFrame(data)
    column_attrs = {column: {"units": declared[name]} for name in declared for column in _statistic_columns(name)}
    return StatisticsTable(frame, column_attrs)


def _value(cell: object) -> Any:
    return None if pandas.isna(cell) else cell  # pyright: ignore[reportGeneralTypeIssues]


def read_table(frame: pandas.DataFrame) -> list[CandidateRow]:
    """Parse a statistics frame back into rows, refusing a missing column, a statistic that lacks one of its three columns and a replay token of an unknown schema.

    A residual column is not read: the residual is recomputed from the target and the realized value.
    """
    required = (*_KEY_COLUMNS, *_IDENTITY_COLUMNS, *_PAYLOAD_COLUMNS, *_COUNT_COLUMNS, *_TAIL_COLUMNS)
    missing = [column for column in required if column not in frame.columns]
    if missing:
        raise CandidateTableError(f"the statistics frame lacks the columns {missing}")
    suffixes = tuple(f"{_SEPARATOR}{part}" for part in (_TARGET, _REALIZED, _RESIDUAL))
    names: list[str] = []
    for column in frame.columns:
        for suffix in suffixes:
            if column.endswith(suffix):
                name = column[: -len(suffix)]
                if name not in names:
                    names.append(name)
                break
    for name in names:
        absent = [column for column in _statistic_columns(name) if column not in frame.columns]
        if absent:
            raise CandidateTableError(f"statistic {name!r} lacks the columns {absent}")
    rows: list[CandidateRow] = []
    for record in frame.to_dict(orient="records"):
        token_text = _value(record["replay_token"])
        fields = _value(record["not_applicable_fields"])
        index = _value(record["candidate_index"])
        rows.append(
            CandidateRow(
                event_form=record["event_form"],
                arm=record["arm"],
                candidate_outcome=record["candidate_outcome"],
                provenance_record_id=record["provenance_record_id"],
                provenance_record_sha256=record["provenance_record_sha256"],
                event_type=_value(record["event_type"]),
                candidate_index=None if index is None else int(index),
                design_event_id=_value(record["design_event_id"]),
                emission_identity=_value(record["emission_identity"]),
                candidate_reason=_value(record["candidate_reason"]),
                terminal_reason=_value(record["terminal_reason"]),
                earlier_counts={reason: int(record[f"earlier_{reason}_count"]) for reason in ATTEMPT_REASONS},
                rain_skip_count=int(record["rain_skip_count"]),
                ntr_skip_count=int(record["ntr_skip_count"]),
                statistics={
                    name: StatisticRecord(
                        _value(record[_statistic_columns(name)[0]]), _value(record[_statistic_columns(name)[1]])
                    )
                    for name in names
                    if not (
                        pandas.isna(record[_statistic_columns(name)[0]])
                        and pandas.isna(record[_statistic_columns(name)[1]])
                    )
                },
                observed_event_dataset_id=_value(record["observed_event_dataset_id"]),
                not_applicable_fields=tuple(json.loads(fields)) if fields is not None else (),
                token=None if token_text is None else parse_token(token_text),
            )
        )
    return rows
