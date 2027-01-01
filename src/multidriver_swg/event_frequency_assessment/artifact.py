"""The exceedance fits a run publishes, and the assembled candidates those fits are read from.

`write` and `read` are the one writer and the one reader of `exceedance_fits.json`, the file a run's return-period fits
travel between processes in, and `assembled_candidates` reads the field `observed_record.json` carries a variable's
licensed, merged candidate events in. Every consumer obtains a fit through `read`, and none parses the file itself.

THE FILE STORES LAWS, THE COUNTS A RATE READS, AND WHAT EACH POINT FIT PUBLISHES. One entry per statistic and method
states the family, the fitted parameters and the settings the law reads: an annual-maxima law states its censoring level,
its no-value share, its year rule and its record-year count, and a peaks-over-threshold law states its threshold and its
exceedance count. One entry per bootstrap replicate states the same law as fitted on that replicate's own sample, beside
the replicate's own record-year count and, for peaks over threshold, its own exceedance count, so the replicate's rate is
that count over those years and is never taken from the point fit (decisions DR-6 and DR-7). Each entry also states the
sample the point fit was estimated on (the excesses over the threshold for a peaks-over-threshold fit), the fit's
goodness-of-fit measures, with a measure that is not finite stated as null, and its return levels: the annual-scale level
at each of `RETURN_PERIODS`, a period the law refuses left out. No interval is stored, and no replicate states a sample,
a measure or a level. A replicate whose sample cannot be fitted is stored invalid with the reason it holds none, and is
read as invalid rather than dropped, refitted or replaced.

THE IDENTIFIER IS RECOMPUTED, NOT TRUSTED. Each entry states the fit identifier its settings name, which is the digest
`fit.fit_identifier` computes over the record, the statistic, the method, the family, the estimator, the interval method and
the annual-maxima year rule. The writer refuses an entry whose stated identifier that digest does not reproduce, and the
reader recomputes it and refuses the same way, so a hand-edited file is refused by name, and two runs that fitted the same
record under the same choices read the same identifiers.

THE ASSEMBLED RECORD'S CANDIDATES ARRIVE THROUGH ONE STATED CONTRACT. `assembled_candidates` reads the field
`observed_record.json` states a variable's licensed, merged candidate events in: each event's id, its start and its end,
and its vector of statistic values, beside the floor the selection method applied or null where the method sets none
(decision DR-1). The producer is observed-record-assembly's merge and efa-fit states the field as its consumer, so a record
that states no such field, or none for a variable the caller asks for, is refused naming the field rather than read as a
record with no candidates: a fit on no candidate is no fit, and an empty set is a statement the record did not make.

THE BYTES ARE THE WRITER'S. The text is `json.dumps` with sorted keys, two-space indents and one trailing newline, and the
entries are ordered by statistic and method, so two artifacts of the same content are the same bytes whatever order the
caller's fits were handed in.
"""

from __future__ import annotations

import datetime
import hashlib
import json
import math
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from types import MappingProxyType
from typing import Any

import pandas as pd

from multidriver_swg.combined_event_identification.configuration import RAIN, SURGE
from multidriver_swg.combined_event_identification.independence import Event
from multidriver_swg.combined_event_identification.statistics import StatisticKey
from multidriver_swg.event_frequency_assessment.fit import (
    AnnualMaximaFit,
    FitError,
    FitReplicate,
    FittedStatistic,
    PeaksOverThresholdFit,
    fit_identifier,
)
from multidriver_swg.run_configuration.main_configuration import (
    AM_YEAR_RULES,
    ESTIMATORS,
    FIT_METHODS,
    INTERVAL_METHODS,
)

SCHEMA_NAME = "event-frequency-assessment.exceedance-fits"
"""The schema name the artifact states, which a reader of any other name refuses."""

SCHEMA_VERSION = 2
"""The schema version the artifact states, which a reader of any other version refuses."""

RETURN_PERIODS = (2, 5, 10, 25, 50, 100, 200, 500)
"""The return periods, in years, the artifact states each fit's annual level at."""

ASSEMBLED_CANDIDATES = "assembled_candidates"
"""The field `observed_record.json` carries a variable's assembled candidate events in (decision DR-1)."""

COVERED_DAY_CALENDAR = "covered_day_calendar"
"""The field `observed_record.json` carries the days its joint calendar covers in (decision G9): a list of ISO dates."""

RAINFALL_DAY_CALENDAR = "rainfall_day_calendar"
"""The field `observed_record.json` carries the days its rainfall calendar covers in: a list of ISO dates."""

WATER_LEVEL_DAY_CALENDAR = "water_level_day_calendar"
"""The field `observed_record.json` carries the days its water-level calendar covers in: a list of ISO dates."""

VARIABLES = (RAIN, SURGE)
"""The variables a record states candidates for, in the order a reader that names none reads them."""

_ANNUAL_MAXIMA = "annual_maxima"
_PEAKS_OVER_THRESHOLD = "peaks_over_threshold"

_DOCUMENT_FIELDS = frozenset({"schema", "record", "fits"})
_SCHEMA_FIELDS = frozenset({"name", "version"})
_FIT_FIELDS = frozenset(
    {
        "statistic",
        "method",
        "family",
        "estimator",
        "interval_method",
        "identifier",
        "min_valid_replicate_share",
        "fit",
        "replicates",
        "fitted_sample",
        "measures",
        "return_levels",
    }
)
_RETURN_LEVEL_FIELDS = frozenset({"period", "level"})
# The members one law states: an annual-maxima law the four settings its inverse reads, and a peaks-over-threshold law the
# threshold and the counts its rate is read from. A replicate's law is the same member set, so one reader reads both.
_AM_LAW_FIELDS = frozenset({"parameters", "censoring_level", "no_value_share", "year_rule", "record_years"})
_POT_LAW_FIELDS = frozenset({"parameters", "threshold", "record_years", "exceedances"})
# What an invalid replicate states instead of a law: the reason it holds none, its record-year count and, under peaks over
# threshold, its own exceedance count, which a replicate holding no fit still states (decision DR-6).
_INVALID_AM_FIELDS = frozenset({"reason", "record_years"})
_INVALID_POT_FIELDS = frozenset({"reason", "record_years", "exceedances"})
_CANDIDATE_GROUP_FIELDS = frozenset({"floor", "events"})
_CANDIDATE_FIELDS = frozenset({"event", "start", "end", "statistics"})


class ArtifactError(ValueError):
    """A fit, a record or a file this module refuses, with the file, the field or the statistic in its message."""


@dataclass(frozen=True)
class AssembledCandidate:
    """One licensed, merged candidate event: its identity, its span, and the statistic values it is measured at.

    `event_id` is the id the assembly gave the event, `start` its first instant and `end` one step past its last, and
    `statistics` maps each statistic's text form to the value the selected method measured the event at. The vector is
    the whole of what a fit needs from the candidate: a fit reads the one key of it that its statistic and duration name.
    """

    event_id: str
    start: pd.Timestamp
    end: pd.Timestamp
    statistics: Mapping[str, float]

    def __post_init__(self) -> None:
        """Refuse an unnamed event, a span no instants state, and a vector that states no statistic."""
        identifier = _text(self.event_id, "the candidate's event id")
        span = _span(self.start, self.end, f"the candidate {identifier!r}")
        vector = _vector(self.statistics, f"the candidate {identifier!r}")
        if not vector:
            raise ArtifactError(
                f"the candidate {identifier!r} states no statistic: a candidate is stated by its vector, and a fit "
                "reads one value of it"
            )
        object.__setattr__(self, "event_id", identifier)
        object.__setattr__(self, "start", span.start)
        object.__setattr__(self, "end", span.end)
        object.__setattr__(self, "statistics", MappingProxyType(vector))

    @property
    def event(self) -> Event:
        """The candidate as the event a sample is built from: its first and its last instant."""
        return Event(start=self.start, end=self.end)


@dataclass(frozen=True)
class AssembledCandidates:
    """One variable's assembled candidate events, and the floor the selection method applied to them.

    `floor` is the candidate floor the method applied in the statistic's own quantity, or `None` where the method sets
    none, and it is what an annual-maxima fit's censoring level is read from. The events are in the record's order.
    """

    variable: str
    floor: float | None
    events: tuple[AssembledCandidate, ...]

    def __post_init__(self) -> None:
        """Refuse a variable outside the two, a floor no finite number states, and a set holding another type."""
        if self.variable not in VARIABLES:
            raise ArtifactError(
                f"variable {self.variable!r} is not one of {_closed(VARIABLES)}: the record states candidates for the "
                "two modelled variables"
            )
        floor = None if self.floor is None else _number(self.floor, f"the {self.variable} candidate floor")
        events = tuple(self.events)
        for position, candidate in enumerate(events):
            if not isinstance(candidate, AssembledCandidate):
                raise ArtifactError(
                    f"candidate {position} of the {self.variable} candidates is a {type(candidate).__name__}: a "
                    "variable's candidates are AssembledCandidate values"
                )
        object.__setattr__(self, "floor", floor)
        object.__setattr__(self, "events", events)


@dataclass(frozen=True)
class ReplicateRecord:
    """One stored bootstrap replicate: the law it states, the counts its rate reads, or the reason it holds no fit.

    `years` is the replicate's own record-year count and `exceedances` its own exceedance count, present exactly for
    a peaks-over-threshold replicate, whose rate is `exceedances / years` and is therefore read from this replicate rather
    than from the point fit (decision DR-6). An annual-maxima replicate states neither a rate nor an exceedance count.
    `reason` names why a replicate holds no law, and such a replicate is counted invalid rather than replaced.
    """

    fit: AnnualMaximaFit | PeaksOverThresholdFit | None
    years: int
    exceedances: int | None = None
    reason: str | None = None

    def __post_init__(self) -> None:
        """Refuse a replicate that states neither a law nor a reason, one that states both, and counts no record states."""
        if (self.fit is None) == (self.reason is None):
            raise ArtifactError(
                "a replicate states a law or the reason it holds none, and not both: an invalid replicate is counted "
                "with its reason, and a valid one with its parameters"
            )
        object.__setattr__(self, "years", _years(self.years, "the replicate's record-year count"))
        if self.exceedances is not None:
            object.__setattr__(self, "exceedances", _count(self.exceedances, "the replicate's exceedance count"))
        if self.reason is not None:
            object.__setattr__(self, "reason", _text(self.reason, "the reason the replicate holds no fit"))

    @property
    def valid(self) -> bool:
        """Whether the replicate holds a law, which is what an interval is taken over."""
        return self.fit is not None

    def level(self, period: float) -> float:
        """The replicate's level at `period`, refused by name where the replicate holds no law.

        The refusal is the fit library's own `FitError`, because a level reader counts an unsupported replicate out of an
        interval's index set by catching that error, and a replicate read from this file is unsupported the same way.
        """
        if self.fit is None:
            raise FitError(
                f"the replicate holds no fit ({self.reason}): it states no level at a period of {period:g} years"
            )
        return self.fit.level(period)


@dataclass(frozen=True)
class FitRecord:
    """One stored fit: the law its statistic was fitted to, its replicate laws, and the identity a selection records.

    `key` is the statistic and duration and `method` the fit method; `fit` is the point law, `replicates` the
    bootstrap's laws, and `identifier` the digest of the settings the fit read, which keys the stream a later draw for
    this fit comes from. The level reader reads `level`, `replicates`, `identifier` and `min_valid_share`.
    `fitted_sample`, `measures` and `return_levels` (period in years to annual level) are what the point fit publishes for
    a reader that draws or compares it; no level computation reads them, so a record built for levels alone states none.
    A measure that is not finite reads as `None`.
    """

    key: StatisticKey
    method: str
    fit: AnnualMaximaFit | PeaksOverThresholdFit
    replicates: tuple[ReplicateRecord, ...]
    identifier: str
    estimator: str
    family: str
    min_valid_share: float
    fitted_sample: tuple[float, ...] = ()
    measures: Mapping[str, float | None] = field(default_factory=dict)
    return_levels: Mapping[int, float] = field(default_factory=dict)

    def __post_init__(self) -> None:
        """Refuse a method, a law, a replicate, a family and a share that disagree with one another."""
        if not isinstance(self.key, StatisticKey):
            raise ArtifactError(
                f"statistic {self.key!r} is a {type(self.key).__name__}: a fit is of a StatisticKey of the "
                "combined-event identification"
            )
        method = _closed_value(self.method, FIT_METHODS, f"the method of statistic {self.key}")
        expected = AnnualMaximaFit if method == _ANNUAL_MAXIMA else PeaksOverThresholdFit
        if not isinstance(self.fit, expected):
            raise ArtifactError(
                f"statistic {self.key} is fitted by {method!r} and states a {type(self.fit).__name__}: the method is "
                "the law's form"
            )
        replicates = tuple(self.replicates)
        for position, replicate in enumerate(replicates):
            if not isinstance(replicate, ReplicateRecord):
                raise ArtifactError(
                    f"replicate {position} of statistic {self.key} is a {type(replicate).__name__}: a fit's "
                    "replicates are ReplicateRecord values"
                )
            if replicate.fit is not None and not isinstance(replicate.fit, expected):
                raise ArtifactError(
                    f"replicate {position} of statistic {self.key} states a {type(replicate.fit).__name__} beside a "
                    f"{method!r} point fit: every replicate is fitted by the point fit's method"
                )
            if expected is AnnualMaximaFit and replicate.exceedances is not None:
                raise ArtifactError(
                    f"replicate {position} of statistic {self.key} states an exceedance count: an annual-maxima "
                    "replicate states no rate, so it states no count of exceedances"
                )
            if expected is PeaksOverThresholdFit and replicate.exceedances is None:
                raise ArtifactError(
                    f"replicate {position} of statistic {self.key} states no exceedance count: a peaks-over-threshold "
                    "replicate's rate is its own count over its own years"
                )
            if isinstance(replicate.fit, PeaksOverThresholdFit) and replicate.exceedances != replicate.fit.exceedances:
                raise ArtifactError(
                    f"replicate {position} of statistic {self.key} states {replicate.exceedances} exceedances beside a "
                    f"law fitted on {replicate.fit.exceedances}: the count is one quantity of the replicate"
                )
        family = _text(self.family, f"the family of statistic {self.key}")
        if self.fit.family != family:
            raise ArtifactError(
                f"statistic {self.key} states family {family!r} beside a law of family {self.fit.family!r}: the entry "
                "names the family its law was fitted with"
            )
        object.__setattr__(self, "method", method)
        object.__setattr__(self, "replicates", replicates)
        object.__setattr__(self, "identifier", _text(self.identifier, f"the fit identifier of statistic {self.key}"))
        object.__setattr__(self, "estimator", _closed_value(self.estimator, ESTIMATORS, f"the estimator of {self.key}"))
        object.__setattr__(self, "family", family)
        object.__setattr__(
            self, "min_valid_share", _share(self.min_valid_share, f"the minimum valid replicate share of {self.key}")
        )
        object.__setattr__(self, "fitted_sample", tuple(self.fitted_sample))
        object.__setattr__(self, "measures", MappingProxyType(dict(self.measures)))
        object.__setattr__(self, "return_levels", MappingProxyType(dict(self.return_levels)))

    @property
    def year_rule(self) -> str | None:
        """The annual-maxima year rule the fit read, or `None` for a law that reads none."""
        if isinstance(self.fit, AnnualMaximaFit):
            return self.fit.year_rule
        return None

    def level(self, period: float) -> float:
        """The point fit's level at `period`, on the scale this method publishes levels on."""
        return self.fit.level(period)


@dataclass(frozen=True)
class ExceedanceFits:
    """One run's exceedance fits: the record they were fitted to, and each statistic's fits by method.

    `fits` maps a statistic to its fits keyed by method, which is the shape `levels.level_maps` reads: a statistic
    fitted by both methods states both, and the selection names the one it reads.
    """

    record: str
    fits: Mapping[StatisticKey, Mapping[str, FitRecord]]

    def __post_init__(self) -> None:
        """Refuse a statistic of another type, a method outside the two, and a fit filed under another statistic."""
        if not isinstance(self.fits, Mapping):
            raise ArtifactError(
                f"the fits {self.fits!r} is a {type(self.fits).__name__}: the artifact states one entry per statistic "
                "and method"
            )
        resolved: dict[StatisticKey, Mapping[str, FitRecord]] = {}
        for key, by_method in self.fits.items():
            if not isinstance(key, StatisticKey):
                raise ArtifactError(
                    f"statistic {key!r} is a {type(key).__name__}: a fit is of a StatisticKey of the combined-event "
                    "identification"
                )
            if not isinstance(by_method, Mapping) or not by_method:
                raise ArtifactError(
                    f"statistic {key} states no fit by method: the artifact states which method fitted it and what "
                    "the law is"
                )
            stated: dict[str, FitRecord] = {}
            for method, record in by_method.items():
                name = _closed_value(method, FIT_METHODS, f"the method of statistic {key}")
                if not isinstance(record, FitRecord):
                    raise ArtifactError(
                        f"the {name!r} fit of statistic {key} is a {type(record).__name__}: a statistic's fits are "
                        "FitRecord values"
                    )
                if record.key != key or record.method != name:
                    raise ArtifactError(
                        f"statistic {key} states a fit of {record.key} by {record.method!r} under {name!r}: the entry "
                        "is filed under the statistic and method it states"
                    )
                stated[name] = record
            resolved[key] = MappingProxyType(stated)
        object.__setattr__(self, "record", _text(self.record, "the record id"))
        object.__setattr__(self, "fits", MappingProxyType(resolved))


def write(path: Path | str, *, record: str, interval_method: str, fits: Iterable[FittedStatistic]) -> None:
    """Write `fits` to `path`, refusing every entry an identifier or a law its own settings do not reproduce.

    `record` is the record id the fits were estimated on, and `interval_method` the configured interval method the
    run read every fit's replicates under: the method is a setting of the run's table rather than of a fitted
    statistic, so the caller states it once, every entry carries it, and the identifier digest covers it.
    """
    record_id = _text(record, "the record id")
    interval = _closed_value(interval_method, INTERVAL_METHODS, "the interval method")
    entries = [_fit_document(fitted, record_id, interval) for fitted in fits]
    _once(entries)
    document = {
        "schema": {"name": SCHEMA_NAME, "version": SCHEMA_VERSION},
        "record": record_id,
        "fits": sorted(entries, key=lambda entry: (entry["statistic"], entry["method"])),
    }
    Path(path).write_text(json.dumps(document, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def read(path: Path | str) -> ExceedanceFits:
    """Read the artifact at `path`, refusing a schema, a member set, a law or an identifier it does not know."""
    label = f"the artifact at {str(path)!r}"
    document = _document(path)
    if not isinstance(document, Mapping):
        raise ArtifactError(f"{label} is a {type(document).__name__}: the artifact is one JSON object")
    _fields(document, _DOCUMENT_FIELDS, label)
    schema = _mapping(document["schema"], f"the schema of {label}")
    _fields(schema, _SCHEMA_FIELDS, f"the schema of {label}")
    name = _text(schema["name"], f"the schema name of {label}")
    if name != SCHEMA_NAME:
        raise ArtifactError(f"{label} states schema {name!r}: this reader reads {SCHEMA_NAME!r} and no other")
    version = _whole(schema["version"], f"the schema version of {label}")
    if version != SCHEMA_VERSION:
        raise ArtifactError(f"{label} states schema version {version}: this reader reads version {SCHEMA_VERSION}")
    record_id = _text(document["record"], f"the record id of {label}")
    entries = document["fits"]
    if not isinstance(entries, Sequence) or isinstance(entries, str):
        raise ArtifactError(
            f"the fits of {label} is a {type(entries).__name__}: the artifact states a list of fits, one per statistic "
            "and method"
        )
    fits: dict[StatisticKey, dict[str, FitRecord]] = {}
    seen: set[tuple[StatisticKey, str]] = set()
    for position, entry in enumerate(entries):
        stated = _fit(entry, record_id, f"fit {position} of {label}")
        if (stated.key, stated.method) in seen:
            raise ArtifactError(
                f"statistic {stated.key} is fitted by {stated.method!r} twice in {label}: the artifact states one fit "
                "per statistic and method"
            )
        seen.add((stated.key, stated.method))
        fits.setdefault(stated.key, {})[stated.method] = stated
    return ExceedanceFits(record=record_id, fits={key: MappingProxyType(by) for key, by in fits.items()})


def record_id(record_path: Path | str) -> str:
    """The record id of the record at `record_path`: the sha256 of its file bytes, in hex, computed when it is read.

    The id names the exact bytes a fit was estimated on, so a record rewritten with one candidate moved is another
    record and no fit of the earlier bytes carries its id (decision G9).
    """
    try:
        return hashlib.sha256(Path(record_path).read_bytes()).hexdigest()
    except OSError as error:
        raise ArtifactError(f"the record at {str(record_path)!r} cannot be read: {error}") from error


def covered_day_calendar(record_path: Path | str) -> tuple[datetime.date, ...]:
    """The days the record at `record_path` states its joint calendar covers, in date order.

    The field is `covered_day_calendar`, a list of ISO dates (`2001-07-05`), each stated once. A record that states no such
    field, a field that is no list, an entry that is no ISO date and a day stated twice are refused naming the field: a
    record year is counted over the days the record covers, and a calendar the record does not state is no calendar a
    record year may be counted over.
    """
    return _day_calendar(record_path, COVERED_DAY_CALENDAR, "joint")


def rainfall_day_calendar(record_path: Path | str) -> tuple[datetime.date, ...]:
    """The days the record at `record_path` states its rainfall calendar covers, in date order.

    The field is `rainfall_day_calendar`, in the same list-of-ISO-dates form as `covered_day_calendar`, and is refused
    naming the field when absent or malformed.
    """
    return _day_calendar(record_path, RAINFALL_DAY_CALENDAR, "rainfall")


def water_level_day_calendar(record_path: Path | str) -> tuple[datetime.date, ...]:
    """The days the record at `record_path` states its water-level calendar covers, in date order.

    The field is `water_level_day_calendar`, in the same list-of-ISO-dates form as `covered_day_calendar`, and is refused
    naming the field when absent or malformed.
    """
    return _day_calendar(record_path, WATER_LEVEL_DAY_CALENDAR, "water-level")


def _day_calendar(record_path: Path | str, name: str, subject: str) -> tuple[datetime.date, ...]:
    """The days the named calendar field of the record at `record_path` lists, in date order."""
    label = f"the record at {str(record_path)!r}"
    document = _document(record_path)
    if not isinstance(document, Mapping):
        raise ArtifactError(f"{label} is a {type(document).__name__}: a record is one JSON object")
    field = document.get(name)
    if field is None:
        raise ArtifactError(
            f"{label} states no field {name!r}: the field lists the days its {subject} calendar covers, and record "
            "years are counted over those days"
        )
    where = f"the {name!r} field of {label}"
    if not isinstance(field, Sequence) or isinstance(field, str):
        raise ArtifactError(f"{where} is a {type(field).__name__}: it is a list of ISO dates")
    if not field:
        raise ArtifactError(f"{where} lists no day: a record covering no day has no record year")
    days: list[datetime.date] = []
    for position, entry in enumerate(field):
        entry_label = f"entry {position} of {where}"
        if not isinstance(entry, str):
            raise ArtifactError(f"{entry_label} is a {type(entry).__name__}: a covered day is the text of an ISO date")
        try:
            day = datetime.date.fromisoformat(entry)
        except ValueError as error:
            raise ArtifactError(f"{entry_label} {entry!r} is no ISO date: {error}") from error
        if day.isoformat() != entry:
            raise ArtifactError(f"{entry_label} {entry!r} is no ISO date written YYYY-MM-DD")
        days.append(day)
    if len(set(days)) != len(days):
        raise ArtifactError(f"{where} states a day twice: it lists each covered day once")
    return tuple(sorted(days))


def assembled_candidates(
    record_path: Path | str, *, variables: Iterable[str] | None = None
) -> Mapping[str, AssembledCandidates]:
    """The assembled candidate events of each requested variable, read from the record at `record_path`.

    `variables` names the variables the caller fits, and `None` reads both. A record that states no candidate
    field, or none for a requested variable, is refused naming the field: the record's own silence about a variable is
    not a statement that the variable has no candidates.
    """
    label = f"the record at {str(record_path)!r}"
    document = _document(record_path)
    if not isinstance(document, Mapping):
        raise ArtifactError(f"{label} is a {type(document).__name__}: a record is one JSON object")
    field = document.get(ASSEMBLED_CANDIDATES)
    if field is None:
        raise ArtifactError(
            f"{label} states no field {ASSEMBLED_CANDIDATES!r}: the field carries each variable's licensed, merged "
            "candidate events, and this reader reads that field and no other"
        )
    stated = _mapping(field, f"the {ASSEMBLED_CANDIDATES!r} field of {label}")
    requested = VARIABLES if variables is None else tuple(variables)
    groups: dict[str, AssembledCandidates] = {}
    for variable in requested:
        if variable not in VARIABLES:
            raise ArtifactError(
                f"variable {variable!r} is not one of {_closed(VARIABLES)}: the record states candidates for the two "
                "modelled variables"
            )
        if variable not in stated:
            raise ArtifactError(
                f"the {ASSEMBLED_CANDIDATES!r} field of {label} states no variable {variable!r}: it states "
                f"{_closed(tuple(stated))}, and a variable whose candidates are absent is not a variable with none"
            )
        groups[variable] = _candidates(variable, stated[variable], label)
    return MappingProxyType(groups)


def _candidates(variable: str, value: object, label: str) -> AssembledCandidates:
    """One variable's group: the floor the method applied and the events it licensed."""
    group_label = f"the {variable!r} candidates of {label}"
    group = _mapping(value, group_label)
    _fields(group, _CANDIDATE_GROUP_FIELDS, group_label)
    events = group["events"]
    if not isinstance(events, Sequence) or isinstance(events, str):
        raise ArtifactError(f"{group_label} is a {type(events).__name__}: a variable's candidates are a list of events")
    floor = group["floor"]
    return AssembledCandidates(
        variable=variable,
        floor=None if floor is None else _number(floor, f"the {variable} floor of {label}"),
        events=tuple(_candidate(variable, position, entry, label) for position, entry in enumerate(events)),
    )


def _candidate(variable: str, position: int, entry: object, label: str) -> AssembledCandidate:
    """One candidate event: its id, its span and its statistic vector."""
    candidate_label = f"candidate {position} of the {variable!r} candidates of {label}"
    candidate = _mapping(entry, candidate_label)
    _fields(candidate, _CANDIDATE_FIELDS, candidate_label)
    return AssembledCandidate(
        event_id=_text(candidate["event"], f"the event id of {candidate_label}"),
        start=_instant(candidate["start"], f"the start of {candidate_label}"),
        end=_instant(candidate["end"], f"the end of {candidate_label}"),
        statistics=_vector(candidate["statistics"], candidate_label),
    )


def _fit_document(fitted: FittedStatistic, record_id: str, interval_method: str) -> dict[str, Any]:
    """One fit's entry, whose identifier is checked against the digest its own settings name."""
    key = fitted.key
    if not isinstance(key, StatisticKey):
        raise ArtifactError(
            f"statistic {key!r} is a {type(key).__name__}: a fit is of a StatisticKey of the combined-event "
            "identification"
        )
    method = _closed_value(fitted.method, FIT_METHODS, f"the method of statistic {key}")
    estimator = _closed_value(fitted.estimator, ESTIMATORS, f"the estimator of statistic {key}")
    family = _text(fitted.family, f"the family of statistic {key}")
    identifier = _text(fitted.identifier, f"the fit identifier of statistic {key}")
    expected = fit_identifier(
        record_id=record_id,
        key=key,
        method=method,
        family=family,
        year_rule=fitted.fit.year_rule if isinstance(fitted.fit, AnnualMaximaFit) else None,
        estimator=estimator,
        interval_method=interval_method,
    )
    if identifier != expected:
        raise ArtifactError(
            f"the fit of statistic {key} states identifier {identifier!r} and its settings name {expected!r}: the "
            "artifact states the digest the record, the statistic and the settings produce, so a fit whose identifier "
            "was read rather than computed is refused before it is published"
        )
    return {
        "statistic": str(key),
        "method": method,
        "family": family,
        "estimator": estimator,
        "interval_method": interval_method,
        "identifier": identifier,
        "min_valid_replicate_share": _share(
            fitted.min_valid_share, f"the minimum valid replicate share of statistic {key}"
        ),
        "fit": _law_document(fitted.fit),
        "replicates": [
            _replicate_document(replicate, method, f"replicate {position} of statistic {key}")
            for position, replicate in enumerate(fitted.replicates)
        ],
        "fitted_sample": [_number(value, f"a fitted value of statistic {key}") for value in fitted.observations],
        "measures": {name: float(value) if math.isfinite(value) else None for name, value in fitted.measures.items()},
        "return_levels": _return_levels(fitted.fit),
    }


def _return_levels(fit: AnnualMaximaFit | PeaksOverThresholdFit) -> list[dict[str, Any]]:
    """The fit's annual level at each of `RETURN_PERIODS`, a period the law refuses left out."""
    levels: list[dict[str, Any]] = []
    for period in RETURN_PERIODS:
        try:
            level = fit.annual_level(period)
        except FitError:
            continue
        levels.append({"period": period, "level": float(level)})
    return levels


def _law_document(fit: AnnualMaximaFit | PeaksOverThresholdFit) -> dict[str, Any]:
    """One law's members: the annual-maxima settings its inverse reads, or the threshold and counts of its rate."""
    if isinstance(fit, AnnualMaximaFit):
        return {
            "parameters": [float(parameter) for parameter in fit.parameters],
            "censoring_level": float(fit.c0),
            "no_value_share": float(fit.p0),
            "year_rule": fit.year_rule,
            "record_years": int(fit.years),
        }
    return {
        "parameters": [float(parameter) for parameter in fit.parameters],
        "threshold": float(fit.threshold),
        "record_years": int(fit.years),
        "exceedances": int(fit.exceedances),
    }


def _replicate_document(replicate: FitReplicate, method: str, label: str) -> dict[str, Any]:
    """One replicate's members: its law, or the reason it holds none beside the counts it states."""
    if replicate.fit is not None:
        return _law_document(replicate.fit)
    document: dict[str, Any] = {
        "reason": _text(replicate.reason, f"the reason {label} holds no fit"),
        "record_years": int(replicate.years),
    }
    if method == _PEAKS_OVER_THRESHOLD:
        document["exceedances"] = _count(replicate.count, f"the exceedance count of {label}")
    return document


def _fit(entry: object, record_id: str, label: str) -> FitRecord:
    """One fit's entry, read into a record whose identifier is recomputed from its own settings."""
    stated = _mapping(entry, label)
    _fields(stated, _FIT_FIELDS, label)
    key = _key(stated["statistic"], f"the statistic of {label}")
    method = _closed_value(stated["method"], FIT_METHODS, f"the method of {label}")
    family = _text(stated["family"], f"the family of {label}")
    estimator = _closed_value(stated["estimator"], ESTIMATORS, f"the estimator of {label}")
    interval = _closed_value(stated["interval_method"], INTERVAL_METHODS, f"the interval method of {label}")
    identifier = _text(stated["identifier"], f"the identifier of {label}")
    share = _share(stated["min_valid_replicate_share"], f"the minimum valid replicate share of {label}")
    fit = _law(stated["fit"], method, family, f"the fit of {label}")
    replicates = stated["replicates"]
    if not isinstance(replicates, Sequence) or isinstance(replicates, str):
        raise ArtifactError(f"the replicates of {label} is a {type(replicates).__name__}: a fit states a list of them")
    expected = fit_identifier(
        record_id=record_id,
        key=key,
        method=method,
        family=family,
        year_rule=fit.year_rule if isinstance(fit, AnnualMaximaFit) else None,
        estimator=estimator,
        interval_method=interval,
    )
    if identifier != expected:
        raise ArtifactError(
            f"{label} states identifier {identifier!r} and its settings name {expected!r}: the entry states the digest "
            "the record, the statistic and the settings produce, and this reader recomputes it rather than trusting it"
        )
    return FitRecord(
        key=key,
        method=method,
        fit=fit,
        replicates=tuple(
            _replicate(item, method, family, f"replicate {position} of {label}")
            for position, item in enumerate(replicates)
        ),
        identifier=identifier,
        estimator=estimator,
        family=family,
        min_valid_share=share,
        fitted_sample=_fitted_sample(stated["fitted_sample"], label),
        measures=_measures(stated["measures"], label),
        return_levels=_read_return_levels(stated["return_levels"], label),
    )


def _fitted_sample(value: object, label: str) -> tuple[float, ...]:
    """The values the point fit was estimated on."""
    if not isinstance(value, Sequence) or isinstance(value, str):
        raise ArtifactError(f"the fitted sample of {label} is a {type(value).__name__}: a fit states a list of values")
    return tuple(_number(item, f"a fitted value of {label}") for item in value)


def _measures(value: object, label: str) -> dict[str, float | None]:
    """The fit's goodness-of-fit measures, null where a measure is not finite."""
    return {
        name: None if number is None else _number(number, f"the {name} measure of {label}")
        for name, number in _mapping(value, f"the measures of {label}").items()
    }


def _read_return_levels(value: object, label: str) -> dict[int, float]:
    """The fit's level per return period, refused for a period outside `RETURN_PERIODS` or stated twice."""
    if not isinstance(value, Sequence) or isinstance(value, str):
        raise ArtifactError(f"the return levels of {label} is a {type(value).__name__}: a fit states a list of them")
    levels: dict[int, float] = {}
    for position, item in enumerate(value):
        entry_label = f"return level {position} of {label}"
        entry = _mapping(item, entry_label)
        _fields(entry, _RETURN_LEVEL_FIELDS, entry_label)
        period = _whole(entry["period"], f"the period of {entry_label}")
        if period not in RETURN_PERIODS or period in levels:
            raise ArtifactError(
                f"{entry_label} states a period of {period} years: each of "
                f"{', '.join(map(str, RETURN_PERIODS))} is stated at most once"
            )
        levels[period] = _number(entry["level"], f"the level of {entry_label}")
    return levels


def _replicate(value: object, method: str, family: str, label: str) -> ReplicateRecord:
    """One replicate's entry: its law, or the reason it holds none beside its own counts."""
    stated = _mapping(value, label)
    if "reason" in stated:
        _fields(stated, _INVALID_POT_FIELDS if method == _PEAKS_OVER_THRESHOLD else _INVALID_AM_FIELDS, label)
        return ReplicateRecord(
            fit=None,
            years=_years(stated["record_years"], f"the record-year count of {label}"),
            exceedances=(
                _count(stated["exceedances"], f"the exceedance count of {label}")
                if method == _PEAKS_OVER_THRESHOLD
                else None
            ),
            reason=_text(stated["reason"], f"the reason {label} holds no fit"),
        )
    fit = _law(stated, method, family, label)
    return ReplicateRecord(
        fit=fit,
        years=fit.years,
        exceedances=fit.exceedances if isinstance(fit, PeaksOverThresholdFit) else None,
    )


def _law(value: object, method: str, family: str, label: str) -> AnnualMaximaFit | PeaksOverThresholdFit:
    """One law, built from the members its method states and refused by the fit library where they state none."""
    stated = _mapping(value, label)
    if method == _ANNUAL_MAXIMA:
        _fields(stated, _AM_LAW_FIELDS, label)
        try:
            return AnnualMaximaFit(
                family=family,
                parameters=_parameters(stated["parameters"], label),
                c0=_number(stated["censoring_level"], f"the censoring level of {label}"),
                p0=_share(stated["no_value_share"], f"the no-value share of {label}"),
                year_rule=_closed_value(stated["year_rule"], AM_YEAR_RULES, f"the year rule of {label}"),
                years=_years(stated["record_years"], f"the record-year count of {label}"),
            )
        except FitError as error:
            raise ArtifactError(f"{label} states no annual-maxima law: {error}") from error
    _fields(stated, _POT_LAW_FIELDS, label)
    try:
        return PeaksOverThresholdFit(
            family=family,
            parameters=_parameters(stated["parameters"], label),
            threshold=_number(stated["threshold"], f"the threshold of {label}"),
            years=_years(stated["record_years"], f"the record-year count of {label}"),
            exceedances=_count(stated["exceedances"], f"the exceedance count of {label}"),
        )
    except FitError as error:
        raise ArtifactError(f"{label} states no peaks-over-threshold law: {error}") from error


def _once(entries: Sequence[Mapping[str, Any]]) -> None:
    """Refuse two entries that state one statistic and method, which no fit states twice."""
    seen: set[tuple[str, str]] = set()
    for entry in entries:
        stated = (str(entry["statistic"]), str(entry["method"]))
        if stated in seen:
            raise ArtifactError(
                f"statistic {stated[0]} is fitted by {stated[1]!r} twice: the artifact states one fit per statistic "
                "and method, and two of them name two laws for one quantity"
            )
        seen.add(stated)


def _document(path: Path | str) -> Any:
    """The JSON text at `path` decoded, refused where the text is not JSON."""
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except json.JSONDecodeError as error:
        raise ArtifactError(f"{str(path)!r} is no JSON: {error}") from error


def _fields(value: Mapping[str, Any], expected: frozenset[str], label: str) -> None:
    """Refuse a member set other than `expected`, naming what is missing and what is unexpected."""
    found = frozenset(value)
    if found == expected:
        return
    missing = ", ".join(sorted(expected - found)) or "nothing"
    unexpected = ", ".join(sorted(found - expected)) or "nothing"
    raise ArtifactError(
        f"{label} states the members {_closed(tuple(sorted(found)))}: it is missing {missing} and states {unexpected} "
        f"unexpectedly, where it states exactly {_closed(tuple(sorted(expected)))}"
    )


def _mapping(value: object, label: str) -> Mapping[str, Any]:
    """`value` as a mapping of text to members, refused where it is another type."""
    if not isinstance(value, Mapping):
        raise ArtifactError(f"{label} is a {type(value).__name__}: it is one JSON object")
    return value


def _vector(value: object, label: str) -> dict[str, float]:
    """Every statistic of a candidate's vector, keyed by the canonical text of the key it states."""
    stated = _mapping(value, f"the statistic vector of {label}")
    vector: dict[str, float] = {}
    for text, number in stated.items():
        name = str(_key(text, f"a statistic of {label}"))
        if name in vector:
            raise ArtifactError(f"the statistic vector of {label} states {name!r} twice: one value per statistic")
        vector[name] = _number(number, f"the {name} value of {label}")
    return vector


def _span(start: object, end: object, label: str) -> Event:
    """The event `start` and `end` bound, refused where the fit library's own event refuses the pair."""
    try:
        return Event(
            start=_instant(start, f"the start of {label}"),
            end=_instant(end, f"the end of {label}"),
        )
    except ValueError as error:
        raise ArtifactError(f"{label} states no span: {error}") from error


def _instant(value: object, label: str) -> pd.Timestamp:
    """`value` as the naive UTC instant it states, refused where the record's own stamps could not be one."""
    if isinstance(value, pd.Timestamp):
        instant = value
    elif isinstance(value, str):
        try:
            instant = pd.Timestamp(value)
        except ValueError as error:
            raise ArtifactError(f"{label} {value!r} is no instant: {error}") from error
    else:
        raise ArtifactError(
            f"{label} {value!r} is a {type(value).__name__}: a record states a stamp as the text of one"
        )
    if pd.isna(instant):
        raise ArtifactError(f"{label} {value!r} is no instant: it states no time")
    if instant.tz is not None:
        raise ArtifactError(
            f"{label} {instant} states a timezone: a record's stamps are naive UTC, and a zoned stamp cannot be placed "
            "in a record year"
        )
    return instant


def _key(value: object, label: str) -> StatisticKey:
    """The statistic `value` states, refused by name where it states none."""
    if not isinstance(value, str):
        raise ArtifactError(f"{label} {value!r} is a {type(value).__name__}: a statistic is text such as 'peak'")
    try:
        return StatisticKey.parse(value)
    except ValueError as error:
        raise ArtifactError(f"{label} {value!r} states no statistic: {error}") from error


def _parameters(value: object, label: str) -> tuple[float, ...]:
    """A law's fitted parameters, refused where the entry states no list of them."""
    if not isinstance(value, Sequence) or isinstance(value, str) or not value:
        raise ArtifactError(f"the parameters of {label} state none: a law states the parameters it was fitted at")
    return tuple(_number(parameter, f"a parameter of {label}") for parameter in value)


def _number(value: object, label: str) -> float:
    """`value` as the finite number it states, refused where it states none."""
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise ArtifactError(f"{label} {value!r} is a {type(value).__name__}: it is a number")
    number = float(value)
    if not math.isfinite(number):
        raise ArtifactError(f"{label} {value!r} is not a finite number: a law states finite parameters and levels")
    return number


def _share(value: object, label: str) -> float:
    """`value` as the share of a whole it states, refused outside the unit interval."""
    share = _number(value, label)
    if not 0.0 <= share <= 1.0:
        raise ArtifactError(f"{label} {share!r} is outside [0, 1]: a share of the whole is a fraction of it")
    return share


def _whole(value: object, label: str) -> int:
    """`value` as the whole number it states, refused where it states none."""
    if isinstance(value, bool) or not isinstance(value, int):
        raise ArtifactError(f"{label} {value!r} is a {type(value).__name__}: it is a whole number")
    return value


def _years(value: object, label: str) -> int:
    """`value` as a positive record-year count, refused where the record it states holds no year."""
    years = _whole(value, label)
    if years <= 0:
        raise ArtifactError(f"{label} {years!r} is not a positive count: an empty record fits nothing")
    return years


def _count(value: object, label: str) -> int:
    """`value` as a whole count of events, refused where it states a negative one."""
    count = _whole(value, label)
    if count < 0:
        raise ArtifactError(f"{label} {count!r} is negative: a count of events is no negative number")
    return count


def _text(value: object, label: str) -> str:
    """`value` as the non-empty text it states, refused where it states none."""
    if not isinstance(value, str) or not value:
        raise ArtifactError(f"{label} {value!r} is a {type(value).__name__}: it is text, and states something")
    return value


def _closed_value(value: object, names: Sequence[str], label: str) -> str:
    """`value` as the member of `names` it states, refused outside the set."""
    text = _text(value, label)
    if text not in names:
        raise ArtifactError(f"{label} {text!r} is not one of {_closed(names)}")
    return text


def _closed(names: Sequence[str]) -> str:
    """`names` as one refusal states them, quoted and comma-separated."""
    return ", ".join(repr(name) for name in names)
