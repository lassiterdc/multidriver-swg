"""The candidate domain of each judgement row, read once from the row's evidence records.

`CANDIDATE_READERS` holds one reader per `JUDGEMENTS` row key. A reader takes the row's evidence records, a mapping of
record name to the file that holds it, and returns, per choice-key tuple, the `Domain` of what that key can choose: the
identifiers a choice can name and, where the row accepts a number in a closed range, that range. The apply command and the
page adapters both read candidates through this table, so the candidate domain of a row is stated here and nowhere else.

Each reader reads its record through the producer's published reader where one exists: the event set through
`read_event_set`, the licence's `required_entries` list through `required_entries`, an exclusion identifier through
`configuration.read_exclusion_identifier`, and a frequency fit's statistic through `StatisticKey.parse`. A producer that
publishes no reader (the threshold sweep, the candidate-marginals record, the dependence diagnostics, the exceedance
fits' family and method, the statistic evidence) is read through the form its writer states, and a record that departs
from the form is refused naming the record and the key.

What each row's key and candidates are:

    thresholds    (variable,)                the thresholds the sweep lists for the variable under any source
    pooling       (statistic,)               `pool` or `do-not-pool`, for each statistic the licence requires a ruling of
    exclusion     (run,)                     the event identifiers any selection returned that the owner's identifier
                                             grammar accepts, and any number in [0, 100] as the percent missing
    statistics    (event class,)             the class's statistic identifiers
    marginals     (event class, statistic)   the fit identifiers of that class's statistic
    lag-supports  (event class, statistic)   the fit identifiers of each lag statistic the event set declares in its
                                             `lag_declarations` table
    dependence    (event class,)             the fit-setting keys of the class's diagnostic records
    frequency     (statistic, duration)      a family; `{method}:{family}` where the statistic is fitted by more than one
                                             method

Not established: that a published identifier is a choice the selection document accepts, which `load_selection` judges
when the staged document is checked.
"""

from __future__ import annotations

import json
import math
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path

from multidriver_swg.combined_event_identification.configuration import ConfigurationError, read_exclusion_identifier
from multidriver_swg.combined_event_identification.event_set import EventSetError, read_event_set
from multidriver_swg.combined_event_identification.statistics import StatisticKey, frequency_address
from multidriver_swg.interactive_decision_support.judgements import Judgement
from multidriver_swg.workflow.ruling_stop import REQUIRED_ENTRIES_KEY, RulingStopError, required_entries

#: The two decisions a pooling ruling can state; the ruling's `decision` field holds the chosen one.
POOLING_DECISIONS = ("pool", "do-not-pool")

#: The one choice-key value of the exclusion row, whose key names the run because a run holds one exclusions table.
RUN_CHOICE = "run"

#: The closed range of the percent-missing threshold `missing_data` accepts.
PERCENT_RANGE = (0.0, 100.0)

#: The method and family joiner of a frequency candidate whose statistic is fitted by more than one method.
FREQUENCY_JOIN = ":"

ChoiceKey = tuple[str, ...]


class CandidateError(Exception):
    """An evidence record that is absent or departs from the form its producer states, or a choice outside its domain."""


def number_text(text: str) -> str:
    """The one spelling of a number: an integral value as digits and any other as the shortest round-trip text.

    Raises `ValueError` for text that is no finite number, so `10`, `10.0` and `1e1` are one identifier.
    """
    value = float(text)
    if not math.isfinite(value):
        raise ValueError(f"{text!r} is no finite number")
    return str(int(value)) if value.is_integer() else repr(value)


def _identity(text: str) -> str:
    return text


@dataclass(frozen=True)
class Domain:
    """What one choice key can choose: named identifiers and, for the exclusion row, any number of a closed range.

    `normalize` maps a chosen text to the spelling `members` hold, so a numeric member is compared by value.
    """

    members: frozenset[str] = frozenset()
    interval: tuple[float, float] | None = None
    normalize: Callable[[str], str] = _identity

    def refusal(self, identifier: str) -> str | None:
        """Return why `identifier` is no candidate of this domain, or `None` when it is one."""
        if self.interval is not None:
            try:
                value = float(identifier)
            except ValueError:
                value = None
            if value is not None:
                low, high = self.interval
                if math.isfinite(value) and low <= value <= high:
                    return None
                return f"{identifier!r} is outside the range [{low:g}, {high:g}] a number can take here"
        try:
            spelled = self.normalize(identifier)
        except ValueError:
            return f"{identifier!r} is not a number"
        if spelled in self.members:
            return None
        return f"{identifier!r} is no candidate of the evidence"


CandidateReader = Callable[[Mapping[str, Path]], Mapping[ChoiceKey, Domain]]


def _read_json(records: Mapping[str, Path], name: str) -> object:
    path = records[name]
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError) as error:
        raise CandidateError(f"the evidence record {name!r} at {path} cannot be read: {error}") from error
    except json.JSONDecodeError as error:
        raise CandidateError(f"the evidence record {name!r} at {path} is not JSON: {error}") from error


def _mapping(value: object, name: str, where: str) -> Mapping[str, object]:
    if not isinstance(value, Mapping):
        raise CandidateError(f"the evidence record {name!r} holds {value!r} at {where}: it is an object")
    return value


def _sequence(value: object, name: str, where: str) -> list[object]:
    if not isinstance(value, list):
        raise CandidateError(f"the evidence record {name!r} holds {value!r} at {where}: it is a list")
    return value


def _text(value: object, name: str, where: str) -> str:
    if not isinstance(value, str) or not value:
        raise CandidateError(f"the evidence record {name!r} holds {value!r} at {where}: it is non-empty text")
    return value


def _thresholds(records: Mapping[str, Path]) -> Mapping[ChoiceKey, Domain]:
    name = "threshold_sweep.json"
    domains: dict[ChoiceKey, Domain] = {}
    for variable, sources in _mapping(_read_json(records, name), name, "the document").items():
        members: set[str] = set()
        for source, rows in _mapping(sources, name, variable).items():
            for position, row in enumerate(_sequence(rows, name, f"{variable}.{source}")):
                value = _mapping(row, name, f"{variable}.{source}[{position}]").get("threshold")
                if isinstance(value, bool) or not isinstance(value, int | float) or not math.isfinite(value):
                    raise CandidateError(
                        f"the evidence record {name!r} holds {value!r} at {variable}.{source}[{position}].threshold: "
                        "it is a finite number"
                    )
                members.add(number_text(repr(value)))
        domains[(variable,)] = Domain(frozenset(members), normalize=number_text)
    return domains


def _pooling(records: Mapping[str, Path]) -> Mapping[ChoiceKey, Domain]:
    name = "licence.json"
    document = _mapping(_read_json(records, name), name, "the document")
    try:
        # The licence writes its evidence beside the list, and the reader takes the list alone.
        entries = required_entries({REQUIRED_ENTRIES_KEY: document.get(REQUIRED_ENTRIES_KEY)})
    except RulingStopError as error:
        raise CandidateError(f"the evidence record {name!r} is refused by its reader: {error}") from error
    statistics = {entry.partition(".")[2] for entry in entries}
    return {(statistic,): Domain(frozenset(POOLING_DECISIONS)) for statistic in sorted(statistics)}


def _exclusion(records: Mapping[str, Path]) -> Mapping[ChoiceKey, Domain]:
    name = "event_set.json"
    try:
        section = read_event_set(records[name]).missing_data
    except EventSetError as error:
        raise CandidateError(f"the evidence record {name!r} is refused by its reader: {error}") from error
    selections = _mapping(section, name, "missing_data").get("selections")
    if selections is None:
        raise CandidateError(
            f"the evidence record {name!r} holds no missing_data.selections: the measure of every event each selection "
            "returned is what an exclusion is chosen from, and this event set was published without it"
        )
    identifiers: set[str] = set()
    for variable, events in _mapping(selections, name, "missing_data.selections").items():
        for identifier in _mapping(events, name, f"missing_data.selections.{variable}"):
            try:
                read_exclusion_identifier(identifier)
            except ConfigurationError:
                # The owner's identifier grammar refuses it, so the configuration could never name it.
                continue
            identifiers.add(identifier)
    return {(RUN_CHOICE,): Domain(frozenset(identifiers), interval=PERCENT_RANGE)}


def _statistics(records: Mapping[str, Path]) -> Mapping[ChoiceKey, Domain]:
    name = "statistic_evidence.json"
    classes = _mapping(_mapping(_read_json(records, name), name, "the document").get("classes"), name, "classes")
    domains: dict[ChoiceKey, Domain] = {}
    for event_class, body in classes.items():
        statistics = _sequence(_mapping(body, name, f"classes.{event_class}").get("statistics"), name, event_class)
        domains[(event_class,)] = Domain(
            frozenset(_text(item, name, f"classes.{event_class}.statistics") for item in statistics)
        )
    return domains


def _fit_identifiers(records: Mapping[str, Path]) -> Mapping[ChoiceKey, Domain]:
    name = "candidate_marginals.json"
    classes = _mapping(_mapping(_read_json(records, name), name, "the document").get("classes"), name, "classes")
    domains: dict[ChoiceKey, Domain] = {}
    for event_class, body in classes.items():
        by_statistic = _mapping(_mapping(body, name, event_class).get("statistics"), name, f"{event_class}.statistics")
        for statistic, record in by_statistic.items():
            candidates = _sequence(
                _mapping(record, name, f"{event_class}.{statistic}").get("candidates"),
                name,
                f"{event_class}.{statistic}.candidates",
            )
            domains[(event_class, statistic)] = Domain(
                frozenset(
                    _text(
                        _mapping(candidate, name, f"{event_class}.{statistic}.candidates").get("fit_identifier"),
                        name,
                        f"{event_class}.{statistic}.candidates.fit_identifier",
                    )
                    for candidate in candidates
                )
            )
    return domains


def _lag_fit_identifiers(records: Mapping[str, Path]) -> Mapping[ChoiceKey, Domain]:
    """The fit identifiers of the statistics the event set declares as lag statistics; none declared offers none."""
    name = "event_set.json"
    document = _mapping(_read_json(records, name), name, "the document")
    declared = _mapping(document.get("lag_declarations") or {}, name, "lag_declarations")
    return {
        (event_class, statistic): domain
        for (event_class, statistic), domain in _fit_identifiers(records).items()
        if statistic in _mapping(declared.get(event_class, {}), name, f"lag_declarations.{event_class}")
    }


def _dependence(records: Mapping[str, Path]) -> Mapping[ChoiceKey, Domain]:
    name = "dependence_diagnostics.json"
    domains: dict[ChoiceKey, Domain] = {}
    for event_class, items in _mapping(_read_json(records, name), name, "the document").items():
        domains[(event_class,)] = Domain(
            frozenset(
                _text(_mapping(item, name, event_class).get("key"), name, f"{event_class}.key")
                for item in _sequence(items, name, event_class)
            )
        )
    return domains


def frequency_choice_key(statistic: str) -> tuple[str, str] | None:
    """The frequency row's choice key `(statistic, duration)` for a fit's `statistic` text, or `None` with no duration.

    The fit row fits no statistic with no duration, so the row offers no choice for one. A text that names no statistic
    is refused with `ConfigurationError`, a `ValueError`.
    """
    key = StatisticKey.parse(statistic)
    return None if key.duration is None else frequency_address(key)


def _frequency(records: Mapping[str, Path]) -> Mapping[ChoiceKey, Domain]:
    name = "exceedance_fits.json"
    fits = _sequence(_mapping(_read_json(records, name), name, "the document").get("fits"), name, "fits")
    families: dict[ChoiceKey, dict[str, set[str]]] = {}
    for position, fit in enumerate(fits):
        entry = _mapping(fit, name, f"fits[{position}]")
        statistic = _text(entry.get("statistic"), name, f"fits[{position}].statistic")
        try:
            choice_key = frequency_choice_key(statistic)
        except ConfigurationError as error:
            raise CandidateError(f"the evidence record {name!r} holds statistic {statistic!r}: {error}") from error
        if choice_key is None:
            continue
        method = _text(entry.get("method"), name, f"fits[{position}].method")
        family = _text(entry.get("family"), name, f"fits[{position}].family")
        families.setdefault(choice_key, {}).setdefault(method, set()).add(family)
    domains: dict[ChoiceKey, Domain] = {}
    for key, by_method in families.items():
        if len(by_method) == 1:
            members = {family for fitted in by_method.values() for family in fitted}
        else:
            members = {f"{method}{FREQUENCY_JOIN}{family}" for method, fitted in by_method.items() for family in fitted}
        domains[key] = Domain(frozenset(members))
    return domains


CANDIDATE_READERS: Mapping[str, CandidateReader] = {
    "thresholds": _thresholds,
    "pooling": _pooling,
    "exclusion": _exclusion,
    "statistics": _statistics,
    "marginals": _fit_identifiers,
    "lag-supports": _lag_fit_identifiers,
    "dependence": _dependence,
    "frequency": _frequency,
}


def read_candidates(row: Judgement, records: Mapping[str, Path]) -> Mapping[ChoiceKey, Domain]:
    """Return the domains `row`'s reader finds in `records`, refusing a row whose evidence record is absent.

    `records` maps each evidence record name the row names to the file that holds it. A name with no file, or a file that
    does not exist, is refused naming the record.
    """
    for name in row.evidence_records:
        if name not in records or not records[name].is_file():
            where = f" at {records[name]}" if name in records else ""
            raise CandidateError(f"the evidence record {name!r} of the judgement {row.key!r} is absent{where}")
    return CANDIDATE_READERS[row.key](records)


__all__ = [
    "CANDIDATE_READERS",
    "FREQUENCY_JOIN",
    "PERCENT_RANGE",
    "POOLING_DECISIONS",
    "RUN_CHOICE",
    "CandidateError",
    "Domain",
    "number_text",
    "read_candidates",
]
