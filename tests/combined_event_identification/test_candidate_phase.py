"""Tests of the registry-owned candidate phase and the criterion document form of `criterion.py`.

The candidate phase returns a method's floor-gated independent events, each with its span and statistic vector, from the
series and the variable's definition alone: no level map and no calendar are read, so a run with no fits can publish the
set. The method's own final selection builds its events through the same function, so on every definition the selection's
events are a subset of the candidate phase's and, where the criterion keeps them all, equal to it. The criterion document
form writes a resolved `Pair`, `AnyOf` or `AllOf` as plain data and reads it back, so the same criterion evaluates the
same verdict on the same vector before and after.

The records and configurations are the ones the multi-duration tests of each variable build.
"""

from __future__ import annotations

import json
from typing import Any

import pandas as pd
import pytest

from multidriver_swg.combined_event_identification import (
    RAIN_METHODS,
    SURGE_METHODS,
    AllOf,
    AnyOf,
    ConfigurationError,
    MethodRegistry,
    Pair,
    StatisticKey,
    evaluate,
    register_method,
)
from multidriver_swg.combined_event_identification.criterion import (
    Candidate,
    CandidateSet,
    NoCandidatePhaseError,
    UnknownMethodError,
    read_criterion,
    write_criterion,
)
from multidriver_swg.combined_event_identification.independence import Event
from multidriver_swg.combined_event_identification.rain_selection import (
    MULTI_DURATION_RETURN_PERIOD,
    candidate_rain_events,
)
from multidriver_swg.combined_event_identification.surge_selection import candidate_surge_events
from tests.combined_event_identification import test_rain_multi_duration as rain_fixture
from tests.combined_event_identification import test_rain_selection as rain_single
from tests.combined_event_identification import test_surge_multi_duration as surge_fixture
from tests.combined_event_identification import test_surge_selection as surge_single

HOUR = pd.Timedelta(hours=1)
START = pd.Timestamp("2020-01-01 00:00")
PEAK = StatisticKey("peak")


def _trailing(duration: str) -> StatisticKey:
    """The trailing-mean statistic of `duration`."""
    return StatisticKey("trailing_mean", duration)


def _spans(candidate_set: CandidateSet) -> list[tuple[pd.Timestamp, pd.Timestamp]]:
    """The `(start, end)` of each candidate in the order the set states them."""
    return [(candidate.span.start, candidate.span.end) for candidate in candidate_set.candidates]


# --- the candidate phase of each variable, with no fits -------------------------------------------------------------


def test_the_rain_candidate_phase_returns_each_floor_gated_event_with_its_span_and_vector_and_reads_no_fits():
    """Four bursts clear the 1 mm floor and the fifth, a single 0.5 mm step, is left out; no level map or calendar is passed.

    Class: NEW CAPABILITY — killed by a candidate phase that returns every independent event (five), one that returns a
    vector read over another span, and one that needs the level maps the fits supply.
    """
    candidate_set = candidate_rain_events(rain_fixture._bursts(), rain_fixture._configuration())

    assert candidate_set.floor == rain_fixture.FLOOR
    assert _spans(candidate_set) == [
        (START + 100 * HOUR, START + 102 * HOUR),
        (START + 5000 * HOUR, START + 5001 * HOUR),
        (START + 12000 * HOUR, START + 12002 * HOUR),
        (START + 15000 * HOUR, START + 15006 * HOUR),
    ]
    vectors = [dict(candidate.vector) for candidate in candidate_set.candidates]
    assert [vector[PEAK] for vector in vectors] == [2.0, 8.0, 4.0, pytest.approx(0.8)]
    assert [vector[_trailing("1h")] for vector in vectors] == [2.0, 8.0, 4.0, pytest.approx(0.8)]
    assert vectors[1][_trailing("6h")] == pytest.approx(8.0 / 6)
    assert set(vectors[0]) == {PEAK, _trailing("1h"), _trailing("6h")}


def test_the_surge_candidate_phase_returns_each_floor_gated_event_with_its_span_and_vector_and_reads_no_fits():
    """Three surges clear the 0.5 ft floor, including the flat 0.8 ft one, and the 0.3 ft surge is left out.

    Class: NEW CAPABILITY — killed by a candidate phase that gates on a mean and drops the flat event, or one that
    returns every independent event (four).
    """
    candidate_set = candidate_surge_events(surge_fixture._surges(), surge_fixture._configuration())

    assert candidate_set.floor == surge_fixture.FLOOR
    assert _spans(candidate_set) == [
        (START + 10 * HOUR, START + 13 * HOUR),
        (START + 50 * HOUR, START + 56 * HOUR),
        (START + 90 * HOUR, START + 93 * HOUR),
    ]
    assert [candidate.vector[PEAK] for candidate in candidate_set.candidates] == [3.0, pytest.approx(0.8), 2.6]
    assert candidate_set.candidates[0].vector[_trailing("1h")] == 3.0


@pytest.mark.parametrize(
    ("separation", "expected"),
    [
        ("1h", [(START, START + HOUR), (START + 3 * HOUR, START + 4 * HOUR)]),
        ("4h", [(START, START + 4 * HOUR)]),
    ],
)
def test_the_candidate_phase_reads_the_definitions_separation_two_events_at_1h_and_one_at_4h(separation, expected):
    """Hourly [10, 0, 0, 10] holds two independent events at a one-hour separation and one at four hours.

    Class: NEW CAPABILITY — killed by a candidate phase blind to the variable definition, which returns one fixed number
    of events whatever separation the run states.
    """
    series = rain_fixture._series([10.0, 0.0, 0.0, 10.0])
    configuration = rain_fixture._configuration(rain_fixture._method_table(durations=("1h",)), separation=separation)

    assert _spans(candidate_rain_events(series, configuration)) == expected


@pytest.mark.parametrize("separation", ["1h", "4h"])
def test_the_rain_final_selection_builds_the_same_spans_as_the_candidate_phase_on_each_definition(separation):
    """A criterion every candidate reaches keeps exactly the candidate phase's events, on both separations.

    Class: NEW CAPABILITY — killed by a final selection that builds its independent events apart from the candidate
    phase, which diverges the moment a definition changes how events are bounded.
    """
    series = rain_fixture._series([10.0, 0.0, 0.0, 10.0])
    configuration = rain_fixture._configuration(rain_fixture._method_table(durations=("1h",)), separation=separation)
    levels = [rain_fixture.LevelMap({_trailing("1h"): 1.5}, "fit-a")]

    candidates = candidate_rain_events(series, configuration)
    selection = rain_fixture._select(configuration=configuration, series=series, level_maps=levels)

    assert [(start, end) for _, start, end in selection.result.events] == _spans(candidates)


def test_the_surge_final_selection_builds_the_same_spans_as_the_candidate_phase():
    """The three surges the candidate phase returns are the three the loose refit keeps, span for span.

    Class: NEW CAPABILITY — killed by a surge selection that builds its independent events apart from the candidate phase.
    """
    series = surge_fixture._surges()
    configuration = surge_fixture._configuration()

    candidates = candidate_surge_events(series, configuration)
    selection = surge_fixture._select(series, configuration=configuration)

    assert [(start, end) for _, start, end in selection.result.events] == _spans(candidates)


def test_a_strict_criterion_keeps_a_subset_of_the_candidate_phases_events_and_never_an_event_it_left_out():
    """With a strict refit only the 8 mm/h burst is kept, and it is one of the candidates; the sub-floor burst never is.

    Class: REGRESSION — killed by a refactor that offers the criterion every independent event rather than the floor-gated
    ones, which would let the 0.5 mm burst through a level it reaches.
    """
    series = rain_fixture._bursts()
    strict = [rain_fixture.LevelMap({_trailing("1h"): 5.0, _trailing("6h"): 1.5}, "fit-strict")]

    candidates = _spans(candidate_rain_events(series, rain_fixture._configuration()))
    kept = [(start, end) for _, start, end in rain_fixture._select(series=series, level_maps=strict).result.events]

    assert kept == [(START + 5000 * HOUR, START + 5001 * HOUR)]
    assert set(kept) <= set(candidates)
    assert (START + 20000 * HOUR, START + 20001 * HOUR) not in candidates


def test_the_candidate_phase_refuses_a_method_with_no_candidate_callable_naming_it():
    """`single_duration` and `peak_threshold` select directly from the record and state no candidate phase.

    Class: NEW CAPABILITY — killed by a candidate entry that falls back to the final selection for a method that has none.
    """
    with pytest.raises(NoCandidatePhaseError, match="single_duration"):
        candidate_rain_events(rain_fixture._bursts(), rain_single._configuration())

    surge = surge_single._named("peak_threshold", {"peak_threshold": surge_single._peak_threshold_table()})
    with pytest.raises(NoCandidatePhaseError, match="peak_threshold"):
        candidate_surge_events(surge_fixture._surges(), surge)

    assert RAIN_METHODS.candidates("single_duration") is None
    assert SURGE_METHODS.candidates("annual_rate") is None
    assert RAIN_METHODS.candidates(MULTI_DURATION_RETURN_PERIOD) is not None
    assert SURGE_METHODS.candidates(MULTI_DURATION_RETURN_PERIOD) is not None


def test_a_duration_of_part_a_step_is_refused_by_the_candidate_phase_before_a_candidate_is_built():
    """A 90-minute duration on an hourly record is refused as the final selection refuses it.

    Class: REGRESSION — killed by a candidate entry that skips the whole-steps check the selection entries make.
    """
    configuration = rain_fixture._configuration(rain_fixture._method_table(durations=("1h", "90min")))

    with pytest.raises(ValueError, match="90min"):
        candidate_rain_events(rain_fixture._bursts(), configuration)


def test_an_entry_point_refuses_a_configuration_that_is_not_an_event_definition_configuration():
    """Both entries state the type they read rather than failing on a missing attribute.

    Class: NEW CAPABILITY — killed by an entry that lets an `AttributeError` escape for a wrong argument.
    """
    with pytest.raises(ValueError, match="event-definition configuration"):
        candidate_rain_events(rain_fixture._bursts(), {"rain": {}})  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="event-definition configuration"):
        candidate_surge_events(surge_fixture._surges(), {"surge": {}})  # type: ignore[arg-type]


# --- the registry statement and the candidate value types -------------------------------------------------------------


def test_a_registration_states_its_candidate_callable_and_a_method_stating_none_reads_back_none():
    """The registry hands back the callable it was registered with, `None` where none was, and refuses one not callable.

    Class: NEW CAPABILITY — killed by a registry that drops the statement or swaps the callable with another entry's.
    """
    registry = MethodRegistry()

    def candidates(series: object, definition: object, parameters: object) -> CandidateSet:
        return CandidateSet((), 1.0)

    register_method(registry, name="with", parameters=dict, statistics=lambda parameters: (), candidates=candidates)(
        lambda: 1
    )
    register_method(registry, name="without", parameters=dict, statistics=lambda parameters: ())(lambda: 2)

    assert registry.candidates("with") is candidates
    assert registry.candidates("without") is None
    with pytest.raises(UnknownMethodError):
        registry.candidates("absent")
    with pytest.raises(ValueError, match="candidates"):
        register_method(registry, name="bad", parameters=dict, statistics=lambda parameters: (), candidates="nope")  # type: ignore[arg-type]


def test_a_candidate_copies_its_vector_and_refuses_what_it_cannot_publish():
    """The vector is read-only and a later change to the dict passed in does not reach it; malformed values are refused.

    Class: NEW CAPABILITY — killed by a candidate that keeps the caller's mutable dict, and by one that publishes a
    boolean, a text value or a key that is no `StatisticKey`.
    """
    span = Event(START, START + HOUR)
    given: dict[StatisticKey, float | None] = {PEAK: 2, _trailing("1h"): None}
    candidate = Candidate(span, given)
    given[PEAK] = 99.0

    assert candidate.vector[PEAK] == 2.0
    assert isinstance(candidate.vector[PEAK], float)
    assert candidate.vector[_trailing("1h")] is None
    with pytest.raises(TypeError):
        candidate.vector[PEAK] = 1.0  # type: ignore[index]
    with pytest.raises(ValueError, match="span"):
        Candidate((START, START + HOUR), {})  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="statistic"):
        Candidate(span, {"peak": 1.0})  # type: ignore[dict-item]
    with pytest.raises(ValueError, match="value"):
        Candidate(span, {PEAK: True})
    with pytest.raises(ValueError, match="value"):
        Candidate(span, {PEAK: "2.0"})  # type: ignore[dict-item]


def test_a_candidate_set_copies_its_candidates_and_refuses_a_floor_no_positive_number_states():
    """A list the caller later edits cannot change a published set; a zero, negative or non-numeric floor is refused.

    Class: NEW CAPABILITY — killed by a set that stores the caller's list, and by one that accepts a floor of zero.
    """
    candidate = Candidate(Event(START, START + HOUR), {PEAK: 2.0})
    given = [candidate]
    candidate_set = CandidateSet(given, 1.0)  # type: ignore[arg-type]
    given.append(candidate)

    assert candidate_set.candidates == (candidate,)
    for floor in (0.0, -1.0, float("nan")):
        with pytest.raises(ConfigurationError):
            CandidateSet((candidate,), floor)
    with pytest.raises(ValueError, match="Candidate"):
        CandidateSet((object(),), 1.0)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="candidate"):
        CandidateSet("abc", 1.0)  # type: ignore[arg-type]


# --- the criterion document form --------------------------------------------------------------------------------------


def _criterion() -> AnyOf:
    """A nested criterion with every node kind, a one-step pair and a long duration among them."""
    return AnyOf(
        (
            Pair(_trailing("1h"), 3.5, "fitted"),
            AllOf((Pair(_trailing("24h"), 1.25, "configured"), Pair(PEAK, 2.0, "fitted"))),
        )
    )


_VECTORS: list[dict[StatisticKey, float | None]] = [
    {},
    {_trailing("1h"): 3.5},
    {_trailing("1h"): 3.4, _trailing("24h"): 1.25, PEAK: 2.0},
    {_trailing("1h"): 3.4, _trailing("24h"): 1.25, PEAK: 1.9},
    {_trailing("1h"): None, _trailing("24h"): 9.0, PEAK: None},
    {_trailing("1h"): 3.4, _trailing("24h"): 9.0, PEAK: 9.0},
]


def test_a_criterion_written_and_read_evaluates_the_same_verdict_on_each_fixed_vector():
    """The document read back, directly and through JSON text, is the criterion written and states the same verdicts.

    Class: NEW CAPABILITY — killed by a codec that loses a duration, a source or a node's member order, which changes a
    verdict on one of the vectors above.
    """
    criterion = _criterion()
    document = write_criterion(criterion)

    assert read_criterion(document) == criterion
    assert read_criterion(json.loads(json.dumps(document))) == criterion
    for vector in _VECTORS:
        assert evaluate(read_criterion(json.loads(json.dumps(document))), vector) == evaluate(criterion, vector)
    assert [evaluate(criterion, vector).selected for vector in _VECTORS] == [False, True, True, False, False, True]


def test_the_criterion_document_is_plain_data_and_states_each_field_of_a_pair_and_a_branch():
    """A pair states its statistic name, duration text or `None`, threshold and source; a branch its node and members.

    Class: NEW CAPABILITY — killed by a document that carries a `StatisticKey` or a `Timedelta`, which JSON refuses.
    """
    document = write_criterion(_criterion())

    assert document == {
        "node": "any_of",
        "members": [
            {"node": "pair", "statistic": "trailing_mean", "duration": "1h", "threshold": 3.5, "source": "fitted"},
            {
                "node": "all_of",
                "members": [
                    {
                        "node": "pair",
                        "statistic": "trailing_mean",
                        "duration": "24h",
                        "threshold": 1.25,
                        "source": "configured",
                    },
                    {"node": "pair", "statistic": "peak", "duration": None, "threshold": 2.0, "source": "fitted"},
                ],
            },
        ],
    }
    assert write_criterion(Pair(PEAK, 2.0, "fitted"))["duration"] is None


_MISSING = object()


def _broken(path: tuple[object, ...], value: object) -> dict[str, Any]:
    """The criterion document of `_criterion` with the value at `path` replaced by `value` (`_MISSING` deletes it)."""
    document: Any = write_criterion(_criterion())
    cursor = document
    for step in path[:-1]:
        cursor = cursor[step]
    if value is _MISSING:
        del cursor[path[-1]]
    else:
        cursor[path[-1]] = value
    return document


@pytest.mark.parametrize(
    ("path", "value", "named"),
    [
        (("node",), _MISSING, "criterion.node"),
        (("node",), "none_of", "criterion.node"),
        (("members",), _MISSING, "criterion.members"),
        (("members",), [], "criterion.members"),
        (("members",), "pair", "criterion.members"),
        (("extra",), 1, "criterion.extra"),
        (("members", 0, "threshold"), _MISSING, "criterion.members[0].threshold"),
        (("members", 0, "threshold"), "3.5", "criterion.members[0].threshold"),
        (("members", 0, "threshold"), float("nan"), "criterion.members[0].threshold"),
        (("members", 0, "source"), _MISSING, "criterion.members[0].source"),
        (("members", 0, "duration"), None, "criterion.members[0].duration"),
        (("members", 0, "duration"), 24, "criterion.members[0].duration"),
        (("members", 0, "statistic"), "median", "criterion.members[0].statistic"),
        (("members", 0, "colour"), "red", "criterion.members[0].colour"),
        (("members", 1, "members", 1, "duration"), "1h", "criterion.members[1].members[1].duration"),
        (("members", 1, "members", 0), "pair", "criterion.members[1].members[0]"),
    ],
)
def test_a_criterion_document_with_a_missing_unknown_or_malformed_field_is_refused_naming_the_fields_path(
    path, value, named
):
    """Every refusal names the dotted path of the field at fault, down through nested branches.

    Class: NEW CAPABILITY — killed by a reader that defaults a missing field, ignores an extra one, or names a parent
    path for a child's fault.
    """
    with pytest.raises(ConfigurationError, match=named.replace("[", r"\[").replace("]", r"\]")):
        read_criterion(_broken(path, value))


def test_a_criterion_document_that_is_no_mapping_is_refused_and_the_writer_refuses_what_is_no_criterion():
    """A text document, a `None` and a bare statistic are each refused by name of their type.

    Class: NEW CAPABILITY — killed by a codec that lets an `AttributeError` or a `KeyError` escape.
    """
    with pytest.raises(ConfigurationError, match="str"):
        read_criterion("pair")
    with pytest.raises(ConfigurationError, match="NoneType"):
        read_criterion(None)
    with pytest.raises(ConfigurationError, match="Pair, an AnyOf or an AllOf"):
        write_criterion(PEAK)  # type: ignore[arg-type]
    with pytest.raises(ConfigurationError, match="selected_events.rain.criterion.members"):
        read_criterion({"node": "any_of", "members": [None]}, path="selected_events.rain.criterion")
