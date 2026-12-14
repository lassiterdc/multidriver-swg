"""One method registered from outside the selection modules, selecting through both variables' entry points.

The property this file proves is the extension point the two selection modules promise: a method whose parameters, its
statistics and its resolved criterion are its own, registered with `register_method` in `RAIN_METHODS` and in
`SURGE_METHODS` from a module neither selection module imports, selects through `select_rain_events` and
`select_surge_events` with no selection module edited. The registered criterion is an `all_of` node over two statistics,
so an event reaching one of the two thresholds only is not selected, and an event whose second statistic is undefined is
not selected and leaves that pair unevaluated.

The registries are filled at import and state no removal, so the fixture that registers this method removes exactly the
name it added when the test ends: a registry left holding a test's method would make a later test's census of the
registry's names a statement about this file rather than about the module that registers it.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import pandas as pd
import pytest

from multidriver_swg import dispatch
from multidriver_swg.combined_event_identification import (
    RAIN_METHODS,
    SURGE_METHODS,
    AllOf,
    ConfigurationError,
    EventDefinitionConfiguration,
    Pair,
    StatisticKey,
    UnknownMethodError,
    evaluate,
    read_configuration,
    register_method,
    select_rain_events,
    select_surge_events,
)
from multidriver_swg.combined_event_identification.criterion import CONFIGURED
from multidriver_swg.combined_event_identification.pairing import COMBINATION_RULES
from tests.combined_event_identification.test_configuration import COMMENSURABILITY_ROUTES, COMMENSURABILITY_TABLE

HOUR = pd.Timedelta(hours=1)
START = pd.Timestamp("2020-01-01 00:00")

# The name this file's method answers to, which no module of the package registers.
METHOD = "two_statistic_all_of"
PARAMETERS = "parameters"

# The two statistics the method declares: a two-hour mean of the event's span and a six-hour trailing mean, both of which
# each variable's statistics reader computes.
WINDOW_KEY = StatisticKey("window_mean", "2h")
TRAILING_KEY = StatisticKey("trailing_mean", "6h")
PEAK_KEY = StatisticKey("peak")

# The thresholds the method resolves to. The window's is reached by every event below and the trailing mean's by the
# six-step one alone, so an event reaching one of the two only is not selected.
WINDOW_LEVEL = 1.5
TRAILING_LEVEL = 1.0


@dataclass(frozen=True)
class TwoStatisticParameters:
    """This method's parameters: one threshold per statistic, with no default for either.

    The type is this module's and not the package's, which is what the extension point promises: a method registered from
    outside declares its own parameter table, and `read_configuration` reads that table through the `read` class method
    the type states, in the place a method of the package states the same thing.
    """

    window_level: float
    trailing_level: float

    @classmethod
    def read(cls, table: Any, *, path: str) -> TwoStatisticParameters:
        """Read the method's table into these parameters, refusing a key it does not name and one it leaves unset."""
        closed = ("trailing_level", "window_level")
        for key in table:
            if key not in closed:
                raise ConfigurationError(
                    f"key {f'{path}.{key}'!r} is outside this method's table ({', '.join(closed)}): a key the method "
                    "reads nothing of is a setting its writer believes is live"
                )
        for key in closed:
            if key not in table:
                raise ConfigurationError(f"key {f'{path}.{key}'!r} is absent: neither threshold has a default")
        return cls(window_level=float(table["window_level"]), trailing_level=float(table["trailing_level"]))


def _statistics(parameters: object) -> tuple[StatisticKey, ...]:
    """The statistics this method declares, which the entry point computes beside `peak`."""
    del parameters
    return (WINDOW_KEY, TRAILING_KEY)


def _criterion(
    candidates: object,
    vectors: dict[object, dict[StatisticKey, float | None]],
    *,
    parameters: object,
) -> AllOf:
    """The criterion this method resolves to: both statistics' thresholds, read together under `all_of`.

    The vectors the entry hands in are recorded so a test can read exactly which statistics the method was given: the
    method declares two and the entry adds `peak`, and a third key would be a statistic the registration never named.
    """
    del candidates
    seen = _SEEN[-1]
    seen.extend(vectors.values())
    if not isinstance(parameters, TwoStatisticParameters):
        raise ValueError(f"parameters {parameters!r} are not this method's table")
    return AllOf(
        (
            Pair(WINDOW_KEY, parameters.window_level, CONFIGURED),
            Pair(TRAILING_KEY, parameters.trailing_level, CONFIGURED),
        )
    )


# The vectors every call of `_criterion` was handed, one list per registration in flight.
_SEEN: list[list[dict[StatisticKey, float | None]]] = []


def _register(seen: list[dict[StatisticKey, float | None]]) -> None:
    """Register this module's method in each variable's registry, recording the vectors it is called with in `seen`."""
    _SEEN.append(seen)
    for registry in (RAIN_METHODS, SURGE_METHODS):
        decorator = register_method(
            registry,
            name=METHOD,
            parameters=TwoStatisticParameters,
            statistics=_statistics,
            inputs=(PARAMETERS,),
        )
        decorator(_criterion)


def _unregister() -> None:
    """Remove this module's method from both registries, and its recorded vectors from the call record.

    A registry is a mapping filled at import and it states no removal, so the one name this file added is taken out of the
    mapping it was added to; nothing else in either registry is touched.
    """
    for registry in (RAIN_METHODS, SURGE_METHODS):
        registry._methods.pop(METHOD, None)
    if _SEEN:
        _SEEN.pop()


@pytest.fixture()
def registered() -> list[dict[StatisticKey, float | None]]:
    """This module's method registered in both registries for one test, and removed however the test ends."""
    seen: list[dict[StatisticKey, float | None]] = []
    _register(seen)
    try:
        yield seen
    finally:
        _unregister()


def _values() -> list[float | None]:
    """A ten-day hourly record holding three separate runs of active steps, one of them beside a missing step.

    The first run is six steps long, so both statistics reach their thresholds; the second is two steps long, so its
    two-hour mean reaches its threshold and its six-hour trailing mean does not; the third is two steps long with a
    missing step two hours before it, which the six-hour trailing window of its last step holds and the two-hour window
    of its own span does not.
    """
    values: list[float | None] = [0.0] * 240
    for hour in range(10, 16):
        values[hour] = 2.0
    values[50], values[51] = 2.0, 2.0
    values[90] = None
    values[92], values[93] = 2.0, 2.0
    return values


def _series() -> pd.Series:
    """The record `_values` states, in the units each variable's adaptor delivers: an hourly index, feet or mm per hour."""
    index = pd.date_range(START, periods=240, freq=HOUR, name="date_time")
    return pd.Series(_values(), index=index, name="value")


def _method_table() -> dict[str, Any]:
    """This method's table, as the run states it."""
    return {"window_level": WINDOW_LEVEL, "trailing_level": TRAILING_LEVEL}


def _variable_table(missing_step: str) -> dict[str, Any]:
    """A variable's table naming this file's method, with the missing-step treatment the variable is read under."""
    return {
        "separation": "12h",
        "inactive_level": 0.0,
        "long_event": {"treatment": "none"},
        "missing_step": missing_step,
        "method": METHOD,
        "methods": {METHOD: _method_table()},
    }


def _configuration(name: str = METHOD) -> EventDefinitionConfiguration:
    """A complete configuration naming `name` for both variables, read against the two real registries."""
    rain = _variable_table("legacy")
    surge = _variable_table("inactive")
    rain["method"] = name
    surge["method"] = name
    document: dict[str, Any] = {"rain": rain, "surge": surge}
    return read_configuration(
        {"combination": {"rule": "time_step_overlap"}, "commensurability": COMMENSURABILITY_TABLE, **document},
        rain_methods=RAIN_METHODS,
        surge_methods=SURGE_METHODS,
        combination_rules=COMBINATION_RULES,
        **COMMENSURABILITY_ROUTES,
    )


def _kept_identifiers(selection: Any) -> list[str]:
    """The identifiers a selection kept, in its own order."""
    return [identifier for identifier, _, _ in selection.result.events]


def test_a_method_named_before_this_module_registers_it_is_refused():
    """A configuration naming the method is refused while no module registers it, rather than run under another method.

    Class: NEW CAPABILITY — killed by a reader that accepts a name it cannot resolve or falls back to a registered method;
    a second correct implementation that looks the name up in the registry and refuses an absent one passes.
    """
    assert METHOD not in RAIN_METHODS.names()
    assert METHOD not in SURGE_METHODS.names()
    with pytest.raises(UnknownMethodError) as refusal:
        _configuration()
    assert METHOD in str(refusal.value)


def test_a_method_registered_from_this_module_selects_through_both_entry_points(
    registered: list[dict[StatisticKey, float | None]],
):
    """One registration serves both variables: the six-step event is selected through each variable's entry point.

    Class: NEW CAPABILITY — killed by an entry point that resolves a method through a hard-coded name, or a registry that
    hands the method the statistics of another registration; a second correct implementation that reads the method's
    declaration out of the registry passes.
    """
    configuration = _configuration()
    series = _series()
    rain = select_rain_events(series, configuration, "gauge", dispatch.SideSelection())
    surge = select_surge_events(series, configuration, "gauge", dispatch.SideSelection())
    expected = ["rain:gauge:2020-01-01T10:00:00"]
    assert _kept_identifiers(rain) == expected
    assert _kept_identifiers(surge) == ["surge:gauge:2020-01-01T10:00:00"]
    assert METHOD in RAIN_METHODS.names()
    assert registered


def test_the_vectors_the_registered_function_receives_hold_its_two_statistics_and_the_peak(
    registered: list[dict[StatisticKey, float | None]],
):
    """The declared statistics and `peak` are what the method is handed, and no third statistic comes with them.

    Class: NEW CAPABILITY — killed by an entry point that computes every statistic the reader offers rather than the ones
    the registration declares; a second correct implementation that asks the registration for its statistics passes.
    """
    configuration = _configuration()
    select_rain_events(_series(), configuration, "gauge", dispatch.SideSelection())
    assert registered
    for vector in registered:
        assert set(vector) == {WINDOW_KEY, TRAILING_KEY, PEAK_KEY}


def test_an_event_reaching_one_threshold_only_is_not_selected(registered: list[dict[StatisticKey, float | None]]):
    """The two-step run reaches the window's threshold and not the trailing mean's, and is not selected.

    Class: NEW CAPABILITY — killed by a resolution that reads one statistic's threshold and ignores the other, or by a
    criterion that keeps an event reaching any member; a second correct implementation that evaluates the `all_of` node
    passes, because a member that is not reached keeps the node unselected.
    """
    configuration = _configuration()
    selection = select_surge_events(_series(), configuration, "gauge", dispatch.SideSelection())
    kept = _kept_identifiers(selection)
    assert kept == ["surge:gauge:2020-01-01T10:00:00"]
    reaching_one = [
        vector
        for vector in registered
        if vector[WINDOW_KEY] is not None
        and vector[TRAILING_KEY] is not None
        and vector[WINDOW_KEY] >= WINDOW_LEVEL
        and vector[TRAILING_KEY] < TRAILING_LEVEL
    ]
    assert len(reaching_one) == 1
    assert reaching_one[0][PEAK_KEY] == 2.0
    assert "surge:gauge:2020-01-03T02:00:00" not in kept


def test_an_event_whose_second_statistic_is_undefined_is_not_selected_and_leaves_that_pair_unevaluated(
    registered: list[dict[StatisticKey, float | None]],
):
    """The run beside the missing step states no six-hour trailing mean, so its `all_of` node does not select.

    Class: NEW CAPABILITY — killed by an evaluation that reads an undefined statistic as a failed threshold, which would
    select nothing but report no unevaluated pair; a second correct implementation that returns the unevaluated pair
    beside the verdict passes.
    """
    configuration = _configuration()
    selection = select_surge_events(_series(), configuration, "gauge", dispatch.SideSelection())
    vector = next(
        stated for stated in registered if stated.get(TRAILING_KEY) is None and stated.get(WINDOW_KEY) is not None
    )
    assert vector[WINDOW_KEY] >= WINDOW_LEVEL
    verdict = evaluate(selection.result.criterion, vector)
    assert not verdict.selected
    assert [pair.statistic for pair in verdict.unevaluated] == [TRAILING_KEY]


def test_the_registration_is_removed_when_the_test_ends():
    """After the fixture's teardown neither registry holds this module's method, so no later census reads it.

    Class: NEW CAPABILITY — killed by a registration left in place, which makes every later reader of the registry's names
    report a method no module of the package registers; a second correct implementation that removes the one name it
    added passes.
    """
    assert METHOD not in RAIN_METHODS.names()
    assert METHOD not in SURGE_METHODS.names()
