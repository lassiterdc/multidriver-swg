"""Review probes of the optional `[timeseries_synthesis]` compute-system table: every invalid input is refused, none is admitted silently.

Each case is an input an easier reading of the table would admit: a value of the wrong kind where a table, text or
list belongs, a key the form does not name, a method list that cannot be an order, a parameter that is not a plain
value, a record whose table is null, and a pair whose side the file would state twice.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from multidriver_swg.run_configuration.main_configuration import (
    MAIN_CONFIGURATION_RULE,
    ComputeSystemTables,
    LocalConfiguration,
    MainConfiguration,
    MainConfigurationError,
    TimeseriesSynthesisConfiguration,
    TimeseriesSynthesisDecisionConfiguration,
)
from tests.test_main_configuration import (
    _EVENT_OCCURRENCE_MODELLING_VALUE,
    _MARGINAL_DISTRIBUTION_FITTING_VALUE,
    _document,
    _toml,
)


def _refused_file(tmp_path: Path, extra_toml: str) -> str:
    """Load a conforming document followed by `extra_toml`, assert a refusal, and return its message."""
    path = tmp_path / "run_configuration.toml"
    path.write_text(_toml(_document()) + extra_toml, encoding="utf-8")
    with pytest.raises(MainConfigurationError) as caught:
        MainConfiguration.load(path)
    return str(caught.value)


def _record_document() -> dict[str, object]:
    """The record document of a run that carries no `[timeseries_synthesis]` table."""
    return ComputeSystemTables(
        marginal_distribution_fitting=_MARGINAL_DISTRIBUTION_FITTING_VALUE,
        event_occurrence_modelling=_EVENT_OCCURRENCE_MODELLING_VALUE,
    ).to_document()


@pytest.mark.parametrize(
    "extra",
    [
        pytest.param("\ntimeseries_synthesis = 3\n", id="table-is-a-number"),
        pytest.param('\ntimeseries_synthesis = "donor"\n', id="table-is-text"),
        pytest.param("\ntimeseries_synthesis = []\n", id="table-is-a-list"),
        pytest.param('\n[timeseries_synthesis]\ndonor = "legacy_two_search"\n', id="decision-is-text"),
        pytest.param("\n[timeseries_synthesis]\ntide = [1, 2]\n", id="decision-is-a-list"),
        pytest.param('\n[timeseries_synthesis]\nlag_supply = ["configured_lag"]\n', id="lag-supply-is-a-list"),
        pytest.param("\n[timeseries_synthesis.donor]\nroute = 3\n", id="route-is-a-number"),
        pytest.param("\n[timeseries_synthesis.donor]\nroute = true\n", id="route-is-a-boolean"),
        pytest.param('\n[timeseries_synthesis.donor]\nroute = ["a"]\n', id="route-is-a-list"),
        pytest.param('\n[timeseries_synthesis.donor]\nroute = "   "\n', id="route-is-blank"),
        pytest.param('\n[timeseries_synthesis.donor]\nroute = "x"\nparameters = 3\n', id="parameters-is-a-number"),
        pytest.param('\n[timeseries_synthesis.donor]\nroute = "x"\nparameters = [1]\n', id="parameters-is-a-list"),
        pytest.param(
            '\n[timeseries_synthesis.donor]\nroute = "x"\n\n[timeseries_synthesis.donor.parameters]\nlimit = inf\n',
            id="infinite-parameter",
        ),
        pytest.param(
            '\n[timeseries_synthesis.donor]\nroute = "x"\n\n[timeseries_synthesis.donor.parameters]\nwhen = 2020-01-01\n',
            id="date-parameter",
        ),
        pytest.param(
            '\n[timeseries_synthesis.donor]\nroute = "x"\n\n[timeseries_synthesis.donor.parameters]\nvalues = [1.0, nan]\n',
            id="non-finite-list-parameter",
        ),
        pytest.param(
            '\n[timeseries_synthesis.donor]\nroute = "x"\n\n[timeseries_synthesis.donor.parameters]\nvalues = [[1], [2]]\n',
            id="nested-list-parameter",
        ),
        pytest.param(
            '\n[timeseries_synthesis.donor]\nroute = "x"\n\n[timeseries_synthesis.donor.parameters]\nvalues = [{ a = 1 }]\n',
            id="table-inside-list-parameter",
        ),
        pytest.param(
            '\n[timeseries_synthesis.donor]\nroute = "x"\n\n[timeseries_synthesis.donor.parameters]\n"" = 1\n',
            id="blank-parameter-name",
        ),
        pytest.param("\n[timeseries_synthesis.lag_supply]\nmethods = 3\n", id="methods-is-a-number"),
        pytest.param('\n[timeseries_synthesis.lag_supply]\nmethods = "configured_lag"\n', id="methods-is-text"),
        pytest.param("\n[timeseries_synthesis.lag_supply.methods]\na = 1\n", id="methods-is-a-table"),
        pytest.param('\n[timeseries_synthesis.lag_supply]\nmethods = ["configured_lag", ""]\n', id="blank-method"),
        pytest.param('\n[timeseries_synthesis.lag_supply]\nmethods = ["configured_lag", "  "]\n', id="spaces-method"),
        pytest.param('\n[timeseries_synthesis.lag_supply]\nmethods = ["configured_lag", true]\n', id="boolean-method"),
        pytest.param('\n[timeseries_synthesis.lag_supply]\nmethods = [["configured_lag"]]\n', id="list-inside-methods"),
        pytest.param(
            '\n[timeseries_synthesis.lag_supply]\nmethods = ["configured_lag"]\nroute = "ordered_lag_methods"\n',
            id="lag-supply-names-a-route",
        ),
        pytest.param(
            '\n[timeseries_synthesis.lag_supply]\nmethods = ["configured_lag"]\nparameters = {}\n',
            id="lag-supply-names-parameters",
        ),
        pytest.param('\n[timeseries_synthesis.Donor]\nroute = "x"\n', id="decision-name-case"),
        pytest.param('\n[timeseries_synthesis.sea_level]\nroute = "x"\n', id="decision-name-near-miss"),
        pytest.param('\n[timeseries_synthesis]\nmethods = ["configured_lag"]\n', id="methods-outside-lag-supply"),
    ],
)
def test_a_malformed_timeseries_synthesis_table_in_a_file_is_refused_and_names_the_file(
    tmp_path: Path, extra: str
) -> None:
    """Property: each defective `[timeseries_synthesis]` text refuses at load, and the refusal names the file read.

    Class: a table, decision, route, parameter table, parameter value or method list of the wrong kind, a name or key the form does not name.
    Why it is required: an admitted defect reaches the run as a selection nobody meant.
    What kills it: reading the table with `get`, casting rather than testing a kind, or letting a value through that no route can use.
    Second correct implementation: validation split between loader and value types; the same refusals.
    """
    message = _refused_file(tmp_path, extra)

    assert str(tmp_path / "run_configuration.toml") in message


@pytest.mark.parametrize(
    "value",
    [
        pytest.param([], id="list"),
        pytest.param("lag_supply", id="text"),
        pytest.param(3, id="number"),
        pytest.param(None, id="null"),
        pytest.param(True, id="boolean"),
    ],
)
def test_a_record_whose_timeseries_synthesis_is_not_a_table_is_refused_naming_the_record(value: object) -> None:
    """Property: a record carrying `timeseries_synthesis` as anything but a table is refused, null included, and the refusal names the record.

    Class: every non-table value a writer or a hand edit could leave under the key.
    Why it is required: a null read as an absent table would let a record that names no selection stand where its writer meant one.
    What kills it: treating a null value like a missing key.
    Second correct implementation: the same refusal raised from a document schema before the reader.
    """
    document = {**_record_document(), "timeseries_synthesis": value}

    with pytest.raises(MainConfigurationError, match="the run-start record"):
        ComputeSystemTables.from_document(document, "the run-start record")


@pytest.mark.parametrize(
    "table",
    [
        pytest.param({"weather": {"route": "x"}}, id="unnamed-decision"),
        pytest.param({"donor": {}}, id="missing-route"),
        pytest.param({"donor": {"route": "x", "weight": 1}}, id="unnamed-key"),
        pytest.param({"donor": {"route": 3}}, id="route-number"),
        pytest.param({"donor": {"route": "x", "parameters": []}}, id="parameters-list"),
        pytest.param(
            {"donor": {"route": "x", "parameters": {"a": {"b": {"c": 1}}}}}, id="table-nested-in-parameter-table"
        ),
        pytest.param({"donor": {"route": "x", "parameters": {"a": {"b": None}}}}, id="parameter-table-with-null"),
        pytest.param({"donor": {"route": "x", "parameters": {"a": None}}}, id="null-parameter"),
        pytest.param({"donor": "x"}, id="decision-text"),
        pytest.param({"lag_supply": {}}, id="missing-methods"),
        pytest.param({"lag_supply": {"methods": []}}, id="empty-methods"),
        pytest.param({"lag_supply": {"methods": ["a", "a"]}}, id="repeated-method"),
        pytest.param({"lag_supply": {"methods": "a"}}, id="methods-text"),
        pytest.param({"lag_supply": {"methods": ["a"], "route": "x"}}, id="lag-supply-route"),
    ],
)
def test_a_record_with_a_malformed_timeseries_synthesis_table_is_refused_naming_the_record(
    table: dict[str, object],
) -> None:
    """Property: the document reader refuses what the file loader refuses, naming the record read.

    Class: a record whose table holds an unnamed decision, a decision without a route, a stray key, a route or parameter of the wrong kind, or a method list that is absent, empty, repeating or not a list.
    Why it is required: a run-start record is read back by a later job, so a defect it admits would be a selection that no file stated.
    What kills it: a reader that validates only the shape of the outer table.
    Second correct implementation: the reader delegating to the same value constructors; the same refusals.
    """
    with pytest.raises(MainConfigurationError, match="the run-start record"):
        ComputeSystemTables.from_document({**_record_document(), "timeseries_synthesis": table}, "the run-start record")


@pytest.mark.parametrize(
    ("decision", "route"),
    [
        pytest.param("weather", "x", id="decision-outside-the-set"),
        pytest.param(3, "x", id="decision-number"),
        pytest.param("donor", 3, id="route-number"),
        pytest.param("donor", None, id="route-null"),
        pytest.param("donor", "", id="route-empty"),
        pytest.param("donor", " ", id="route-blank"),
    ],
)
def test_a_hand_built_decision_with_a_bad_name_or_route_is_refused(decision: object, route: object) -> None:
    """Property: constructing a decision entry directly refuses a name outside the closed set and a route that is not non-empty text.

    Class: names and routes of the wrong kind or empty.
    Why it is required: a hand-built configuration must not hold a selection the loader refuses.
    What kills it: validating only in the loader.
    Second correct implementation: validation in a factory every caller uses.
    """
    with pytest.raises(MainConfigurationError):
        TimeseriesSynthesisDecisionConfiguration(decision, route)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "parameters",
    [
        pytest.param([("a", 1)], id="list"),
        pytest.param("a", id="text"),
        pytest.param(None, id="null"),
        pytest.param({"a": None}, id="null-value"),
        pytest.param({"a": {"b": {"c": 1}}}, id="table-nested-in-table-value"),
        pytest.param({"a": {"b": None}}, id="table-value-with-null"),
        pytest.param({"a": {"b": [1]}}, id="table-value-with-list"),
        pytest.param({"a": float("nan")}, id="nan"),
        pytest.param({"a": float("inf")}, id="infinity"),
        pytest.param({"a": [float("-inf")]}, id="list-with-infinity"),
        pytest.param({"a": [None]}, id="list-with-null"),
        pytest.param({"a": [[1]]}, id="nested-list"),
        pytest.param({"a": b"x"}, id="bytes"),
        pytest.param({"": 1}, id="empty-name"),
        pytest.param({3: 1}, id="number-name"),
    ],
)
def test_a_hand_built_decision_with_an_unplain_parameter_table_is_refused(parameters: object) -> None:
    """Property: constructing a decision entry directly refuses a parameter table that is not names to booleans, finite numbers, text or lists of those.

    Class: tables of another kind, non-plain values, non-finite numbers and names that are empty or not text.
    Why it is required: a parameter no record can write back would make the run's record disagree with its selection.
    What kills it: keeping the caller's mapping unchecked.
    Second correct implementation: the check made on first read; the same refusals at that point.
    """
    with pytest.raises(MainConfigurationError):
        TimeseriesSynthesisDecisionConfiguration("donor", "x", parameters)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "methods",
    [
        pytest.param([], id="empty-list"),
        pytest.param((), id="empty-tuple"),
        pytest.param("configured_lag", id="text"),
        pytest.param(3, id="number"),
        pytest.param({"a": 1}, id="mapping"),
        pytest.param(["a", "a"], id="repeat"),
        pytest.param(["a", 3], id="number-entry"),
        pytest.param(["a", None], id="null-entry"),
        pytest.param(["a", ""], id="empty-entry"),
        pytest.param(["a", "  "], id="blank-entry"),
        pytest.param([True], id="boolean-entry"),
    ],
)
def test_a_hand_built_table_with_a_bad_method_list_is_refused(methods: object) -> None:
    """Property: constructing the table directly refuses a method list that is not a non-empty ordered list of distinct non-empty names.

    Class: lists that are empty, repeat or hold a non-name, and values that are not lists.
    Why it is required: the list is the order lag methods are tried in, so one that cannot be an order selects nothing.
    What kills it: validating only what the loader reads.
    Second correct implementation: validation in a factory every caller uses.
    """
    with pytest.raises(MainConfigurationError):
        TimeseriesSynthesisConfiguration(lag_supply_methods=methods)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "decisions",
    [
        pytest.param("donor", id="text"),
        pytest.param({"donor": 1}, id="mapping"),
        pytest.param(3, id="number"),
        pytest.param(None, id="null"),
        pytest.param([{"route": "x"}], id="entry-of-another-kind"),
        pytest.param(["donor"], id="entry-text"),
    ],
)
def test_a_hand_built_table_with_bad_decisions_is_refused(decisions: object) -> None:
    """Property: constructing the table directly refuses decisions that are not a sequence of decision entries.

    Class: scalars, mappings and entries of another kind.
    Why it is required: iterating a string or a mapping would build entries from characters or keys.
    What kills it: iterating whatever is given.
    Second correct implementation: validation in a factory every caller uses.
    """
    with pytest.raises(MainConfigurationError):
        TimeseriesSynthesisConfiguration(decisions=decisions)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("decision", "pair"),
    [
        pytest.param("donor", "timeseries-synthesis.legacy_two_search", id="donor"),
        pytest.param("rainfall", "timeseries-synthesis.multiplier_time_stretch", id="rainfall"),
        pytest.param("ntr", "timeseries-synthesis.additive_offset", id="ntr"),
        pytest.param("tide", "timeseries-synthesis.legacy_recent_years", id="tide"),
    ],
)
@pytest.mark.parametrize("side", ["pre_refactor", "current"])
@pytest.mark.parametrize("route", ["a_route_that_is_not_legacy", "legacy_marker"])
def test_a_pair_side_stated_by_a_route_and_by_the_pairs_table_is_refused_naming_both(
    tmp_path: Path, decision: str, pair: str, side: str, route: str
) -> None:
    """Property: a `[pre_refactor_pairs]` entry for a pair a named decision decides is refused whatever the entry says and whatever route is selected, naming both fields.

    Class: every decision with a legacy route, with an entry agreeing or disagreeing with the derived side.
    Why it is required: a side stated twice depends on the order the statements are read.
    What kills it: refusing only a disagreeing entry, only one decision's pair, or naming one field.
    Second correct implementation: the refusal raised at construction rather than load; the same message.
    """
    extra = f'\n[timeseries_synthesis.{decision}]\nroute = "{route}"\n\n[pre_refactor_pairs]\n"{pair}" = "{side}"\n'

    message = _refused_file(tmp_path, extra)

    assert f"pre_refactor_pairs.{pair}" in message
    assert f"timeseries_synthesis.{decision}.route" in message


def test_a_hand_built_configuration_stating_a_pair_side_twice_is_refused() -> None:
    """Property: building the configuration directly with a decision and an override for its pair is refused, as the loader refuses it.

    Class: one donor selection beside an override for the donor pair.
    Why it is required: the duplicate must not be reachable by skipping the file.
    What kills it: running the check only in the loader.
    Second correct implementation: the check made in a factory every caller uses.
    """
    with pytest.raises(MainConfigurationError, match="timeseries_synthesis.donor.route"):
        MainConfiguration(
            rule=MAIN_CONFIGURATION_RULE,
            estate_root="/estate",
            bindings="b.toml",
            project="somewhere.river",
            mode="local",
            seed=1,
            marginal_distribution_fitting=_MARGINAL_DISTRIBUTION_FITTING_VALUE,
            event_occurrence_modelling=_EVENT_OCCURRENCE_MODELLING_VALUE,
            local=LocalConfiguration(cores=1),
            timeseries_synthesis=TimeseriesSynthesisConfiguration(
                decisions=(TimeseriesSynthesisDecisionConfiguration("donor", "legacy_two_search"),)
            ),
            pre_refactor_pairs={"timeseries-synthesis.legacy_two_search": "pre_refactor"},
        )
