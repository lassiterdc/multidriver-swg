"""Check the first compute-system table: its closed form, its defaults, its document shape and the two route overrides.

The table exists because a compute system's rule runs before any selection exists, so its run-level
values cannot live in the selection document and must not live in the toolkit. Each check below names
the easier implementation it is red under: a table read with `document.get` and no closed key set, a
default applied where the value is used rather than written into the value, a route field read as a
name rather than as its pair's side, and a derived override added for a pair the registry does not
hold — the last of which would refuse every run at its end-of-run step, where the side record is built.

The loading checks go through a real file, because the property the operator depends on is that a
refusal names the FILE as well as the field: an in-memory mapping cannot show that the path is attached.
"""

from __future__ import annotations

import dataclasses
import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pytest

import multidriver_swg.run_configuration.main_configuration as main_configuration
from multidriver_swg import pairs
from multidriver_swg.run_configuration.main_configuration import (
    MAIN_CONFIGURATION_RULE,
    ComputeSystemTables,
    EventOccurrenceModellingConfiguration,
    LocalConfiguration,
    MainConfiguration,
    MainConfigurationError,
    MarginalDistributionFittingConfiguration,
)

# A sentinel for a check that removes a key from the conforming document. `None` cannot serve: it is a
# value a malformed document can legitimately carry, so the refusal for an absent key and the one for a
# null value would be the same input.
_ABSENT = object()

# The three required fields, with values inside their closed sets and a threshold pair the form admits.
_TABLE: dict[str, object] = {
    "fit_metric_set": "legacy-scales",
    "gof_pvalue_calibration": "legacy-screen",
    "pvalue_thresholds": [0.05, 0.1],
}

# The `[event_occurrence_modelling]` table every conforming document carries, and the value it loads to.
_EOM_TABLE: dict[str, object] = {
    "year_start": "01-01",
    "missing_day_limit": 10,
    "synthetic_years": 1000,
    "reserve": 0.5,
    "draw_limit": 1000000,
}

_EOM_VALUE = EventOccurrenceModellingConfiguration(
    year_start="01-01",
    missing_day_limit=10,
    synthetic_years=1000,
    reserve=0.5,
    draw_limit=1000000,
)

# The two route pairs' identifiers, spelled as the fitting system's design fixes them.
_FIT_METRIC_SET_PAIR = "marginal-distribution-fitting.fit-metric-set"
_GOF_PVALUE_CALIBRATION_PAIR = "marginal-distribution-fitting.gof-pvalue-calibration"

# The page that states the form for an operator.
_PAGE = Path(__file__).resolve().parents[1] / "docs" / "main-configuration.md"


def _document(**overrides: object) -> dict[str, object]:
    """A conforming local configuration, with `overrides` applied and `_ABSENT` removing a key."""
    document: dict[str, object] = {
        "rule": MAIN_CONFIGURATION_RULE,
        "estate_root": "/estate",
        "bindings": "config/paths_this_machine.toml",
        "project": "somewhere.river",
        "mode": "local",
        "seed": 12345,
        "local": {"cores": 4},
        "marginal_distribution_fitting": dict(_TABLE),
        "event_occurrence_modelling": dict(_EOM_TABLE),
    }
    for key, value in overrides.items():
        if value is _ABSENT:
            document.pop(key, None)
        else:
            document[key] = value
    return document


def _toml_scalar(value: object) -> str:
    """Render one value as a TOML scalar.

    Strings go through `json.dumps`, whose basic-string escapes coincide with a TOML basic string's for
    every value these checks write; a value outside that overlap would need a real writer, and carrying
    a dependency for a fixture is not worth it. A list renders as a TOML array of its items.
    """
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int | float):
        return repr(value) if isinstance(value, float) else str(value)
    if isinstance(value, list | tuple):
        return "[" + ", ".join(_toml_scalar(item) for item in value) + "]"
    return json.dumps(value)


def _table_key(key: object) -> str:
    """`key` as a TOML key: bare when it is letters, digits, underscores and hyphens, quoted otherwise."""
    text = str(key)
    return text if text.replace("-", "").replace("_", "").isalnum() else json.dumps(text)


def _toml(document: Mapping[str, object]) -> str:
    """Render `document` as the one-level TOML this form uses, scalars before tables."""
    lines: list[str] = []
    tables: list[tuple[str, Mapping[str, Any]]] = []
    for key, value in document.items():
        if isinstance(value, dict):
            tables.append((key, value))
        else:
            lines.append(f"{key} = {_toml_scalar(value)}")
    for label, table in tables:
        lines.append("")
        lines.append(f"[{label}]")
        for inner_key, inner_value in table.items():
            lines.append(f"{_table_key(inner_key)} = {_toml_scalar(inner_value)}")
    return "\n".join(lines) + "\n"


def _written(tmp_path: Path, document: Mapping[str, object]) -> Path:
    """Write `document` to a file in `tmp_path` and return the path."""
    path = tmp_path / "run_configuration.toml"
    path.write_text(_toml(document), encoding="utf-8")
    return path


def _refused(tmp_path: Path, document: Mapping[str, object]) -> str:
    """Load `document` from a file, assert a refusal was raised, and return its message."""
    path = _written(tmp_path, document)
    with pytest.raises(MainConfigurationError) as caught:
        MainConfiguration.load(path)
    return str(caught.value)


def _configuration(**table_overrides: object) -> MainConfiguration:
    """A validated local configuration whose compute-system table carries `table_overrides`.

    Built directly rather than read from a file, so a check about the derivation needs no estate. The
    three required fields are stated here rather than defaulted, because the value has no default for
    them either.
    """
    table = MarginalDistributionFittingConfiguration(
        fit_metric_set="legacy-scales",
        gof_pvalue_calibration="legacy-screen",
        pvalue_thresholds=(0.05, 0.1),
    )
    return MainConfiguration(
        rule=MAIN_CONFIGURATION_RULE,
        estate_root="/estate",
        bindings="config/paths.toml",
        project="somewhere.river",
        mode="local",
        seed=12345,
        marginal_distribution_fitting=dataclasses.replace(table, **table_overrides),  # type: ignore[arg-type]
        event_occurrence_modelling=_EOM_VALUE,
        local=LocalConfiguration(cores=4),
    )


def _registry_holding(monkeypatch: pytest.MonkeyPatch, *identifiers: str) -> None:
    """Make the pair registry hold exactly `identifiers`, without importing or registering anything.

    The walk and the registry are the two facts `side_selection` reads, so both are replaced: a real
    registration would change the process-wide registry for every later test, and the count the package
    declares for its own pairs is asserted elsewhere.
    """
    monkeypatch.setattr(main_configuration, "populate_pair_registry", lambda: None)
    monkeypatch.setattr(pairs, "registered_pairs", lambda: {identifier: {} for identifier in identifiers})


def test_a_table_with_the_three_required_fields_loads_with_its_two_defaults(tmp_path: Path) -> None:
    """Property: a table carrying only the three required fields loads, and its two optional fields take the documented defaults.

    Class: the conforming document, whose table states `fit_metric_set`, `gof_pvalue_calibration` and
    `pvalue_thresholds` and omits both optional fields.
    Why it is required: a run that omits the two optional fields is conforming, and the counts the run
    draws and calibrates with must be the ones the owning design states rather than an absence each
    reader re-defaults differently.
    What kills it: requiring `bootstrap_replicates`, defaulting it to `0`, or leaving
    `calibration_finalists` absent from the loaded value.
    Second correct implementation: defaults applied by the loader or declared on the type; the loaded
    value carries the same two numbers.
    """
    configuration = MainConfiguration.load(_written(tmp_path, _document()))

    table = configuration.marginal_distribution_fitting
    assert table.fit_metric_set == "legacy-scales"
    assert table.gof_pvalue_calibration == "legacy-screen"
    assert table.pvalue_thresholds == (0.05, 0.1)
    assert table.bootstrap_replicates == 1999
    assert table.calibration_finalists is None


def test_the_defaults_are_written_into_the_value_the_record_carries(tmp_path: Path) -> None:
    """Property: the document form of a loaded table states all five fields, including the two the file omitted.

    Class: the conforming document with both optional fields absent, read through
    `compute_system_tables().to_document()`.
    Why it is required: the run-start record and the provenance file carry this document, and a reader
    that found the keys absent would have to re-derive the defaults from the form — the second statement
    of one fact this type exists to prevent.
    What kills it: dropping an absent field from the document, or rendering the threshold pair as text.
    Second correct implementation: any document that states the five fields with the values the run used;
    the mapping compared below is that one.
    """
    configuration = MainConfiguration.load(_written(tmp_path, _document()))

    assert configuration.compute_system_tables().to_document() == {
        "marginal_distribution_fitting": {
            "fit_metric_set": "legacy-scales",
            "gof_pvalue_calibration": "legacy-screen",
            "pvalue_thresholds": [0.05, 0.1],
            "bootstrap_replicates": 1999,
            "calibration_finalists": None,
        },
        "event_occurrence_modelling": {
            "year_start": "01-01",
            "missing_day_limit": 10,
            "synthetic_years": 1000,
            "count_route": None,
            "reserve": 0.5,
            "draw_limit": 1000000,
        },
    }


def test_a_file_without_the_table_is_refused_naming_the_table_and_the_file(tmp_path: Path) -> None:
    """Property: a configuration with no `[marginal_distribution_fitting]` table is refused, and the refusal names the table and the file.

    Class: the conforming document with the table removed.
    Why it is required: every run that continues past its checkpoint runs that system's rule and a
    resumed run reads the same file, so a file without the table cannot start the run; the operator's
    repair is to add the table, which the refusal has to name.
    What kills it: an optional table with an empty default, which admits the file and fails later inside
    the rule with a value nobody supplied.
    Second correct implementation: the absence checked in the loader or in the field reader; the same
    file is refused with the same two facts.
    """
    message = _refused(tmp_path, _document(marginal_distribution_fitting=_ABSENT))

    assert "marginal_distribution_fitting" in message
    assert str(tmp_path / "run_configuration.toml") in message


@pytest.mark.parametrize(
    "key",
    [
        pytest.param("threshold", id="unrelated"),
        pytest.param("replicates", id="abbreviation"),
    ],
)
def test_a_key_outside_the_five_is_refused_naming_it(tmp_path: Path, key: str) -> None:
    """Property: a key the table's form does not name is refused, naming the key.

    Class: an unrelated key and an abbreviation of a field's real name — the shape a writer's shorthand
    takes, and the one a loader that matched prefixes would admit.
    Why it is required: the closed key set is what turns a mistyped field into a refusal instead of a
    setting the writer believes is live while the loader read the default.
    What kills it: reading the five keys by name and ignoring the rest.
    Second correct implementation: comparing the table's key set with the form's; the same two tables
    are refused.
    """
    document = _document()
    document["marginal_distribution_fitting"] = {**_TABLE, key: "value"}

    message = _refused(tmp_path, document)

    assert key in message


@pytest.mark.parametrize(
    ("field", "value", "admitted"),
    [
        pytest.param("fit_metric_set", "legacy", "'legacy-scales', 'real-space-likelihood'", id="fit-metric-set"),
        pytest.param(
            "gof_pvalue_calibration", "bootstrap", "'legacy-screen', 'parametric-bootstrap'", id="calibration"
        ),
    ],
)
def test_a_route_value_outside_its_two_is_refused_naming_the_field_and_both_values(
    tmp_path: Path, field: str, value: str, admitted: str
) -> None:
    """Property: a route value that is not one of its field's two is refused, naming the field, both values and the file.

    Class: one unknown value per route field.
    Why it is required: the value is also the pair's side, so a third value selects no function; the
    operator writes the value into a file they cannot see the form of from inside the toolkit, so the
    refusal is the only place the two admitted spellings are stated.
    What kills it: any truthy-text check, or a set whose spelling differs from the one the derivation
    reads.
    Second correct implementation: a membership test against the tuple the derivation also uses.
    """
    document = _document()
    document["marginal_distribution_fitting"] = {**_TABLE, field: value}

    message = _refused(tmp_path, document)

    assert f"'marginal_distribution_fitting.{field}'" in message
    assert admitted in message
    assert str(tmp_path / "run_configuration.toml") in message


@pytest.mark.parametrize(
    "thresholds",
    [
        pytest.param([0.05, 0.05], id="equal"),
        pytest.param([0.1, 0.05], id="reversed"),
        pytest.param([0.0, 0.5], id="zero"),
        pytest.param([0.5, 1.0], id="one"),
        pytest.param([0.05], id="one-value"),
        pytest.param([True, 0.5], id="boolean"),
        pytest.param(["0.05", 0.5], id="text"),
    ],
)
def test_a_threshold_pair_the_form_forbids_is_refused_naming_the_field(tmp_path: Path, thresholds: object) -> None:
    """Property: `pvalue_thresholds` is refused unless it is exactly two numbers strictly inside `(0, 1)` with the first below the second, naming the field.

    Class: equal, reversed, zero, one, a single value, a boolean and a text value.
    Why it is required: the pair are the levels at which a fit is accepted and rejected, so any other
    pair accepts no fit at any p-value while looking like a configured run; `True` is `1` and would
    otherwise pass an integer-shaped check.
    What kills it: sorting the pair, clamping it, or checking only the length.
    Second correct implementation: the same membership and order tests in either order; the same seven
    pairs are refused.
    """
    document = _document()
    document["marginal_distribution_fitting"] = {**_TABLE, "pvalue_thresholds": thresholds}

    message = _refused(tmp_path, document)

    assert "'marginal_distribution_fitting.pvalue_thresholds'" in message


@pytest.mark.parametrize(
    ("field", "value"),
    [
        pytest.param("bootstrap_replicates", 0, id="zero-replicates"),
        pytest.param("bootstrap_replicates", -5, id="negative-replicates"),
        pytest.param("bootstrap_replicates", True, id="boolean-replicates"),
        pytest.param("bootstrap_replicates", "1999", id="text-replicates"),
        pytest.param("calibration_finalists", 0, id="zero-finalists"),
        pytest.param("calibration_finalists", True, id="boolean-finalists"),
    ],
)
def test_a_count_that_is_not_a_positive_integer_is_refused_naming_its_field(
    tmp_path: Path, field: str, value: object
) -> None:
    """Property: each count is refused unless it is a positive integer, a boolean included, naming the field.

    Class: zero, a negative value, a boolean and a text value over the two count fields.
    Why it is required: a bootstrap of zero replicates calibrates nothing and a finalist count below one
    calibrates no candidate, while `True` is `1` and would pass an integer-shaped check.
    What kills it: `int(value)` conversion, or `>= 0`.
    Second correct implementation: one shared positive-integer check; the same six documents are refused.
    """
    document = _document()
    document["marginal_distribution_fitting"] = {**_TABLE, field: value}

    message = _refused(tmp_path, document)

    assert f"'marginal_distribution_fitting.{field}'" in message


def test_a_configuration_built_without_the_table_raises_type_error() -> None:
    """Property: the constructor has no default for the table, so a hand-built configuration that omits it cannot exist.

    Class: every field the constructor names except `marginal_distribution_fitting`.
    Why it is required: a default would let a caller build a configuration the loader refuses, and the
    run-start record would then carry a table nobody wrote.
    What kills it: a default of an empty table, or a default computed from the other fields.
    Second correct implementation: none — the contract is that the field is required, so any default is
    red.
    """
    with pytest.raises(TypeError):
        MainConfiguration(
            rule=MAIN_CONFIGURATION_RULE,
            estate_root="/estate",
            bindings="config/paths.toml",
            project="somewhere.river",
            mode="local",
            seed=12345,
            local=LocalConfiguration(cores=4),
        )  # type: ignore[call-arg]


def test_the_tables_round_trip_through_their_document_shape() -> None:
    """Property: `ComputeSystemTables.from_document` of `to_document()` returns an equal value, every field carried.

    Class: a table holding values other than the conforming fixture's, so a field dropped by the
    round-trip is visible as a difference rather than as an equal-looking default.
    Why it is required: the run-start record writes this document and the reader rebuilds the value from
    it, so a field the writer and the reader disagree about would change what a resumed run applies.
    What kills it: writing a field the reader ignores, or reading a default instead of the value written.
    Second correct implementation: any pair of functions that are inverses; the value compared below is
    the one the constructor validated.
    """
    tables = ComputeSystemTables(
        marginal_distribution_fitting=MarginalDistributionFittingConfiguration(
            fit_metric_set="real-space-likelihood",
            gof_pvalue_calibration="parametric-bootstrap",
            pvalue_thresholds=(0.01, 0.2),
            bootstrap_replicates=500,
            calibration_finalists=3,
        ),
        event_occurrence_modelling=_EOM_VALUE,
    )

    document = tables.to_document()

    assert ComputeSystemTables.from_document(document, "the run-start record") == tables
    assert document["marginal_distribution_fitting"]["bootstrap_replicates"] == 500


def test_from_document_refuses_a_missing_table_an_unnamed_key_and_a_bad_field_naming_where() -> None:
    """Property: a document with no table, with a key the form does not name, or with a field it forbids is refused, and each refusal names the `where` text.

    Class: an empty document, a document carrying a second top-level key, and a document whose route
    value is outside its set.
    Why it is required: the reader is handed a record's text rather than the configuration file, so the
    operator's repair starts from the `where` the caller names; a refusal without it would name a field
    in a document the operator cannot locate.
    What kills it: raising the field-level error without the caller's text, or ignoring an unnamed key.
    Second correct implementation: prefixing `where` once around the whole rebuild; the same three
    documents are refused with it.
    """
    with pytest.raises(MainConfigurationError) as missing:
        ComputeSystemTables.from_document({}, "the run-start record")
    assert "marginal_distribution_fitting" in str(missing.value)
    assert "the run-start record" in str(missing.value)

    with pytest.raises(MainConfigurationError) as unnamed:
        ComputeSystemTables.from_document(
            {
                "marginal_distribution_fitting": dict(_TABLE),
                "event_occurrence_modelling": dict(_EOM_TABLE),
                "seed_keyring": {},
            },
            "the run-start record",
        )
    assert "seed_keyring" in str(unnamed.value)
    assert "the run-start record" in str(unnamed.value)

    with pytest.raises(MainConfigurationError) as bad_field:
        ComputeSystemTables.from_document(
            {
                "marginal_distribution_fitting": {**_TABLE, "fit_metric_set": "legacy"},
                "event_occurrence_modelling": dict(_EOM_TABLE),
            },
            "the run-start record",
        )
    assert "marginal_distribution_fitting.fit_metric_set" in str(bad_field.value)
    assert "the run-start record" in str(bad_field.value)


@pytest.mark.parametrize(
    ("field", "value", "side"),
    [
        pytest.param("fit_metric_set", "legacy-scales", pairs.PRE_REFACTOR, id="legacy-scales"),
        pytest.param("fit_metric_set", "real-space-likelihood", pairs.CURRENT, id="real-space-likelihood"),
        pytest.param("gof_pvalue_calibration", "legacy-screen", pairs.PRE_REFACTOR, id="legacy-screen"),
        pytest.param("gof_pvalue_calibration", "parametric-bootstrap", pairs.CURRENT, id="parametric-bootstrap"),
    ],
)
def test_each_route_value_derives_its_pair_side_while_the_registry_holds_the_pair(
    monkeypatch: pytest.MonkeyPatch, field: str, value: str, side: str
) -> None:
    """Property: with its pair registered, a route field's value becomes that pair's override, and the run-wide value does not override it.

    Class: both values of both route fields, over a registry holding only the field's own pair.
    Why it is required: the route field IS the pair's side, so a run that asked for the legacy scales
    and ran the current ones would report a side it did not run; and the run-wide toggle must not win
    over the field, or `pre_refactor_method = true` with `real-space-likelihood` would call the legacy
    side of that pair.
    What kills it: deriving from `pre_refactor_method`, reading the value as text, or applying the
    override only when the toggle is false.
    Second correct implementation: one map from value to side, consulted per field; the same four
    answers hold.
    """
    _registry_holding(monkeypatch, f"marginal-distribution-fitting.{field.replace('_', '-')}")
    configuration = dataclasses.replace(_configuration(**{field: value}), pre_refactor_method=True)

    selection = configuration.side_selection()

    assert dict(selection.per_pair) == {f"marginal-distribution-fitting.{field.replace('_', '-')}": side}


def test_no_route_entry_is_derived_while_the_registry_holds_neither_pair(monkeypatch: pytest.MonkeyPatch) -> None:
    """Property: with neither route pair registered, no derived override appears and the operator's own overrides are unchanged.

    Class: a registry holding one unrelated pair, with one operator override on it; both route values
    name a side that the derivation would otherwise add.
    Why it is required: the side record refuses an override for a pair nobody registered, so a derived
    one would refuse every run at its end-of-run step — the run carries no claim that either pair is
    registered.
    What kills it: adding the override without asking the registry, or dropping the operator's entry
    while filtering.
    Second correct implementation: the derivation filtered by the registry at any point; the same
    selection results.
    """
    _registry_holding(monkeypatch, "observed-record-assembly.joint-calendar")
    configuration = _configuration(
        fit_metric_set="real-space-likelihood",
        gof_pvalue_calibration="parametric-bootstrap",
    )
    configuration = dataclasses.replace(
        configuration, pre_refactor_pairs={"observed-record-assembly.joint-calendar": pairs.PRE_REFACTOR}
    )

    selection = configuration.side_selection()

    assert dict(selection.per_pair) == {"observed-record-assembly.joint-calendar": pairs.PRE_REFACTOR}
    assert _FIT_METRIC_SET_PAIR not in selection.per_pair
    assert _GOF_PVALUE_CALIBRATION_PAIR not in selection.per_pair


@pytest.mark.parametrize(
    ("field", "pair"),
    [
        pytest.param("fit_metric_set", _FIT_METRIC_SET_PAIR, id="fit-metric-set"),
        pytest.param("gof_pvalue_calibration", _GOF_PVALUE_CALIBRATION_PAIR, id="calibration"),
    ],
)
def test_a_pre_refactor_pairs_entry_naming_a_route_pair_is_refused(tmp_path: Path, field: str, pair: str) -> None:
    """Property: `[pre_refactor_pairs]` naming either route pair is refused, naming the entry and the field that already decides it.

    Class: one entry per route pair, both read from a file.
    Why it is required: two statements of one pair's side would let one win silently, and the run would
    report the side it did not call; the refusal names both so the operator deletes one.
    What kills it: letting the operator's table win the merge, or dropping the entry quietly.
    Second correct implementation: a set difference between the override keys and the route identifiers;
    the same two documents are refused.
    """
    document = _document(pre_refactor_pairs={pair: pairs.PRE_REFACTOR})

    message = _refused(tmp_path, document)

    assert f"'pre_refactor_pairs.{pair}'" in message
    assert f"'marginal_distribution_fitting.{field}'" in message


def test_the_page_names_the_table_its_five_fields_the_derivation_and_the_refusal() -> None:
    """Property: the page states the table's name, its five field names, both route values, both pair identifiers and the override refusal.

    Class: the page's text, searched whole.
    Why it is required: the page IS the operator's contract; a table added to the loader and omitted
    from the page is undocumented configuration, and the derivation is the one behaviour an operator
    must understand to know why a route value changes which function runs.
    What kills it: documenting the table without a field, or stating the derivation without the pair
    identifiers it applies to.
    Second correct implementation: the same names in any order and any section; containment is all that
    is asserted.
    """
    text = _PAGE.read_text(encoding="utf-8")

    assert "marginal_distribution_fitting" in text
    for key in main_configuration._MARGINAL_DISTRIBUTION_FITTING_KEYS:
        assert key in text
    for value in (*main_configuration.FIT_METRIC_SETS, *main_configuration.GOF_PVALUE_CALIBRATIONS):
        assert value in text
    assert _FIT_METRIC_SET_PAIR in text
    assert _GOF_PVALUE_CALIBRATION_PAIR in text
    assert "pre_refactor_pairs" in text
