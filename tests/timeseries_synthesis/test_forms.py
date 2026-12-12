"""Tests of the event-form registry: its closed set of rows, the slice each consumer reads, and the single home of the form table."""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

import multidriver_swg.timeseries_synthesis as package
from multidriver_swg.timeseries_synthesis import forms
from multidriver_swg.timeseries_synthesis.forms import CONSUMERS, FORMS, FormError, FormRegistry, FormRow, form, slice

FORM_NAMES = ("sampled_components", "legacy_components", "rainfall_constant_boundary", "coastal_only_constant")


def _row(**overrides) -> FormRow:
    fields = {
        "name": "fixture_form",
        "window_kind": "rain_anchored",
        "gate_checks": ("integrity",),
        "published_variables": {"only": ("rainfall",)},
        "not_applicable": {"only": ()},
        "reached_inputs": {"only": ()},
        "observed_parent": "bound",
        "ntr_basis": "not_applicable",
    }
    fields.update(overrides)
    return FormRow(**fields)


def test_the_registry_holds_exactly_the_four_forms():
    assert set(FORMS.names()) == set(FORM_NAMES)


def test_each_reader_returns_the_row_it_names():
    assert form("legacy_components").name == "legacy_components"
    assert form("legacy_components").ntr_basis == "raw"
    assert form("sampled_components").ntr_basis == "separated"
    assert form("coastal_only_constant").ntr_basis == "not_applicable"


def test_an_unknown_form_is_refused_naming_the_value_received():
    with pytest.raises(FormError) as caught:
        form("component_sum")
    assert caught.value.form == "component_sum"
    assert "sampled_components" in str(caught.value)


def test_a_slice_holds_only_the_fields_its_consumer_reads():
    for consumer, fields in CONSUMERS.items():
        assert set(slice("sampled_components", consumer)) == set(fields)
    assert "gate_checks" not in slice("sampled_components", "window_rule")
    assert slice("legacy_components", "acceptance_gate")["gate_checks"] == ("legacy_policy",)


def test_an_unknown_consumer_is_refused():
    with pytest.raises(FormError):
        slice("sampled_components", "plotter")


def test_the_legacy_form_publishes_no_mean_sea_level_term_and_the_sampled_form_does():
    assert not form("legacy_components").publishes("mean_sea_level_term")
    assert form("sampled_components").publishes("mean_sea_level_term", "stochastic")
    assert not form("rainfall_constant_boundary").publishes("mean_sea_level_term", "absolute")
    assert form("rainfall_constant_boundary").publishes("mean_sea_level_term", "scenario_relative")


def test_the_conventional_arm_reads_no_ntr_artifact_and_records_its_ntr_fields_as_not_applicable():
    row = form("sampled_components")
    assert not row.reaches("modelled_statistic_artifact", "conventional_rainfall_target")
    assert row.reaches("modelled_statistic_artifact", "stochastic")
    assert "ntr_target" in row.not_applicable["conventional_rainfall_target"]


def test_a_fixture_row_differing_only_in_published_variables_is_read_through_unchanged_slices():
    base = form("legacy_components")
    variant = FormRow(
        name="legacy_components_extended",
        window_kind=base.window_kind,
        gate_checks=base.gate_checks,
        published_variables={"legacy": (*base.published_variables["legacy"], "wave_height")},
        not_applicable=base.not_applicable,
        reached_inputs=base.reached_inputs,
        observed_parent=base.observed_parent,
        ntr_basis=base.ntr_basis,
    )
    extended = FORMS.with_row(variant)
    assert "wave_height" in extended.slice(variant.name, "series_publisher")["published_variables"]["legacy"]
    for consumer in ("window_rule", "acceptance_gate", "tide_composition", "preflight"):
        unchanged = {k: v for k, v in extended.slice(variant.name, consumer).items() if k != "published_variables"}
        original = {k: v for k, v in extended.slice(base.name, consumer).items() if k != "published_variables"}
        assert unchanged == original
    assert variant.name not in FORMS.names()


def test_a_form_declared_twice_is_refused():
    with pytest.raises(FormError):
        FORMS.with_row(form("legacy_components"))
    with pytest.raises(FormError):
        FormRegistry([_row(), _row()])


@pytest.mark.parametrize(
    "overrides",
    [
        {"name": " "},
        {"window_kind": ""},
        {"ntr_basis": "converted"},
        {"observed_parent": "maybe"},
        {"gate_checks": "integrity"},
        {"published_variables": {}},
        {"published_variables": {"a": ("x",)}, "not_applicable": {"b": ()}},
        {"reached_inputs": {"only": ("",)}},
    ],
)
def test_a_malformed_row_is_refused(overrides):
    with pytest.raises(FormError):
        _row(**overrides)


def test_a_row_is_immutable_after_construction():
    names = ["rainfall"]
    row = _row(published_variables={"only": names})
    names.append("injected")
    assert row.published_variables["only"] == ("rainfall",)
    with pytest.raises(TypeError):
        row.published_variables["other"] = ()


def _string_collections(tree: ast.AST):
    for node in ast.walk(tree):
        if isinstance(node, ast.Dict):
            elements = [*node.keys, *node.values]
        elif isinstance(node, ast.Tuple | ast.List | ast.Set):
            elements = node.elts
        else:
            continue
        yield node, {e.value for e in elements if isinstance(e, ast.Constant) and isinstance(e.value, str)}


def test_no_module_outside_the_registry_holds_an_event_form_table():
    package_dir = Path(package.__file__).parent
    offenders = []
    for path in sorted(package_dir.glob("*.py")):
        if path.name == "forms.py":
            continue
        tree = ast.parse(path.read_text())
        for node, strings in _string_collections(tree):
            if len(strings & set(FORM_NAMES)) >= 2:
                offenders.append(f"{path.name}:{node.lineno}")
    assert offenders == []


def test_the_census_does_detect_a_form_table():
    tree = ast.parse("TABLE = {'sampled_components': 1, 'legacy_components': 2}")
    assert any(len(strings & set(FORM_NAMES)) >= 2 for _, strings in _string_collections(tree))
    assert forms.FORMS is FORMS


def test_the_conventional_combined_target_arm_publishes_the_sampled_variables_and_reads_both_patterns():
    row = form("sampled_components")
    arm = "conventional_combined_target"
    assert arm in row.arms
    assert row.published_variables[arm] == row.published_variables["stochastic"]
    assert row.not_applicable[arm] == ("ntr_donor",)
    assert row.reached_inputs[arm] == (
        "predicted_tide",
        "observed_baseline",
        "rainfall_pattern",
        "ntr_pattern",
    )
    assert not row.reaches("modelled_statistic_artifact", arm)


def test_the_pattern_input_kinds_are_reached_by_the_conventional_arms_only():
    row = form("sampled_components")
    assert row.reaches(forms.RAINFALL_PATTERN_INPUT, "conventional_rainfall_target")
    assert not row.reaches(forms.NTR_PATTERN_INPUT, "conventional_rainfall_target")
    assert not row.reaches(forms.RAINFALL_PATTERN_INPUT, "stochastic")
    assert not row.reaches(forms.NTR_PATTERN_INPUT, "stochastic")
    assert forms.RAINFALL_PATTERN_INPUT == "rainfall_pattern"
    assert forms.NTR_PATTERN_INPUT == "ntr_pattern"
