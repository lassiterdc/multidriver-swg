"""Explicit copula routing, independent frequency choices and the bounded :2 reader."""

from __future__ import annotations

from dataclasses import FrozenInstanceError
from pathlib import Path

import pytest

from multidriver_swg.run_configuration import (
    CopulaInput,
    FrequencySelection,
    SelectionArtifact,
    SelectionArtifactError,
    UnstampedSelectionError,
    UnsupportedSelectionVersionError,
    load_selection,
)
from multidriver_swg.run_configuration.seed_propagation import seeded_generator
from multidriver_swg.workflow.graph import rule_named
from multidriver_swg.workflow.pre_run import compute_targets
from multidriver_swg.workflow.run_start import RUN_START_FILE, read_run_start
from tests.test_pooling_ruling import _estate, _prepare
from tests.workflow.conftest import bind_three_keys, committed_copy

FITS = ["compound.rainfall_depth.gamma.identity", "compound.surge_height.lognormal.identity"]
IDENTITY = {"system": "swg", "implementation": "vine", "code_version": "0", "package_versions": {}}
FREQUENCY_TOML = """rule = "modelled-selection:4"
[frequency.rainfall_depth.24h]
family = "genextreme"
[stamp.inputs]
[stamp.seeds]
[stamp.identities.swg]
system = "swg"
implementation = "frequency"
code_version = "0"
package_versions = {}
"""


def _document(*, selection: bool = False) -> dict:
    """Build the current form with an identity, optionally holding both marginal-selection halves."""
    document = {
        "rule": "modelled-selection:4",
        "stamp": {"inputs": {}, "seeds": {}, "identities": {"swg": dict(IDENTITY)}},
    }
    if selection:
        document.update(
            selection=list(FITS),
            dependence=[
                {
                    "event_class": "compound",
                    "marginals": list(FITS),
                    "fit_setting": {
                        "selection_criterion": "aic",
                        "parametric_method": "mle",
                        "tree_criterion": "tau",
                        "select_trunc_lvl": True,
                    },
                }
            ],
            copula_input={"copula_input_values": "rank"},
        )
    return document


def test_copula_route_and_default_bound():
    """Both explicit routes load, while the bound defaults to c=0.5."""
    for route in ("rank", "fitted-marginal"):
        document = _document(selection=True)
        document["copula_input"]["copula_input_values"] = route
        artifact = SelectionArtifact(document)
        assert artifact.copula_input == CopulaInput(route)
        assert artifact.copula_input.m_out_bound(200) == 0.0025
        document["copula_input"]["m_out_bound_per_n"] = 2
        assert SelectionArtifact(document).copula_input.m_out_bound(200) == 0.01


@pytest.mark.parametrize("value", [None, {}, {"copula_input_values": "ranks"}, {"copula_input_values": True}])
def test_copula_requires_a_route_without_a_default(value):
    """An absent table, absent route and wrong routes name the required field."""
    document = _document(selection=True)
    if value is None:
        del document["copula_input"]
    else:
        document["copula_input"] = value
    with pytest.raises(SelectionArtifactError, match=r"copula_input\.copula_input_values"):
        SelectionArtifact(document)


def test_copula_is_refused_without_marginal_selection():
    """Frequency choices do not license a copula-input table."""
    document = _document()
    document["frequency"] = {"rainfall_depth": {"24h": {"family": "genextreme"}}}
    document["copula_input"] = {"copula_input_values": "rank"}
    with pytest.raises(SelectionArtifactError, match="copula_input"):
        SelectionArtifact(document)


@pytest.mark.parametrize("bound", [0, -1, True, "0.5", float("nan")])
def test_copula_bound_is_a_positive_number_not_boolean(bound):
    """Refuse invalid c at the value constructor as well as the document boundary."""
    with pytest.raises(SelectionArtifactError, match="m_out_bound_per_n"):
        CopulaInput("rank", bound)


@pytest.mark.parametrize("n", [0, -1, True, 1.5])
def test_copula_sample_size_is_a_positive_integer(n):
    """The c/n helper must not silently read a boolean or non-integer sample size."""
    with pytest.raises(SelectionArtifactError, match="positive integer"):
        CopulaInput("rank").m_out_bound(n)


@pytest.mark.parametrize("selection", [False, True])
def test_frequency_is_independent_read_only_and_frozen(selection):
    """Nested choices load beside marginal fits or alone, with optional method."""
    document = _document(selection=selection)
    document["frequency"] = {
        "rainfall_depth": {
            "24h": {"family": "genextreme"},
            "6h": {"family": "gamma", "method": "peaks-over-threshold"},
            "1h": {"family": "gamma", "method": "annual-maxima"},
        }
    }
    artifact = SelectionArtifact(document)
    assert artifact.readiness == ("complete" if selection else "none")
    assert artifact.holds_frequency
    choice = artifact.frequency_selection("rainfall_depth", "24h")
    assert choice == FrequencySelection("genextreme")
    assert artifact.frequency_selection("absent", "24h") is None
    assert artifact.frequency_selection("rainfall_depth", "6h").method == "peaks-over-threshold"
    with pytest.raises(TypeError):
        artifact.frequency["rainfall_depth", "24h"] = FrequencySelection("gamma")
    with pytest.raises(FrozenInstanceError):
        choice.family = "gamma"
    document["frequency"]["rainfall_depth"]["24h"]["family"] = "gamma"
    assert choice.family == "genextreme"


@pytest.mark.parametrize(
    "frequency, field",
    [
        ({"rainfall_depth": {"24h": {}}}, "family"),
        ({"rainfall_depth": {"24h": {"family": "gamma", "method": "annual"}}}, "method"),
        ({"rainfall_depth.24h": {"family": "gamma"}}, "statistic"),
        ({"rainfall_depth": {"24.h": {"family": "gamma"}}}, "duration"),
        ({"rainfall_depth": {"24h": {"family": "gen.extreme"}}}, "family"),
        ({"rainfall_depth": {"24h": {"family": "gamma", "other": 1}}}, "other"),
    ],
)
def test_frequency_refusals_name_the_field(frequency, field):
    """Do not silently reinterpret flat keys, unknown methods or missing families."""
    document = _document()
    document["frequency"] = frequency
    with pytest.raises(SelectionArtifactError, match=field):
        SelectionArtifact(document)


def test_frequency_only_requires_identities_and_loads_nested_toml(tmp_path: Path):
    """An identity is required even when the document has no marginal selection."""
    document = _document()
    document["frequency"] = {"rainfall_depth": {"24h": {"family": "genextreme"}}}
    document["stamp"]["identities"] = {}
    with pytest.raises(UnstampedSelectionError, match="identities"):
        SelectionArtifact(document)
    path = tmp_path / "selection.toml"
    path.write_text(FREQUENCY_TOML, encoding="utf-8")
    artifact = load_selection(path)
    assert artifact.frequency_selection("rainfall_depth", "24h").family == "genextreme"
    assert artifact.holds_frequency and artifact.readiness == "none"
    path.write_text(
        FREQUENCY_TOML.replace("frequency.rainfall_depth.24h", 'frequency."rainfall_depth.24h"'), encoding="utf-8"
    )
    with pytest.raises(SelectionArtifactError, match="statistic"):
        load_selection(path)


def test_older_form_is_bounded_and_reports_its_own_literal():
    """:2 is readable without marginal fits, not as an implicit-route selection."""
    document = _document()
    document["rule"] = "modelled-selection:2"
    _, origin = seeded_generator(1, "r", {})
    old_origin = origin.to_document()
    del old_origin["extensions"]
    document["stamp"]["seeds"] = {"r": old_origin}
    artifact = SelectionArtifact(document)
    assert artifact.rule == "modelled-selection:2"
    assert artifact.stamp.seeds["r"] == origin
    assert artifact.readiness == "none" and not artifact.holds_frequency
    for key in ("copula_input", "frequency"):
        with pytest.raises(SelectionArtifactError, match=key):
            SelectionArtifact({**document, key: {}})
    with pytest.raises(SelectionArtifactError, match=r"copula_input\.copula_input_values"):
        SelectionArtifact({**document, "selection": list(FITS)})
    with pytest.raises(UnsupportedSelectionVersionError, match="selection session"):
        SelectionArtifact({**document, "rule": "modelled-selection:1"})
    document["rule"] = "modelled-selection:3"
    with pytest.raises(SelectionArtifactError, match="extensions"):
        SelectionArtifact(document)
    document["stamp"]["seeds"]["r"] = origin.to_document()
    assert SelectionArtifact(document).stamp.seeds["r"] == origin


def test_frequency_only_preparation_keeps_the_path_and_shortened_targets(tmp_path: Path, monkeypatch):
    """No judgement reader consumes frequency, so it must not turn on the full graph."""
    toolkit = committed_copy(tmp_path / "toolkit")
    estate = _estate(tmp_path, toolkit)
    path = estate.project_directory / "selection.toml"
    path.write_text(FREQUENCY_TOML, encoding="utf-8")
    bind_three_keys(estate, path)
    record = _prepare(estate, toolkit, monkeypatch)
    assert read_run_start(estate.run_output / RUN_START_FILE) == record
    assert record.selection == str(path)
    assert record.judgement == "kept-absent"
    assert record.targets == compute_targets("none", False)
    frequency_rule = rule_named("event_frequency_fit")
    assert all(f"{frequency_rule.name}/{output}" in record.targets for output in frequency_rule.outputs)
    assert "dependence_modelling/joint_model.json" not in record.targets
