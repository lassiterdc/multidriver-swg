"""Independent probes of the selection document's copula-input and frequency tables."""

from __future__ import annotations

import copy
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
from multidriver_swg.run_configuration.selection_artifact import SELECTION_RULE

MARGINALS = ["compound.rainfall_depth.gamma.identity", "compound.surge_height.lognormal.identity"]
IDENTITY = {"system": "swg", "implementation": "vine", "code_version": "0", "package_versions": {}}


def _base(rule: str = "modelled-selection:4") -> dict:
    return {
        "rule": rule,
        "stamp": {"inputs": {}, "seeds": {}, "identities": {"swg": copy.deepcopy(IDENTITY)}},
    }


def _with_selection(copula_input: object = None, rule: str = "modelled-selection:4") -> dict:
    document = _base(rule)
    document["selection"] = list(MARGINALS)
    document["dependence"] = [
        {
            "event_class": "compound",
            "marginals": list(MARGINALS),
            "fit_setting": {
                "selection_criterion": "aic",
                "parametric_method": "mle",
                "tree_criterion": "tau",
                "select_trunc_lvl": True,
            },
        }
    ]
    if copula_input is not None:
        document["copula_input"] = copula_input
    return document


def test_current_rule_literal_is_reported():
    document = _with_selection({"copula_input_values": "fitted-marginal"})
    artifact = SelectionArtifact(document)
    assert artifact.rule == SELECTION_RULE == "modelled-selection:4"
    assert artifact.readiness == "complete" and not artifact.holds_frequency


def test_default_bound_is_written_in_and_gives_c_over_n():
    artifact = SelectionArtifact(_with_selection({"copula_input_values": "rank"}))
    assert artifact.copula_input == CopulaInput("rank", 0.5)
    assert artifact.copula_input.m_out_bound_per_n == 0.5
    assert artifact.copula_input.m_out_bound(200) == 0.0025


def test_explicit_bound_is_honoured():
    artifact = SelectionArtifact(_with_selection({"copula_input_values": "rank", "m_out_bound_per_n": 2}))
    assert artifact.copula_input.m_out_bound(4) == 0.5


@pytest.mark.parametrize("bound", [0, -0.5, True, False, "1", None, [1]])
def test_document_bound_must_be_a_positive_number(bound):
    document = _with_selection({"copula_input_values": "rank", "m_out_bound_per_n": bound})
    with pytest.raises(SelectionArtifactError, match="m_out_bound_per_n"):
        SelectionArtifact(document)


@pytest.mark.parametrize("value", ["ranks", "Rank", "", "fitted_marginal", 1, None, ["rank"], True])
def test_route_value_outside_the_two_is_refused_by_name(value):
    document = _with_selection({"copula_input_values": value})
    with pytest.raises(SelectionArtifactError, match="copula_input_values"):
        SelectionArtifact(document)


@pytest.mark.parametrize("table", ["rank", ["rank"], 3, [{"copula_input_values": "rank"}]])
def test_copula_input_must_be_a_table(table):
    with pytest.raises(SelectionArtifactError, match="copula_input"):
        SelectionArtifact(_with_selection(table))


def test_unknown_copula_input_field_is_refused_by_name():
    document = _with_selection({"copula_input_values": "rank", "bound": 1})
    with pytest.raises(SelectionArtifactError, match="bound"):
        SelectionArtifact(document)


def test_selection_without_copula_input_is_refused_by_name():
    with pytest.raises(SelectionArtifactError, match="copula_input"):
        SelectionArtifact(_with_selection())


@pytest.mark.parametrize("with_frequency", [False, True])
def test_copula_input_beside_no_selection_is_refused(with_frequency):
    document = _base()
    document["copula_input"] = {"copula_input_values": "rank"}
    if with_frequency:
        document["frequency"] = {"rainfall_depth": {"24h": {"family": "genextreme"}}}
    with pytest.raises(SelectionArtifactError, match="copula_input"):
        SelectionArtifact(document)


def test_empty_copula_input_beside_no_selection_is_refused():
    document = _base()
    document["copula_input"] = {}
    with pytest.raises(SelectionArtifactError, match="copula_input"):
        SelectionArtifact(document)


def test_frequency_choice_is_read_and_looked_up_by_pair():
    document = _with_selection({"copula_input_values": "rank"})
    document["frequency"] = {
        "rainfall_depth": {
            "24h": {"family": "genextreme", "method": "annual-maxima"},
            "1h": {"family": "gamma"},
        },
        "surge_height": {"24h": {"family": "gumbel_r", "method": "peaks-over-threshold"}},
    }
    artifact = SelectionArtifact(document)
    assert artifact.readiness == "complete" and artifact.holds_frequency
    assert artifact.frequency_selection("rainfall_depth", "24h") == FrequencySelection("genextreme", "annual-maxima")
    assert artifact.frequency_selection("rainfall_depth", "1h") == FrequencySelection("gamma", None)
    assert artifact.frequency_selection("surge_height", "24h").method == "peaks-over-threshold"
    assert artifact.frequency_selection("surge_height", "1h") is None
    assert artifact.frequency_selection("other", "24h") is None
    assert set(artifact.frequency) == {("rainfall_depth", "24h"), ("rainfall_depth", "1h"), ("surge_height", "24h")}


def test_frequency_mapping_and_values_are_read_only():
    document = _base()
    document["frequency"] = {"rainfall_depth": {"24h": {"family": "genextreme"}}}
    artifact = SelectionArtifact(document)
    with pytest.raises(TypeError):
        artifact.frequency[("x", "y")] = FrequencySelection("gamma")  # type: ignore[index]
    with pytest.raises(AttributeError):
        artifact.frequency[("rainfall_depth", "24h")].family = "gamma"  # type: ignore[misc]
    with pytest.raises(AttributeError):
        artifact.holds_frequency = False  # type: ignore[misc]
    with pytest.raises(AttributeError):
        artifact.copula_input = None  # type: ignore[misc]


def test_frequency_choice_does_not_alias_the_input_document():
    document = _base()
    document["frequency"] = {"rainfall_depth": {"24h": {"family": "genextreme"}}}
    artifact = SelectionArtifact(document)
    document["frequency"]["rainfall_depth"]["24h"]["family"] = "gamma"
    assert artifact.frequency_selection("rainfall_depth", "24h").family == "genextreme"


@pytest.mark.parametrize(
    ("frequency", "field"),
    [
        ({"rainfall_depth": {"24h": {}}}, "family"),
        ({"rainfall_depth": {"24h": {"method": "annual-maxima"}}}, "family"),
        ({"rainfall_depth": {"24h": {"family": "gen.extreme"}}}, "family"),
        ({"rainfall_depth": {"24h": {"family": ""}}}, "family"),
        ({"rainfall_depth": {"24h": {"family": 3}}}, "family"),
        ({"rainfall_depth": {"24h": {"family": ["genextreme"]}}}, "family"),
        ({"rainfall_depth": {"24h": {"family": "genextreme", "method": "annual"}}}, "method"),
        ({"rainfall_depth": {"24h": {"family": "genextreme", "method": 1}}}, "method"),
        ({"rainfall_depth": {"24h": {"family": "genextreme", "method": ["annual-maxima"]}}}, "method"),
        ({"rainfall_depth": {"24h": {"family": "genextreme", "weight": 1}}}, "weight"),
        ({"rainfall_depth.24h": {"family": "genextreme"}}, "rainfall_depth.24h"),
        ({"rainfall_depth": {"24.h": {"family": "genextreme"}}}, "24.h"),
        ({"rainfall depth": {"24h": {"family": "genextreme"}}}, "rainfall depth"),
        ({"rainfall_depth": {"": {"family": "genextreme"}}}, "frequency.rainfall_depth"),
        ({"rainfall_depth": "genextreme"}, "rainfall_depth"),
        ({"rainfall_depth": {"24h": "genextreme"}}, "24h"),
        ({"rainfall_depth": ["genextreme"]}, "rainfall_depth"),
    ],
)
def test_frequency_refusals_name_the_offending_field(frequency, field):
    document = _base()
    document["frequency"] = frequency
    with pytest.raises(SelectionArtifactError, match=field):
        SelectionArtifact(document)


@pytest.mark.parametrize("frequency", ["genextreme", ["genextreme"], 1])
def test_frequency_must_be_a_table(frequency):
    document = _base()
    document["frequency"] = frequency
    with pytest.raises(SelectionArtifactError, match="frequency"):
        SelectionArtifact(document)


def test_one_bad_entry_among_good_ones_refuses_the_document():
    document = _base()
    document["frequency"] = {
        "rainfall_depth": {"24h": {"family": "genextreme"}, "1h": {"method": "annual-maxima"}},
    }
    with pytest.raises(SelectionArtifactError, match="1h"):
        SelectionArtifact(document)


def test_frequency_only_document_requires_an_identity():
    document = _base()
    document["stamp"]["identities"] = {}
    document["frequency"] = {"rainfall_depth": {"24h": {"family": "genextreme"}}}
    with pytest.raises(UnstampedSelectionError):
        SelectionArtifact(document)
    document["stamp"]["identities"] = {"swg": dict(IDENTITY)}
    artifact = SelectionArtifact(document)
    assert artifact.holds_frequency and artifact.readiness == "none"


def test_document_of_rulings_alone_still_needs_no_identity():
    document = _base()
    document["stamp"]["identities"] = {}
    artifact = SelectionArtifact(document)
    assert artifact.readiness == "none" and not artifact.holds_frequency
    assert artifact.copula_input is None
    assert dict(artifact.frequency) == {}


def test_marginal_selection_still_requires_an_identity():
    document = _with_selection({"copula_input_values": "rank"})
    document["stamp"]["identities"] = {}
    with pytest.raises(UnstampedSelectionError):
        SelectionArtifact(document)


def test_older_form_without_selection_loads_and_keeps_its_literal():
    artifact = SelectionArtifact(_base("modelled-selection:2"))
    assert artifact.rule == "modelled-selection:2"
    assert artifact.copula_input is None
    assert artifact.readiness == "none" and not artifact.holds_frequency


def test_older_form_with_selection_names_the_missing_route():
    document = _with_selection(rule="modelled-selection:2")
    del document["dependence"]
    with pytest.raises(SelectionArtifactError, match=r"copula_input\.copula_input_values"):
        SelectionArtifact(document)


def test_third_form_without_selection_loads_and_keeps_its_literal():
    artifact = SelectionArtifact(_base("modelled-selection:3"))
    assert artifact.rule == "modelled-selection:3"
    assert artifact.readiness == "none" and not artifact.holds_frequency


def test_third_form_with_a_dependence_block_names_the_reselection():
    with pytest.raises(UnsupportedSelectionVersionError, match="fit_setting"):
        SelectionArtifact(_with_selection({"copula_input_values": "rank"}, rule="modelled-selection:3"))


def test_third_form_with_a_selection_and_no_dependence_names_the_current_form():
    document = _with_selection({"copula_input_values": "rank"}, rule="modelled-selection:3")
    del document["dependence"]
    with pytest.raises(UnsupportedSelectionVersionError, match="modelled-selection:4"):
        SelectionArtifact(document)


def test_older_form_with_selection_and_copula_input_is_refused_as_unnamed_key():
    document = _with_selection({"copula_input_values": "rank"}, rule="modelled-selection:2")
    with pytest.raises(SelectionArtifactError, match="copula_input"):
        SelectionArtifact(document)


def test_older_form_does_not_name_frequency():
    document = _base("modelled-selection:2")
    document["frequency"] = {"rainfall_depth": {"24h": {"family": "genextreme"}}}
    with pytest.raises(SelectionArtifactError, match="frequency"):
        SelectionArtifact(document)


def test_first_form_stays_refused_by_name_whatever_it_holds():
    with pytest.raises(UnsupportedSelectionVersionError, match="selection session"):
        SelectionArtifact(_base("modelled-selection:1"))
    with pytest.raises(UnsupportedSelectionVersionError, match="selection session"):
        SelectionArtifact(_with_selection(rule="modelled-selection:1"))


@pytest.mark.parametrize("rule", ["modelled-selection:5", "modelled-selection:0", "modelled-selection", "", None, 3])
def test_other_literals_are_refused(rule):
    document = _base()
    document["rule"] = rule
    with pytest.raises(UnsupportedSelectionVersionError):
        SelectionArtifact(document)


def test_origin_decoder_follows_the_containing_form():
    _, origin = seeded_generator(1, "r", {})
    five = origin.to_document()
    four = {key: value for key, value in five.items() if key != "extensions"}

    current = _base()
    current["stamp"]["seeds"] = {"r": five}
    assert SelectionArtifact(current).stamp.seeds["r"] == origin
    current["stamp"]["seeds"] = {"r": four}
    with pytest.raises(SelectionArtifactError):
        SelectionArtifact(current)

    older = _base("modelled-selection:2")
    older["stamp"]["seeds"] = {"r": four}
    assert SelectionArtifact(older).stamp.seeds["r"] == origin
    older["stamp"]["seeds"] = {"r": five}
    with pytest.raises(SelectionArtifactError):
        SelectionArtifact(older)


def test_nested_toml_tables_load_and_flat_quoted_key_is_refused(tmp_path: Path):
    stamp = """
[stamp.inputs]
[stamp.seeds]
[stamp.identities.swg]
system = "swg"
implementation = "frequency"
code_version = "0"
package_versions = {}
"""
    good = tmp_path / "good.toml"
    good.write_text(
        'rule = "modelled-selection:4"\n'
        "[frequency.rainfall_depth.24h]\n"
        'family = "genextreme"\n'
        'method = "peaks-over-threshold"\n' + stamp,
        encoding="utf-8",
    )
    artifact = load_selection(good)
    assert artifact.frequency_selection("rainfall_depth", "24h") == FrequencySelection(
        "genextreme", "peaks-over-threshold"
    )

    flat = tmp_path / "flat.toml"
    flat.write_text(
        'rule = "modelled-selection:4"\n[frequency."rainfall_depth.24h"]\nfamily = "genextreme"\n' + stamp,
        encoding="utf-8",
    )
    with pytest.raises(SelectionArtifactError, match="rainfall_depth.24h"):
        load_selection(flat)

    inline = tmp_path / "inline.toml"
    inline.write_text(
        'rule = "modelled-selection:4"\nfrequency = {rainfall_depth = {24h = {family = "genextreme"}}}\n' + stamp,
        encoding="utf-8",
    )
    assert load_selection(inline).frequency_selection("rainfall_depth", "24h").family == "genextreme"


def test_load_selection_keeps_the_error_class_for_the_new_refusals(tmp_path: Path):
    path = tmp_path / "bad.toml"
    path.write_text(
        'rule = "modelled-selection:4"\n[frequency.rainfall_depth.24h]\n'
        "[stamp.inputs]\n[stamp.seeds]\n[stamp.identities]\n",
        encoding="utf-8",
    )
    with pytest.raises(SelectionArtifactError, match="family"):
        load_selection(path)


def test_value_objects_reject_bad_construction_directly():
    for route in ("ranks", "", None, 1):
        with pytest.raises(SelectionArtifactError, match="copula_input_values"):
            CopulaInput(route)  # type: ignore[arg-type]
    for family in ("a.b", "", None, 2):
        with pytest.raises(SelectionArtifactError, match="family"):
            FrequencySelection(family)  # type: ignore[arg-type]
    with pytest.raises(SelectionArtifactError, match="method"):
        FrequencySelection("gamma", "annual")


def test_m_out_bound_is_exact_c_over_n_for_integers_only():
    bound = CopulaInput("rank", 1.5)
    assert bound.m_out_bound(3) == 0.5
    assert bound.m_out_bound(1) == 1.5
    for n in (0, -3, 2.0, "3", None, True):
        with pytest.raises(SelectionArtifactError):
            bound.m_out_bound(n)  # type: ignore[arg-type]
