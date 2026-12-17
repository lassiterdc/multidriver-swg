"""Check the selection document's `lag_supports` table: typed keys, the closed entry, and each refusal.

The table is optional, so a document without it must still load and request nothing. Each refusal is a way
of writing an entry that a consumer would misread: a key of the wrong type, a scalar key and a one-element
array key collapsed into one, or a requested fit that names another class or statistic than the sample it
is a fit of. Each refusal names the entry index and the field, because an operator repairing a long
document needs the entry, not the line.
"""

from __future__ import annotations

import copy
from pathlib import Path

import pytest

from multidriver_swg.run_configuration import (
    SelectionArtifact,
    SelectionArtifactError,
    load_selection,
)
from multidriver_swg.run_configuration.selection_artifact import FitIdentifier, LagSupportRequest, render_lag_supports

IDENTITY = {"system": "swg", "implementation": "vine", "code_version": "0", "package_versions": {}}

_TOML_HEADER = (
    'rule = "modelled-selection:4"\n'
    "[stamp]\ninputs = {}\nseeds = {}\n[stamp.identities.swg]\n"
    'system = "swg"\nimplementation = "vine"\ncode_version = "0"\npackage_versions = {}\n'
)


def _document(*entries: object, rule: str = "modelled-selection:4") -> dict:
    document: dict = {
        "rule": rule,
        "stamp": {"inputs": {}, "seeds": {}, "identities": {"swg": copy.deepcopy(IDENTITY)}},
    }
    if entries:
        document["lag_supports"] = list(entries)
    return document


def _entry(**fields: object) -> dict:
    return {"key": "rain", "class": "compound", "statistic": "rain_depth", **fields}


def test_absent_table_requests_no_support():
    assert SelectionArtifact(_document()).lag_supports == ()


def test_entry_is_read_with_its_key_form_and_no_fit_unless_requested():
    (request,) = SelectionArtifact(_document(_entry())).lag_supports
    assert request.key == "rain"
    assert request.event_class == "compound"
    assert request.statistic == "rain_depth"
    assert request.fit_identifier is None


def test_requested_fit_is_parsed_to_a_fit_identifier():
    entry = _entry(fit_identifier="compound.rain_depth.gamma.identity")
    (request,) = SelectionArtifact(_document(entry)).lag_supports
    assert request.fit_identifier == FitIdentifier.parse("compound.rain_depth.gamma.identity")


def test_scalar_key_and_one_element_array_key_are_two_keys():
    document = _document(_entry(key="rain"), _entry(key=["rain"]), _entry(key=["rain", "surge"]))
    keys = [request.key for request in SelectionArtifact(document).lag_supports]
    assert keys == ["rain", ("rain",), ("rain", "surge")]
    assert len(set(keys)) == 3


def test_entry_order_is_kept():
    document = _document(_entry(key="b"), _entry(key="a"))
    assert [request.key for request in SelectionArtifact(document).lag_supports] == ["b", "a"]


@pytest.mark.parametrize("missing", ["key", "class", "statistic"])
def test_missing_required_field_is_refused_by_entry_and_field(missing):
    good = _entry(key="ok")
    bad = _entry()
    del bad[missing]
    with pytest.raises(SelectionArtifactError, match=rf"entry 1.*{missing}"):
        SelectionArtifact(_document(good, bad))


def test_unknown_field_is_refused_by_entry_and_field():
    with pytest.raises(SelectionArtifactError, match=r"entry 0.*'goodness_of_fit'"):
        SelectionArtifact(_document(_entry(goodness_of_fit=0.5)))


@pytest.mark.parametrize(
    "key", [1, 1.5, True, None, "", "   ", [], [""], ["rain", " "], ["rain", 1], [["rain"]], {"a": 1}]
)
def test_key_of_another_type_is_refused_by_entry_and_field(key):
    with pytest.raises(SelectionArtifactError, match=r"entry 0 field 'key'"):
        SelectionArtifact(_document(_entry(key=key)))


@pytest.mark.parametrize("field", ["class", "statistic"])
@pytest.mark.parametrize("value", [1, None, "", "  ", ["compound"]])
def test_class_and_statistic_must_be_non_empty_strings(field, value):
    with pytest.raises(SelectionArtifactError, match=rf"entry 0 field '{field}'"):
        SelectionArtifact(_document(_entry(**{field: value})))


def test_repeated_scalar_key_is_refused_naming_the_second_entry():
    with pytest.raises(SelectionArtifactError, match=r"entry 1 repeats the key 'rain'"):
        SelectionArtifact(_document(_entry(), _entry(statistic="other")))


def test_repeated_tuple_key_is_refused():
    with pytest.raises(SelectionArtifactError, match=r"entry 1 repeats the key"):
        SelectionArtifact(_document(_entry(key=["a", "b"]), _entry(key=["a", "b"])))


@pytest.mark.parametrize("spelling", [1, None, ["compound.rain_depth.gamma.identity"], "gamma", "", "a..c.d"])
def test_unparsable_fit_identifier_is_refused_by_entry_and_field(spelling):
    with pytest.raises(SelectionArtifactError, match=r"entry 0 field 'fit_identifier'"):
        SelectionArtifact(_document(_entry(fit_identifier=spelling)))


@pytest.mark.parametrize(
    ("spelling", "component"),
    [
        ("other.rain_depth.gamma.identity", "class"),
        ("compound.surge.gamma.identity", "statistic"),
    ],
)
def test_fit_identifier_naming_another_class_or_statistic_is_refused(spelling, component):
    with pytest.raises(SelectionArtifactError, match=rf"entry 0 field 'fit_identifier'.*{component}"):
        SelectionArtifact(_document(_entry(fit_identifier=spelling)))


@pytest.mark.parametrize("declared", [{"key": "rain"}, "rain", 1, [[]], ["rain"], [None]])
def test_table_that_is_not_an_array_of_tables_is_refused(declared):
    document = _document()
    document["lag_supports"] = declared
    with pytest.raises(SelectionArtifactError, match="lag_supports"):
        SelectionArtifact(document)


def test_undeclared_class_statistic_or_fit_is_not_this_documents_refusal():
    entry = _entry(**{"class": "atlantis"}, statistic="junk", fit_identifier="atlantis.junk.gamma.identity")
    (request,) = SelectionArtifact(_document(entry)).lag_supports
    assert request.event_class == "atlantis"


def test_second_form_does_not_name_the_table():
    with pytest.raises(SelectionArtifactError, match="lag_supports"):
        SelectionArtifact(_document(_entry(), rule="modelled-selection:2"))


def test_array_of_tables_in_a_toml_file_keeps_scalar_and_array_keys_apart(tmp_path: Path):
    path = tmp_path / "selection.toml"
    path.write_text(
        _TOML_HEADER
        + '[[lag_supports]]\nkey = "rain"\nclass = "compound"\nstatistic = "rain_depth"\n'
        + '[[lag_supports]]\nkey = ["rain"]\nclass = "compound"\nstatistic = "rain_depth"\n'
        + 'fit_identifier = "compound.rain_depth.gamma.identity"\n',
        encoding="utf-8",
    )
    first, second = load_selection(path).lag_supports
    assert (first.key, first.fit_identifier) == ("rain", None)
    assert second.key == ("rain",) and second.fit_identifier is not None


def test_toml_repeated_key_error_carries_the_path(tmp_path: Path):
    path = tmp_path / "selection.toml"
    path.write_text(
        _TOML_HEADER
        + '[[lag_supports]]\nkey = "rain"\nclass = "c"\nstatistic = "s"\n'
        + '[[lag_supports]]\nkey = "rain"\nclass = "c"\nstatistic = "s"\n',
        encoding="utf-8",
    )
    with pytest.raises(SelectionArtifactError, match=r"selection\.toml.*entry 1 repeats"):
        load_selection(path)


def _written_then_loaded(tmp_path: Path, requests: list[LagSupportRequest]) -> tuple[LagSupportRequest, ...]:
    path = tmp_path / "selection.toml"
    path.write_text(_TOML_HEADER + render_lag_supports(requests), encoding="utf-8")
    return load_selection(path).lag_supports


def test_written_scalar_and_one_element_array_keys_load_back_as_two_keys(tmp_path: Path):
    fit = FitIdentifier.parse("compound.rain_depth.gamma.identity")
    requests = [
        LagSupportRequest("rain", "compound", "rain_depth"),
        LagSupportRequest(("rain",), "compound", "rain_depth", fit),
        LagSupportRequest(("rain", "surge"), "compound", "rain_depth"),
    ]
    assert _written_then_loaded(tmp_path, requests) == tuple(requests)


def test_written_text_with_awkward_characters_loads_back_unchanged(tmp_path: Path):
    requests = [
        LagSupportRequest('a "b"\\c\u00e9\n', "c\tx", "s'"),
        LagSupportRequest(("\u00fc", "x y"), "c", "s"),
    ]
    assert _written_then_loaded(tmp_path, requests) == tuple(requests)


def test_no_requests_render_nothing():
    assert render_lag_supports([]) == ""


@pytest.mark.parametrize(
    "requests",
    [
        [LagSupportRequest("", "c", "s")],
        [LagSupportRequest((), "c", "s")],
        [LagSupportRequest("k", "c", "s"), LagSupportRequest("k", "c", "t")],
        [LagSupportRequest("k", "c", "s", FitIdentifier.parse("other.s.gamma.identity"))],
    ],
)
def test_writer_refuses_a_request_the_loader_would_refuse(requests):
    with pytest.raises(SelectionArtifactError, match="lag_supports"):
        render_lag_supports(requests)
