"""Check the selection document's `statistics` and `justifications` tables: loading, lookups and each refusal.

Both tables are optional, so a document without them must still load and answer `None`. Each refusal is a way of
writing an entry a consumer would misread, and each names the table and the address of the entry.
"""

from __future__ import annotations

import copy

import pytest

from multidriver_swg.run_configuration import SelectionArtifact, SelectionArtifactError, load_selection

IDENTITY = {"system": "swg", "implementation": "vine", "code_version": "0", "package_versions": {}}

_TOML = (
    'rule = "modelled-selection:4"\n'
    "[stamp]\ninputs = {}\nseeds = {}\n[stamp.identities.swg]\n"
    'system = "swg"\nimplementation = "vine"\ncode_version = "0"\npackage_versions = {}\n'
    '[statistics]\nrain = ["a", "b"]\n'
    '[justifications."thresholds.rain"]\nwriter = "alice"\ntext = "storm record"\nchoice = "30"\n'
)


def _document(**tables: object) -> dict:
    document: dict = {
        "rule": "modelled-selection:4",
        "stamp": {"inputs": {}, "seeds": {}, "identities": {"swg": copy.deepcopy(IDENTITY)}},
    }
    document.update(tables)
    return document


_GOOD_JUSTIFICATION = {"writer": "alice", "text": "storm record", "choice": "30"}


def test_absent_tables_answer_none():
    artifact = SelectionArtifact(_document())
    assert artifact.statistics("rain") is None
    assert artifact.justification("thresholds.rain") is None


def test_document_with_both_tables_loads_and_answers(tmp_path):
    path = tmp_path / "selection.toml"
    path.write_text(_TOML, encoding="utf-8")
    artifact = load_selection(path)
    assert artifact.statistics("rain") == ("a", "b")
    assert artifact.statistics("other") is None
    assert artifact.justification("thresholds.rain") == _GOOD_JUSTIFICATION


@pytest.mark.parametrize("value", [[], "a", ["a", "a"], ["a", ""], ["a", 1]])
def test_bad_statistics_list_is_refused_naming_the_class(value):
    with pytest.raises(SelectionArtifactError, match="'statistics' entry 'rain'"):
        SelectionArtifact(_document(statistics={"rain": value}))


def test_justification_with_an_unnamed_field_is_refused_naming_the_key():
    entry = {**_GOOD_JUSTIFICATION, "extra": "x"}
    with pytest.raises(SelectionArtifactError, match=r"'justifications' entry 'thresholds.rain'.*'extra'"):
        SelectionArtifact(_document(justifications={"thresholds.rain": entry}))


@pytest.mark.parametrize("field", ["writer", "text", "choice"])
@pytest.mark.parametrize("bad", [None, "", "  "])
def test_justification_field_missing_or_blank_is_refused(field, bad):
    entry = {**_GOOD_JUSTIFICATION}
    if bad is None:
        del entry[field]
    else:
        entry[field] = bad
    with pytest.raises(SelectionArtifactError, match=rf"'justifications' entry 'thresholds.rain' field '{field}'"):
        SelectionArtifact(_document(justifications={"thresholds.rain": entry}))


def test_tables_of_the_wrong_type_are_refused():
    with pytest.raises(SelectionArtifactError, match="'statistics'"):
        SelectionArtifact(_document(statistics=["a"]))
    with pytest.raises(SelectionArtifactError, match="'justifications'"):
        SelectionArtifact(_document(justifications=["a"]))
