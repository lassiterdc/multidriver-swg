"""Tests of the automatic selection procedure `lowest-bic-calibrated` and of the writer that persists its document.

The procedure ranks each class's settings by BIC, recomputes the Cramér-von Mises test for the first-ranked one and takes
it when the p-value is at least 0.05. These tests drive it with a stand-in for the refit and the test, so that each
setting's p-value is stated by the test and no vine is fitted: what they hold is the ranking, the p-value rule, the
refusal that names every setting tried, and the stamp.
"""

from __future__ import annotations

import copy
import json
import tomllib
from pathlib import Path

import pytest

from multidriver_swg.dependence_modelling import diagnostics, selection_procedure
from multidriver_swg.dependence_modelling.cvm import CvmResult
from multidriver_swg.dependence_modelling.selection_procedure import (
    CALIBRATION_REPLICATES,
    PROCEDURE_NAME,
    SelectionProcedureError,
    lowest_bic_calibrated,
)
from multidriver_swg.run_configuration import FitSetting

FIXTURES = Path(__file__).parent / "fixtures"
VOCABULARY = json.loads((FIXTURES / "modelled_statistics.json").read_text(encoding="utf-8"))
CLASSES = tuple(VOCABULARY)

# Five settings in the order the grid holds them; the test gives each its BIC and, in each test, its p-value.
GRID = (
    FitSetting("aic", "mle", "tau", False),
    FitSetting("bic", "mle", "tau", False),
    FitSetting("loglik", "itau", "rho", True),
    FitSetting("aic", "itau", "hoeffd", False),
    FitSetting("bic", "itau", "mcor", True),
)
# The BIC of each grid position: position 4 is lowest, positions 1 and 2 tie, position 3 is not a number, position 0 is highest.
BIC = (10.0, 5.0, 5.0, float("nan"), 1.0)


def _record(setting: FitSetting, bic: float) -> dict:
    return {
        "setting": {
            "selection_criterion": setting.selection_criterion,
            "parametric_method": setting.parametric_method,
            "tree_criterion": setting.tree_criterion,
            "select_trunc_lvl": setting.select_trunc_lvl,
        },
        "bic": bic,
    }


def _records() -> dict:
    return {name: [_record(setting, bic) for setting, bic in zip(GRID, BIC, strict=True)] for name in CLASSES}


def _document() -> dict:
    return {
        "rule": "modelled-selection:4",
        "selection": [f"{name}.{statistic}.gamma.identity" for name in CLASSES for statistic in VOCABULARY[name]],
        "copula_input": {"copula_input_values": "rank"},
        "stamp": {"identities": {"swg": {"system": "swg", "implementation": "x", "code_version": "0"}}, "seeds": {}},
    }


@pytest.fixture
def calibration(monkeypatch):
    """Replace the refit and the test: `p_values` maps a grid position to the p-value the test returns for that setting."""
    state = {"p_values": {}, "calls": [], "replicates": set()}

    def refit(name, statistics, table, setting, generator):
        return (name, setting)

    def cvm_test(fitted, table, route, replicates, alpha, generator):
        name, setting = fitted
        position = GRID.index(setting)
        state["calls"].append((name, position))
        state["replicates"].add((replicates, alpha))
        p_value = state["p_values"].get(position, 0.0)
        if p_value is None:
            return CvmResult(0.1, replicates, 1, "a replicate did not refit", None, None, None)
        return CvmResult(0.1, replicates, 0, None, p_value, 0.01, "fail to reject" if p_value >= alpha else "reject")

    monkeypatch.setattr(selection_procedure, "refit", refit)
    monkeypatch.setattr(selection_procedure, "cvm_test", cvm_test)
    return state


DIAGNOSTICS_EVIDENCE = ("dependence_diagnostics/dependence_diagnostics.json", "a" * 64)


def _run(document=None, records=None, diagnostics_evidence=DIAGNOSTICS_EVIDENCE):
    return lowest_bic_calibrated(
        records if records is not None else _records(),
        document if document is not None else _document(),
        accepted_marginals=FIXTURES / "accepted_marginals.json",
        copula_input=FIXTURES / "copula_input.json",
        seed=7,
        diagnostics_evidence=diagnostics_evidence,
    )


def test_settings_are_tried_in_bic_order_with_ties_in_grid_order_and_a_non_number_is_never_ranked(calibration):
    """Property: the first-ranked setting is the lowest BIC, ties go to the setting earlier in the record, a BIC that is not a number is skipped, and the first setting that calibrates is chosen.

    Class: five settings with distinct, tied and undefined BIC, in one record per class.
    Why it is required: the choice is the procedure's whole content, and a ranking by anything else (record order, descending BIC, a tie broken by the later setting) picks a different model with no failing line.
    Killed by: sorting descending, ignoring the tie rule, ranking the undefined BIC, or taking the first record.
    """
    calibration["p_values"] = {4: 0.01, 1: 0.5, 2: 0.9}

    completed = _run()

    for name in CLASSES:
        assert [position for call_class, position in calibration["calls"] if call_class == name] == [4, 1]
    entries = {entry["event_class"]: entry for entry in completed["dependence"]}
    assert list(entries) == list(CLASSES)
    for name in CLASSES:
        assert entries[name]["fit_setting"] == {
            "selection_criterion": "bic",
            "parametric_method": "mle",
            "tree_criterion": "tau",
            "select_trunc_lvl": False,
        }
        assert entries[name]["marginals"] == [f"{name}.{statistic}.gamma.identity" for statistic in VOCABULARY[name]]


@pytest.mark.parametrize(("p_value", "chosen"), [(0.05, 4), (0.0499, 1), (0.9, 4)])
def test_a_setting_is_taken_when_its_p_value_is_at_least_the_threshold_and_not_below_it(calibration, p_value, chosen):
    """Property: a recomputed p-value equal to 0.05 selects the setting, one just under moves to the next, and the test is run at B = 499 and level 0.05.

    Class: the boundary of the rule and one value well above it.
    Why it is required: the rule is 'at least 0.05', so a strict comparison would refuse every setting that lands exactly on the threshold.
    Killed by: comparing with '>' instead of '>=', or recomputing at another replicate count.
    """
    calibration["p_values"] = {4: p_value, 1: 0.5}

    completed = _run()

    assert {entry["fit_setting"]["tree_criterion"] for entry in completed["dependence"]} == {
        GRID[chosen].tree_criterion
    }
    assert {entry["fit_setting"]["parametric_method"] for entry in completed["dependence"]} == {
        GRID[chosen].parametric_method
    }
    assert calibration["replicates"] == {(CALIBRATION_REPLICATES, 0.05)}
    assert CALIBRATION_REPLICATES == 499


def test_a_failed_calibration_is_not_taken_and_the_next_setting_is_tried(calibration):
    """Property: a setting whose recomputed test failed to calibrate (no p-value) is not selected, and the next-ranked setting is tried.

    Class: a calibrated-or-not result for the first-ranked setting.
    Why it is required: a failed calibration carries no p-value, so reading it as a pass would select a setting nothing was shown for.
    Killed by: treating a missing p-value as a pass.
    """
    calibration["p_values"] = {4: None, 1: 0.2}

    completed = _run()

    for name in CLASSES:
        assert [position for call_class, position in calibration["calls"] if call_class == name] == [4, 1]
    assert {entry["fit_setting"]["selection_criterion"] for entry in completed["dependence"]} == {"bic"}


def test_when_no_setting_calibrates_the_refusal_names_every_setting_tried_in_bic_order(calibration):
    """Property: with no setting reaching the threshold the procedure refuses, naming the class, B, and every ranked setting in BIC order, and never the setting with no BIC.

    Class: all four rankable settings failing, one with no p-value.
    Why it is required: the person who reads the refusal has to choose by hand, and needs to see which settings were tried and in what order.
    Killed by: naming only the last setting, dropping the order, or trying (and naming) the setting with an undefined BIC.
    """
    calibration["p_values"] = {4: 0.01, 1: 0.02, 2: None, 0: 0.03}

    with pytest.raises(SelectionProcedureError) as caught:
        _run()

    message = str(caught.value)
    first_class = CLASSES[0]
    assert repr(first_class) in message and f"B = {CALIBRATION_REPLICATES}" in message
    positions = [message.index(diagnostics.setting_key(GRID[position])) for position in (4, 1, 2, 0)]
    assert positions == sorted(positions)
    assert diagnostics.setting_key(GRID[3]) not in message
    assert "BIC 1" in message and "p = 0.01" in message


def test_a_class_with_no_ranked_setting_is_refused_and_a_missing_record_is_refused(calibration):
    """Property: a class whose every BIC is undefined is refused naming that no setting can be ranked, and a class the record does not hold is refused naming the class.

    Class: the two shapes of an unusable record.
    Why it is required: choosing from nothing would write a document with an arbitrary setting.
    Killed by: falling back to the first record, or skipping the class.
    """
    unusable = _records()
    unusable[CLASSES[0]] = [_record(setting, float("nan")) for setting in GRID]
    with pytest.raises(SelectionProcedureError, match="no setting with a finite BIC"):
        _run(records=unusable)

    missing = _records()
    del missing[CLASSES[1]]
    with pytest.raises(SelectionProcedureError, match=repr(CLASSES[1])):
        _run(records=missing)

    assert calibration["calls"] == []


def test_the_completed_document_names_the_procedure_in_the_stamp_and_leaves_the_input_unchanged(calibration):
    """Property: the returned document keeps every marginal, carries the procedure's name as the `dependence-modelling` identity's implementation and its seed origin, and the document given is not edited.

    Class: the stamp contract of DR-10, which every route must meet.
    Why it is required: the stamp is how a reader of the document tells which route chose, and a procedure that edited its input would change a document it only read.
    Killed by: recording another name, leaving the stamp alone, or editing the input in place.
    """
    calibration["p_values"] = {4: 0.5}
    document = _document()
    before = copy.deepcopy(document)

    completed = _run(document)

    assert document == before
    identity = completed["stamp"]["identities"][selection_procedure.SYSTEM]
    assert identity["implementation"] == PROCEDURE_NAME == "lowest-bic-calibrated"
    assert selection_procedure.SYSTEM in completed["stamp"]["seeds"]
    assert completed["stamp"]["identities"]["swg"] == before["stamp"]["identities"]["swg"]
    assert completed["stamp"]["inputs"]["dependence"] == {
        "path": DIAGNOSTICS_EVIDENCE[0],
        "sha256": DIAGNOSTICS_EVIDENCE[1],
    }
    assert completed["selection"] == before["selection"]


def test_the_stamp_keeps_existing_inputs_and_records_the_dependence_evidence(calibration):
    """Property: the completed document's `stamp.inputs` keeps the entries already present and records the dependence evidence's path and sha256 under `dependence`.

    Class: a document whose stamp already holds an input entry, completed by the procedure.
    Why it is required: the evidence record is how a view decides whether the procedure chose on the same diagnostics bytes, and the writer replaces the whole document, so an existing input entry must survive while the dependence record is added.
    Killed by: replacing the inputs table, writing the evidence under another key, or omitting the digest.
    """
    calibration["p_values"] = {4: 0.5}
    document = _document()
    document["stamp"]["inputs"] = {"source": "test"}
    evidence = ("dependence_diagnostics/dependence_diagnostics.json", "b" * 64)

    completed = _run(document, diagnostics_evidence=evidence)

    assert completed["stamp"]["inputs"] == {
        "source": "test",
        "dependence": {"path": evidence[0], "sha256": evidence[1]},
    }


def test_the_writer_gives_text_the_reader_reads_back_for_any_string_the_document_holds():
    """Property: the TOML the writer produces reads back to the mapping it was given, for strings with quotes, a backslash, a newline, accents and a character outside the basic plane.

    Class: the free text of a document (a pooling ruling's justification), which the writer rewrites whole when a procedure completes the document.
    Why it is required: the writer replaces the person's document, so text the reader then refuses would leave the run with no document it can read.
    Killed by: an escape the reader does not accept (a surrogate pair for a character outside the basic plane).
    """
    texts = ['say "hi" \\ there', "line one\nline two\ttabbed", "café Δ 水", "rain \U0001f327 gauge"]
    for text in texts:
        document = {"rule": "modelled-selection:4", "pooling": {"x": {"decision": "d", "justification": text}}}
        assert tomllib.loads(selection_procedure.dumps(document)) == document, text


def test_the_writer_replaces_the_document_whole_and_leaves_no_partial_file(tmp_path):
    """Property: writing replaces the file with the new text and leaves no staging file beside it.

    Class: a document written over an existing one.
    Why it is required: a half-written selection document would be read by the next preparation as the person's choice.
    Killed by: writing in place, or leaving the `.partial` file.
    """
    target = tmp_path / "selection.toml"
    target.write_text("rule = 'old'\n", encoding="utf-8")

    selection_procedure.write_selection(target, {"rule": "modelled-selection:4", "selection": ["a.b.c.d"]})

    assert tomllib.loads(target.read_text(encoding="utf-8")) == {
        "rule": "modelled-selection:4",
        "selection": ["a.b.c.d"],
    }
    assert [path.name for path in tmp_path.iterdir()] == ["selection.toml"]


HARD_STRINGS = [
    "",
    "a\u2028b",
    "a\u0085b",
    "\ufeffstart",
    "mid\ufeffdle",
    "x" * 200_000 + '"' + "y" * 1000,
    "".join(chr(code) for code in range(0x20)) + "\x7f",
    "\U0001f327\U0010ffff\U00010000",
    "ends with \\",
    '"""',
    "a\r\nb",
]
HARD_KEYS = ["a.b", "has space", "", "ünïcode", 'quo"te', "back\\slash", "a=b", "[x]", "new\nline", "\U0001f327"]


@pytest.mark.parametrize("text", HARD_STRINGS, ids=range(len(HARD_STRINGS)))
def test_the_writer_round_trips_separators_controls_a_bom_and_very_long_text(text):
    """Property: strings the reader treats specially (separators, controls, a byte order mark, an empty or very long string, characters at the top of the range) read back unchanged.

    Class: the characters a person's free text can hold beyond ordinary prose.
    Why it is required: the writer escapes by hand, so a character it passes through or escapes wrongly is a document the reader refuses or reads differently.
    Killed by: escaping too little (a raw control character) or too much (a changed value).
    """
    document = {"rule": "modelled-selection:4", "pooling": {"x": {"justification": text}}}
    assert tomllib.loads(selection_procedure.dumps(document)) == document


@pytest.mark.parametrize("key", HARD_KEYS, ids=range(len(HARD_KEYS)))
def test_the_writer_round_trips_keys_that_are_not_bare(key):
    """Property: a table key or an array-of-tables key with a dot, a space, a quote, a bracket, an equals sign, a newline, an accent, no characters or a character outside the basic plane reads back as the same key.

    Class: the keys of a document's own tables (a statistic or a duration is a key of the pooling and frequency tables).
    Why it is required: a key written bare or escaped wrongly changes the table's path or is refused.
    Killed by: writing such a key bare, or escaping it with the value escape that the reader refuses.
    """
    document = {"rule": "r", key: {"inner": 1}, "list": [{key: 2}]}
    assert tomllib.loads(selection_procedure.dumps(document)) == document


def test_a_lone_surrogate_is_refused_and_not_written(tmp_path):
    """Property: a string holding a lone surrogate (which no UTF-8 file can carry) is refused with the procedure's error and the file is left as it was.

    Class: a value the reader could never hold.
    Why it is required: writing it would replace the document with text the reader refuses or with an encoding error halfway.
    Killed by: passing the character through to the file.
    """
    target = tmp_path / "selection.toml"
    target.write_text("rule = 'old'\n", encoding="utf-8")

    with pytest.raises(SelectionProcedureError, match="lone surrogate"):
        selection_procedure.write_selection(target, {"rule": "r", "pooling": {"x": {"justification": "a\ud800b"}}})

    assert target.read_text(encoding="utf-8") == "rule = 'old'\n"
    assert [path.name for path in tmp_path.iterdir()] == ["selection.toml"]


@pytest.mark.parametrize("mode", ["unparseable", "other values"])
def test_a_text_that_does_not_read_back_to_the_document_never_replaces_the_file(tmp_path, monkeypatch, mode):
    """Property: when the text the writer produced is not TOML, or reads back to other values than the document holds, the writer refuses, the existing file keeps its bytes and no staging file is left.

    Class: the two ways the read-back check can fail.
    Why it is required: the read-back check is the guarantee that a document the reader could read is never replaced by one it could not; a check that raised after replacing, or after staging a file, would not give it.
    Killed by: replacing before the check, comparing nothing, or leaving the staged file on a refusal.
    """
    target = tmp_path / "selection.toml"
    target.write_text("rule = 'old'\n", encoding="utf-8")
    bad = "this is = = not toml\n" if mode == "unparseable" else 'rule = "other"\n'
    monkeypatch.setattr(selection_procedure, "dumps", lambda document: bad)

    with pytest.raises(SelectionProcedureError, match="left as it was"):
        selection_procedure.write_selection(target, {"rule": "modelled-selection:4"})

    assert target.read_bytes() == b"rule = 'old'\n"
    assert [path.name for path in tmp_path.iterdir()] == ["selection.toml"]


def test_a_document_with_text_outside_the_basic_plane_is_written_as_a_file_the_reader_loads(tmp_path):
    """Property: writing a document holding such text puts a UTF-8 file in place that tomllib loads back to the document.

    Class: the whole write, through the file, for the case that failed before the repair.
    Why it is required: the dumps check does not cover the encoding of the file the writer replaces the document with.
    Killed by: writing the file in another encoding.
    """
    target = tmp_path / "selection.toml"
    document = {"rule": "modelled-selection:4", "pooling": {"x": {"justification": "rain \U0001f327 gauge"}}}

    selection_procedure.write_selection(target, document)

    with target.open("rb") as handle:
        assert tomllib.load(handle) == document
