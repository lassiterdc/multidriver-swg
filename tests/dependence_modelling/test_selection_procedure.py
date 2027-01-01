"""Tests of the automatic selection procedure `lowest-bic-calibrated` and of the replacements it returns.

The procedure ranks each class's settings by BIC, recomputes the Cramér-von Mises test for the first-ranked one and takes
it when the p-value is at least 0.05. These tests drive it with a stand-in for the refit and the test, so that each
setting's p-value is stated by the test and no vine is fitted: what they hold is the ranking, the p-value rule, the
refusal that names every setting tried, the stamp, and that the procedure's replacements complete a document in one write.
"""

from __future__ import annotations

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
from multidriver_swg.run_configuration import FitSetting, load_selection, update_selection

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

    def cvm_test(fitted, table, route, replicates, alpha, generator, *, marginals=None):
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
    entries = {entry["event_class"]: entry for entry in completed[("dependence",)]}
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

    assert {entry["fit_setting"]["tree_criterion"] for entry in completed[("dependence",)]} == {
        GRID[chosen].tree_criterion
    }
    assert {entry["fit_setting"]["parametric_method"] for entry in completed[("dependence",)]} == {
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
    assert {entry["fit_setting"]["selection_criterion"] for entry in completed[("dependence",)]} == {"bic"}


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


def test_the_replacements_name_the_procedure_in_the_stamp_and_leave_the_input_unchanged(calibration):
    """Property: the replacements carry the procedure's name as the `dependence-modelling` identity's implementation, its seed origin and its evidence record, and the document given is not edited.

    Class: the stamp contract of the selection procedure, which every route must meet.
    Why it is required: the stamp is how a reader of the document tells which route chose, and a procedure that edited its input would change a document it only read.
    Killed by: recording another name, omitting the seed origin or the evidence digest, or editing the input in place.
    """
    calibration["p_values"] = {4: 0.5}
    document = _document()
    before = json.loads(json.dumps(document))

    replacements = _run(document)

    assert document == before
    assert set(replacements) == {
        ("dependence",),
        ("stamp", "inputs", "dependence"),
        ("stamp", "seeds", selection_procedure.SYSTEM),
        ("stamp", "identities", selection_procedure.SYSTEM),
    }
    identity = replacements[("stamp", "identities", selection_procedure.SYSTEM)]
    assert identity["implementation"] == PROCEDURE_NAME == "lowest-bic-calibrated"
    assert replacements[("stamp", "inputs", "dependence")] == {
        "path": DIAGNOSTICS_EVIDENCE[0],
        "sha256": DIAGNOSTICS_EVIDENCE[1],
    }


_COMMENTED_MARGINALS = """# written by hand
rule = "modelled-selection:4"
selection = [
__SELECTION__]

[copula_input]
copula_input_values = "rank"

[stamp.inputs]
source = "test"  # the person's own entry

[stamp.seeds]

[stamp.identities.swg]
system = "swg"
implementation = "x"
code_version = "0"
package_versions = {}
"""


def test_the_replacements_complete_a_commented_document_in_one_write_and_keep_what_was_written(calibration, tmp_path):
    """Property: writing the procedure's replacements gives a document `load_selection` reads at readiness `complete`, with one dependence entry per class, the stamp's existing input entry and every comment kept, and no staging file left.

    Class: a hand-written marginals document with comments, completed for two classes in one `update_selection` call.
    Why it is required: the delegated completion used to rewrite the whole document from a parsed copy, which dropped the person's comments and could leave a half-written file; the one writer keeps every byte the replacements do not name.
    Killed by: rewriting the document from a mapping, merging the inputs table field by field, or writing in place.
    """
    calibration["p_values"] = {4: 0.5}
    document = _document()
    lines = "".join(f'  "{name}",  # kept as written\n' for name in document["selection"])
    path = tmp_path / "selection.toml"
    path.write_text(_COMMENTED_MARGINALS.replace("__SELECTION__", lines), encoding="utf-8")

    update_selection(path, _run(document))

    written = path.read_text(encoding="utf-8")
    assert "# written by hand" in written and "# kept as written" in written and "# the person's own entry" in written
    completed = load_selection(path)
    assert completed.readiness == "complete"
    assert [entry.event_class for entry in completed.dependence] == list(CLASSES)
    assert completed.stamp.inputs["source"] == "test"
    assert completed.stamp.inputs["dependence"] == {"path": DIAGNOSTICS_EVIDENCE[0], "sha256": DIAGNOSTICS_EVIDENCE[1]}
    assert completed.stamp.identities[selection_procedure.SYSTEM].implementation == PROCEDURE_NAME
    assert tomllib.loads(written)["stamp"]["identities"]["swg"]["implementation"] == "x"
    assert [entry.name for entry in tmp_path.iterdir()] == ["selection.toml"]
