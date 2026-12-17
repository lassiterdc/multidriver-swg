"""Check the pre-run step's refusal of the `rank` copula-input route on the pre-refactor side.

The pre-refactor side of the copula-input pair offers only the legacy unclipped `fitted-marginal` table, so a run
that selects it and whose selection document names `rank` is refused before any record is written, with the value
named. The step is driven over a committed copy and a full estate, as `test_pre_run.py` drives it, because the check
reads two facts the step holds only there: the side selection the configuration derives and the loaded selection
document.

Every check names the wrong implementation it is red under.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from multidriver_swg.workflow.pre_run import PreRunError
from multidriver_swg.workflow.run_start import RUN_START_FILE
from tests.workflow.conftest import ToolkitCopy
from tests.workflow.test_pre_run import VALID_SELECTION, _estate, _prepare

PRE_REFACTOR_RUN = "pre_refactor_method = true\n"


def _select_pre_refactor_side(configuration: Path) -> None:
    """Add the run-wide pre-refactor toggle to the configuration, as a top-level key before its first table."""
    text = configuration.read_text(encoding="utf-8")
    configuration.write_text(text.replace("seed = 12345\n", f"seed = 12345\n{PRE_REFACTOR_RUN}", 1), encoding="utf-8")


def test_a_pre_refactor_run_whose_selection_names_rank_is_refused_with_the_value_named(
    tmp_path: Path, toolkit_copy: ToolkitCopy, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Property: the step raises `PreRunError` naming `rank` when the run selects the pre-refactor side and the selection document names it, and writes no record.

    Class: a full estate whose configuration switches every pair to its pre-refactor side and whose selection
    document names `rank`.
    Why it is required: the pre-refactor side cannot compute the route, and a run that went on would record a
    route value its output was not computed under.
    What kills it: omitting the call from the step, reading the document's route value from the wrong field, or
    refusing after the record is written.
    Second correct implementation: the check called after the delegation reload instead of before the target
    list; the same refusal and the same absent record.
    """
    estate = _estate(tmp_path, toolkit_copy)
    _select_pre_refactor_side(estate.configuration)
    estate.selection.write_text(VALID_SELECTION, encoding="utf-8")

    with pytest.raises(PreRunError, match="'rank'"):
        _prepare(monkeypatch, toolkit_copy, estate)

    assert not (estate.run_output / RUN_START_FILE).exists()


def test_a_pre_refactor_run_whose_selection_names_fitted_marginal_is_not_refused(
    tmp_path: Path, toolkit_copy: ToolkitCopy, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Property: the same pre-refactor run with `fitted-marginal` in the selection document is prepared.

    Class: the refusal's other value, which the pre-refactor side offers.
    Why it is required: a check that refuses every selection on the pre-refactor side would stop the legacy
    replay it exists to keep reachable.
    What kills it: refusing on the side alone, whatever route the document names.
    Second correct implementation: comparing the route value against the pair's offered set; the same result.
    """
    estate = _estate(tmp_path, toolkit_copy)
    _select_pre_refactor_side(estate.configuration)
    estate.selection.write_text(
        VALID_SELECTION.replace('copula_input_values = "rank"', 'copula_input_values = "fitted-marginal"'),
        encoding="utf-8",
    )

    record = _prepare(monkeypatch, toolkit_copy, estate)

    assert record.judgement == "present"


def test_a_current_side_run_whose_selection_names_rank_is_not_refused(
    tmp_path: Path, toolkit_copy: ToolkitCopy, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Property: with no pair switched to its pre-refactor side, a selection naming `rank` is prepared.

    Class: the default configuration over a selection document that names `rank`.
    Why it is required: `rank` is the current side's route; refusing it there would remove the route.
    What kills it: refusing `rank` whatever side the run selected.
    Second correct implementation: reading the side through `side_for` or through the record's own mapping; the
    same result.
    """
    estate = _estate(tmp_path, toolkit_copy)
    estate.selection.write_text(VALID_SELECTION, encoding="utf-8")

    record = _prepare(monkeypatch, toolkit_copy, estate)

    assert record.judgement == "present"
