"""Review checks of DR-16: what a review stop cuts, which addresses it asks for, and what a procedure is excused."""

from __future__ import annotations

import json
import tomllib
from pathlib import Path

import pytest

import multidriver_swg.dependence_modelling.selection_procedure as selection_procedure
from multidriver_swg.interactive_decision_support.judgements import JUDGEMENTS
from multidriver_swg.workflow.graph import GRAPH
from multidriver_swg.workflow.ruling_stop import evidence_rows, review_cut, stop_targets
from tests.workflow import test_pre_run as pre
from tests.workflow import test_review_stop_at_judgements as table
from tests.workflow.conftest import ToolkitCopy


def _rule(name: str):
    return next(rule for rule in GRAPH if rule.name == name)


@pytest.mark.parametrize("key", sorted(table.EXPECTED_EVIDENCE_ROWS))
def test_no_used_by_row_of_an_unconfirmed_judgement_is_still_built(tmp_path: Path, key: str) -> None:
    table._write_evidence(tmp_path, key)
    selection = table._selection_with_records(tmp_path, ())
    record = table._record()
    row = evidence_rows()[key]

    def review(rule):
        if rule.name != row:
            return set()
        return review_cut(rule, run_output=tmp_path, run_start=record, selection_document=selection)

    kept = {target.split("/", 1)[0] for target in stop_targets(record.targets, lambda rule: (), review=review)}

    used_by = next(judgement for judgement in JUDGEMENTS if judgement.key == key).used_by
    assert kept & set(used_by) == set()


def test_a_ruling_the_licence_does_not_require_asks_for_no_confirmation(tmp_path: Path) -> None:
    table._write_evidence(tmp_path, "pooling")
    licence = tmp_path / "observed_record_licence" / "licence.json"
    licence.write_text(json.dumps({"required_entries": ["rain.rain_window_depth_24h"]}), encoding="utf-8")
    selection = table._selection_with_records(tmp_path, ("pooling",))
    selection["pooling"]["a_statistic_this_run_never_pools"] = {"decision": "pool", "writer": "tester"}

    cut = review_cut(
        _rule("observed_record_licence"), run_output=tmp_path, run_start=table._record(), selection_document=selection
    )

    assert cut == set()


def test_a_dependence_the_procedure_chose_is_not_reviewed_on_the_next_start(
    tmp_path: Path, toolkit_copy: ToolkitCopy, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setitem(
        selection_procedure.ROUTES, "stand-in", lambda records, document, **inputs: pre._stand_in_replacements(document)
    )
    estate = pre._estate(tmp_path, toolkit_copy)
    estate.selection.write_text(pre._MARGINALS_ONLY_SELECTION, encoding="utf-8")
    pre._name_route(estate, 'stand-in"\nreview = true\n# "')
    pre._stage_record(estate, {"rain": {}})
    first = pre._prepare(monkeypatch, toolkit_copy, estate)
    assert first.procedure_outcome == {"dependence": "called"}

    second = pre._prepare(monkeypatch, toolkit_copy, estate)
    assert second.review

    cut = review_cut(
        _rule("dependence_diagnostics"),
        run_output=estate.run_output,
        run_start=second,
        selection_document=tomllib.loads(estate.selection.read_text(encoding="utf-8")),
    )

    assert cut == set()
