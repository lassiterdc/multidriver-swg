"""Review check of DR-6: a changed pooling ruling rebuilds the one row that declares the pooling part."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path

from multidriver_swg.dispatch import SideSelection
from multidriver_swg.workflow.fingerprint import Tables, row_fingerprint
from multidriver_swg.workflow.graph import GRAPH


@dataclass
class _Tables:
    def to_document(self) -> dict[str, object]:
        return {"event_occurrence_modelling": {"year_start": "01-01", "missing_day_limit": 10}}


@dataclass
class _Record:
    selection: str
    seed: int = 1
    compute_system_tables: Tables = field(default_factory=_Tables)
    procedure_outcome: dict[str, str] = field(default_factory=dict)
    side_selection: SideSelection = field(default_factory=SideSelection)


def _fingerprints(tmp_path: Path, name: str, text: str) -> dict[str, str]:
    path = tmp_path / name
    path.write_text(text, encoding="utf-8")
    return {rule.name: row_fingerprint(rule, _Record(str(path))) for rule in GRAPH}


def test_a_changed_pooling_decision_rebuilds_the_merge_row_and_no_other(tmp_path: Path) -> None:
    ruling = '[pooling.rainfall_depth]\ndecision = "pool"\nwriter = "a"\n'
    before = _fingerprints(tmp_path, "before.toml", ruling)
    after = _fingerprints(tmp_path, "after.toml", ruling.replace('"pool"', '"do-not-pool"'))

    assert {name for name in before if before[name] != after[name]} == {"observed_record_assembly"}
