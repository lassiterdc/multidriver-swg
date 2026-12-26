"""The thresholds row's page over a sweep record: its candidates, its figures and the page a stub's record gives."""

from __future__ import annotations

import json
import re
from pathlib import Path
from types import SimpleNamespace
from typing import cast

import pytest
from matplotlib.figure import Figure

from multidriver_swg.combined_event_identification.threshold_sweep import write_threshold_sweep
from multidriver_swg.interactive_decision_support.adapters.thresholds import ADAPTER
from multidriver_swg.interactive_decision_support.candidates import read_candidates
from multidriver_swg.interactive_decision_support.figures import threshold_sweep as figures
from multidriver_swg.interactive_decision_support.judgements import JUDGEMENTS
from multidriver_swg.interactive_decision_support.views import run_view
from multidriver_swg.workflow.rule_bodies import RuleContext


def _entry(threshold: float, events: int) -> dict[str, float]:
    return {"threshold": threshold, "events": events, "events_per_year": events / 4}


# The two rain sources share 45 mm only, and 2.8499999999999996 is a spelling an evenly spaced sweep produces.
RECORD = {
    "rain": {
        "mrms": [_entry(40.0, 12), _entry(45.0, 8)],
        "gauge": [_entry(45.0, 6), _entry(52.5, 2)],
    },
    "surge": {"tide": [_entry(2.8499999999999996, 4)], "dry": []},
}


@pytest.fixture
def record(tmp_path: Path) -> Path:
    path = tmp_path / "threshold_sweep.json"
    write_threshold_sweep(path, RECORD)
    return path


def _page(root: Path, record: Path) -> tuple[Path, dict]:
    directory = root / "ids_thresholds_view"
    context = SimpleNamespace(
        rule_name="ids_thresholds",
        system="interactive-decision-support",
        inputs=(record,),
        outputs=(directory,),
        display={},
    )
    run_view(cast(RuleContext, context))
    text = (directory / "index.html").read_text("utf-8")
    island = re.search(r'<script type="application/json" id="ids-data">(.*?)</script>', text, re.S)
    assert island is not None
    return directory, json.loads(island.group(1))


def test_two_rain_sources_share_one_choice_key_and_an_absent_count_is_empty() -> None:
    rain = [c for c in ADAPTER.candidates({"threshold_sweep.json": RECORD}) if c.key == ("rain",)]

    assert [c.identifier for c in rain] == ["40", "45", "52.5"]
    assert rain[0].metrics == {
        "events (mrms)": 12,
        "events per year (mrms)": 3.0,
        "events (gauge)": None,
        "events per year (gauge)": None,
    }
    assert rain[1].metrics["events (mrms)"] == 8
    assert rain[1].metrics["events (gauge)"] == 6


def test_the_identifiers_are_the_domain_the_apply_command_reads(record: Path) -> None:
    row = next(row for row in JUDGEMENTS if row.key == "thresholds")
    domains = read_candidates(row, {"threshold_sweep.json": record})
    offered: dict[tuple[str, ...], set[str]] = {key: set() for key in domains}
    for candidate in ADAPTER.candidates({"threshold_sweep.json": RECORD}):
        offered[candidate.key].add(candidate.identifier)

    assert offered == {key: set(domain.members) for key, domain in domains.items()}


def test_the_figure_has_one_line_per_source_and_marks_the_candidate_threshold(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    drawn: list[Figure] = []
    monkeypatch.setattr(figures, "svg_text", lambda figure, salt: drawn.append(figure) or "")

    figures.threshold_sweep("rain", RECORD["rain"], "45", 45.0)

    *sources, marker = drawn[0].axes[0].get_lines()
    assert {line.get_label(): (list(line.get_xdata()), list(line.get_ydata())) for line in sources} == {
        "mrms": ([40.0, 45.0], [3.0, 2.0]),
        "gauge": ([45.0, 52.5], [1.5, 0.5]),
    }
    assert list(marker.get_xdata()) == [45.0, 45.0]


def test_the_page_names_one_written_figure_per_candidate(tmp_path: Path, record: Path) -> None:
    directory, data = _page(tmp_path, record)

    units = {(tuple(u["key"]), u["members"][0]): u["figure_inputs"] for u in data["comparison_units"]}
    assert set(units) == {(tuple(c["key"]), c["identifier"]) for c in data["candidates"]}
    paths = [unit["variants"][unit["default_variant"]] for unit in units.values()]
    assert sorted(paths) == sorted(f"figures/{path.name}" for path in (directory / "figures").iterdir())
    for path in paths:
        assert (directory / path).read_text("utf-8").count('id="ids-threshold"') == 1


@pytest.mark.parametrize("content", [b"", b"{}"])
def test_an_empty_record_gives_no_candidate_and_no_figure(tmp_path: Path, content: bytes) -> None:
    record = tmp_path / "threshold_sweep.json"
    record.write_bytes(content)

    directory, data = _page(tmp_path, record)

    assert (data["candidates"], data["comparison_units"]) == ([], [])
    assert not list(directory.glob("figures/*"))
