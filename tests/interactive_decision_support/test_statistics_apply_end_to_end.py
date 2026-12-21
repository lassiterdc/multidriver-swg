"""The statistics decision view and the apply command end to end, for a class whose sole statistic has no pair row.

The page is made by the registered view body from real statistic evidence. The panel and the fragment are produced by the
page's own controller, run in one node process over the page's embedded data, so what is applied is the fragment text the
page emits. The fragment is then applied by `apply_fragment`, which writes the selection document and which the selection
loader reads back.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import tomllib
from pathlib import Path
from types import SimpleNamespace

from multidriver_swg.combined_event_identification.event_set import EventSetDocument, EventSetEvent, write_event_set
from multidriver_swg.interactive_decision_support.apply import apply_fragment
from multidriver_swg.interactive_decision_support.statistic_evidence import (
    build_statistic_evidence,
    write_statistic_evidence,
)
from multidriver_swg.run_configuration import load_selection
from multidriver_swg.workflow.cli import EXIT_COMPLETED
from multidriver_swg.workflow.rule_bodies import RULE_BODIES
from tests.interactive_decision_support.test_apply import EVIDENCE_DIRECTORY, Run, make_run, sha256

REPO_ROOT = Path(__file__).resolve().parents[2]
CONTROLLER = REPO_ROOT / "src" / "multidriver_swg" / "interactive_decision_support" / "static" / "controller.js"

EVENT_CLASS = "rain"
STATISTIC = "x"
VALUES = (3.0, 1.5, 4.0, 2.0)

# The page's panel, control and fragment for the first choice-key group, as the controller computes them on mount: the
# group's candidates, the comparison units that fall in it, the panel state of the pair row and the fragment for
# the whole group chosen.
_PAGE_SCRIPT = """
const fs = require("fs");
const vm = require("vm");
const source = fs.readFileSync(process.env.IDS_CONTROLLER_PATH, "utf8");
const ids = vm.runInThisContext(source + "\\n;globalThis.IdsController;", { filename: "controller.js" });
const data = JSON.parse(process.env.IDS_PAGE_JSON);
const group = ids.groupCandidates(data.candidates)[0];
const rows = ids.candidatesForKey(data.candidates, group.key);
const units = ids.filterComparisonUnits(data.comparison_units, group.key, data.candidates);
const panel = ids.panelState(rows.length, units, data.pair_row);
const control = ids.controlState(rows.length);
const chosen = rows.map((candidate) => String(candidate.identifier));
const fragment = ids.buildFragment(data, { key: group.key, selected: chosen, justification: "" });
process.stdout.write(JSON.stringify({ rows: chosen, panel, control, fragment }));
"""


def _island(index: Path) -> dict:
    match = re.search(r'<script type="application/json" id="ids-data">(.*?)</script>', index.read_text("utf-8"), re.S)
    assert match is not None
    return json.loads(match.group(1))


def _one_statistic_page(run: Run) -> tuple[Path, dict]:
    """Write the evidence of a class with one statistic under the run, make its page, and return the page and its data."""
    document = EventSetDocument(
        events=tuple(
            EventSetEvent(identifier=f"{EVENT_CLASS}-{index}", event_class=EVENT_CLASS, statistics={STATISTIC: value})
            for index, value in enumerate(VALUES)
        )
    )
    evidence_directory = run.directory / EVIDENCE_DIRECTORY
    evidence_directory.mkdir(exist_ok=True)
    event_set = evidence_directory / "event_set.json"
    write_event_set(event_set, document)
    evidence = evidence_directory / "statistic_evidence.json"
    write_statistic_evidence(evidence, build_statistic_evidence(document))
    directory = run.directory / "ids_statistics_view"
    RULE_BODIES["ids_statistics"].run(
        SimpleNamespace(
            rule_name="ids_statistics",
            system="interactive-decision-support",
            inputs=(evidence, event_set),
            outputs=(directory,),
            display={},
        )
    )
    return directory, _island(directory / "index.html")


def _controller_on(data: dict) -> dict:
    node = shutil.which("node")
    assert node is not None, "node is required to run the decision-view controller"
    environment = dict(os.environ)
    environment["IDS_CONTROLLER_PATH"] = str(CONTROLLER)
    environment["IDS_PAGE_JSON"] = json.dumps(data)
    completed = subprocess.run(
        [node, "-e", _PAGE_SCRIPT],
        cwd=REPO_ROOT,
        env=environment,
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert completed.returncode == 0, completed.stdout + completed.stderr
    return json.loads(completed.stdout)


def test_a_class_with_one_statistic_and_no_pair_row_renders_x_and_applies_its_fragment(tmp_path: Path) -> None:
    run = make_run(tmp_path)
    directory, data = _one_statistic_page(run)

    # The page: the one statistic is the class's only candidate and no pair exists to compare.
    assert data["pair_row"] is True
    assert [(candidate["key"], candidate["identifier"]) for candidate in data["candidates"]] == [
        ([EVENT_CLASS], STATISTIC)
    ]
    assert data["candidates"][0]["metrics"] == {"events": len(VALUES), "pairs": 0}
    assert data["comparison_units"] == []
    assert not (directory / "figures").exists()

    page = _controller_on(data)
    assert page["rows"] == [STATISTIC]
    assert page["panel"]["text"] == "no pair to compare"
    assert page["panel"]["showFigure"] is False
    assert page["panel"]["figures"] == []
    assert page["control"]["enabled"] is True
    assert page["fragment"] != ""

    # The fragment is the page's own text, naming the one statistic under its class and the page's evidence digest.
    relative = f"{EVIDENCE_DIRECTORY}/statistic_evidence.json"
    document = tomllib.loads(page["fragment"])
    assert document["header"]["judgement"] == "statistics"
    assert document["header"]["evidence"] == [{"path": relative, "sha256": sha256(run.directory / relative)}]
    assert document["body"]["selected"] == [STATISTIC]
    assert document["body"]["choice"] == {"event class": EVENT_CLASS}

    # Applied: it passes the header, digest and candidate checks and the selection document states the one statistic.
    fragment = run.directory / "statistics-fragment.toml"
    fragment.write_text(page["fragment"], encoding="utf-8")
    before = run.selection.read_text("utf-8")

    assert apply_fragment(fragment, run.directory) == EXIT_COMPLETED

    assert run.selection.read_text("utf-8") != before
    assert load_selection(run.selection).statistics(EVENT_CLASS) == (STATISTIC,)
    stamped = tomllib.loads(run.selection.read_text("utf-8"))["stamp"]["inputs"][f"statistics.{EVENT_CLASS}"]
    assert stamped == [{"path": relative, "sha256": sha256(run.directory / relative)}]
    assert not list(run.selection.parent.glob("*.partial"))
