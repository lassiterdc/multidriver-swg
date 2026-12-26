"""The exclusion row's page over a real event set: its candidates, its figures and what the controller makes of them.

The controller runs in node over the page's own data island, so the preview and the marks are computed from what the
adapter and the renderer wrote and not from a hand-built copy of them.
"""

from __future__ import annotations

import json
import re
import shutil
import subprocess
from pathlib import Path
from types import SimpleNamespace
from typing import cast

import pytest

from multidriver_swg.combined_event_identification.event_set import EventSetDocument, write_event_set
from multidriver_swg.interactive_decision_support.adapters.exclusion import PERCENT_CANDIDATES
from multidriver_swg.interactive_decision_support.views import run_view
from multidriver_swg.workflow.rule_bodies import RuleContext

CONTROLLER = (
    Path(__file__).resolve().parents[2]
    / "src"
    / "multidriver_swg"
    / "interactive_decision_support"
    / "static"
    / "controller.js"
)

E1 = "rain:mrms:2020-01-01T00:00:00+00:00"
E2 = "rain:mrms:2020-02-01T00:00:00+00:00"
E3 = "surge:gauge:2020-03-01T00:00:00+00:00"
# e2 is at exactly 20 % and e3 at exactly 10 % of its span.
SELECTIONS = {
    "rain": {E1: {"missing_steps": 5, "span_steps": 10}, E2: {"missing_steps": 2, "span_steps": 10}},
    "surge": {E3: {"missing_steps": 100, "span_steps": 1000}},
}

_SCRIPT = """
const fs = require("fs");
const vm = require("vm");
const input = JSON.parse(fs.readFileSync(0, "utf8"));
const source = fs.readFileSync(input.controller, "utf8");
const ids = vm.runInThisContext(source + "\\n;globalThis.IdsController;", { filename: "controller.js" });
const data = input.data;
const percents = {};
for (const percent of input.percents) {
  percents[percent] = ids.exclusionPreview(data, [String(percent)]).metrics;
}
const markers = input.markers.map((id) => {
  const attributes = { id };
  return {
    getAttribute: (name) => attributes[name],
    setAttribute: (name, value) => { attributes[name] = value; },
  };
});
const figure = ids.exclusionFigure(data, input.chosen);
ids.markChosenEvents({ querySelectorAll: () => markers }, figure.marked);
process.stdout.write(JSON.stringify({
  preview: ids.exclusionPreview(data, input.chosen),
  percents,
  figure,
  marked: markers.filter((m) => m.getAttribute("data-chosen") === "true").map((m) => m.getAttribute("id")),
  percentFigures: input.percents.map((p) => ids.exclusionFigure(data, [String(p)])),
}));
"""


def _page(root: Path, record: Path) -> tuple[Path, dict]:
    directory = root / "ids_exclusion_view"
    context = SimpleNamespace(
        rule_name="ids_exclusion",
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


@pytest.fixture(scope="module")
def page(tmp_path_factory: pytest.TempPathFactory) -> tuple[Path, dict]:
    root = tmp_path_factory.mktemp("exclusion")
    record = root / "event_set.json"
    write_event_set(
        record,
        EventSetDocument(events=(), missing_data={"events": {}, "exclusions": {}, "selections": SELECTIONS}),
    )
    return _page(root, record)


def _controller(data: dict, chosen: list[str]) -> dict:
    node = shutil.which("node")
    assert node is not None, "node is required to test the decision-view controller"
    payload = {
        "controller": str(CONTROLLER),
        "data": data,
        "chosen": chosen,
        "percents": list(PERCENT_CANDIDATES),
        "markers": re.findall(r'id="(ids-event-[^"]*)"', data["inline_figure"]),
    }
    completed = subprocess.run(
        [node, "-e", _SCRIPT], input=json.dumps(payload), capture_output=True, text=True, timeout=60
    )
    assert completed.returncode == 0, completed.stdout + completed.stderr
    return json.loads(completed.stdout)


def test_an_event_list_previews_no_percent_and_counts_the_unnamed_events_as_kept(page: tuple[Path, dict]) -> None:
    produced = _controller(page[1], [E1])

    assert produced["preview"]["table"] == f'[exclusions]\nevents = ["{E1}"]\n'
    assert produced["preview"]["metrics"] == {
        "events kept": 2,
        "events excluded": 1,
        "largest missing fraction kept": 0.2,
    }


def test_an_event_at_exactly_the_threshold_is_kept_by_the_page_and_the_controller_alike(
    page: tuple[Path, dict],
) -> None:
    data = page[1]
    listed = {c["identifier"]: c["metrics"] for c in data["candidates"]}
    computed = _controller(data, [E1])["percents"]

    assert [listed[str(p)]["events kept"] for p in PERCENT_CANDIDATES] == [0, 0, 1, 2, 3]
    for percent in PERCENT_CANDIDATES:
        assert computed[str(percent)] == listed[str(percent)]


def test_each_percent_figure_holds_one_threshold_line(page: tuple[Path, dict]) -> None:
    directory, data = page
    figures = _controller(data, [E1])["percentFigures"]

    assert [figure["kind"] for figure in figures] == ["percent"] * len(PERCENT_CANDIDATES)
    assert len({figure["path"] for figure in figures}) == len(PERCENT_CANDIDATES)
    for figure in figures:
        assert (directory / figure["path"]).read_text("utf-8").count('id="ids-threshold"') == 1


def test_the_list_figure_marks_each_chosen_event_and_holds_no_threshold_line(page: tuple[Path, dict]) -> None:
    data = page[1]
    produced = _controller(data, [E1, E3])

    assert 'id="ids-threshold"' not in data["inline_figure"]
    assert produced["figure"]["kind"] == "list"
    assert produced["marked"] == [f"ids-event-{E1}", f"ids-event-{E3}"]


def test_a_stub_record_gives_a_page_with_no_candidate_and_no_figure(tmp_path: Path) -> None:
    record = tmp_path / "event_set.json"
    record.write_bytes(b"")

    directory, data = _page(tmp_path, record)

    assert (data["candidates"], data["comparison_units"]) == ([], [])
    assert "inline_figure" not in data
    assert not list(directory.glob("figures/*"))
