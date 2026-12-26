"""The pooling decision view over the licence the licence rule writes, through the page's controller and `apply_fragment`.

The licence is `compose_licence`'s, the page is made by the registered view body, the fragment and the figure panel are
produced by the page's own controller in one node process over the page's embedded data, and the fragment is applied by
`apply_fragment` and read back by the selection loader.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
from pathlib import Path
from types import SimpleNamespace

from multidriver_swg.interactive_decision_support.apply import apply_fragment
from multidriver_swg.run_configuration import load_selection
from multidriver_swg.workflow.cli import EXIT_COMPLETED
from multidriver_swg.workflow.rule_bodies import RULE_BODIES
from tests.interactive_decision_support.test_apply import EVIDENCE_DIRECTORY, make_run
from tests.interactive_decision_support.test_candidates import written_licence

REPO_ROOT = Path(__file__).resolve().parents[2]
CONTROLLER = REPO_ROOT / "src" / "multidriver_swg" / "interactive_decision_support" / "static" / "controller.js"

RAIN = "rain_trailing_mean_24h"
SURGE = "surge_peak"
NO_FIGURE = "no paired source rates are published for this statistic"
PAIRS = {
    "hourly": [{"event": "0", "time": "2020-01-01T00:00:00", "radar_rate": 1.0, "gridded_rate": 2.0}],
    "event": [{"event": "0", "radar_rate": 1.0, "gridded_rate": 2.0}],
}

# For each choice-key group as the controller computes it on mount: the fragment that chooses `do-not-pool`, and what the
# figure slot of each of the group's comparison units holds, built by the controller over a minimal element stand-in.
_PAGE_SCRIPT = """
const fs = require("fs");
const vm = require("vm");
const source = fs.readFileSync(process.env.IDS_CONTROLLER_PATH, "utf8");
const ids = vm.runInThisContext(source + "\\n;globalThis.IdsController;", { filename: "controller.js" });
const data = JSON.parse(process.env.IDS_PAGE_JSON);
const element = (tag) => ({
  tag, children: [], textContent: "",
  appendChild(child) { this.children.push(child); },
  setAttribute() {}, addEventListener() {},
});
const doc = { createElement: element };
const groups = ids.groupCandidates(data.candidates).map((group) => {
  const units = ids.filterComparisonUnits(data.comparison_units, group.key, data.candidates);
  const slots = units.map((unit) => ids.buildFigureSlot(doc, unit).children.map(
    (child) => ({ tag: child.tag, text: child.textContent, src: child.src || "" })));
  const fragment = ids.buildFragment(data, { key: group.key, selected: ["do-not-pool"], justification: "differ" });
  return { key: group.key, slots, fragment };
});
process.stdout.write(JSON.stringify(groups));
"""


def test_a_fragment_from_the_page_of_a_written_licence_applies_and_a_surge_statistic_shows_its_reason(
    tmp_path: Path,
) -> None:
    run = make_run(tmp_path)
    licence = written_licence(("rain", "trailing_mean@24h"), ("surge", "peak"))
    inputs = (run.evidence("licence.json", licence), run.evidence("licence_pairs.json", PAIRS))
    directory = run.directory / "ids_pooling_view"
    RULE_BODIES["ids_pooling"].run(
        SimpleNamespace(rule_name="ids_pooling", system="x", inputs=inputs, outputs=(directory,), display={})
    )
    island = re.search(
        r'<script type="application/json" id="ids-data">(.*?)</script>',
        (directory / "index.html").read_text("utf-8"),
        re.S,
    )
    assert island is not None
    data = json.loads(island.group(1))

    offered = [(candidate["key"], candidate["identifier"]) for candidate in data["candidates"]]
    assert offered == [([RAIN], "pool"), ([RAIN], "do-not-pool"), ([SURGE], "pool"), ([SURGE], "do-not-pool")]
    for candidate in data["candidates"]:
        results = candidate["metrics"]["results"]
        stated = [row for row in licence["tests"] if row["pooling_key"] == candidate["key"][0]]  # type: ignore[index]
        assert [(row["test"], row["p_value"], row["verdict"]) for row in results] == [
            (row["test"], row["p_value"], row["verdict"]) for row in stated
        ]
        fractions = [row["rejection_fraction"] for row in licence["draws"] if row["pooling_key"] == candidate["key"][0]]  # type: ignore[index]
        assert [row["rejection_fraction"] for row in results] == fractions
        assert all(row["products"] == ["first", "second"] for row in results)

    node = shutil.which("node")
    assert node is not None, "node runs the page's controller"
    completed = subprocess.run(
        [node, "-e", _PAGE_SCRIPT],
        env={**os.environ, "IDS_CONTROLLER_PATH": str(CONTROLLER), "IDS_PAGE_JSON": json.dumps(data)},
        capture_output=True,
        text=True,
        check=True,
    )
    groups = {group["key"][0]: group for group in json.loads(completed.stdout)}

    assert set(groups) == {RAIN, SURGE}
    for slot in groups[RAIN]["slots"]:
        images = [child for child in slot if child["tag"] == "img"]
        assert len(images) == 1 and (directory / images[0]["src"]).is_file()
    assert len(groups[SURGE]["slots"]) == 2
    for slot in groups[SURGE]["slots"]:
        assert [child["text"] for child in slot if child["tag"] == "p"] == [NO_FIGURE]
        assert not [child for child in slot if child["tag"] == "img"]

    fragment = run.directory / "fragment.toml"
    fragment.write_text(groups[SURGE]["fragment"], encoding="utf-8")
    assert {record["path"] for record in data["evidence"]} == {
        f"{EVIDENCE_DIRECTORY}/licence.json",
        f"{EVIDENCE_DIRECTORY}/licence_pairs.json",
    }
    assert apply_fragment(fragment, run.directory) == EXIT_COMPLETED
    ruling = load_selection(run.selection).pooling_ruling(SURGE)
    assert ruling is not None and ruling.decision == "do-not-pool"
