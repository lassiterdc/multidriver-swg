"""Run the controller's node:test suite and parse every produced fragment with tomllib.

The controller's pure functions are classic-script JavaScript tested under `node:test` from `controller.test.mjs`.
This module fails when `node` is absent rather than skipping, because the controller's behaviour is part of the
suite whatever the host's toolchain. It also runs the controller through one node process to build a fragment for
every judgement row and parses each produced fragment with `tomllib`, so a fragment the page emits is checked by
the same parser its consumer will use.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import tomllib
from pathlib import Path

from multidriver_swg.interactive_decision_support.judgements import JUDGEMENTS

REPO_ROOT = Path(__file__).resolve().parents[2]
CONTROLLER = REPO_ROOT / "src" / "multidriver_swg" / "interactive_decision_support" / "static" / "controller.js"
CONTROLLER_TEST = Path(__file__).with_name("controller.test.mjs")

_FRAGMENT_SCRIPT = """
const fs = require("fs");
const vm = require("vm");
const source = fs.readFileSync(process.env.IDS_CONTROLLER_PATH, "utf8");
const ids = vm.runInThisContext(source + "\\n;globalThis.IdsController;", { filename: "controller.js" });
const rows = JSON.parse(process.env.IDS_ROWS_JSON);
const output = rows.map((row) => ({
  key: row.key,
  fragment: ids.buildFragment(row.data, {
    key: row.choice,
    selected: row.selected,
    justification: row.justification,
  }),
  empty: ids.buildFragment(row.data, { key: row.choice, selected: [], justification: row.justification }),
}));
process.stdout.write(JSON.stringify(output));
"""


def _node() -> str:
    node = shutil.which("node")
    assert node is not None, "node is required to test the decision-view controller"
    return node


def test_the_controller_pure_functions_pass_under_node_test() -> None:
    completed = subprocess.run(
        [_node(), "--test", str(CONTROLLER_TEST)],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert completed.returncode == 0, completed.stdout + completed.stderr


def _fragment_rows() -> list[dict[str, object]]:
    rows: list[dict[str, object]] = []
    for judgement in JUDGEMENTS:
        choice = {field: f"{field}-value" for field in judgement.choice_key}
        identifiers = [f"{judgement.key}-one", f"{judgement.key}-two"]
        composite = judgement.key in {"exclusion", "statistics"}
        selected = identifiers if composite else identifiers[:1]
        candidates = [
            {
                "key": [choice[field] for field in judgement.choice_key],
                "identifier": identifier,
                "metrics": {"score": index},
                "figure_inputs": {},
            }
            for index, identifier in enumerate(identifiers)
        ]
        units = [
            {"members": [candidate["identifier"]], "figure_inputs": {"score": index}}
            for index, candidate in enumerate(candidates)
        ]
        evidence = [
            {"path": f"producer/{record}", "sha256": f"{index:064d}"}
            for index, record in enumerate(judgement.evidence_records)
        ]
        data = {
            "row_key": judgement.key,
            "rule": judgement.rule,
            "choice_key": list(judgement.choice_key),
            "entry_type": judgement.entry_type,
            "composite": composite,
            "pair_row": judgement.key == "statistics",
            "candidates": candidates,
            "comparison_units": units,
            "evidence": evidence,
            "display": {"outcome": "interactive", "evidence_matches": None, "chosen": [], "recorded_evidence": []},
        }
        rows.append(
            {
                "key": judgement.key,
                "data": data,
                "choice": [choice[field] for field in judgement.choice_key],
                "selected": selected,
                "justification": f'note with "quotes", \\ slash and\nnewline\tfor {judgement.key}',
            }
        )
    return rows


def test_every_produced_fragment_parses_with_tomllib() -> None:
    rows = _fragment_rows()
    environment = dict(os.environ)
    environment["IDS_CONTROLLER_PATH"] = str(CONTROLLER)
    environment["IDS_ROWS_JSON"] = json.dumps(rows)
    completed = subprocess.run(
        [_node(), "-e", _FRAGMENT_SCRIPT],
        cwd=REPO_ROOT,
        env=environment,
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert completed.returncode == 0, completed.stdout + completed.stderr
    produced = json.loads(completed.stdout)
    assert [item["key"] for item in produced] == [row.key for row in JUDGEMENTS]

    for row, item in zip(rows, produced, strict=True):
        judgement = next(entry for entry in JUDGEMENTS if entry.key == row["key"])
        assert item["empty"] == ""
        document = tomllib.loads(item["fragment"])
        header = document["header"]
        assert header["judgement"] == judgement.key
        assert header["writer"] == "interactive"
        assert header["evidence"] == row["data"]["evidence"]
        body = document["body"]
        assert body["entry_type"] == judgement.entry_type
        assert body["selected"] == row["selected"]
        assert body["justification"] == row["justification"]
        assert body["choice"] == dict(zip(judgement.choice_key, row["choice"], strict=True))


_VARIANT_SCRIPT = """
const fs = require("fs");
const vm = require("vm");
const source = fs.readFileSync(process.env.IDS_CONTROLLER_PATH, "utf8");
const ids = vm.runInThisContext(source + "\\n;globalThis.IdsController;", { filename: "controller.js" });
const unit = JSON.parse(process.env.IDS_UNIT_JSON);
function element(tag) {
  const listeners = {};
  return {
    tag, children: [], attributes: {}, value: "", textContent: "", className: "",
    appendChild(child) { this.children.push(child); return child; },
    setAttribute(name, value) { this.attributes[name] = value; },
    addEventListener(type, handler) { (listeners[type] = listeners[type] || []).push(handler); },
    dispatch(type) { (listeners[type] || []).forEach((handler) => handler({ type })); },
  };
}
function find(node, tag) {
  return node.children.flatMap((child) => (child.tag === tag ? [child] : []).concat(find(child, tag)));
}
const slot = ids.buildFigureSlot({ createElement: element }, unit);
const [image] = find(slot, "img");
const [select] = find(slot, "select");
const sources = { initial: image.src, options: find(select, "option").map((option) => option.value) };
for (const name of sources.options) {
  select.value = name;
  select.dispatch("change");
  sources[name] = image.src;
}
process.stdout.write(JSON.stringify(sources));
"""


def test_the_variant_control_switches_a_real_statistics_page_between_figure_files_that_exist(tmp_path: Path) -> None:
    from types import SimpleNamespace

    from multidriver_swg.combined_event_identification.event_set import (
        EventSetDocument,
        EventSetEvent,
        write_event_set,
    )
    from multidriver_swg.interactive_decision_support.statistic_evidence import (
        PLOTTING_POSITIONS,
        build_statistic_evidence,
        write_statistic_evidence,
    )
    from multidriver_swg.interactive_decision_support.views import run_view

    rows = [(1.0, 5.0), (2.0, 4.0), (3.0, 7.0), (4.0, 6.0)]
    document = EventSetDocument(
        events=tuple(
            EventSetEvent(identifier=f"e{index}", event_class="rain", statistics={"a": a, "b": b})
            for index, (a, b) in enumerate(rows)
        )
    )
    event_set = tmp_path / "event_set.json"
    write_event_set(event_set, document)
    evidence = tmp_path / "statistic_evidence.json"
    write_statistic_evidence(evidence, build_statistic_evidence(document))
    context = SimpleNamespace(
        rule_name="ids_statistics",
        system="interactive-decision-support",
        inputs=(evidence, event_set),
        outputs=(tmp_path / "view",),
        display={},
    )
    run_view(context)  # type: ignore[arg-type]
    page = (tmp_path / "view" / "index.html").read_text("utf-8")
    island = json.loads(page.split('id="ids-data">', 1)[1].split("</script>", 1)[0])
    (unit,) = island["comparison_units"]

    environment = dict(os.environ)
    environment["IDS_CONTROLLER_PATH"] = str(CONTROLLER)
    environment["IDS_UNIT_JSON"] = json.dumps(unit)
    completed = subprocess.run(
        [_node(), "-e", _VARIANT_SCRIPT], cwd=REPO_ROOT, env=environment, capture_output=True, text=True, timeout=120
    )
    assert completed.returncode == 0, completed.stdout + completed.stderr
    sources = json.loads(completed.stdout)
    variants = unit["figure_inputs"]["variants"]
    assert sources["initial"] == variants["cunnane"]
    assert sorted(sources["options"]) == sorted(PLOTTING_POSITIONS)
    for name, relative in variants.items():
        assert sources[name] == relative
        assert (tmp_path / "view" / relative).is_file()
