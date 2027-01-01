import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";
import vm from "node:vm";
import { fileURLToPath } from "node:url";

const here = path.dirname(fileURLToPath(import.meta.url));
const controllerPath = path.resolve(
  here,
  "../../src/multidriver_swg/interactive_decision_support/static/controller.js",
);
const source = fs.readFileSync(controllerPath, "utf8");
const ids = vm.runInThisContext(source + "\n;globalThis.IdsController;", { filename: "controller.js" });

function evidence(pathName, sha) {
  return { path: pathName, sha256: sha };
}

function pageData(overrides = {}) {
  const candidates = [
    { key: ["rain"], identifier: "10", metrics: { events: 5, events_per_year: 1.0 }, figure_inputs: {} },
    { key: ["rain"], identifier: "20", metrics: { events: 6, events_per_year: 1.2 }, figure_inputs: {} },
    { key: ["surge"], identifier: "1", metrics: { events: 7, events_per_year: 1.4 }, figure_inputs: {} },
  ];
  const units = [
    { members: ["10"], figure_inputs: { threshold: 10 } },
    { members: ["20"], figure_inputs: { threshold: 20 } },
    { members: ["1"], figure_inputs: { threshold: 1 } },
  ];
  return {
    row_key: "thresholds",
    judgement: "thresholds",
    rule: "ids_thresholds",
    choice_key: ["variable"],
    entry_type: "that system's per-variable threshold field",
    address: "the variable's threshold field",
    writer: "interactive",
    composite: false,
    pair_row: false,
    candidates,
    comparison_units: units,
    evidence: [evidence("combined_event_identification/threshold_sweep.json", "a".repeat(64))],
    display: { outcome: "interactive", evidence_matches: null, chosen: [], recorded_evidence: [] },
    ...overrides,
  };
}

test("the candidate count is printed and the control is disabled only at n = 0", () => {
  assert.equal(ids.countText(0), "0 candidates");
  assert.equal(ids.countText(1), "1 candidate");
  assert.equal(ids.countText(3), "3 candidates");
  assert.deepEqual(ids.controlState(0), { enabled: false, disabled: true, emitsFragment: false });
  assert.deepEqual(ids.controlState(1), { enabled: true, disabled: false, emitsFragment: true });
  const zeroUnits = ids.panelState(2, [], false);
  assert.equal(zeroUnits.showFigure, false);
  assert.equal(ids.controlState(2).enabled, true);
});

test("candidates group by choice key and the filter shows only the selected key", () => {
  const data = pageData();
  const groups = ids.groupCandidates(data.candidates);
  assert.equal(groups.length, 2);
  assert.deepEqual(groups[0].key, ["rain"]);
  assert.deepEqual(
    groups[0].candidates.map((candidate) => candidate.identifier),
    ["10", "20"],
  );
  assert.deepEqual(
    ids.filterCandidates(data.candidates, ["rain"], "").map((candidate) => candidate.identifier),
    ["10", "20"],
  );
  assert.deepEqual(
    ids.filterCandidates(data.candidates, ["rain"], "20").map((candidate) => candidate.identifier),
    ["20"],
  );
  assert.deepEqual(
    ids.filterCandidates(data.candidates, ["surge"], "").map((candidate) => candidate.identifier),
    ["1"],
  );
  assert.deepEqual(
    ids
      .filterComparisonUnits(data.comparison_units, ["rain"], data.candidates)
      .map((unit) => unit.members[0]),
    ["10", "20"],
  );
});

test("a per-candidate panel shows one panel and 1 candidate at n = 1, two panels at n > 1, and no figure with no unit", () => {
  const unit = { members: ["10"], figure_inputs: {} };
  const one = ids.panelState(1, [unit], false);
  assert.equal(one.showFigure, true);
  assert.equal(one.figures.length, 1);
  assert.equal(one.text, "1 candidate");

  const zero = ids.panelState(0, [unit], false);
  assert.equal(zero.showFigure, false);
  assert.equal(zero.figures.length, 0);
  assert.equal(zero.text, "no candidate");

  const none = ids.panelState(2, [], false);
  assert.equal(none.showFigure, false);
  assert.equal(none.text, "no candidate");

  const three = [
    { members: ["a"], figure_inputs: {} },
    { members: ["b"], figure_inputs: {} },
    { members: ["c"], figure_inputs: {} },
  ];
  const two = ids.panelState(3, three, false);
  assert.equal(two.showFigure, true);
  assert.equal(two.figures.length, 2);
  assert.equal(two.text, "");
});

test("a pair row with no comparison unit states no pair to compare and keeps the control enabled", () => {
  const statistics = pageData({
    row_key: "statistics",
    judgement: "statistics",
    choice_key: ["event class"],
    pair_row: true,
    composite: true,
    candidates: [{ key: ["rain"], identifier: "x", metrics: {}, figure_inputs: {} }],
    comparison_units: [],
  });
  const state = ids.panelState(1, [], statistics.pair_row);
  assert.equal(state.showFigure, false);
  assert.equal(state.figures.length, 0);
  assert.equal(state.text, "no pair to compare");
  assert.equal(ids.controlState(1).enabled, true);

  const pairUnit = { members: ["x", "y"], figure_inputs: {} };
  const paired = ids.panelState(2, [pairUnit], true);
  assert.equal(paired.showFigure, true);
  assert.equal(paired.figures.length, 1);
  assert.equal(paired.figures[0], pairUnit);
});

test("fragment assembly emits the row key, evidence path and digest, writer, choice key and body", () => {
  const data = pageData();
  const fragment = ids.buildFragment(data, { key: ["rain"], selected: ["10"], justification: "" });
  assert.match(fragment, /\[header\]/);
  assert.match(fragment, /judgement = "thresholds"/);
  assert.match(fragment, /writer = "interactive"/);
  assert.match(fragment, /path = "combined_event_identification\/threshold_sweep\.json"/);
  assert.match(fragment, new RegExp(`sha256 = "${"a".repeat(64)}"`));
  assert.match(fragment, /\[body\]/);
  assert.match(fragment, /selected = \["10"\]/);
  assert.match(fragment, /\[body\.choice\]/);
  assert.match(fragment, /"variable" = "rain"/);
  assert.equal(ids.buildFragment(data, { key: ["rain"], selected: [] }), "");
});

test("composite rows compose member by member and non-composite rows name one selected identifier", () => {
  const composite = pageData({
    row_key: "statistics",
    judgement: "statistics",
    choice_key: ["event class"],
    composite: true,
  });
  const composed = ids.buildFragment(composite, { key: ["rain"], selected: ["x", "y"] });
  assert.match(composed, /selected = \["x", "y"\]/);

  const single = ids.buildFragment(pageData(), { key: ["rain"], selected: ["10", "20"] });
  assert.match(single, /selected = \["10"\]/);
  assert.doesNotMatch(single, /selected = \["10", "20"\]/);
});

test("toml string escaping carries quotes, backslashes and newlines", () => {
  const data = pageData();
  const justification = 'quoted "text" with \\ backslash\nand a tab\there';
  const fragment = ids.buildFragment(data, { key: ["rain"], selected: ["10"], justification });
  assert.match(fragment, /justification = "quoted \\"text\\" with \\\\ backslash\\nand a tab\\there"/);
  assert.equal(ids.tomlString('a"b\\c\nd'), '"a\\"b\\\\c\\nd"');
});

test("procedure state marks only a matching digest and states the three outcome texts", () => {
  const page = pageData();
  const sha = "a".repeat(64);
  const matching = ids.procedureState({
    ...page,
    display: {
      outcome: "called",
      evidence_matches: null,
      chosen: [{ key: ["rain"], identifier: "10" }],
      recorded_evidence: [evidence("combined_event_identification/threshold_sweep.json", sha)],
    },
  });
  assert.equal(matching.matches, true);
  assert.deepEqual(matching.markedIdentifiers, ["10"]);
  assert.equal(matching.statusText, "");
  assert.equal(ids.candidateMarked(page.candidates[0], matching), true);
  assert.equal(ids.candidateMarked(page.candidates[1], matching), false);

  const different = ids.procedureState({
    ...page,
    display: {
      outcome: "called",
      evidence_matches: null,
      chosen: [{ key: ["rain"], identifier: "10" }],
      recorded_evidence: [evidence("combined_event_identification/threshold_sweep.json", "b".repeat(64))],
    },
  });
  assert.equal(different.matches, false);
  assert.deepEqual(different.markedIdentifiers, []);
  assert.match(different.statusText, /made on other evidence/);

  const cold = ids.procedureState({
    ...page,
    display: { outcome: "elected-not-called", evidence_matches: null, chosen: [], recorded_evidence: [] },
  });
  assert.equal(cold.statusText, "no procedure result exists yet");
  assert.deepEqual(cold.markedIdentifiers, []);

  const interactive = ids.procedureState(page);
  assert.equal(interactive.statusText, "");
  assert.deepEqual(interactive.markedIdentifiers, []);
});

test("the shared choice-in-force state marks recorded choices with writer and confirmation", () => {
  const page = pageData({
    choice_in_force: [
      { key: ["rain"], identifier: "10", value: "10.0", writer: "interactive", confirmed: true },
      { key: ["surge"], identifier: "1", value: "1.5", writer: null, confirmed: false },
    ],
  });
  const state = ids.choiceInForceState(page);
  assert.deepEqual(state.markedIdentifiers, ["10", "1"]);
  assert.match(state.statusText, /rain = 10\.0 \(writer: interactive; confirmed on the evidence shown\)/);
  assert.match(state.statusText, /surge = 1\.5 \(writer: not recorded; not confirmed on the evidence shown\)/);
  assert.equal(ids.candidateInForce(page.candidates[0], state), true);
  assert.equal(ids.candidateInForce(page.candidates[1], state), false);
  assert.equal(ids.candidateInForce(page.candidates[2], state), true);
  assert.deepEqual(ids.choiceInForceState(pageData()).markedIdentifiers, []);
});

test("comparison selection and copy fields commit nothing and building is pure", () => {
  const data = pageData();
  const before = JSON.stringify(data);
  const plain = ids.buildFragment(data, { key: ["rain"], selected: ["10"], justification: "" });
  const withComparison = ids.buildFragment(data, {
    key: ["rain"],
    selected: ["10"],
    justification: "",
    comparison: ["20", "1"],
    copy: true,
  });
  assert.equal(withComparison, plain);
  assert.equal(JSON.stringify(data), before);
  assert.equal(ids.buildFragment(data, { key: ["rain"], selected: ["10"], justification: "" }), plain);
});

// The smallest document the figure slot needs: elements that hold children, attributes and listeners, and fire a change.
function fakeDocument() {
  function element(tag) {
    const listeners = {};
    return {
      tag,
      children: [],
      attributes: {},
      value: "",
      textContent: "",
      className: "",
      appendChild(child) {
        this.children.push(child);
        return child;
      },
      setAttribute(name, value) {
        this.attributes[name] = value;
      },
      addEventListener(type, handler) {
        (listeners[type] = listeners[type] || []).push(handler);
      },
      dispatch(type) {
        (listeners[type] || []).forEach((handler) => handler({ type, target: this }));
      },
    };
  }
  return { createElement: element };
}

const FIGURE_VARIANTS = {
  cunnane: "figures/rain-a-b-cunnane.svg",
  weibull: "figures/rain-a-b-weibull.svg",
  hazen: "figures/rain-a-b-hazen.svg",
};

function descendants(node, tag) {
  return node.children.flatMap((child) => (child.tag === tag ? [child] : []).concat(descendants(child, tag)));
}

test("a unit that names variants shows the default variant as an image and a control that switches it", () => {
  const unit = {
    members: ["a", "b"],
    figure_inputs: { variants: FIGURE_VARIANTS, default_variant: "cunnane", coefficients: { legacy: 0.5 } },
  };
  assert.deepEqual(ids.figureVariants(unit).names, ["cunnane", "weibull", "hazen"]);
  assert.equal(ids.figureVariants(unit).initial, "cunnane");

  const slot = ids.buildFigureSlot(fakeDocument(), unit);
  const [image] = descendants(slot, "img");
  const [select] = descendants(slot, "select");
  assert.equal(image.src, FIGURE_VARIANTS.cunnane);
  assert.equal(descendants(slot, "pre").length, 0);
  assert.deepEqual(
    descendants(select, "option").map((option) => option.value),
    ["cunnane", "weibull", "hazen"],
  );
  assert.equal(select.value, "cunnane");

  select.value = "weibull";
  select.dispatch("change");
  assert.equal(image.src, FIGURE_VARIANTS.weibull);
  select.value = "hazen";
  select.dispatch("change");
  assert.equal(image.src, FIGURE_VARIANTS.hazen);
});

test("a single variant shows its image with no control, and a default outside the variants falls back to the first", () => {
  const single = { members: ["a", "b"], figure_inputs: { variants: { only: "figures/only.svg" } } };
  const slot = ids.buildFigureSlot(fakeDocument(), single);
  assert.equal(descendants(slot, "select").length, 0);
  assert.equal(descendants(slot, "img")[0].src, "figures/only.svg");

  const stray = { members: ["a", "b"], figure_inputs: { variants: FIGURE_VARIANTS, default_variant: "nope" } };
  assert.equal(ids.figureVariants(stray).initial, "cunnane");
});

test("a unit with no variants keeps its figure inputs as text and draws no image", () => {
  const slot = ids.buildFigureSlot(fakeDocument(), { members: ["10"], figure_inputs: { threshold: 10 } });
  assert.equal(descendants(slot, "img").length, 0);
  assert.equal(descendants(slot, "select").length, 0);
  assert.equal(descendants(slot, "pre")[0].textContent, JSON.stringify({ threshold: 10 }));
});

test("a unit with no variants and a reason prints the reason in place of a figure and of the figure inputs", () => {
  const reason = "no paired source rates are published for this statistic";
  const slot = ids.buildFigureSlot(fakeDocument(), { members: ["surge_peak"], figure_inputs: { reason, other: 1 } });
  assert.equal(descendants(slot, "img").length, 0);
  assert.equal(descendants(slot, "pre").length, 0);
  const [printed] = descendants(slot, "p");
  assert.equal(printed.textContent, reason);

  const figured = { members: ["a", "b"], figure_inputs: { variants: FIGURE_VARIANTS, reason } };
  assert.equal(descendants(ids.buildFigureSlot(fakeDocument(), figured), "p").length, 0);
});

test("units that carry a choice key show only under that key, whatever statistic names the classes share", () => {
  const candidates = [
    { key: ["rain"], identifier: "peak", metrics: {}, figure_inputs: {} },
    { key: ["rain"], identifier: "volume", metrics: {}, figure_inputs: {} },
    { key: ["surge"], identifier: "peak", metrics: {}, figure_inputs: {} },
    { key: ["surge"], identifier: "volume", metrics: {}, figure_inputs: {} },
  ];
  const rainUnit = { members: ["peak", "volume"], key: ["rain"], figure_inputs: { id: "rain" } };
  const surgeUnit = { members: ["peak", "volume"], key: ["surge"], figure_inputs: { id: "surge" } };
  const ids_of = (units) => units.map((unit) => unit.figure_inputs.id);
  assert.deepEqual(ids_of(ids.filterComparisonUnits([rainUnit, surgeUnit], ["rain"], candidates)), ["rain"]);
  assert.deepEqual(ids_of(ids.filterComparisonUnits([rainUnit, surgeUnit], ["surge"], candidates)), ["surge"]);
  // a class with no pair row of its own borrows nobody else's
  assert.deepEqual(ids.filterComparisonUnits([rainUnit], ["surge"], candidates), []);
  // a unit with no key keeps matching by its members alone
  const bare = { members: ["peak"], figure_inputs: {} };
  assert.equal(ids.filterComparisonUnits([bare], ["surge"], candidates).length, 1);
});

function exclusionData() {
  const event = (identifier, missing, span) => ({
    key: ["run"],
    identifier,
    metrics: {},
    figure_inputs: { missing_steps: missing, span_steps: span },
  });
  return {
    row_key: "exclusion",
    candidates: [
      { key: ["run"], identifier: "20", metrics: {}, figure_inputs: {} },
      event("rain:a:e1", 5, 10),
      event("rain:a:e2", 2, 10),
      event("surge:b:e3", 101, 1000),
    ],
    comparison_units: [
      { members: ["20"], figure_inputs: { variants: { v: "figures/p20.svg" }, default_variant: "v" } },
    ],
  };
}

test("choosing a percent clears the events and choosing an event clears the percent", () => {
  const events = ids.composeExclusion(ids.composeExclusion([], "rain:a:e1", true), "rain:a:e2", true);
  assert.deepEqual(events, ["rain:a:e1", "rain:a:e2"]);
  assert.deepEqual(ids.composeExclusion(events, "20", true), ["20"]);
  assert.deepEqual(ids.composeExclusion(["20"], "5", true), ["5"]);
  assert.deepEqual(ids.composeExclusion(["20"], "rain:a:e1", true), ["rain:a:e1"]);
  assert.deepEqual(ids.composeExclusion(events, "rain:a:e1", false), ["rain:a:e2"]);
});

test("an event list previews the events and no percent, and keeps every event it does not name", () => {
  const preview = ids.exclusionPreview(exclusionData(), ["rain:a:e1"]);
  assert.equal(preview.table, '[exclusions]\nevents = ["rain:a:e1"]\n');
  assert.deepEqual(preview.metrics, {
    "events kept": 2,
    "events excluded": 1,
    "largest missing fraction kept": 0.2,
  });
  assert.equal(ids.exclusionPreview(exclusionData(), []), null);
});

test("a percent keeps an event at exactly the threshold, however the percent is written", () => {
  const data = exclusionData();
  assert.equal(ids.exclusionPreview(data, ["20"]).table, "[exclusions]\npercent_missing = 20\n");
  assert.equal(ids.exclusionPreview(data, ["20"]).metrics["events kept"], 2);
  assert.equal(ids.exclusionPreview(data, ["10.1"]).metrics["events kept"], 1);
  assert.equal(ids.exclusionPreview(data, ["10"]).metrics["events kept"], 0);
  assert.equal(ids.exclusionPreview(data, ["10"]).metrics["largest missing fraction kept"], null);
  assert.equal(ids.missingAbove({ missing_steps: 101, span_steps: 1000 }, "10.1"), false);
  assert.equal(ids.missingAbove({ missing_steps: 7, span_steps: 1000 }, "0.7"), false);
  assert.equal(ids.missingAbove({ missing_steps: 1, span_steps: 1000000000 }, "1e-7"), false);
  assert.equal(ids.missingAbove({ missing_steps: 1, span_steps: 999999999 }, "1e-7"), true);
});

test("a typed percent is read from 0 to 100 in one spelling", () => {
  assert.equal(ids.typedPercent("10.0"), "10");
  assert.equal(ids.typedPercent("0"), "0");
  assert.equal(ids.typedPercent("100"), "100");
  assert.equal(ids.typedPercent("100.5"), null);
  assert.equal(ids.typedPercent("-1"), null);
  assert.equal(ids.typedPercent(""), null);
});

test("the figure is the percent's file, the marked list, or the text for a typed percent", () => {
  const data = exclusionData();
  assert.deepEqual(ids.exclusionFigure(data, ["20"]), { kind: "percent", path: "figures/p20.svg" });
  assert.deepEqual(ids.exclusionFigure(data, ["7"]), {
    kind: "typed",
    text: "no figure is drawn for a typed percent",
  });
  assert.deepEqual(ids.exclusionFigure(data, ["rain:a:e1"]), { kind: "list", marked: ["rain:a:e1"] });
  assert.deepEqual(ids.exclusionFigure(data, []), { kind: "none" });
});

test("marking sets every chosen marker and clears the others", () => {
  const marker = (identifier) => {
    const attributes = { id: "ids-event-" + identifier };
    return {
      getAttribute: (name) => attributes[name],
      setAttribute: (name, value) => {
        attributes[name] = value;
      },
    };
  };
  const markers = [marker("rain:a:e1"), marker("rain:a:e2")];
  const root = { querySelectorAll: () => markers };
  ids.markChosenEvents(root, ["rain:a:e2"]);
  assert.deepEqual(
    markers.map((item) => item.getAttribute("data-chosen")),
    ["false", "true"],
  );
});

test("the choose boxes follow the choice on every row of the table, shown or filtered out", () => {
  const box = (identifier, checked) => ({ dataset: { identifier }, checked });
  const boxes = [box("rain:a:e1", true), box("10", false)];
  const rows = boxes.map((input) => ({ getElement: () => ({ querySelector: () => input }) }));
  ids.syncChoiceBoxes({ getRows: () => rows }, ["10"]);
  assert.deepEqual(
    boxes.map((input) => input.checked),
    [false, true],
  );
});
