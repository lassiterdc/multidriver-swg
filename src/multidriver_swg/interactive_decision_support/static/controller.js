/* The decision-view page controller.
 *
 * Loaded as a classic deferred script: it exposes every pure function on one global object, `IdsController`, for
 * node:test, and wires the document only when a document exists. The page data is embedded in the page's
 * `ids-data` JSON island, so the controller never fetches, imports or opens a network resource. Selecting a
 * comparison unit or copying the fragment text commits nothing; only the fragment text states an explicit choice.
 */
(function (root) {
  "use strict";

  const OUTCOMES = ["interactive", "elected-not-called", "called"];

  function normalizeKey(key) {
    if (Array.isArray(key)) {
      return key.map(function (value) {
        return String(value);
      });
    }
    if (key === null || typeof key === "undefined") {
      return [];
    }
    return [String(key)];
  }

  function keyString(key) {
    return JSON.stringify(normalizeKey(key));
  }

  function groupCandidates(candidates) {
    const groups = [];
    const index = new Map();
    (candidates || []).forEach(function (candidate) {
      const key = normalizeKey(candidate && candidate.key);
      const marker = keyString(key);
      if (!index.has(marker)) {
        const group = { key: key, keyString: marker, candidates: [] };
        index.set(marker, group);
        groups.push(group);
      }
      index.get(marker).candidates.push(candidate);
    });
    return groups;
  }

  function candidatesForKey(candidates, selectedKey) {
    const rows = candidates || [];
    if (selectedKey === null || typeof selectedKey === "undefined") {
      return rows.slice();
    }
    const selected = keyString(selectedKey);
    return rows.filter(function (candidate) {
      return keyString(candidate && candidate.key) === selected;
    });
  }

  function candidateSearchText(candidate) {
    const metrics = (candidate && candidate.metrics) || {};
    const values = [String((candidate && candidate.identifier) || "")];
    normalizeKey(candidate && candidate.key).forEach(function (value) {
      values.push(value);
    });
    Object.keys(metrics)
      .sort()
      .forEach(function (name) {
        const value = metrics[name];
        if (value !== null && typeof value === "object") {
          values.push(JSON.stringify(value));
        } else {
          values.push(String(value));
        }
      });
    return values.join(" ").toLowerCase();
  }

  function filterCandidates(candidates, selectedKey, searchText) {
    const rows = candidatesForKey(candidates, selectedKey);
    const needle = String(searchText || "")
      .trim()
      .toLowerCase();
    if (!needle) {
      return rows;
    }
    return rows.filter(function (candidate) {
      return candidateSearchText(candidate).indexOf(needle) !== -1;
    });
  }

  function filterComparisonUnits(units, selectedKey, candidates) {
    const identifiers = new Set(
      candidatesForKey(candidates, selectedKey).map(function (candidate) {
        return String(candidate.identifier);
      }),
    );
    return (units || []).filter(function (unit) {
      if (unit && Array.isArray(unit.key) && unit.key.length > 0 && keyString(unit.key) !== keyString(selectedKey)) {
        return false;
      }
      const members = (unit && unit.members) || [];
      return (
        Array.isArray(members) &&
        members.length > 0 &&
        members.every(function (member) {
          return identifiers.has(String(member));
        })
      );
    });
  }

  function panelState(n, selectedUnits, pairRow) {
    const count = Number(n) || 0;
    const units = Array.isArray(selectedUnits) ? selectedUnits : [];
    const state = { figures: [], showFigure: false, text: "" };
    if (count === 0) {
      state.text = "no candidate";
      return state;
    }
    const anyPairUnit = units.some(function (unit) {
      return Array.isArray(unit && unit.members) && unit.members.length === 2;
    });
    const pair = Boolean(pairRow) || anyPairUnit;
    if (pair) {
      const pairUnits = units.filter(function (unit) {
        return Array.isArray(unit && unit.members) && unit.members.length === 2;
      });
      if (pairUnits.length === 0) {
        state.text = "no pair to compare";
        return state;
      }
      state.figures = [pairUnits[0]];
      state.showFigure = true;
      return state;
    }
    const singleUnits = units.filter(function (unit) {
      return Array.isArray(unit && unit.members) && unit.members.length === 1;
    });
    if (singleUnits.length === 0) {
      state.text = "no candidate";
      return state;
    }
    state.figures = singleUnits.slice(0, count === 1 ? 1 : 2);
    state.showFigure = true;
    if (count === 1) {
      state.text = "1 candidate";
    }
    return state;
  }

  function controlState(n) {
    const count = Number(n) || 0;
    const enabled = count > 0;
    return { enabled: enabled, disabled: !enabled, emitsFragment: enabled };
  }

  function countText(n) {
    const count = Number(n) || 0;
    return String(count) + (count === 1 ? " candidate" : " candidates");
  }

  function tomlString(value) {
    const text = String(value);
    let out = '"';
    for (let index = 0; index < text.length; index += 1) {
      const code = text.charCodeAt(index);
      const char = text[index];
      if (char === "\\") {
        out += "\\\\";
      } else if (char === '"') {
        out += '\\"';
      } else if (char === "\b") {
        out += "\\b";
      } else if (char === "\t") {
        out += "\\t";
      } else if (char === "\n") {
        out += "\\n";
      } else if (char === "\f") {
        out += "\\f";
      } else if (char === "\r") {
        out += "\\r";
      } else if (code < 0x20 || code === 0x7f) {
        out += "\\u" + code.toString(16).padStart(4, "0");
      } else {
        out += char;
      }
    }
    return out + '"';
  }

  function normalizeEvidenceEntry(entry, fallbackName) {
    if (Array.isArray(entry)) {
      return { path: String(entry[0] === undefined ? fallbackName || "" : entry[0]), sha256: String(entry[1] || "") };
    }
    if (entry !== null && typeof entry === "object") {
      const path = entry.path !== undefined ? entry.path : entry.record !== undefined ? entry.record : fallbackName;
      const sha = entry.sha256 !== undefined ? entry.sha256 : entry.digest;
      return { path: String(path === undefined ? "" : path), sha256: String(sha === undefined ? "" : sha) };
    }
    return { path: String(fallbackName || ""), sha256: String(entry === undefined ? "" : entry) };
  }

  function basename(path) {
    const text = String(path).replace(/\\/g, "/");
    const parts = text.split("/");
    return parts[parts.length - 1];
  }

  function evidenceMatches(pageEvidence, recordedEvidence) {
    const page = (pageEvidence || []).map(function (entry) {
      return normalizeEvidenceEntry(entry);
    });
    const recorded = (recordedEvidence || []).map(function (entry) {
      return normalizeEvidenceEntry(entry);
    });
    if (page.length === 0 || recorded.length === 0 || page.length !== recorded.length) {
      return false;
    }
    const pageByPath = new Map();
    page.forEach(function (entry) {
      pageByPath.set(entry.path, entry.sha256);
    });
    const exact = recorded.every(function (entry) {
      return pageByPath.has(entry.path) && pageByPath.get(entry.path) === entry.sha256;
    });
    if (exact) {
      return true;
    }
    return recorded.every(function (entry) {
      return page.some(function (candidate) {
        return basename(candidate.path) === basename(entry.path) && candidate.sha256 === entry.sha256;
      });
    });
  }

  function normalizeDisplay(data) {
    const display = (data && data.display) || {};
    let outcome = display.outcome || "interactive";
    if (OUTCOMES.indexOf(outcome) === -1) {
      outcome = "interactive";
    }
    const chosen = Array.isArray(display.chosen)
      ? display.chosen.map(function (entry) {
          return {
            key: normalizeKey(entry && entry.key),
            identifier: String((entry && entry.identifier) === undefined ? "" : entry.identifier),
          };
        })
      : [];
    const recorded = Array.isArray(display.recorded_evidence)
      ? display.recorded_evidence.map(function (entry) {
          return normalizeEvidenceEntry(entry);
        })
      : [];
    let matches = null;
    if (typeof display.evidence_matches === "boolean") {
      matches = display.evidence_matches;
    }
    return { outcome: outcome, chosen: chosen, recorded: recorded, evidence_matches: matches };
  }

  function procedureState(data) {
    const display = normalizeDisplay(data);
    const state = {
      outcome: display.outcome,
      matches: false,
      statusText: "",
      chosen: display.chosen,
      markedIdentifiers: [],
    };
    if (display.outcome === "elected-not-called") {
      state.statusText = "no procedure result exists yet";
      return state;
    }
    if (display.outcome !== "called") {
      state.statusText = "";
      return state;
    }
    const matches =
      display.evidence_matches !== null
        ? display.evidence_matches
        : evidenceMatches((data && data.evidence) || [], display.recorded);
    state.matches = matches;
    if (!matches) {
      state.statusText = "the procedure result was made on other evidence";
      return state;
    }
    const candidates = (data && data.candidates) || [];
    display.chosen.forEach(function (choice) {
      const found = candidates.find(function (candidate) {
        return keyString(candidate && candidate.key) === keyString(choice.key) &&
          String(candidate.identifier) === choice.identifier;
      });
      if (found && state.markedIdentifiers.indexOf(found.identifier) === -1) {
        state.markedIdentifiers.push(found.identifier);
      }
    });
    return state;
  }

  function candidateMarked(candidate, procState) {
    if (!procState || procState.outcome !== "called" || !procState.matches) {
      return false;
    }
    return (procState.chosen || []).some(function (choice) {
      return keyString(choice.key) === keyString(candidate && candidate.key) &&
        String(choice.identifier) === String(candidate.identifier);
    });
  }

  function buildFragment(data, selection) {
    const payload =
      selection !== null && typeof selection === "object" && !Array.isArray(selection)
        ? selection
        : { selected: selection };
    let selected = payload.selected === undefined || payload.selected === null ? [] : payload.selected;
    if (!Array.isArray(selected)) {
      selected = [selected];
    }
    selected = selected
      .map(function (value) {
        return String(value);
      })
      .filter(function (value) {
        return value.length > 0;
      });
    if (selected.length === 0) {
      return "";
    }
    if (!data.composite && selected.length > 1) {
      selected = [selected[0]];
    }
    selected = Array.from(new Set(selected));
    let choice;
    if (payload.key === undefined || payload.key === null) {
      const match = (data.candidates || []).find(function (candidate) {
        return selected.indexOf(String(candidate.identifier)) !== -1;
      });
      choice = match ? normalizeKey(match.key) : (data.choice_key || []).map(function () {
        return "";
      });
    } else {
      choice = normalizeKey(payload.key);
    }
    const fields = data.choice_key || [];
    const justification = payload.justification === undefined || payload.justification === null
      ? ""
      : String(payload.justification);
    const rowKey = data.row_key !== undefined ? data.row_key : data.judgement;
    const evidence = (data.evidence || []).map(function (entry) {
      return normalizeEvidenceEntry(entry);
    });
    const lines = [];
    lines.push("[header]");
    lines.push("judgement = " + tomlString(rowKey === undefined ? "" : rowKey));
    lines.push("writer = " + tomlString("interactive"));
    if (evidence.length === 0) {
      lines.push("evidence = []");
    } else {
      lines.push("evidence = [");
      evidence.forEach(function (entry) {
        lines.push("  { path = " + tomlString(entry.path) + ", sha256 = " + tomlString(entry.sha256) + " },");
      });
      lines.push("]");
    }
    lines.push("");
    lines.push("[body]");
    lines.push("entry_type = " + tomlString(data.entry_type === undefined ? "" : data.entry_type));
    lines.push(
      "selected = [" +
        selected
          .map(function (value) {
            return tomlString(value);
          })
          .join(", ") +
        "]",
    );
    if (justification !== "") {
      lines.push("justification = " + tomlString(justification));
    }
    lines.push("");
    lines.push("[body.choice]");
    for (let index = 0; index < fields.length; index += 1) {
      const field = String(fields[index]);
      const value = index < choice.length ? String(choice[index]) : "";
      lines.push(tomlString(field) + " = " + tomlString(value));
    }
    return lines.join("\n") + "\n";
  }

  // A comparison unit's figure inputs may carry `variants`, a mapping of variant name to the relative path of that variant's
  // figure, and `default_variant`, the variant shown first. The variant control belongs to no row: whatever row names
  // variants gets the control, and a row that names none gets its figure inputs as text.
  function figureVariants(unit) {
    const inputs = (unit && unit.figure_inputs) || {};
    const variants = inputs.variants;
    if (variants === null || typeof variants !== "object" || Array.isArray(variants)) {
      return { names: [], paths: {}, initial: "" };
    }
    const names = Object.keys(variants);
    const initial = names.indexOf(inputs.default_variant) !== -1 ? inputs.default_variant : names[0] || "";
    return { names: names, paths: variants, initial: initial };
  }

  function buildFigureSlot(doc, unit) {
    const slot = doc.createElement("div");
    slot.className = "ids-figure-slot";
    const members = ((unit && unit.members) || []).map(String);
    slot.setAttribute("data-members", members.join(","));
    const label = doc.createElement("strong");
    label.textContent = members.join(" + ");
    slot.appendChild(label);
    const variants = figureVariants(unit);
    if (variants.names.length > 0) {
      const image = doc.createElement("img");
      image.className = "ids-figure";
      image.alt = "Figure of " + members.join(" and ");
      image.src = String(variants.paths[variants.initial]);
      if (variants.names.length > 1) {
        const select = doc.createElement("select");
        select.className = "ids-variant";
        select.setAttribute("aria-label", "Variant");
        variants.names.forEach(function (name) {
          const option = doc.createElement("option");
          option.value = name;
          option.textContent = name;
          select.appendChild(option);
        });
        select.value = variants.initial;
        select.addEventListener("change", function () {
          if (Object.prototype.hasOwnProperty.call(variants.paths, select.value)) {
            image.src = String(variants.paths[select.value]);
          }
        });
        slot.appendChild(select);
      }
      slot.appendChild(image);
      return slot;
    }
    const inputs = (unit && unit.figure_inputs) || {};
    if (Object.keys(inputs).length > 0) {
      const detail = doc.createElement("pre");
      detail.textContent = JSON.stringify(inputs);
      slot.appendChild(detail);
    }
    return slot;
  }

  const api = {
    normalizeKey: normalizeKey,
    keyString: keyString,
    groupCandidates: groupCandidates,
    candidatesForKey: candidatesForKey,
    candidateSearchText: candidateSearchText,
    filterCandidates: filterCandidates,
    filterComparisonUnits: filterComparisonUnits,
    panelState: panelState,
    controlState: controlState,
    countText: countText,
    tomlString: tomlString,
    normalizeEvidenceEntry: normalizeEvidenceEntry,
    evidenceMatches: evidenceMatches,
    procedureState: procedureState,
    candidateMarked: candidateMarked,
    buildFragment: buildFragment,
    figureVariants: figureVariants,
    buildFigureSlot: buildFigureSlot,
  };
  root.IdsController = api;

  if (typeof document === "undefined") {
    return;
  }

  function cellText(value) {
    if (value === null || typeof value === "undefined") {
      return "";
    }
    if (typeof value === "object") {
      return JSON.stringify(value);
    }
    return String(value);
  }

  function isPairRow(data) {
    if (typeof data.pair_row === "boolean") {
      return data.pair_row;
    }
    if (
      (data.comparison_units || []).some(function (unit) {
        return Array.isArray(unit && unit.members) && unit.members.length === 2;
      })
    ) {
      return true;
    }
    return (data.row_key || data.judgement) === "statistics";
  }

  function unitsForComparison(data, state) {
    const available = filterComparisonUnits(
      data.comparison_units || [],
      state.selectedKey,
      data.candidates || [],
    );
    if (isPairRow(data)) {
      if (state.comparison.length !== 2) {
        return [];
      }
      const wanted = state.comparison.slice().sort().join("\u0000");
      const matched = available.find(function (unit) {
        return (
          Array.isArray(unit.members) &&
          unit.members.length === 2 &&
          unit.members
            .slice()
            .sort()
            .join("\u0000") === wanted
        );
      });
      return matched ? [matched] : [];
    }
    const selected = [];
    state.comparison.forEach(function (identifier) {
      const matched = available.find(function (unit) {
        return (
          Array.isArray(unit.members) &&
          unit.members.length === 1 &&
          String(unit.members[0]) === String(identifier)
        );
      });
      if (matched) {
        selected.push(matched);
      }
    });
    return selected;
  }

  function mount() {
    const island = document.getElementById("ids-data");
    if (!island) {
      return;
    }
    let data;
    try {
      data = JSON.parse(island.textContent || "");
    } catch (error) {
      return;
    }
    const groups = groupCandidates(data.candidates || []);
    const state = {
      selectedKey: groups.length ? groups[0].key : normalizeKey([]),
      search: "",
      chosen: [],
      comparison: [],
      justification: "",
      table: null,
    };
    const proc = procedureState(data);
    const statusEl = document.getElementById("ids-procedure-status");
    if (statusEl) {
      statusEl.textContent = proc.statusText;
    }
    const countEl = document.getElementById("ids-count");
    const keySelect = document.getElementById("ids-choice-key");
    const filterEl = document.getElementById("ids-filter");
    const panelEl = document.getElementById("ids-panel");
    const panelTextEl = document.getElementById("ids-panel-text");
    const fragmentEl = document.getElementById("ids-fragment");
    const justificationEl = document.getElementById("ids-justification");
    const copyEl = document.getElementById("ids-copy");

    function currentN() {
      return candidatesForKey(data.candidates || [], state.selectedKey).length;
    }

    function resetComparisonDefault() {
      const available = filterComparisonUnits(data.comparison_units || [], state.selectedKey, data.candidates || []);
      const comparison = [];
      if (isPairRow(data)) {
        if (available.length > 0 && Array.isArray(available[0].members) && available[0].members.length === 2) {
          available[0].members.slice(0, 2).forEach(function (member) {
            comparison.push(String(member));
          });
        }
      } else {
        available.slice(0, 2).forEach(function (unit) {
          if (Array.isArray(unit.members) && unit.members.length === 1) {
            const member = String(unit.members[0]);
            if (comparison.indexOf(member) === -1) {
              comparison.push(member);
            }
          }
        });
      }
      state.comparison = comparison;
    }

    function updateCount() {
      if (countEl) {
        countEl.textContent = countText(currentN());
      }
    }

    function updatePanel() {
      const n = currentN();
      const units = unitsForComparison(data, state);
      const panel = panelState(n, units, isPairRow(data));
      if (panelEl) {
        while (panelEl.firstChild) {
          panelEl.removeChild(panelEl.firstChild);
        }
        panelEl.dataset.showFigure = panel.showFigure ? "true" : "false";
        panel.figures.forEach(function (unit) {
          panelEl.appendChild(buildFigureSlot(document, unit));
        });
      }
      if (panelTextEl) {
        panelTextEl.textContent = panel.text;
      }
    }

    function updateFragment() {
      const n = currentN();
      const control = controlState(n);
      if (fragmentEl) {
        fragmentEl.disabled = control.disabled;
        fragmentEl.value =
          state.chosen.length === 0 || control.disabled
            ? ""
            : buildFragment(data, {
                key: state.selectedKey,
                selected: state.chosen,
                justification: state.justification,
              });
      }
      if (justificationEl) {
        justificationEl.disabled = control.disabled;
      }
      if (copyEl) {
        copyEl.disabled = control.disabled;
      }
    }

    function applyFilter() {
      if (!state.table) {
        return;
      }
      const filters = [{ field: "__keyString", type: "=", value: keyString(state.selectedKey) }];
      if (state.search.trim() !== "") {
        filters.push({ field: "__search", type: "like", value: state.search.trim() });
      }
      state.table.setFilter(filters);
    }

    function renderAll() {
      updateCount();
      updatePanel();
      updateFragment();
    }

    function handleChoose(identifier, checked) {
      if (data.composite) {
        if (checked) {
          if (state.chosen.indexOf(identifier) === -1) {
            state.chosen.push(identifier);
          }
        } else {
          state.chosen = state.chosen.filter(function (value) {
            return value !== identifier;
          });
        }
      } else {
        state.chosen = checked ? [identifier] : [];
      }
      renderAll();
      if (state.table) {
        state.table.redraw();
      }
    }

    function handleCompare(identifier, checked) {
      if (checked) {
        if (state.comparison.indexOf(identifier) === -1) {
          state.comparison.push(identifier);
        }
        while (state.comparison.length > 2) {
          state.comparison.shift();
        }
      } else {
        state.comparison = state.comparison.filter(function (value) {
          return value !== identifier;
        });
      }
      updatePanel();
      if (state.table) {
        state.table.redraw();
      }
    }

    if (keySelect) {
      groups.forEach(function (group) {
        const option = document.createElement("option");
        option.value = group.keyString;
        option.textContent = group.key.length ? group.key.join(" / ") : "all";
        keySelect.appendChild(option);
      });
      if (groups.length > 0) {
        keySelect.value = groups[0].keyString;
      }
      keySelect.disabled = groups.length === 0;
      keySelect.addEventListener("change", function () {
        try {
          state.selectedKey = normalizeKey(JSON.parse(keySelect.value));
        } catch (error) {
          return;
        }
        state.chosen = [];
        state.search = "";
        if (filterEl) {
          filterEl.value = "";
        }
        resetComparisonDefault();
        applyFilter();
        renderAll();
        if (state.table) {
          state.table.redraw();
        }
      });
    }

    if (filterEl) {
      filterEl.addEventListener("input", function () {
        state.search = filterEl.value;
        applyFilter();
      });
    }

    if (justificationEl) {
      justificationEl.addEventListener("input", function () {
        state.justification = justificationEl.value;
        updateFragment();
      });
    }

    if (copyEl) {
      copyEl.addEventListener("click", function () {
        if (!fragmentEl) {
          return;
        }
        const text = fragmentEl.value;
        if (navigator.clipboard && typeof navigator.clipboard.writeText === "function") {
          navigator.clipboard.writeText(text).catch(function () {});
          return;
        }
        fragmentEl.focus();
        fragmentEl.select();
        try {
          document.execCommand("copy");
        } catch (error) {
          // Copying is deliberately inert when the browser refuses the clipboard permission.
        }
      });
    }

    resetComparisonDefault();
    renderAll();

    const metricNames = [];
    (data.candidates || []).forEach(function (candidate) {
      Object.keys((candidate && candidate.metrics) || {}).forEach(function (name) {
        if (metricNames.indexOf(name) === -1) {
          metricNames.push(name);
        }
      });
    });

    function rowFor(candidate) {
      const row = {
        identifier: String(candidate.identifier),
        __keyString: keyString(candidate.key),
        __search: candidateSearchText(candidate),
        __choose: "",
        __compare: "",
        procedure: candidateMarked(candidate, proc) ? "chosen" : "",
      };
      const metrics = candidate.metrics || {};
      metricNames.forEach(function (name, index) {
        row["__metric_" + index] = metrics[name];
      });
      return row;
    }

    function checkboxFormatter(className, checkedBuilder, handler) {
      return function (cell) {
        const row = cell.getData();
        const input = document.createElement("input");
        input.type = "checkbox";
        input.className = className;
        input.dataset.identifier = row.identifier;
        input.dataset.key = row.__keyString;
        input.checked = checkedBuilder(row.identifier);
        input.disabled = controlState(currentN()).disabled || row.__keyString !== keyString(state.selectedKey);
        input.addEventListener("change", function () {
          handler(row.identifier, input.checked);
        });
        return input;
      };
    }

    if (typeof Tabulator === "undefined") {
      return;
    }

    const columns = [
      { title: "Identifier", field: "identifier", sorter: "string" },
    ];
    metricNames.forEach(function (name, index) {
      columns.push({
        title: name,
        field: "__metric_" + index,
        formatter: function (cell) {
          return cellText(cell.getValue());
        },
      });
    });
    columns.push({ title: "Procedure choice", field: "procedure", sorter: "string" });
    columns.push({
      title: "Choose",
      field: "__choose",
      headerSort: false,
      formatter: checkboxFormatter(
        "ids-choose",
        function (identifier) {
          return state.chosen.indexOf(identifier) !== -1;
        },
        handleChoose,
      ),
    });
    columns.push({
      title: "Compare",
      field: "__compare",
      headerSort: false,
      formatter: checkboxFormatter(
        "ids-compare",
        function (identifier) {
          return state.comparison.indexOf(identifier) !== -1;
        },
        handleCompare,
      ),
    });
    columns.push({ title: "", field: "__keyString", visible: false });
    columns.push({ title: "", field: "__search", visible: false });

    state.table = new Tabulator("#ids-candidate-table", {
      data: (data.candidates || []).map(rowFor),
      columns: columns,
      layout: "fitColumns",
      placeholder: "no candidate",
    });
    applyFilter();
  }

  if (typeof document !== "undefined") {
    if (document.readyState === "loading") {
      document.addEventListener("DOMContentLoaded", mount);
    } else {
      mount();
    }
  }
})(typeof globalThis !== "undefined" ? globalThis : this);
