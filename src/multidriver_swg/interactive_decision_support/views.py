"""The static decision-view engine: one directory report item per judgement row, and its generic view body.

`write_view` builds a self-contained page directory: an `index.html` carrying the row's data in one JSON island,
the project-owned `controller.js`, and the locally vendored Tabulator JavaScript, stylesheet and MIT licence.
Every reference in the page is relative and resolves inside the directory, so the page works from an extracted
stock Snakemake ZIP report with no server and no network.

`run_view` is the one generic rule body every judgement row's rule runs. It looks its `Judgement` up by
the context's rule name, resolves the row's adapter and renderer only when the body runs, reads and hashes the evidence
files the engine passed as inputs, asks the adapter for choice candidates and comparison units, asks the renderer for
the figure files, and calls `write_view`. `rule_bodies` registers it for all eight `ids_` judgement rules; a row whose
adapter is not built yet shows `no candidate`.

The display state carries the automatic procedure's outcome. When a run's preparation called an automatic procedure and
the prepared selection document is among the row's inputs, `run_view` reads the chosen setting per event class
and the evidence digests the document records under its stamp. `write_view` embeds that state beside the page's
own evidence digests; the controller marks the procedure's choice only when those digests agree.
"""

from __future__ import annotations

import hashlib
import html
import json
import os
import shutil
import tomllib
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any

from multidriver_swg.interactive_decision_support.candidates import RUN_CHOICE, number_text
from multidriver_swg.interactive_decision_support.judgements import (
    JUDGEMENTS,
    Candidate,
    ComparisonUnit,
    Judgement,
    resolve_adapter,
    resolve_renderer,
)
from multidriver_swg.workflow.rule_bodies import RuleBody
from multidriver_swg.workflow.run_start import RUN_START_FILE, RunStartError, read_run_start, run_values_path

if TYPE_CHECKING:
    from multidriver_swg.workflow.rule_bodies import RuleContext

PACKAGE_DIRECTORY = Path(__file__).resolve().parent
STATIC_DIRECTORY = PACKAGE_DIRECTORY / "static"
VENDOR_DIRECTORY = PACKAGE_DIRECTORY / "vendor" / "tabulator"
CONTROLLER_SOURCE = STATIC_DIRECTORY / "controller.js"
VENDOR_FILES = ("tabulator.min.js", "tabulator.min.css", "LICENSE")
WRITER = "interactive"
FIGURES_DIRECTORY = "figures"
OUTCOMES = ("interactive", "elected-not-called", "called")

# The rows whose entry is a set of evidence items, composed member by member, and the one row whose comparison
# units are candidate pairs rather than individual candidates (§ 8 view-recipe table).
COMPOSITE_ROWS = frozenset({"exclusion", "statistics"})
PAIR_ROWS = frozenset({"statistics"})
# The exclusion row's controls: a typed percent, the preview of the table the fragment writes, and the choice's figure.
_EXCLUSION_SECTION = """\
    <section aria-labelledby="ids-exclusion-heading">
      <h2 id="ids-exclusion-heading">Exclusions</h2>
      <style>
        #ids-exclusion-figure img, #ids-exclusion-figure svg { max-width: 100%; height: auto; }
        #ids-exclusion-list [data-chosen="true"] use { fill: #d00000 !important; stroke: #000000 !important;
          stroke-width: 2px !important; }
      </style>
      <label for="ids-percent">Percent missing</label>
      <input id="ids-percent" type="number" min="0" max="100" step="any">
      <pre id="ids-exclusion-preview" aria-live="polite"></pre>
      <p id="ids-exclusion-text" aria-live="polite"></p>
      <div id="ids-exclusion-figure">
        <img id="ids-exclusion-percent" alt="Missing fraction of every event with the chosen threshold" hidden>
        <div id="ids-exclusion-list" hidden></div>
      </div>
    </section>
"""


_INDEX_TEMPLATE = """\
<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Decision view: {row_key}</title>
  <link rel="stylesheet" href="vendor/tabulator/tabulator.min.css">
  <link rel="license" href="vendor/tabulator/LICENSE">
  <style>
    body {{ font-family: system-ui, sans-serif; margin: 1.5rem; line-height: 1.4; }}
    h1 {{ font-size: 1.4rem; }}
    section {{ margin: 1.2rem 0; }}
    #ids-candidate-table {{ min-height: 8rem; }}
    #ids-panel {{ display: flex; gap: 1rem; flex-wrap: wrap; }}
    .ids-figure-slot {{ border: 1px solid #c8c8c8; padding: 0.6rem; min-width: 10rem; }}
    textarea {{ width: 100%; box-sizing: border-box; font-family: ui-monospace, monospace; }}
    #ids-fragment {{ min-height: 12rem; }}
    label {{ display: inline-block; margin-right: 0.4rem; }}
  </style>
</head>
<body>
  <h1 id="ids-title">Decision view: {row_key}</h1>
  <main>
    <section aria-labelledby="ids-candidates-heading">
      <h2 id="ids-candidates-heading">Candidates</h2>
      <label for="ids-choice-key">Choice key</label>
      <select id="ids-choice-key"></select>
      <label for="ids-filter">Filter</label>
      <input id="ids-filter" type="search" placeholder="Filter candidates">
      <p id="ids-count" aria-live="polite"></p>
      <div id="ids-candidate-table"></div>
    </section>
    <section aria-labelledby="ids-comparison-heading">
      <h2 id="ids-comparison-heading">Comparison</h2>
      <p id="ids-procedure-status" aria-live="polite"></p>
      <div id="ids-panel"></div>
      <p id="ids-panel-text"></p>
    </section>
{exclusion_section}\
    <section aria-labelledby="ids-in-force-heading">
      <h2 id="ids-in-force-heading">Choice in force</h2>
      <ul id="ids-in-force">
{in_force_items}\
      </ul>
      <p id="ids-in-force-status" aria-live="polite"></p>
    </section>
    <section aria-labelledby="ids-fragment-heading">
      <h2 id="ids-fragment-heading">Fragment</h2>
      <label for="ids-justification">Justification</label>
      <textarea id="ids-justification" rows="3"></textarea>
      <button id="ids-copy" type="button">Copy fragment</button>
      <label for="ids-fragment">Fragment text</label>
      <textarea id="ids-fragment" aria-label="Fragment" readonly rows="16"></textarea>
    </section>
  </main>
  <script type="application/json" id="ids-data">{data_json}</script>
  <script defer src="vendor/tabulator/tabulator.min.js"></script>
  <script defer src="controller.js"></script>
</body>
</html>
"""


def _value(item: object, name: str, default: object = None) -> object:
    """One field of a record written as a mapping or as a dataclass object."""
    if isinstance(item, Mapping):
        return item.get(name, default)
    return getattr(item, name, default)


def _plain(value: object) -> object:
    """A JSON-serialisable form of a record value, preserving the values a page reads."""
    if isinstance(value, Mapping):
        return {str(key): _plain(item) for key, item in value.items()}
    if isinstance(value, list | tuple):
        return [_plain(item) for item in value]
    if isinstance(value, str | int | float | bool) or value is None:
        return value
    return str(value)


def _normalize_candidates(candidates: Sequence[Candidate] | None) -> list[dict[str, object]]:
    """Each candidate as the page data island holds it."""
    rows: list[dict[str, object]] = []
    for candidate in candidates or ():
        key = _value(candidate, "key", ())
        rows.append(
            {
                "key": [
                    str(part) for part in (key if isinstance(key, Sequence) and not isinstance(key, str) else (key,))
                ],
                "identifier": str(_value(candidate, "identifier", "")),
                "metrics": _plain(_value(candidate, "metrics", {}) or {}),
                "figure_inputs": _plain(_value(candidate, "figure_inputs", {}) or {}),
            }
        )
    return rows


def _normalize_units(units: Sequence[ComparisonUnit] | None) -> list[dict[str, object]]:
    """Each comparison unit as the page data island holds it."""
    rows: list[dict[str, object]] = []
    for unit in units or ():
        members = _value(unit, "members", ())
        if not isinstance(members, Sequence) or isinstance(members, str | bytes):
            members = (members,)
        row: dict[str, object] = {
            "members": [str(member) for member in members],
            "figure_inputs": _plain(_value(unit, "figure_inputs", {}) or {}),
        }
        key = _value(unit, "key", ())
        if key:
            row["key"] = [
                str(part) for part in (key if isinstance(key, Sequence) and not isinstance(key, str) else (key,))
            ]
        rows.append(row)
    return rows


def _evidence_entry(entry: object, fallback_path: str = "") -> dict[str, str] | None:
    """One evidence entry as `{path, sha256}`, from a mapping, pair, sequence or object."""
    if entry is None:
        return None
    if isinstance(entry, Mapping):
        path = entry.get("path", entry.get("record", fallback_path))
        digest = entry.get("sha256", entry.get("digest", ""))
        return {
            "path": str(path if path is not None else fallback_path),
            "sha256": str(digest if digest is not None else ""),
        }
    if isinstance(entry, str | bytes):
        return None
    if isinstance(entry, Sequence):
        path = entry[0] if len(entry) > 0 else fallback_path
        digest = entry[1] if len(entry) > 1 else ""
        return {
            "path": str(path if path is not None else fallback_path),
            "sha256": str(digest if digest is not None else ""),
        }
    path = getattr(entry, "path", getattr(entry, "record", fallback_path))
    digest = getattr(entry, "sha256", getattr(entry, "digest", ""))
    return {
        "path": str(path if path is not None else fallback_path),
        "sha256": str(digest if digest is not None else ""),
    }


def _normalize_evidence(evidence: object) -> list[dict[str, str]]:
    """An evidence list as `[{"path": ..., "sha256": ...}, ...]`.

    A mapping is either one record carrying `path` and `sha256`, or a path-to-digest table; a sequence is a list
    of records written as mappings or `(path, sha256)` pairs.
    """
    if evidence is None:
        return []
    entries: list[dict[str, str]] = []
    if isinstance(evidence, Mapping):
        if any(key in evidence for key in ("path", "sha256", "record", "digest")):
            entry = _evidence_entry(evidence)
            return [entry] if entry is not None else []
        for path, value in evidence.items():
            if isinstance(value, Mapping):
                entry = _evidence_entry(value, str(path))
                if entry is not None:
                    entries.append(entry)
            else:
                entries.append({"path": str(path), "sha256": str(value)})
        return entries
    if isinstance(evidence, str | bytes):
        return entries
    if isinstance(evidence, Sequence):
        for item in evidence:
            if isinstance(item, Mapping) and not any(key in item for key in ("path", "sha256", "record", "digest")):
                for path, value in item.items():
                    if isinstance(value, Mapping):
                        entry = _evidence_entry(value, str(path))
                        if entry is not None:
                            entries.append(entry)
                    else:
                        entries.append({"path": str(path), "sha256": str(value)})
                continue
            entry = _evidence_entry(item)
            if entry is not None:
                entries.append(entry)
        return entries
    entry = _evidence_entry(evidence)
    return [entry] if entry is not None else []


def _chosen_key(judgement: Judgement, key: object) -> list[str]:
    """Normalise a chosen setting's key to the row's choice-key field values."""
    if isinstance(key, list | tuple):
        return [str(part) for part in key]
    if isinstance(key, str):
        stripped = key.strip()
        if stripped.startswith("[") and stripped.endswith("]"):
            try:
                parsed = json.loads(stripped)
            except json.JSONDecodeError:
                parsed = None
            if isinstance(parsed, list):
                return [str(part) for part in parsed]
        if len(judgement.choice_key) == 1:
            return [key]
        if "|" in key:
            return [part.strip() for part in key.split("|")]
        return [key]
    if key is None:
        return []
    return [str(key)]


def _fit_setting_identifier(value: object) -> str:
    """The text identifier of a fit setting, in the dependence diagnostics' own `setting_key` spelling."""
    if isinstance(value, str):
        return value
    if isinstance(value, Mapping):
        criterion = value.get("selection_criterion")
        method = value.get("parametric_method")
        tree = value.get("tree_criterion")
        truncation = value.get("select_trunc_lvl")
        conditioning = value.get("conditioning_set", ())
        if criterion is not None and truncation is not None:
            truncation_text = truncation.lower() if isinstance(truncation, str) else str(bool(truncation)).lower()
            if isinstance(conditioning, Sequence) and not isinstance(conditioning, str | bytes):
                conditioning_names = ",".join(str(item) for item in conditioning)
            else:
                conditioning_names = str(conditioning)
            return f"{criterion}|{method}|{tree}|truncation={truncation_text}|conditioning={conditioning_names}"
    return str(value)


def _chosen_entries(judgement: Judgement, chosen_raw: object) -> list[dict[str, object]]:
    """Normalise a display state's chosen settings to `[{"key": [...], "identifier": ...}]`."""
    if chosen_raw is None:
        return []
    entries: list[dict[str, object]] = []
    if isinstance(chosen_raw, Mapping):
        if "identifier" in chosen_raw and any(key in chosen_raw for key in ("key", "choice_key")):
            key = chosen_raw.get("key", chosen_raw.get("choice_key"))
            return [
                {"key": _chosen_key(judgement, key), "identifier": _fit_setting_identifier(chosen_raw["identifier"])}
            ]
        for key, value in chosen_raw.items():
            key_values = _chosen_key(judgement, key)
            if isinstance(value, Mapping) and "key" in value and "identifier" in value:
                entries.append(
                    {
                        "key": _chosen_key(judgement, value.get("key")),
                        "identifier": _fit_setting_identifier(value["identifier"]),
                    }
                )
                continue
            if isinstance(value, Mapping):
                identifier = value.get("identifier", value.get("setting", value.get("fit_setting", value.get("value"))))
                entries.append(
                    {
                        "key": key_values,
                        "identifier": _fit_setting_identifier(identifier if identifier is not None else value),
                    }
                )
            else:
                entries.append({"key": key_values, "identifier": _fit_setting_identifier(value)})
        return entries
    if isinstance(chosen_raw, Sequence) and not isinstance(chosen_raw, str | bytes):
        for item in chosen_raw:
            if isinstance(item, Mapping):
                key = item.get("key", item.get("choice_key"))
                if key is None and "event_class" in item:
                    key = [item["event_class"]]
                if key is None:
                    key = [item[field] for field in judgement.choice_key if field in item]
                identifier = item.get(
                    "identifier",
                    item.get("setting", item.get("fit_setting", item.get("value", item.get("choice")))),
                )
                if identifier is None:
                    identifier = ""
                entries.append({"key": _chosen_key(judgement, key), "identifier": _fit_setting_identifier(identifier)})
            elif isinstance(item, Sequence) and not isinstance(item, str | bytes):
                key = item[0] if len(item) > 0 else None
                identifier = item[1] if len(item) > 1 else ""
                entries.append({"key": _chosen_key(judgement, key), "identifier": _fit_setting_identifier(identifier)})
            else:
                entries.append({"key": [], "identifier": _fit_setting_identifier(item)})
        return entries
    return [{"key": [], "identifier": _fit_setting_identifier(chosen_raw)}]


def _evidence_matches(page_evidence: Sequence[Mapping[str, str]], recorded: Sequence[Mapping[str, str]]) -> bool:
    """Whether the recorded evidence digests name the same records and digests as the page's evidence."""
    if not page_evidence or not recorded or len(page_evidence) != len(recorded):
        return False
    page_by_path = {entry["path"]: entry["sha256"] for entry in page_evidence}
    if all(page_by_path.get(entry["path"]) == entry["sha256"] for entry in recorded):
        return True
    page_by_name = {Path(entry["path"]).name: entry["sha256"] for entry in page_evidence}
    return all(page_by_name.get(Path(entry["path"]).name) == entry["sha256"] for entry in recorded)


def normalize_display_state(judgement: Judgement, display: object, evidence: object) -> dict[str, object]:
    """Normalise a page's display state for the embedded data island.

    Accepted forms are the three outcome tokens as a string, a mapping carrying `outcome` (or `procedure_outcome`)
    with optional `chosen` and `recorded_evidence`, or a mapping from a row key to its outcome, which is the shape
    `RuleContext.display` carries. `chosen` may map choice-key values (or their JSON key text) to identifiers, or
    be a list of `{key, identifier}` records; a mapping value written as a fit setting is rendered in the same
    `selection_criterion|parametric_method|tree_criterion|truncation=...|conditioning=...` spelling the dependence
    diagnostics record uses. `recorded_evidence` may be a list of `{path, sha256}` records or a path-to-digest table.
    """
    page_evidence = _normalize_evidence(evidence)
    outcome: object
    chosen_raw: object = None
    recorded_raw: object = None
    explicit_match: bool | None = None

    if display is None or display == {}:
        outcome = "interactive"
    elif isinstance(display, str):
        outcome = display
    elif isinstance(display, Mapping):
        if judgement.key in display and isinstance(display[judgement.key], Mapping):
            return normalize_display_state(judgement, display[judgement.key], page_evidence)
        if any(key in display for key in ("outcome", "procedure_outcome", "state", "status")):
            outcome = display.get(
                "outcome",
                display.get("procedure_outcome", display.get("state", display.get("status"))),
            )
        elif judgement.key in display:
            outcome = display[judgement.key]
        elif judgement.rule in display:
            outcome = display[judgement.rule]
        elif len(display) == 1:
            only = next(iter(display.values()))
            outcome = only if isinstance(only, str) else "interactive"
        else:
            outcome = "interactive"
        chosen_raw = next(
            (
                display[key]
                for key in ("chosen", "chosen_settings", "procedure_choice", "settings", "choice")
                if key in display
            ),
            None,
        )
        recorded_raw = next(
            (
                display[key]
                for key in (
                    "recorded_evidence",
                    "evidence_digests",
                    "result_evidence",
                    "stamp_inputs",
                    "recorded",
                    "recorded_digests",
                    "result_digests",
                    "digests",
                    "evidence",
                )
                if key in display
            ),
            None,
        )
        for key in ("evidence_matches", "digests_match"):
            if isinstance(display.get(key), bool):
                explicit_match = display[key]
                break
        result = display.get("result")
        if not isinstance(result, Mapping):
            result = display.get("procedure")
        if isinstance(result, Mapping):
            if chosen_raw is None:
                chosen_raw = next(
                    (
                        result[key]
                        for key in ("chosen", "chosen_settings", "procedure_choice", "settings", "choice")
                        if key in result
                    ),
                    None,
                )
            if recorded_raw is None:
                recorded_raw = next(
                    (
                        result[key]
                        for key in (
                            "recorded_evidence",
                            "evidence_digests",
                            "result_evidence",
                            "stamp_inputs",
                            "recorded",
                            "recorded_digests",
                            "result_digests",
                            "digests",
                            "evidence",
                        )
                        if key in result
                    ),
                    None,
                )
            for key in ("evidence_matches", "digests_match"):
                if explicit_match is None and isinstance(result.get(key), bool):
                    explicit_match = result[key]
                    break
    else:
        raise ValueError(f"display state {display!r} is not a string or a mapping")

    if not isinstance(outcome, str) or outcome not in OUTCOMES:
        raise ValueError(f"display outcome {outcome!r} is not one of {', '.join(OUTCOMES)}")

    chosen = _chosen_entries(judgement, chosen_raw) if outcome == "called" else []
    recorded = _normalize_evidence(recorded_raw) if outcome == "called" else []
    if outcome == "called":
        matches = explicit_match if explicit_match is not None else _evidence_matches(page_evidence, recorded)
    else:
        matches = None
    return {
        "outcome": outcome,
        "evidence_matches": matches,
        "chosen": chosen,
        "recorded_evidence": recorded,
    }


def _collect_digests(value: object, path_hint: str = "") -> list[dict[str, str]]:
    """Collect `{path, sha256}` records from a selection document's stamp inputs, whatever table nests them."""
    found: list[dict[str, str]] = []
    if isinstance(value, Mapping):
        if any(key in value for key in ("path", "sha256", "record", "digest")):
            entry = _evidence_entry(value, path_hint)
            if entry is not None and (entry["path"] or entry["sha256"]):
                found.append(entry)
            return found
        for key, item in value.items():
            key_text = str(key)
            hint = key_text if ("/" in key_text or "." in key_text) else path_hint
            if isinstance(item, str) and len(item) == 64 and all(c in "0123456789abcdefABCDEF" for c in item):
                found.append({"path": key_text, "sha256": item})
            elif isinstance(item, Mapping) or isinstance(item, Sequence) and not isinstance(item, str | bytes):
                found.extend(_collect_digests(item, hint))
        return found
    if isinstance(value, Sequence) and not isinstance(value, str | bytes):
        for item in value:
            found.extend(_collect_digests(item, path_hint))
    return found


def _recorded_from_selection(document: object, judgement: Judgement) -> list[dict[str, str]]:
    """Read the evidence digests recorded in a prepared selection document's stamp for this row."""
    if not isinstance(document, Mapping):
        return []
    stamp = document.get("stamp")
    if not isinstance(stamp, Mapping):
        return []
    inputs = stamp.get("inputs")
    if not isinstance(inputs, Mapping):
        return []
    collected: list[dict[str, str]] = []
    for key in (judgement.key, judgement.address, judgement.rule):
        if key in inputs:
            collected = _collect_digests(inputs[key])
            if collected:
                break
    if not collected:
        collected = _collect_digests(inputs)
    names = {Path(record).name for record in judgement.evidence_records}
    matching = [entry for entry in collected if not entry["path"] or Path(entry["path"]).name in names]
    return matching or collected


def _chosen_from_selection(document: object, judgement: Judgement) -> list[dict[str, object]]:
    """Read the procedure's chosen setting per event class from a completed selection document."""
    if not isinstance(document, Mapping):
        return []
    entries = document.get("dependence")
    if isinstance(entries, Sequence) and not isinstance(entries, str | bytes):
        chosen: list[dict[str, object]] = []
        for entry in entries:
            if not isinstance(entry, Mapping):
                continue
            event_class = entry.get("event_class")
            setting = entry.get("fit_setting", entry.get("setting"))
            if event_class is None or setting is None:
                continue
            chosen.append({"key": [str(event_class)], "identifier": _fit_setting_identifier(setting)})
        if chosen:
            return chosen
    if "chosen" in document:
        return _chosen_entries(judgement, document["chosen"])
    return []


def _read_document(raw: bytes, suffix: str) -> object:
    """Parse bytes as TOML or JSON when they are one of those forms, otherwise return the text."""
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        return raw
    if suffix.lower() == ".toml":
        try:
            return tomllib.loads(text)
        except tomllib.TOMLDecodeError:
            return text
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        try:
            return tomllib.loads(text)
        except tomllib.TOMLDecodeError:
            return text


def _run_relative(path: Path, output: Path) -> str:
    """The evidence path as a run-relative POSIX path, never an absolute one."""
    candidate = Path(path)
    if not candidate.is_absolute():
        return candidate.as_posix()
    output_absolute = output if output.is_absolute() else Path.cwd() / output
    for root in (output_absolute.parent, Path.cwd()):
        try:
            return candidate.resolve().relative_to(root.resolve()).as_posix()
        except ValueError:
            continue
    return Path(os.path.relpath(candidate.resolve(), output_absolute.parent.resolve())).as_posix()


def _split_inputs(judgement: Judgement, inputs: Sequence[Path]) -> tuple[list[Path], list[Path]]:
    """Split the context's inputs into the row's evidence files and any display-only selection document."""
    record_names = set(judgement.evidence_records)
    evidence: list[Path] = []
    display: list[Path] = []
    for path in inputs:
        if path.name in record_names:
            evidence.append(path)
        else:
            display.append(path)
    return evidence, display


_CONFIGURATION_TABLE = "combined_event_identification"
_EXCLUSIONS_TABLE = "exclusions"
_DEPENDENCE_SYSTEM = "dependence-modelling"
_THRESHOLD_VARIABLES = ("rain", "surge")
_SELECTION_KEYS = (
    "selection",
    "dependence",
    "pooling",
    "statistics",
    "frequency",
    "lag_supports",
    "stamp",
    "justifications",
)


def _canonical(value: object) -> str:
    """The text a choice in force is recorded as: a string unchanged, any other value as sorted JSON."""
    if isinstance(value, str):
        return value
    return json.dumps(value, ensure_ascii=False, sort_keys=True)


def _load_toml(path: Path) -> Mapping[str, Any] | None:
    try:
        loaded = tomllib.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, tomllib.TOMLDecodeError):
        return None
    return loaded


def _looks_like_selection(document: Mapping[str, Any]) -> bool:
    rule = document.get("rule")
    if isinstance(rule, str) and rule.startswith("modelled-selection"):
        return True
    return any(key in document for key in _SELECTION_KEYS)


def _run_documents(
    output: Path, display_inputs: Sequence[Path]
) -> tuple[Mapping[str, Any] | None, Mapping[str, Any] | None]:
    """The run's main configuration and selection documents, from its run-start record or its extra inputs."""
    configuration: Mapping[str, Any] | None = None
    selection: Mapping[str, Any] | None = None
    for base in (Path.cwd(), output.parent, output.parent.parent):
        record_path = base / RUN_START_FILE
        if not record_path.is_file():
            continue
        try:
            record = read_run_start(record_path)
        except (RunStartError, OSError, UnicodeDecodeError):
            continue
        try:
            configuration = _load_toml(run_values_path(record))
        except (OSError, ValueError):
            configuration = None
        if record.selection is not None:
            selection = _load_toml(Path(record.selection))
        break
    for path in display_inputs:
        try:
            raw = path.read_bytes()
        except OSError:
            continue
        document = _read_document(raw, path.suffix)
        if not isinstance(document, Mapping):
            continue
        if configuration is None and _CONFIGURATION_TABLE in document:
            configuration = document
        elif selection is None and _looks_like_selection(document):
            selection = document
    return configuration, selection


def _number_identifier(value: object) -> str:
    """A numeric setting in the candidate identifier spelling, or any other value as text."""
    try:
        if isinstance(value, str):
            return number_text(value)
        if isinstance(value, bool):
            return str(value)
        return number_text(repr(float(value)))
    except (TypeError, ValueError):
        return str(value)


def _threshold_value(held: Mapping[str, Any], variable: str) -> float | int | None:
    table = held.get(variable)
    if not isinstance(table, Mapping):
        return None
    method = table.get("method")
    methods = table.get("methods")
    if not isinstance(method, str) or not isinstance(methods, Mapping):
        return None
    method_table = methods.get(method)
    if not isinstance(method_table, Mapping):
        return None
    value = method_table.get("threshold")
    if isinstance(value, bool) or not isinstance(value, int | float):
        return None
    return value


def _recorded_evidence(selection: Mapping[str, Any] | None, addresses: Sequence[str]) -> list[dict[str, str]]:
    if not isinstance(selection, Mapping):
        return []
    stamp = selection.get("stamp")
    inputs = stamp.get("inputs") if isinstance(stamp, Mapping) else None
    if not isinstance(inputs, Mapping):
        return []
    for address in addresses:
        if address in inputs:
            found = _collect_digests(inputs[address])
            if found:
                return found
    return []


def _justification_writer(selection: Mapping[str, Any] | None, addresses: Sequence[str], canonical: str) -> str | None:
    if not isinstance(selection, Mapping):
        return None
    justifications = selection.get("justifications")
    if not isinstance(justifications, Mapping):
        return None
    for address in addresses:
        entry = justifications.get(address)
        if not isinstance(entry, Mapping):
            continue
        writer = entry.get("writer")
        choice = entry.get("choice")
        if not isinstance(writer, str) or not writer:
            continue
        if isinstance(choice, str) and choice != canonical:
            continue
        return writer
    return None


def _procedure_writer(selection: Mapping[str, Any] | None) -> str:
    if isinstance(selection, Mapping):
        stamp = selection.get("stamp")
        identities = stamp.get("identities") if isinstance(stamp, Mapping) else None
        if isinstance(identities, Mapping):
            entry = identities.get(_DEPENDENCE_SYSTEM)
            if (
                isinstance(entry, Mapping)
                and entry.get("system") == _DEPENDENCE_SYSTEM
                and isinstance(entry.get("implementation"), str)
                and entry["implementation"]
            ):
                return entry["implementation"]
    return "automatic procedure"


def _method_token(text: object) -> str:
    return str(text).replace("-", "").replace("_", "").lower()


def _frequency_identifier(
    statistic: str,
    duration: str,
    family: str,
    method: object,
    candidates: Sequence[Candidate],
) -> str:
    """The candidate identifier the row offers for the in-force family and method, or the selection's spelling."""
    wanted = tuple(str(part) for part in (statistic, duration))
    wanted_method = _method_token(method) if isinstance(method, str) and method else ""
    for candidate in candidates:
        key = _value(candidate, "key", ())
        parts = (
            tuple(str(part) for part in key)
            if isinstance(key, Sequence) and not isinstance(key, str | bytes)
            else (str(key),)
        )
        if parts != wanted:
            continue
        identifier = str(_value(candidate, "identifier", ""))
        if identifier == family:
            return identifier
        prefix, separator, joined_family = identifier.partition(":")
        if separator and joined_family == family and (not wanted_method or _method_token(prefix) == wanted_method):
            return identifier
    if isinstance(method, str) and method:
        return f"{method}:{family}"
    return family


def _in_force_entry(
    key: Sequence[str],
    identifier: str,
    value: str,
    address: str,
    writer: str | None,
    recorded: Sequence[Mapping[str, str]],
    page_evidence: Sequence[Mapping[str, str]],
) -> dict[str, object]:
    return {
        "key": [str(part) for part in key],
        "identifier": str(identifier),
        "value": str(value),
        "address": address,
        "writer": writer,
        "confirmed": bool(recorded) and _evidence_matches(page_evidence, recorded),
        "recorded_evidence": [dict(entry) for entry in recorded],
    }


def _choice_in_force(
    judgement: Judgement,
    selection: Mapping[str, Any] | None,
    configuration: Mapping[str, Any] | None,
    page_evidence: Sequence[Mapping[str, str]],
    outcome: str,
    candidates: Sequence[Candidate] = (),
) -> list[dict[str, object]]:
    """The recorded choice of every choice key in force in the run's documents, with its writer and confirmation."""
    entries: list[dict[str, object]] = []
    held = configuration.get(_CONFIGURATION_TABLE) if isinstance(configuration, Mapping) else None
    held = held if isinstance(held, Mapping) else {}
    if judgement.key == "thresholds":
        for variable in _THRESHOLD_VARIABLES:
            value = _threshold_value(held, variable)
            if value is None:
                continue
            address = f"thresholds.{variable}"
            canonical = _canonical(value)
            recorded = _recorded_evidence(selection, [address])
            writer = _justification_writer(selection, [address], canonical)
            entries.append(
                _in_force_entry(
                    (variable,),
                    _number_identifier(value),
                    canonical,
                    address,
                    writer,
                    recorded,
                    page_evidence,
                )
            )
        return entries
    if judgement.key == "exclusion":
        exclusions = held.get(_EXCLUSIONS_TABLE)
        if not isinstance(exclusions, Mapping):
            return entries
        address = f"exclusion.{RUN_CHOICE}"
        canonical = _canonical(dict(exclusions))
        recorded = _recorded_evidence(selection, [address])
        writer = _justification_writer(selection, [address], canonical)
        if "percent_missing" in exclusions:
            value = exclusions["percent_missing"]
            entries.append(
                _in_force_entry(
                    (RUN_CHOICE,),
                    _number_identifier(value),
                    _canonical(value),
                    address,
                    writer,
                    recorded,
                    page_evidence,
                )
            )
        events = exclusions.get("events")
        if isinstance(events, list):
            for event in events:
                entries.append(
                    _in_force_entry(
                        (RUN_CHOICE,),
                        str(event),
                        str(event),
                        address,
                        writer,
                        recorded,
                        page_evidence,
                    )
                )
        return entries
    if not isinstance(selection, Mapping):
        return entries
    if judgement.key == "pooling":
        pooling = selection.get("pooling")
        if isinstance(pooling, Mapping):
            for statistic, ruling in pooling.items():
                if not isinstance(ruling, Mapping):
                    continue
                decision = ruling.get("decision")
                if not isinstance(decision, str) or not decision:
                    continue
                address = f"pooling.{statistic}"
                recorded = _recorded_evidence(selection, [address])
                writer = ruling.get("writer") if isinstance(ruling.get("writer"), str) else None
                if writer is None:
                    writer = _justification_writer(selection, [address], decision)
                entries.append(
                    _in_force_entry((str(statistic),), decision, decision, address, writer, recorded, page_evidence)
                )
        return entries
    if judgement.key == "statistics":
        statistics = selection.get("statistics")
        if isinstance(statistics, Mapping):
            for event_class, values in statistics.items():
                if not isinstance(values, list):
                    continue
                address = f"statistics.{event_class}"
                canonical = _canonical(list(values))
                recorded = _recorded_evidence(selection, [address])
                writer = _justification_writer(selection, [address], canonical)
                for statistic in values:
                    if isinstance(statistic, str):
                        entries.append(
                            _in_force_entry(
                                (str(event_class),),
                                statistic,
                                statistic,
                                address,
                                writer,
                                recorded,
                                page_evidence,
                            )
                        )
        return entries
    if judgement.key == "marginals":
        chosen = selection.get("selection")
        if isinstance(chosen, list):
            for spelling in chosen:
                if not isinstance(spelling, str):
                    continue
                segments = spelling.split(".")
                event_class = segments[0] if segments else ""
                statistic = segments[1] if len(segments) > 1 else ""
                address = f"selection.{event_class}.{statistic}"
                recorded = _recorded_evidence(selection, [address])
                writer = _justification_writer(selection, [address], spelling)
                entries.append(
                    _in_force_entry(
                        (event_class, statistic), spelling, spelling, address, writer, recorded, page_evidence
                    )
                )
        return entries
    if judgement.key == "lag-supports":
        lags = selection.get("lag_supports")
        if isinstance(lags, list):
            for item in lags:
                if not isinstance(item, Mapping):
                    continue
                event_class = item.get("class")
                statistic = item.get("statistic")
                if not isinstance(event_class, str) or not isinstance(statistic, str):
                    continue
                identifier = item.get("fit_identifier", item.get("key"))
                if identifier is None:
                    continue
                address = f"lag_supports.{event_class}.{statistic}"
                recorded = _recorded_evidence(selection, [address])
                writer = _justification_writer(selection, [address], _canonical(dict(item)))
                entries.append(
                    _in_force_entry(
                        (event_class, statistic),
                        str(identifier),
                        str(identifier),
                        address,
                        writer,
                        recorded,
                        page_evidence,
                    )
                )
        return entries
    if judgement.key == "dependence":
        dependence = selection.get("dependence")
        if isinstance(dependence, list):
            procedure_writer = _procedure_writer(selection) if outcome == "called" else None
            for item in dependence:
                if not isinstance(item, Mapping):
                    continue
                event_class = item.get("event_class")
                setting = item.get("fit_setting", item.get("setting"))
                if not isinstance(event_class, str) or setting is None:
                    continue
                identifier = _fit_setting_identifier(setting)
                address = f"dependence.{event_class}"
                recorded = _recorded_evidence(selection, [address, "dependence"])
                writer = _justification_writer(selection, [address], _canonical(dict(item)))
                if writer is None:
                    writer = procedure_writer
                entries.append(
                    _in_force_entry(
                        (event_class,),
                        identifier,
                        identifier,
                        address,
                        writer,
                        recorded,
                        page_evidence,
                    )
                )
        return entries
    if judgement.key == "frequency":
        frequency = selection.get("frequency")
        if isinstance(frequency, Mapping):
            for statistic, durations in frequency.items():
                if not isinstance(durations, Mapping):
                    continue
                for duration, entry in durations.items():
                    if not isinstance(entry, Mapping):
                        continue
                    family = entry.get("family")
                    if not isinstance(family, str) or not family:
                        continue
                    method = entry.get("method")
                    identifier = _frequency_identifier(str(statistic), str(duration), family, method, candidates)
                    address = f"frequency.{statistic}.{duration}"
                    recorded = _recorded_evidence(selection, [address])
                    writer = _justification_writer(selection, [address], _canonical(dict(entry)))
                    entries.append(
                        _in_force_entry(
                            (str(statistic), str(duration)),
                            identifier,
                            identifier,
                            address,
                            writer,
                            recorded,
                            page_evidence,
                        )
                    )
        return entries
    return entries


def _normalize_choice_in_force(entries: object) -> list[dict[str, object]]:
    rows: list[dict[str, object]] = []
    if not isinstance(entries, Sequence) or isinstance(entries, str | bytes):
        return rows
    for entry in entries:
        if not isinstance(entry, Mapping):
            continue
        key = entry.get("key", [])
        if isinstance(key, Sequence) and not isinstance(key, str | bytes):
            key_parts = [str(part) for part in key]
        else:
            key_parts = [str(key)]
        identifier = str(entry.get("identifier", ""))
        rows.append(
            {
                "key": key_parts,
                "identifier": identifier,
                "value": str(entry.get("value", identifier)),
                "address": str(entry.get("address", "")),
                "writer": entry.get("writer") if isinstance(entry.get("writer"), str) else None,
                "confirmed": bool(entry.get("confirmed", False)),
                "recorded_evidence": _normalize_evidence(entry.get("recorded_evidence")),
            }
        )
    return rows


def _in_force_items(entries: Sequence[Mapping[str, object]]) -> str:
    if not entries:
        return "        <li>no recorded choice</li>\n"
    lines: list[str] = []
    for entry in entries:
        key_text = " / ".join(str(part) for part in entry.get("key", []))
        value_text = str(entry.get("value", entry.get("identifier", "")))
        writer_text = entry.get("writer") if isinstance(entry.get("writer"), str) else "not recorded"
        confirmed = bool(entry.get("confirmed", False))
        status_text = "confirmed on the evidence shown" if confirmed else "not confirmed on the evidence shown"
        lines.append(
            '        <li class="ids-in-force-entry"'
            f' data-key="{html.escape(key_text, quote=True)}"'
            f' data-identifier="{html.escape(str(entry.get("identifier", "")), quote=True)}"'
            f' data-writer="{html.escape(writer_text, quote=True)}"'
            f' data-confirmed="{"true" if confirmed else "false"}">'
            f'<span class="ids-in-force-key">{html.escape(key_text)}</span> = '
            f'<span class="ids-in-force-value">{html.escape(value_text)}</span>; '
            f'made by <span class="ids-in-force-writer">{html.escape(writer_text)}</span>; '
            f'<span class="ids-in-force-confirmed">{status_text}</span></li>\n'
        )
    return "".join(lines)


def _index_html(data_json: str, row_key: str, choice_in_force: Sequence[Mapping[str, object]] = ()) -> str:
    """The page skeleton carrying the JSON island, the vendored table and the classic deferred controller."""
    exclusion_section = _EXCLUSION_SECTION if row_key == "exclusion" else ""
    return _INDEX_TEMPLATE.format(
        row_key=row_key,
        data_json=data_json,
        exclusion_section=exclusion_section,
        in_force_items=_in_force_items(choice_in_force),
    )


def write_view(
    directory: str | Path,
    judgement: Judgement,
    candidates: Sequence[Candidate],
    units: Sequence[ComparisonUnit],
    evidence: object,
    display: object,
    figures: Mapping[str, str | bytes] | None = None,
    inline_figure: str | None = None,
    choice_in_force: Sequence[Mapping[str, object]] | None = None,
) -> Path:
    """Write one decision view directory and return its `index.html` path.

    The directory holds `index.html`, `controller.js`, and `vendor/tabulator` with `tabulator.min.js`,
    `tabulator.min.css` and the vendored MIT `LICENSE`. `index.html` embeds one `<script type="application/json"
    id="ids-data">` island holding the row key, the choice-key fields, the entry type, the candidates, the
    comparison units, the evidence records as `{path, sha256}`, the display state and the recorded choice in force,
    and loads `controller.js` as a classic deferred script. `figures` maps a file name to its content, written under
    `figures/` of the directory; a comparison unit's figure inputs name them by their relative path `figures/{name}`.
    `inline_figure` is SVG text the island holds as `inline_figure`, for a figure the page changes and so cannot show
    as an image file. `choice_in_force` lists the recorded choice of every choice key with its writer and whether it
    is confirmed on the evidence shown; the page renders it statically and the controller marks its candidate rows.
    The page names no absolute path and fetches nothing from a network; an inline SVG carries its namespace URIs,
    which nothing fetches.
    """
    target = Path(directory)
    target.mkdir(parents=True, exist_ok=True)
    normalized_evidence = _normalize_evidence(evidence)
    normalized_in_force = _normalize_choice_in_force(choice_in_force)
    payload = {
        "row_key": judgement.key,
        "judgement": judgement.key,
        "rule": judgement.rule,
        "choice_key": list(judgement.choice_key),
        "entry_type": judgement.entry_type,
        "address": judgement.address,
        "writer": WRITER,
        "composite": judgement.key in COMPOSITE_ROWS,
        "pair_row": judgement.key in PAIR_ROWS,
        "candidates": _normalize_candidates(candidates),
        "comparison_units": _normalize_units(units),
        "evidence": normalized_evidence,
        "display": normalize_display_state(judgement, display, normalized_evidence),
        "choice_in_force": normalized_in_force,
    }
    if inline_figure is not None:
        payload["inline_figure"] = inline_figure
    data_json = (
        json.dumps(payload, ensure_ascii=False, sort_keys=True)
        .replace("<", "\\u003c")
        .replace(">", "\\u003e")
        .replace("&", "\\u0026")
    )
    index_path = target / "index.html"
    index_path.write_text(_index_html(data_json, judgement.key, normalized_in_force), encoding="utf-8")
    shutil.copyfile(CONTROLLER_SOURCE, target / "controller.js")
    vendor_target = target / "vendor" / "tabulator"
    vendor_target.mkdir(parents=True, exist_ok=True)
    for name in VENDOR_FILES:
        shutil.copyfile(VENDOR_DIRECTORY / name, vendor_target / name)
    if figures is not None:
        figure_target = target / FIGURES_DIRECTORY
        if figure_target.exists():
            shutil.rmtree(figure_target)
        for name, content in figures.items():
            if Path(name).name != name or name in ("", ".", ".."):
                raise ValueError(
                    f"figure {name!r} is not a plain file name: figures are written directly under {FIGURES_DIRECTORY}/"
                )
            figure_target.mkdir(parents=True, exist_ok=True)
            (figure_target / name).write_bytes(content if isinstance(content, bytes) else content.encode("utf-8"))
    return index_path


def _context_outcome(context: RuleContext, judgement: Judgement) -> str:
    """The outcome token a context's display field carries for this judgement, defaulting to interactive."""
    context_display = getattr(context, "display", None)
    if isinstance(context_display, str):
        return context_display
    if isinstance(context_display, Mapping):
        if isinstance(context_display.get(judgement.key), Mapping) or any(
            key in context_display for key in ("outcome", "procedure_outcome", "state")
        ):
            return "interactive"
        if judgement.key in context_display and isinstance(context_display[judgement.key], str):
            return context_display[judgement.key]
        if judgement.rule in context_display and isinstance(context_display[judgement.rule], str):
            return context_display[judgement.rule]
        if len(context_display) == 1:
            only = next(iter(context_display.values()))
            if isinstance(only, str):
                return only
    return "interactive"


def _display_from_context(
    context: RuleContext, judgement: Judgement, evidence: list[dict[str, str]], display_inputs: Sequence[Path]
) -> dict[str, object]:
    """Build the display state from the context's outcome mapping and, when called, the prepared selection."""
    context_display = getattr(context, "display", None)
    if isinstance(context_display, str):
        outcome = context_display
        return normalize_display_state(judgement, {"outcome": outcome}, evidence)
    if isinstance(context_display, Mapping):
        if isinstance(context_display.get(judgement.key), Mapping):
            return normalize_display_state(judgement, context_display[judgement.key], evidence)
        if any(key in context_display for key in ("outcome", "procedure_outcome", "state")):
            return normalize_display_state(judgement, context_display, evidence)
        if judgement.key in context_display:
            outcome = context_display[judgement.key]
        elif judgement.rule in context_display:
            outcome = context_display[judgement.rule]
        elif len(context_display) == 1:
            only = next(iter(context_display.values()))
            outcome = only if isinstance(only, str) else "interactive"
        else:
            outcome = "interactive"
    else:
        outcome = "interactive"
    if not isinstance(outcome, str) or outcome not in OUTCOMES:
        raise ValueError(f"display outcome {outcome!r} is not one of {', '.join(OUTCOMES)}")
    if outcome != "called":
        return normalize_display_state(judgement, {"outcome": outcome}, evidence)
    chosen: list[dict[str, object]] = []
    recorded: list[dict[str, str]] = []
    for selection_path in display_inputs:
        try:
            raw = selection_path.read_bytes()
        except OSError:
            continue
        document = _read_document(raw, selection_path.suffix)
        chosen = _chosen_from_selection(document, judgement)
        recorded = _recorded_from_selection(document, judgement)
        if chosen or recorded:
            break
    return normalize_display_state(
        judgement, {"outcome": "called", "chosen": chosen, "recorded_evidence": recorded}, evidence
    )


def _auxiliary_inputs(adapter: object | None, inputs: Sequence[Path]) -> tuple[list[Path], list[Path]]:
    """Split the inputs into those the adapter reads only to draw figures and the rest, which are the row's evidence.

    An adapter names such records in `auxiliary_records`. They are parsed for the adapter, but the page lists no digest of
    them: a page's evidence is the row's own evidence records, which is also what a fragment's header must hold.
    """
    names = frozenset(getattr(adapter, "auxiliary_records", ()))
    auxiliary = [path for path in inputs if path.name in names]
    return auxiliary, [path for path in inputs if path.name not in names]


def run_view(context: RuleContext) -> None:
    """Run the one generic view body: look the row up by rule name, read its evidence, and write its page.

    The judgement is resolved by `context.rule_name`; the adapter and the renderer are resolved only here, on call. A
    row with no adapter yields no candidates and no comparison units, and a row with no renderer writes no figure. Each
    evidence input is read once, hashed from those bytes, and parsed for the adapter; its run-relative path and digest
    are recorded on the page. The display state comes from `context.display` and, when it says `called`, from the
    prepared selection document the engine passed as the row's display-only input. The recorded choice in force is read
    from the run's selection and configuration documents, named by its run-start record or passed as the row's
    display-only inputs, and carried on the page with its writer and whether it is confirmed on the evidence shown.
    The files the row's renderer returns for the parsed records, adapter auxiliary records included, are written under
    the view's `figures/` directory, except the one an adapter names in `inline_figure`, which the page holds inline.
    """
    judgement = next((row for row in JUDGEMENTS if row.rule == context.rule_name), None)
    if judgement is None:
        raise ValueError(f"rule {context.rule_name!r} names no judgement row of the closed table")
    adapter = resolve_adapter(judgement)
    auxiliary, inputs = _auxiliary_inputs(adapter, [Path(item) for item in context.inputs])
    evidence_files, display_inputs = _split_inputs(judgement, inputs)
    output = Path(context.outputs[0]) if context.outputs else Path(judgement.rule)
    evidence: list[dict[str, str]] = []
    records: dict[str, object] = {}
    for path in evidence_files:
        raw = path.read_bytes()
        evidence.append({"path": _run_relative(path, output), "sha256": hashlib.sha256(raw).hexdigest()})
        records[path.name] = _read_document(raw, path.suffix)
    for path in auxiliary:
        records[path.name] = _read_document(path.read_bytes(), path.suffix)
    candidates: Sequence[Candidate] = adapter.candidates(records) if adapter is not None else ()  # type: ignore[union-attr]
    units: Sequence[ComparisonUnit] = adapter.comparison_units(records) if adapter is not None else ()  # type: ignore[union-attr]
    renderer = resolve_renderer(judgement)
    figures = renderer(records) if renderer is not None else None
    inline_name = getattr(adapter, "inline_figure", None)
    inline_figure = None
    if figures is not None and inline_name in figures:
        figures = dict(figures)
        inline_figure = figures.pop(inline_name)
    display = _display_from_context(context, judgement, evidence, display_inputs)
    configuration_document, selection_document = _run_documents(output, display_inputs)
    outcome = _context_outcome(context, judgement)
    choice_in_force = _choice_in_force(
        judgement, selection_document, configuration_document, evidence, outcome, candidates
    )
    write_view(
        output,
        judgement,
        candidates,
        units,
        evidence,
        display,
        figures,
        inline_figure,
        choice_in_force,
    )


VIEW_BODY = RuleBody("view", run_view)
