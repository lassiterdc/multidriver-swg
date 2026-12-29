"""The static view engine's page directory, its procedure-outcome display, and its generic rule body."""

from __future__ import annotations

import dataclasses
import hashlib
import json
import os
import re
import subprocess
import sys
from html.parser import HTMLParser
from pathlib import Path
from types import ModuleType, SimpleNamespace
from urllib.parse import urlparse

import pytest

from multidriver_swg.interactive_decision_support import views
from multidriver_swg.interactive_decision_support.judgements import (
    JUDGEMENTS,
    Candidate,
    ComparisonUnit,
    Judgement,
)
from multidriver_swg.interactive_decision_support.views import VIEW_BODY, run_view, write_view
from multidriver_swg.workflow.rule_bodies import RULE_BODIES

DEPENDENCE = next(row for row in JUDGEMENTS if row.key == "dependence")
EVIDENCE_PATH = "ids_dependence/dependence_diagnostics.json"
EVIDENCE = [{"path": EVIDENCE_PATH, "sha256": "a" * 64}]
CANDIDATES = [
    Candidate(("wet",), "gaussian|ml", {"aic": 1.5}, {}),
    Candidate(("wet",), "clayton|ml", {"aic": 2.5}, {}),
    Candidate(("dry",), "gaussian|ml", {"aic": 3.5}, {}),
]
UNITS = [ComparisonUnit(("gaussian|ml",), {"simulated_sample": [1, 2]})]
CHOSEN = [{"key": ["wet"], "identifier": "gaussian|ml"}]


class _References(HTMLParser):
    """Every src/href attribute and every script tag's attributes in a page."""

    def __init__(self) -> None:
        super().__init__()
        self.references: list[str] = []
        self.scripts: list[dict[str, str | None]] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        mapping = dict(attrs)
        if tag == "script":
            self.scripts.append(mapping)
        for name in ("src", "href"):
            if mapping.get(name) is not None:
                self.references.append(str(mapping[name]))


def _island(index: Path) -> dict:
    match = re.search(r'<script type="application/json" id="ids-data">(.*?)</script>', index.read_text("utf-8"), re.S)
    assert match is not None
    return json.loads(match.group(1))


def _display(tmp_path: Path, display: object, evidence: object = EVIDENCE) -> dict:
    index = write_view(tmp_path / "view", DEPENDENCE, CANDIDATES, UNITS, evidence, display)
    return _island(index)["display"]


def test_write_view_writes_the_five_files_and_returns_the_index(tmp_path: Path) -> None:
    index = write_view(tmp_path / "view", DEPENDENCE, CANDIDATES, UNITS, EVIDENCE, "interactive")
    directory = tmp_path / "view"
    assert index == directory / "index.html"
    for relative in (
        "index.html",
        "controller.js",
        "vendor/tabulator/tabulator.min.js",
        "vendor/tabulator/tabulator.min.css",
        "vendor/tabulator/LICENSE",
    ):
        assert (directory / relative).is_file(), relative
    assert (directory / "controller.js").read_bytes() == views.CONTROLLER_SOURCE.read_bytes()


def test_every_reference_is_relative_and_resolves_inside_the_directory(tmp_path: Path) -> None:
    index = write_view(tmp_path / "view", DEPENDENCE, CANDIDATES, UNITS, EVIDENCE, "interactive")
    parser = _References()
    parser.feed(index.read_text("utf-8"))
    assert parser.references
    root = (tmp_path / "view").resolve()
    for reference in parser.references:
        assert urlparse(reference).scheme == "", reference
        assert not reference.startswith("/"), reference
        resolved = (root / reference).resolve()
        assert resolved.is_relative_to(root), reference
        assert resolved.is_file(), reference


def test_controller_is_a_classic_deferred_script_and_no_network_reference_occurs(tmp_path: Path) -> None:
    index = write_view(tmp_path / "view", DEPENDENCE, CANDIDATES, UNITS, EVIDENCE, "interactive")
    parser = _References()
    text = index.read_text("utf-8")
    parser.feed(text)
    controller = [script for script in parser.scripts if script.get("src") == "controller.js"]
    assert len(controller) == 1
    assert controller[0].get("type") in (None, "", "text/javascript")
    assert "defer" in controller[0]
    assert not [script for script in parser.scripts if script.get("type") == "module"]
    assert not re.search(r"https?:|file:", text, re.I)
    assert not re.search(r"https?:|file:", (tmp_path / "view" / "controller.js").read_text("utf-8"), re.I)


def test_the_data_island_parses_and_carries_the_row_and_evidence(tmp_path: Path) -> None:
    index = write_view(tmp_path / "view", DEPENDENCE, CANDIDATES, UNITS, EVIDENCE, "interactive")
    data = _island(index)
    assert data["row_key"] == "dependence"
    assert data["choice_key"] == ["event class"]
    assert data["entry_type"] == DEPENDENCE.entry_type
    assert data["evidence"] == EVIDENCE
    assert [candidate["identifier"] for candidate in data["candidates"]] == [c.identifier for c in CANDIDATES]
    assert data["comparison_units"] == [{"members": ["gaussian|ml"], "figure_inputs": {"simulated_sample": [1, 2]}}]


def test_a_script_closing_tag_in_a_value_cannot_end_the_data_island(tmp_path: Path) -> None:
    hostile = [Candidate(("wet",), "</script><b>&", {"note": "</script>"}, {})]
    index = write_view(tmp_path / "view", DEPENDENCE, hostile, [], EVIDENCE, "interactive")
    assert _island(index)["candidates"][0]["identifier"] == "</script><b>&"
    assert index.read_text("utf-8").count("</script>") == 3


def test_called_with_the_matching_digest_marks_the_procedure_setting_per_event_class(tmp_path: Path) -> None:
    display = _display(tmp_path, {"outcome": "called", "chosen": CHOSEN, "recorded_evidence": EVIDENCE})
    assert display["outcome"] == "called"
    assert display["evidence_matches"] is True
    assert display["chosen"] == CHOSEN


def test_called_with_a_different_digest_marks_nothing(tmp_path: Path) -> None:
    other = [{"path": EVIDENCE_PATH, "sha256": "b" * 64}]
    display = _display(tmp_path, {"outcome": "called", "chosen": CHOSEN, "recorded_evidence": other})
    assert display["outcome"] == "called"
    assert display["evidence_matches"] is False


@pytest.mark.parametrize("outcome", ["elected-not-called", "interactive"])
def test_an_uncalled_outcome_carries_no_chosen_setting_and_no_match(tmp_path: Path, outcome: str) -> None:
    display = _display(tmp_path, {"outcome": outcome, "chosen": CHOSEN, "recorded_evidence": EVIDENCE})
    assert display["outcome"] == outcome
    assert display["chosen"] == []
    assert display["evidence_matches"] is None


def test_an_unknown_outcome_is_refused(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="outcome"):
        _display(tmp_path, "sometimes")


def test_every_judgement_rule_runs_the_view_body_that_writes_the_engines_page(tmp_path: Path) -> None:
    """A rule left on the stub writes an empty page, so a row's adapter set in the judgement table would never run."""
    assert VIEW_BODY.implementation == "view"
    assert VIEW_BODY.run is run_view
    rules = {row.rule for row in JUDGEMENTS}
    assert {name for name in RULE_BODIES if name.startswith("ids_")} == rules | {"ids_statistic_evidence"}
    for row in JUDGEMENTS:
        assert RULE_BODIES[row.rule].implementation == "view", row.rule
        if row.adapter is not None or row.renderer is not None:
            continue
        records = [tmp_path / name for name in row.evidence_records]
        for record in records:
            record.write_bytes(b"")  # what an upstream stub rule leaves
        RULE_BODIES[row.rule].run(_context(tmp_path, row.rule, records))
        directory = tmp_path / f"{row.rule}_view"
        data = _island(directory / "index.html")
        assert (data["row_key"], data["candidates"], data["comparison_units"]) == (row.key, [], []), row.rule
        assert not (directory / "figures").exists(), row.rule


def test_loading_the_table_the_engine_and_the_rule_bodies_imports_no_adapter_and_no_figure_module() -> None:
    """A fresh interpreter, because this process already holds every module the other tests imported."""
    package = "multidriver_swg.interactive_decision_support"
    script = (
        "import sys\n"
        f"import {package}.judgements, {package}.views, multidriver_swg.workflow.rule_bodies\n"
        f"print([m for m in sys.modules if m.startswith(('{package}.adapters', '{package}.figures.'))])"
    )
    environment = {**os.environ, "PYTHONPATH": str(Path(views.__file__).parents[2])}
    completed = subprocess.run(
        [sys.executable, "-c", script], env=environment, capture_output=True, text=True, check=True
    )
    assert completed.stdout.strip() == "[]"


def test_run_view_writes_the_renderers_files_under_figures(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    received: list[dict[str, object]] = []

    def draw(records: dict[str, object]) -> dict[str, str | bytes]:
        received.append(dict(records))
        return {"text.svg": "<svg/>", "bytes.png": b"\x89PNG"}

    module = ModuleType("fake_ids_view_renderer")
    module.draw = draw  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, module.__name__, module)
    row = dataclasses.replace(DEPENDENCE, adapter=None, renderer=f"{module.__name__}:draw")
    monkeypatch.setattr(views, "JUDGEMENTS", (row,))
    record = tmp_path / "dependence_diagnostics.json"
    record.write_bytes(b'{"event_classes": []}')

    run_view(_context(tmp_path, row.rule, [record]))

    figures = tmp_path / f"{row.rule}_view" / "figures"
    assert received == [{"dependence_diagnostics.json": {"event_classes": []}}]
    assert {path.name: path.read_bytes() for path in figures.iterdir()} == {
        "text.svg": b"<svg/>",
        "bytes.png": b"\x89PNG",
    }


def _context(tmp_path: Path, rule: str, inputs: list[Path], display: object = None) -> SimpleNamespace:
    return SimpleNamespace(
        rule_name=rule,
        system="interactive-decision-support",
        inputs=tuple(inputs),
        outputs=(tmp_path / f"{rule}_view",),
        display=display if display is not None else {},
    )


def test_run_view_resolves_its_row_by_rule_name_and_hashes_the_bytes_it_read(tmp_path: Path) -> None:
    record = tmp_path / "dependence_diagnostics.json"
    record.write_bytes(b'{"event_classes": []}')
    run_view(_context(tmp_path, "ids_dependence", [record]))
    data = _island(tmp_path / "ids_dependence_view" / "index.html")
    assert data["row_key"] == "dependence"
    assert data["evidence"] == [
        {"path": "dependence_diagnostics.json", "sha256": hashlib.sha256(record.read_bytes()).hexdigest()}
    ]
    assert data["display"]["outcome"] == "interactive"
    assert data["candidates"] == []


def test_run_view_refuses_a_rule_that_names_no_judgement_row(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="ids_unknown"):
        run_view(_context(tmp_path, "ids_unknown", []))


def test_run_view_marks_the_setting_only_when_the_recorded_digest_equals_the_evidence_digest(tmp_path: Path) -> None:
    record = tmp_path / "dependence_diagnostics.json"
    record.write_bytes(b'{"event_classes": []}')
    digest = hashlib.sha256(record.read_bytes()).hexdigest()
    selection = tmp_path / "selection.toml"

    def run(recorded: str) -> dict:
        selection.write_text(
            "[[dependence]]\n"
            'event_class = "wet"\n'
            'fit_setting = "gaussian|ml"\n'
            "[stamp.inputs.dependence]\n"
            f'"dependence_diagnostics.json" = "{recorded}"\n',
            encoding="utf-8",
        )
        run_view(_context(tmp_path, "ids_dependence", [record, selection], {"dependence": "called"}))
        return _island(tmp_path / "ids_dependence_view" / "index.html")["display"]

    matched = run(digest)
    assert matched["evidence_matches"] is True
    assert matched["chosen"] == CHOSEN
    assert run("c" * 64)["evidence_matches"] is False


def test_run_view_resolves_the_adapter_on_call_and_its_candidates_reach_the_page(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    class Adapter:
        def candidates(self, records: object) -> list[Candidate]:
            return list(CANDIDATES)

        def comparison_units(self, records: object) -> list[ComparisonUnit]:
            return list(UNITS)

    row = Judgement(**{**DEPENDENCE.__dict__, "adapter": "tests.fake:adapter"})
    monkeypatch.setattr(views, "JUDGEMENTS", (row,))
    monkeypatch.setattr(views, "resolve_adapter", lambda judgement: Adapter())
    record = tmp_path / "dependence_diagnostics.json"
    record.write_bytes(b"{}")
    run_view(_context(tmp_path, "ids_dependence", [record]))
    data = _island(tmp_path / "ids_dependence_view" / "index.html")
    assert len(data["candidates"]) == 3
    assert len(data["comparison_units"]) == 1


def _hand_written_run(tmp_path: Path):
    from tests.interactive_decision_support.test_apply import make_run

    run = make_run(tmp_path)
    run.selection.write_text(
        run.selection.read_text(encoding="utf-8")
        + "\n[pooling.rain_trailing_mean_24h]\n"
        + 'decision = "do-not-pool"\n'
        + 'writer = "alice"\n'
        + "\n[[lag_supports]]\n"
        + 'key = "l1"\n'
        + 'class = "combined"\n'
        + 'statistic = "rainfall_depth"\n'
        + 'fit_identifier = "combined.rainfall_depth.gamma.identity"\n',
        encoding="utf-8",
    )
    return run


def test_every_decision_page_shows_the_recorded_choice_in_force_with_writer_and_confirmation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from multidriver_swg.interactive_decision_support.judgements import JUDGEMENTS

    monkeypatch.setattr(views, "resolve_adapter", lambda judgement: None)
    monkeypatch.setattr(views, "resolve_renderer", lambda judgement: None)
    run = _hand_written_run(tmp_path)
    expected: dict[str, set[tuple[tuple[str, ...], str]]] = {
        "thresholds": {(("rain",), "25.0"), (("surge",), "3.5")},
        "pooling": {(("rain_trailing_mean_24h",), "do-not-pool")},
        "exclusion": {(("run",), "10")},
        "statistics": {
            (("combined",), "rainfall_depth"),
            (("combined",), "surge_height"),
            (("combined",), "wind"),
        },
        "marginals": {
            (("combined", "rainfall_depth"), "combined.rainfall_depth.gamma.identity"),
            (("combined", "surge_height"), "combined.surge_height.lognormal.identity"),
        },
        "lag-supports": {(("combined", "rainfall_depth"), "combined.rainfall_depth.gamma.identity")},
        "dependence": {(("combined",), "aic|mle|tau|truncation=true|conditioning=")},
        "frequency": {(("trailing_mean", "24h"), "genextreme")},
    }
    for row in JUDGEMENTS:
        inputs = []
        for name in row.evidence_records:
            path = run.directory / name
            path.write_bytes(b"{}")
            inputs.append(path)
        directory = run.directory / f"{row.rule}_view"
        run_view(
            SimpleNamespace(
                rule_name=row.rule,
                system="interactive-decision-support",
                inputs=tuple(inputs),
                outputs=(directory,),
                display={},
            )
        )
        data = _island(directory / "index.html")
        entries = data["choice_in_force"]
        assert {(tuple(entry["key"]), entry["value"]) for entry in entries} == expected[row.key], row.key
        assert all(entry["confirmed"] is False for entry in entries), row.key
        page = (directory / "index.html").read_text(encoding="utf-8")
        assert "Choice in force" in page and "not confirmed on the evidence shown" in page
        if row.key == "pooling":
            assert [entry["writer"] for entry in entries] == ["alice"]
            assert "alice" in page
        else:
            assert all(entry["writer"] is None for entry in entries), row.key


def test_the_threshold_page_marks_the_applied_choice_as_confirmed_on_the_evidence_shown(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from multidriver_swg.interactive_decision_support import apply as apply_module
    from tests.interactive_decision_support.test_apply import threshold

    monkeypatch.setattr(views, "resolve_adapter", lambda judgement: None)
    monkeypatch.setattr(views, "resolve_renderer", lambda judgement: None)
    monkeypatch.setattr(apply_module, "read_event_definitions", lambda tables: None)
    run = _hand_written_run(tmp_path)
    evidence = run.evidence(
        "threshold_sweep.json", {"rain": {"radar": [{"threshold": 25.0, "events": 1, "events_per_year": 1.0}]}}
    )
    assert threshold(run, "25") == 0
    assert threshold(run, "25", "kept as chosen") == 0

    directory = run.directory / "ids_thresholds_view"
    run_view(
        SimpleNamespace(
            rule_name="ids_thresholds",
            system="interactive-decision-support",
            inputs=(evidence,),
            outputs=(directory,),
            display={},
        )
    )
    entries = {entry["key"][0]: entry for entry in _island(directory / "index.html")["choice_in_force"]}
    assert entries["rain"]["confirmed"] is True
    assert entries["rain"]["value"] == "25.0"
    assert entries["rain"]["writer"] == "interactive"
    assert entries["surge"]["confirmed"] is False
