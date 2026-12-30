"""The registered body of `dependence_diagnostics`, from the published accepted input to the dependence page.

The inputs are the dependence-modelling fixtures (`rain` with three modelled statistics, `surge` with two), a
marginals-only selection over their accepted fits and a written run-start record. The Monte Carlo sizes are small, so
the file runs in seconds.
"""

from __future__ import annotations

import json
import re
import tomllib
from pathlib import Path
from typing import Any, cast

import pytest

from multidriver_swg.dependence_modelling import diagnostics, selection_procedure
from multidriver_swg.interactive_decision_support.candidates import read_candidates
from multidriver_swg.interactive_decision_support.judgements import JUDGEMENTS
from multidriver_swg.run_configuration.main_configuration import (
    ComputeSystemTables,
    DependenceModellingConfiguration,
    EventOccurrenceModellingConfiguration,
    MarginalDistributionFittingConfiguration,
    _generator_validation_value,
)
from multidriver_swg.run_configuration.provenance import ImplementationIdentity
from multidriver_swg.run_configuration.selection_artifact import FitSetting
from multidriver_swg.workflow.rule_bodies import RULE_BODIES, RuleContext, body_for
from multidriver_swg.workflow.run_start import RUN_START_FILE, RunStart

FIXTURES = Path(__file__).parents[1] / "dependence_modelling" / "fixtures"
ACCEPTED = FIXTURES / "accepted_marginals.json"
COPULA = FIXTURES / "copula_input.json"
RULE = "dependence_diagnostics"
# Not the legacy grid, so the body can only know it from the run-start record.
GRID = (FitSetting("aic", "mle", "tau", False), FitSetting("bic", "mle", "tau", True))
KEYS = [diagnostics.setting_key(setting) for setting in GRID]
ACCEPTED_FITS = {
    name: [fit["fit_identifier"] for fit in held["accepted"].values()]
    for name, held in json.loads(ACCEPTED.read_text(encoding="utf-8"))["classes"].items()
}


@pytest.fixture(autouse=True)
def _small_draws(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(diagnostics, "TAU_SAMPLES", 20)
    monkeypatch.setattr(diagnostics, "MARGIN_SAMPLES", 3)
    monkeypatch.setattr(diagnostics, "MARGIN_NULL", 2)
    monkeypatch.setitem(cast(dict[str, Any], diagnostics.pre_selection.__kwdefaults__), "replicates", 3)


def _selection(path: Path, fits: list[str]) -> Path:
    path.write_text(
        'rule = "modelled-selection:4"\n'
        f"selection = {json.dumps(fits)}\n"
        '[copula_input]\ncopula_input_values = "rank"\n'
        '[stamp.inputs]\nsource = "test"\n'
        '[stamp.seeds.swg]\nrun_seed = 1\nspawn_key = [1, 2]\nwildcards = {}\nbit_generator = "PCG64"\nextensions = []\n'
        '[stamp.identities.swg]\nsystem = "swg"\nimplementation = "vine"\ncode_version = "0"\n'
        'package_versions = { numpy = "2.4.6" }\n',
        encoding="utf-8",
    )
    return path


def _context(rule: str, inputs: tuple[Path, ...], output: Path, display: dict[str, str] | None = None) -> RuleContext:
    output.parent.mkdir(parents=True, exist_ok=True)
    system = "interactive-decision-support" if rule.startswith("ids_") else "dependence-modelling"
    return RuleContext(
        rule_name=rule,
        system=system,
        inputs=inputs,
        outputs=(output,),
        identity=ImplementationIdentity(system=system, implementation="test", code_version="0", package_versions=()),
        display=display or {},
    )


def _run(
    root: Path,
    *,
    seed: int = 7,
    validation: bool = True,
    inputs: tuple[Path, Path] = (ACCEPTED, COPULA),
    fits: list[str] | None = None,
    stub_graph: bool = False,
):
    """Prepare one run directory and run the row's registered body in it; return the record and the returned origin."""
    root.mkdir(parents=True, exist_ok=True)
    selection = _selection(root / "selection.toml", fits or [fit for held in ACCEPTED_FITS.values() for fit in held])
    tables = ComputeSystemTables(
        marginal_distribution_fitting=MarginalDistributionFittingConfiguration(
            fit_metric_set="real-space-likelihood",
            gof_pvalue_calibration="parametric-bootstrap",
            pvalue_thresholds=(0.05, 0.1),
        ),
        event_occurrence_modelling=EventOccurrenceModellingConfiguration(
            year_start="01-01", missing_day_limit=10, synthetic_years=100, reserve=0.1, draw_limit=100
        ),
        generator_validation=_generator_validation_value({"tau_statistic": "kendall_tau_b"}) if validation else None,
        dependence_modelling=DependenceModellingConfiguration(candidate_grid=GRID),
    )
    RunStart(
        main_configuration=str(root / "run.toml"),
        targets=(f"{RULE}/dependence_diagnostics.json",),
        selection=str(selection),
        judgement="present",
        compute_system_tables=tables,
        seed=seed,
        stub_graph=stub_graph,
    ).write(root / RUN_START_FILE)
    record = root / RULE / "dependence_diagnostics.json"
    origin = body_for(RULE).run(_context(RULE, inputs, record))
    return record, origin


def _page(root: Path, record: Path) -> tuple[Path, dict]:
    directory = root / "ids_dependence" / "ids_dependence_view"
    context = _context("ids_dependence", (record,), directory, {"dependence": "interactive"})
    body_for("ids_dependence").run(context)
    text = (directory / "index.html").read_text(encoding="utf-8")
    island = re.search(r'<script type="application/json" id="ids-data">(.*?)</script>', text, re.S)
    assert island is not None
    return directory, json.loads(island.group(1))


def test_the_body_writes_a_record_that_the_candidate_reader_and_the_selection_procedure_accept(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    record, origin = _run(tmp_path / "run")

    records = json.loads(record.read_text(encoding="utf-8"))
    assert {name: [item["key"] for item in items] for name, items in records.items()} == {"rain": KEYS, "surge": KEYS}
    assert origin is not None and origin.run_seed == 7
    row = next(judgement for judgement in JUDGEMENTS if judgement.key == "dependence")
    domains = read_candidates(row, {"dependence_diagnostics.json": record})
    assert {key: domain.members for key, domain in domains.items()} == {
        ("rain",): frozenset(KEYS),
        ("surge",): frozenset(KEYS),
    }
    monkeypatch.setattr(selection_procedure, "CALIBRATION_REPLICATES", 3)
    monkeypatch.setattr(selection_procedure, "CALIBRATION_THRESHOLD", 0.0)
    replacements = selection_procedure.lowest_bic_calibrated(
        records,
        tomllib.loads((tmp_path / "run" / "selection.toml").read_text(encoding="utf-8")),
        accepted_marginals=ACCEPTED,
        copula_input=COPULA,
        seed=7,
        diagnostics_evidence=("dependence_diagnostics/dependence_diagnostics.json", "0" * 64),
    )
    chosen = cast(list[dict[str, Any]], replacements[("dependence",)])
    assert [entry["event_class"] for entry in chosen] == ["rain", "surge"]


def test_two_runs_of_one_seed_write_equal_bytes_and_another_seed_does_not(tmp_path: Path) -> None:
    first, first_origin = _run(tmp_path / "first")
    second, second_origin = _run(tmp_path / "second")
    other, _ = _run(tmp_path / "other", seed=8)

    assert first.read_bytes() == second.read_bytes()
    assert first_origin == second_origin
    assert first.read_bytes() != other.read_bytes()


@pytest.mark.parametrize("missing", ["generator_validation", "accepted_marginals", "copula_input"])
def test_a_run_that_cannot_diagnose_writes_an_empty_record_and_draws_nothing(tmp_path: Path, missing: str) -> None:
    empty = tmp_path / "stub.json"
    empty.write_bytes(b"")
    inputs = (
        empty if missing == "accepted_marginals" else ACCEPTED,
        empty if missing == "copula_input" else COPULA,
    )

    record, origin = _run(tmp_path / "run", validation=missing != "generator_validation", inputs=inputs)

    assert json.loads(record.read_text(encoding="utf-8")) == {}
    assert origin is None


def test_a_class_with_one_modelled_statistic_has_no_record_and_does_not_stop_the_others(tmp_path: Path) -> None:
    record, _ = _run(tmp_path / "run", fits=[ACCEPTED_FITS["rain"][0], *ACCEPTED_FITS["surge"]])

    assert list(json.loads(record.read_text(encoding="utf-8"))) == ["surge"]


def test_the_dependence_page_of_the_rules_record_shows_each_candidate_with_a_figure(tmp_path: Path) -> None:
    record, _ = _run(tmp_path / "run")

    directory, data = _page(tmp_path / "run", record)

    assert [(c["key"], c["identifier"]) for c in data["candidates"]] == [
        ([name], key) for name in ("rain", "surge") for key in KEYS
    ]
    assert len(data["comparison_units"]) == 2 * len(GRID)
    figures = [
        unit["figure_inputs"]["variants"][unit["figure_inputs"]["default_variant"]] for unit in data["comparison_units"]
    ]
    assert len(set(figures)) == len(figures)
    assert all((directory / figure).is_file() for figure in figures)


def test_the_dependence_page_of_a_run_without_the_registered_body_has_no_candidate(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delitem(RULE_BODIES, RULE)
    root = tmp_path / "run"
    root.mkdir()
    monkeypatch.chdir(root)
    record, _ = _run(root, stub_graph=True)

    _, data = _page(tmp_path / "run", record)

    assert record.read_bytes() == b""
    assert data["candidates"] == []
