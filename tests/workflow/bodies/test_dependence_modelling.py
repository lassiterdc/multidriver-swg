"""The `dependence_modelling` row body: its joint model and census equal a direct `final_fit` call."""

from __future__ import annotations

import json
from pathlib import Path
from typing import cast

import numpy as np
import pytest

from multidriver_swg.dependence_modelling.artifact import JointModelArtifact
from multidriver_swg.dependence_modelling.fit import final_fit, read_joint_models
from multidriver_swg.dependence_modelling.fit_input import read_fit_input
from multidriver_swg.run_configuration.main_configuration import (
    ComputeSystemTables,
    EventOccurrenceModellingConfiguration,
    MarginalDistributionFittingConfiguration,
)
from multidriver_swg.run_configuration.provenance import ImplementationIdentity
from multidriver_swg.run_configuration.selection_artifact import load_selection
from multidriver_swg.workflow.bodies.dependence_modelling import (
    DependenceRowError,
    _copulas_to_publish,
    dependence_modelling_body,
)
from multidriver_swg.workflow.rule_bodies import RuleContext, body_for
from multidriver_swg.workflow.run_start import RUN_START_FILE, RunStart

FIXTURES = Path(__file__).parents[2] / "dependence_modelling" / "fixtures"
ACCEPTED = FIXTURES / "accepted_marginals.json"
COPULA = FIXTURES / "copula_input.json"
EVENT_SET = FIXTURES / "event_set.json"
RULE = "dependence_modelling"
FITS = {
    "rain": ["rain.volume.gamma.identity", "rain.intensity.gamma.identity", "rain.duration.gamma.identity"],
    "surge": ["surge.surge_peak.gamma.identity", "surge.surge_volume.gamma.identity"],
}


def _selection_text() -> str:
    lines = ['rule = "modelled-selection:4"']
    lines.append("selection = " + json.dumps([fit for fits in FITS.values() for fit in fits]))
    lines.append('[copula_input]\ncopula_input_values = "rank"')
    for event_class, fits in FITS.items():
        lines.append("[[dependence]]")
        lines.append(f'event_class = "{event_class}"')
        lines.append("marginals = " + json.dumps(fits))
        lines.append("[dependence.fit_setting]")
        lines.append('selection_criterion = "aic"')
        lines.append('parametric_method = "mle"')
        lines.append('tree_criterion = "tau"')
        lines.append("select_trunc_lvl = false")
    lines.append(
        '[stamp.inputs]\nsource = "test"\n\n[stamp.seeds.swg]\nrun_seed = 7\nspawn_key = [1, 2]\n'
        'wildcards = {}\nbit_generator = "PCG64"\nextensions = []\n\n[stamp.identities.swg]\n'
        'system = "swg"\nimplementation = "vine"\ncode_version = "0"\npackage_versions = { numpy = "2.4.6" }\n'
    )
    return "\n".join(lines)


def _context(root: Path, outputs: tuple[Path, ...]) -> RuleContext:
    return RuleContext(
        rule_name=RULE,
        system="dependence-modelling",
        inputs=(ACCEPTED, COPULA, EVENT_SET),
        outputs=outputs,
        identity=ImplementationIdentity("dependence-modelling", "test", "0", ()),
    )


def _prepare(root: Path) -> tuple[Path, Path]:
    """Write the run-start record and selection beside the row's output directory; return both output paths."""
    selection = root / "selection.toml"
    selection.write_text(_selection_text(), encoding="utf-8")
    tables = ComputeSystemTables(
        marginal_distribution_fitting=MarginalDistributionFittingConfiguration(
            fit_metric_set="legacy-scales",
            gof_pvalue_calibration="legacy-screen",
            pvalue_thresholds=(0.05, 0.1),
        ),
        event_occurrence_modelling=EventOccurrenceModellingConfiguration(
            year_start="01-01", missing_day_limit=10, synthetic_years=100, reserve=0.5, draw_limit=1000
        ),
    )
    RunStart(
        main_configuration=str(root / "run.toml"),
        targets=(f"{RULE}/joint_model.json", f"{RULE}/fit_input_census.json"),
        selection=str(selection),
        judgement="present",
        compute_system_tables=tables,
        seed=7,
    ).write(root / RUN_START_FILE)
    return root / RULE / "joint_model.json", root / RULE / "fit_input_census.json"


def _vocabulary() -> dict[str, tuple[str, ...]]:
    document = json.loads(ACCEPTED.read_text(encoding="utf-8"))
    return {name: tuple(entry["accepted"]) for name, entry in document["classes"].items()}


def test_joint_models_and_census_equal_a_direct_final_fit_call(tmp_path: Path) -> None:
    joint, census = _prepare(tmp_path)
    joint.parent.mkdir(parents=True, exist_ok=True)

    origin = body_for(RULE).run(_context(tmp_path, (joint, census)))

    direct = tmp_path / "direct"
    direct.mkdir()
    selection = load_selection(tmp_path / "selection.toml")
    fit_inputs = read_fit_input(ACCEPTED, COPULA, _vocabulary(), selection.dependence)
    final_fit(
        fit_inputs,
        EVENT_SET,
        direct / "joint_model.json",
        direct / "fit_input_census.json",
        lambda _: np.random.default_rng(0),
    )
    assert joint.read_bytes() == (direct / "joint_model.json").read_bytes()
    assert census.read_bytes() == (direct / "fit_input_census.json").read_bytes()
    assert set(read_joint_models(joint)) == {"rain", "surge"}
    assert origin is None


def test_an_unreadable_accepted_marginals_document_is_refused_naming_the_file(tmp_path: Path) -> None:
    joint, census = _prepare(tmp_path)
    empty = tmp_path / "accepted_marginals.json"
    empty.write_bytes(b"")
    context = _context(tmp_path, (joint, census))
    context = RuleContext(
        rule_name=context.rule_name,
        system=context.system,
        inputs=(empty, COPULA, EVENT_SET),
        outputs=context.outputs,
        identity=context.identity,
    )

    with pytest.raises(DependenceRowError, match="accepted_marginals"):
        dependence_modelling_body(context)


def test_a_declared_copula_names_a_fitted_class_or_is_refused_by_name() -> None:
    artifact = cast("JointModelArtifact", object())
    artifacts = {"rain": artifact}

    assert _copulas_to_publish({"rain": Path("rain.json")}, artifacts) == {"rain": artifact}
    with pytest.raises(DependenceRowError, match="design-storm-pair"):
        _copulas_to_publish({"design-storm-pair": Path("design-storm-pair.json")}, artifacts)
