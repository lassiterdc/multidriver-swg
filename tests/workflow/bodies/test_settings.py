"""Checks of the settings a row body reads through `declared_settings`, and of the refusals of undeclared asks."""

from __future__ import annotations

from pathlib import Path

import pytest

from multidriver_swg import pairs
from multidriver_swg.dispatch import SideSelection
from multidriver_swg.run_configuration.main_configuration import (
    ComputeSystemTables,
    EventOccurrenceModellingConfiguration,
    MarginalDistributionFittingConfiguration,
    populate_pair_registry,
)
from multidriver_swg.run_configuration.provenance import ImplementationIdentity
from multidriver_swg.run_configuration.selection_artifact import load_selection
from multidriver_swg.workflow.bodies import (
    PairSideError,
    SettingsError,
    UndeclaredSettingError,
    declared_settings,
)
from multidriver_swg.workflow.graph import rule_named
from multidriver_swg.workflow.rule_bodies import RuleContext
from multidriver_swg.workflow.run_start import RUN_START_FILE, RunStart

SELECTION = """rule = "modelled-selection:4"

selection = ["rain.volume.gamma.identity", "rain.intensity.gamma.identity"]

[copula_input]
copula_input_values = "rank"

[[dependence]]
event_class = "rain"
marginals = ["rain.volume.gamma.identity", "rain.intensity.gamma.identity"]

[dependence.fit_setting]
selection_criterion = "aic"
parametric_method = "mle"
tree_criterion = "tau"
select_trunc_lvl = false

[stamp.inputs]
source = "test"

[stamp.seeds.swg]
run_seed = 1
spawn_key = [1, 2]
wildcards = {}
bit_generator = "PCG64"
extensions = []

[stamp.identities.swg]
system = "swg"
implementation = "vine"
code_version = "0"
package_versions = { numpy = "2.4.6" }
"""


def _tables() -> ComputeSystemTables:
    """The two required tables, and no optional one, as a run prepared with only those carries."""
    return ComputeSystemTables(
        marginal_distribution_fitting=MarginalDistributionFittingConfiguration(
            fit_metric_set="legacy-scales",
            gof_pvalue_calibration="legacy-screen",
            pvalue_thresholds=(0.05, 0.1),
        ),
        event_occurrence_modelling=EventOccurrenceModellingConfiguration(
            year_start="01-01",
            missing_day_limit=10,
            synthetic_years=100,
            reserve=0.5,
            draw_limit=1000,
        ),
    )


def _record(
    root: Path,
    *,
    selection: Path | None = None,
    side_selection: SideSelection | None = None,
) -> None:
    root.mkdir(parents=True, exist_ok=True)
    RunStart(
        main_configuration=str(root / "run.toml"),
        targets=("dependence_modelling/joint_model.json",),
        selection=None if selection is None else str(selection),
        judgement="present",
        compute_system_tables=_tables(),
        seed=7,
        side_selection=side_selection or SideSelection(),
    ).write(root / RUN_START_FILE)


def _context(root: Path, rule: str) -> RuleContext:
    row = rule_named(rule)
    return RuleContext(
        rule_name=rule,
        system=row.system,
        inputs=(),
        outputs=tuple(root / rule / output for output in row.outputs),
        identity=ImplementationIdentity(row.system, "test", "0", ()),
    )


def _selection_file(root: Path) -> Path:
    path = root / "selection.toml"
    path.write_text(SELECTION, encoding="utf-8")
    return path


def test_a_declared_selection_part_is_returned_as_the_loader_reads_it(tmp_path: Path) -> None:
    selection = _selection_file(tmp_path)
    _record(tmp_path, selection=selection)

    settings = declared_settings(_context(tmp_path, "dependence_modelling"))

    assert settings.selection("dependence") == load_selection(selection).dependence
    assert settings.seed == 7


def test_a_body_asks_for_no_settings_it_did_not_declare(tmp_path: Path) -> None:
    _record(tmp_path, selection=_selection_file(tmp_path))
    settings = declared_settings(_context(tmp_path, "dependence_modelling"))

    with pytest.raises(UndeclaredSettingError, match="dependence_modelling"):
        settings.table("dependence_modelling")
    with pytest.raises(UndeclaredSettingError, match=r"dependence_modelling\.candidate_grid"):
        settings.key("dependence_modelling.candidate_grid")
    with pytest.raises(UndeclaredSettingError, match="pooling"):
        settings.selection("pooling")
    with pytest.raises(UndeclaredSettingError, match="dependence-modelling.source-comparison"):
        settings.function("dependence-modelling.source-comparison")


def test_a_declared_own_table_and_its_keys_are_returned(tmp_path: Path) -> None:
    _record(tmp_path)
    settings = declared_settings(_context(tmp_path, "event_occurrence_counts"))

    table = settings.table("event_occurrence_modelling")
    assert table is not None and table["year_start"] == "01-01"
    assert settings.key("event_occurrence_modelling.reserve") == 0.5


def test_an_absent_optional_table_is_none_and_an_undeclared_table_names_itself(tmp_path: Path) -> None:
    _record(tmp_path)
    settings = declared_settings(_context(tmp_path, "dependence_diagnostics"))

    assert settings.table("dependence_modelling") is not None
    assert settings.table("generator_validation") is None
    with pytest.raises(UndeclaredSettingError, match="reconciliation"):
        settings.table("reconciliation")


def test_a_foreign_key_is_readable_when_declared_and_refused_when_not(tmp_path: Path) -> None:
    _record(tmp_path)
    settings = declared_settings(_context(tmp_path, "event_frequency_fit"))

    assert settings.key("event_occurrence_modelling.year_start") == "01-01"
    with pytest.raises(UndeclaredSettingError, match=r"event_occurrence_modelling\.reserve"):
        settings.key("event_occurrence_modelling.reserve")


def test_a_table_named_only_by_foreign_keys_cannot_be_read_whole(tmp_path: Path) -> None:
    _record(tmp_path)
    settings = declared_settings(_context(tmp_path, "event_frequency_fit"))

    with pytest.raises(UndeclaredSettingError, match="event_occurrence_modelling"):
        settings.table("event_occurrence_modelling")


def test_a_declared_selection_part_of_a_run_without_a_selection_is_refused_by_name(tmp_path: Path) -> None:
    _record(tmp_path)
    settings = declared_settings(_context(tmp_path, "dependence_modelling"))

    with pytest.raises(SettingsError, match="dependence"):
        settings.selection("dependence")


def test_a_malformed_key_ask_is_refused_before_any_declaration_check(tmp_path: Path) -> None:
    _record(tmp_path)
    settings = declared_settings(_context(tmp_path, "event_occurrence_counts"))

    with pytest.raises(SettingsError, match="table"):
        settings.key("event_occurrence_modelling")


def test_the_old_side_of_every_pair_a_row_declares_is_the_registered_legacy_function(tmp_path: Path) -> None:
    populate_pair_registry()
    row = rule_named("combined_event_identification")
    assert row.side_pairs
    _record(tmp_path, side_selection=SideSelection(default_side=pairs.PRE_REFACTOR))

    settings = declared_settings(_context(tmp_path, "combined_event_identification"))
    for pair in row.side_pairs:
        assert settings.pair_side(pair) == pairs.PRE_REFACTOR
        assert settings.function(pair) is pairs.registered_pairs()[pair][pairs.PRE_REFACTOR]


def test_an_old_side_that_is_not_registered_fails_naming_the_pair_and_the_reason(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    populate_pair_registry()
    pair = "combined-event-identification.event-combination"
    _record(tmp_path, side_selection=SideSelection(per_pair={pair: pairs.PRE_REFACTOR}))
    registry = pairs.registered_pairs()
    del registry[pair][pairs.PRE_REFACTOR]
    monkeypatch.setattr(pairs, "registered_pairs", lambda: registry)

    settings = declared_settings(_context(tmp_path, "combined_event_identification"))
    with pytest.raises(PairSideError, match=pair) as refusal:
        settings.function(pair)
    assert "pre_refactor" in str(refusal.value)
    assert "no function registered" in str(refusal.value)
