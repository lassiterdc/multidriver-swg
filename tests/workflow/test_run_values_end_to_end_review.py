"""Check the run's two job-time values against the cases the primary end-to-end checks leave open.

The primary checks use the estate's own seed and one switched pair, so a seed hard-coded to that value, a
selector rebuilt from the configuration at job time, and a run-wide switch that the record loses all pass
them. These checks use a seed no default or fixture holds, edit the configuration after the run is
prepared, and switch every pair at once with one pair put back, each read through the record's file.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from multidriver_swg import pairs
from multidriver_swg.dispatch import SideSelection, UnknownPairError
from multidriver_swg.run_configuration.main_configuration import populate_pair_registry
from multidriver_swg.workflow.end_of_run import DIVERGENCE_TEXT, END_OF_RUN_RECORD, run_side_record
from multidriver_swg.workflow.run_start import RUN_START_FILE, RunStart, read_run_start
from tests.workflow.conftest import PROJECT, Estate, ToolkitCopy
from tests.workflow.test_ruling_stop import stubbed_merge_row
from tests.workflow.test_run_values_end_to_end import (
    _COMPUTE_SYSTEM_TABLES,
    DRAWING_RULE,
    LEGACY_ROUTE_SIDES,
    SWITCHED,
    _append_configuration,
    _bind_estate,
    _drawing_copy,
    _prepare,
    _provenance,
    _use_current_routes,
)


@pytest.fixture
def toolkit_copy(toolkit_copy: ToolkitCopy) -> ToolkitCopy:
    """The committed copy with the merge row's registered body removed, so the fit samples the shared stub record's candidates."""
    return stubbed_merge_row(toolkit_copy)


# A seed neither the record's in-memory default nor the estate's configuration holds.
DISTINCT_SEED = 424242


def _set_top_level(estate: Estate, old: str, new: str) -> None:
    """Replace the one top-level line `old` of the estate's configuration with `new`."""
    text = estate.configuration.read_text(encoding="utf-8")
    assert text.count(old) == 1, text
    estate.configuration.write_text(text.replace(old, new), encoding="utf-8")


def test_a_run_wide_switch_with_one_pair_put_back_survives_the_record_file(
    toolkit_copy: ToolkitCopy, estate: Estate, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Property: a run-wide legacy switch with one pair put back on its current side is read back from the record's file as exactly that, and the side record built from the file lists the five switched pairs and the one put back.

    Class: a configuration with `pre_refactor_method = true` and one `pre_refactor_pairs` entry naming the
    current side, prepared, then read from the file the step wrote.
    Why it is required: the override's value is the default's opposite here, so a record that kept only
    the default, or only the overrides, or wrote the override list without its sides, states a selection
    the operator did not write; the primary checks only ever override towards the legacy side.
    What kills it: dropping `default_side` from the document, reading `per_pair` as a set of names, or
    building the side record from a fresh selector.
    Second correct implementation: any document layout that the reader rebuilds into the same selector.
    """
    _bind_estate(estate)
    _set_top_level(estate, "seed = 12345\n", f"seed = {DISTINCT_SEED}\npre_refactor_method = true\n")
    _append_configuration(estate, f'\n[pre_refactor_pairs]\n"{SWITCHED}" = "current"\n')

    prepared = _prepare(monkeypatch, toolkit_copy, estate)
    from_file = read_run_start(estate.run_output / RUN_START_FILE)

    assert from_file == prepared
    assert from_file.seed == DISTINCT_SEED
    assert from_file.side_selection.default_side == pairs.PRE_REFACTOR
    assert dict(from_file.side_selection.per_pair) == {**LEGACY_ROUTE_SIDES, SWITCHED: pairs.CURRENT}

    side = run_side_record(from_file).as_mapping()
    assert len(side) == pairs.EXPECTED_PAIR_COUNT
    assert side[SWITCHED] == pairs.CURRENT
    assert [pair for pair, chosen in side.items() if chosen == pairs.PRE_REFACTOR] == sorted(
        pair for pair in side if pair != SWITCHED
    )


def test_a_hand_written_override_for_an_unregistered_pair_is_refused_where_the_side_record_is_built() -> None:
    """Property: a record that names an override for a pair no module registers is read without complaint and refused by the step that builds the side record, naming the pair.

    Class: an in-memory record whose selector carries one override for an identifier outside the registry.
    Why it is required: the reader cannot know the registry, which fills as modules are imported, so the
    end-of-run step is the last place a hand-written record can be stopped; a step that skipped the
    registry walk would pass here only by accident of what had been imported, so the registry is filled
    first and the refusal is asserted against the full set.
    What kills it: building the record from the registered pairs alone, which would drop the override and
    report a switch that never happened.
    Second correct implementation: any refusal that names the pair and raises before a record is built.
    """
    populate_pair_registry()
    record = RunStart(
        main_configuration="/estate/config/run.toml",
        targets=("observed_record_assembly/observed_record.json",),
        selection=None,
        judgement="kept-absent",
        compute_system_tables=_COMPUTE_SYSTEM_TABLES,
        seed=1,
        side_selection=SideSelection(per_pair={"nope.pair": pairs.PRE_REFACTOR}),
    )

    with pytest.raises(UnknownPairError) as refused:
        run_side_record(record)

    assert "nope.pair" in str(refused.value)


def test_the_records_values_govern_a_run_whose_configuration_is_edited_after_preparation(
    tmp_path: Path, toolkit_copy: ToolkitCopy, estate: Estate, monkeypatch: pytest.MonkeyPatch, engine
) -> None:
    """Property: a run whose configuration is rewritten after the step prepared it still records the seed and the side selection the record holds, not the rewritten file's.

    Class: a configuration with a seed no fixture holds and one pair switched, prepared over a copy whose one
    row draws, then rewritten with another seed and no switch before the engine runs.
    Why it is required: the record exists so that a resumed parse and every job state the values the run
    started with; the primary checks leave the configuration untouched, so a job that re-read it, or a
    record that held a constant, agrees with them.
    What kills it: an end-of-run step that loads the configuration the record names, a drawing row that
    reads the seed from anywhere but the record, or a record whose seed is a literal.
    Second correct implementation: values copied into the record once and read from it everywhere; the same
    seed, the same single switched pair and the same report result.
    """
    _bind_estate(estate)
    _set_top_level(estate, "seed = 12345\n", f"seed = {DISTINCT_SEED}\n")
    _use_current_routes(estate)
    _append_configuration(estate, f'\n[pre_refactor_pairs]\n"{SWITCHED}" = "pre_refactor"\n')
    drawing = _drawing_copy(toolkit_copy, estate)
    _prepare(monkeypatch, drawing, estate)

    estate.configuration.write_text(
        'rule = "main-configuration:1"\n'
        f'estate_root = "{estate.root}"\n'
        'bindings = "config/paths_test.toml"\n'
        f'project = "{PROJECT}"\n'
        'mode = "local"\n'
        "seed = 1\n\n[local]\ncores = 1\n"
        '\n[event_occurrence_modelling]\nyear_start = "01-01"\nmissing_day_limit = 10\nsynthetic_years = 1000\nreserve = 0.5\ndraw_limit = 1000000\n\n[marginal_distribution_fitting]\nfit_metric_set = "legacy-scales"\n'
        'gof_pvalue_calibration = "legacy-screen"\npvalue_thresholds = [0.05, 0.1]\n',
        encoding="utf-8",
    )

    completed = engine(drawing, estate)

    assert completed.returncode == 0, completed.stderr
    provenance = _provenance(estate)
    assert provenance["seeds"][DRAWING_RULE]["run_seed"] == DISTINCT_SEED
    side = provenance["side_record"]
    assert side[SWITCHED] == pairs.PRE_REFACTOR
    assert list(side.values()).count(pairs.PRE_REFACTOR) == 1
    assert (estate.run_output / END_OF_RUN_RECORD / DIVERGENCE_TEXT).is_file()
