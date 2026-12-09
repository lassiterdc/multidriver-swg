"""Independent checks of the pooling ruling, written from the form's statement and not from the implementation.

Each test fixes one fact the form states: what a ruling is keyed by, which documents load, which refuse,
what the preparation step records, and what the run's stop reads. Documents are built as mappings so a
test names only the key it is about, and the preparation step runs over a real estate so the record it
writes is the one read back.
"""

from __future__ import annotations

from pathlib import Path

import pytest

import multidriver_swg.workflow.pre_run as pre_run
from multidriver_swg.run_configuration import PoolingRuling, SeedOrigin, SelectionArtifactError, load_selection
from multidriver_swg.run_configuration.main_configuration import MainConfiguration
from multidriver_swg.run_configuration.selection_artifact import SelectionArtifact
from multidriver_swg.workflow.pre_run import PreRunError, compute_targets, prepare_run
from multidriver_swg.workflow.ruling_stop import missing_entries
from multidriver_swg.workflow.run_start import RUN_START_FILE, read_run_start
from tests.workflow.conftest import PROJECT, Estate, ToolkitCopy, bind_three_keys, committed_copy

FIT = "compound.rainfall_depth.gamma.identity"
OTHER_FIT = "compound.surge_height.lognormal.identity"
IDENTITY = {"system": "swg", "implementation": "vine", "code_version": "0", "package_versions": {"numpy": "2.4.6"}}
RULING = {"decision": "pool the events of one record", "writer": "user"}
SEED = SeedOrigin(run_seed=1, spawn_key=(458101277, 1142124451), wildcards=(), bit_generator="PCG64")
SEED_DOCUMENT = SEED.to_document()


def _document(**overrides: object) -> dict[str, object]:
    """A rulings-only document, with keys replaced or (when set to the marker) removed by the test."""
    document: dict[str, object] = {
        "rule": "modelled-selection:4",
        "pooling": {"rainfall_depth": dict(RULING)},
        "stamp": {"inputs": {"a": "b"}, "seeds": {"swg": dict(SEED_DOCUMENT)}, "identities": {}},
    }
    document.update(overrides)
    return document


def _with_selection(**overrides: object) -> dict[str, object]:
    """A document holding both halves of a selection, one identity and the ruling."""
    document = _document(
        copula_input={"copula_input_values": "rank"},
        selection=[FIT, OTHER_FIT],
        dependence=[
            {
                "event_class": "compound",
                "marginals": [FIT, OTHER_FIT],
                "fit_setting": {
                    "selection_criterion": "aic",
                    "parametric_method": "mle",
                    "tree_criterion": "tau",
                    "select_trunc_lvl": True,
                },
            }
        ],
        stamp={"inputs": {"a": "b"}, "seeds": {"swg": dict(SEED_DOCUMENT)}, "identities": {"swg": dict(IDENTITY)}},
    )
    document.update(overrides)
    return document


def test_a_rulings_only_document_loads_and_answers_by_statistic() -> None:
    """Property: a document with a pooling table and no selection loads, holds no selection, and answers a ruling by statistic."""
    artifact = SelectionArtifact(_document())

    assert artifact.readiness == "none"
    ruling = artifact.pooling_ruling("rainfall_depth")
    assert isinstance(ruling, PoolingRuling)
    assert (ruling.decision, ruling.writer, ruling.justification) == (RULING["decision"], "user", None)
    assert artifact.pooling_ruling("surge_height") is None


def test_a_document_with_a_selection_holds_it_and_may_hold_no_ruling() -> None:
    """Property: a document with both halves of a selection and no pooling table loads, holds a selection, and rules nothing."""
    document = _with_selection()
    del document["pooling"]
    artifact = SelectionArtifact(document)

    assert artifact.readiness == "complete"
    assert artifact.pooling_ruling("rainfall_depth") is None


def test_an_empty_pooling_table_loads_and_rules_nothing() -> None:
    """Property: a pooling table with no entry is the same fact as an absent one: no statistic is ruled."""
    artifact = SelectionArtifact(_document(pooling={}))

    assert artifact.pooling_ruling("rainfall_depth") is None


def test_a_dependence_block_without_a_selection_is_refused() -> None:
    """Property: the two halves stand together, so a dependence block with no selection is refused naming both."""
    document = _with_selection()
    del document["selection"]
    del document["copula_input"]

    with pytest.raises(SelectionArtifactError, match="dependence") as raised:
        SelectionArtifact(document)
    assert "selection" in str(raised.value)


def test_a_selection_without_a_dependence_block_loads_at_the_marginals_readiness() -> None:
    """Property: a selection with no dependence block loads at readiness `marginals`, and the same document with its block is `complete`."""
    document = _with_selection()
    assert SelectionArtifact(document).readiness == "complete"
    del document["dependence"]

    assert SelectionArtifact(document).readiness == "marginals"


def test_an_empty_selection_array_is_refused_and_not_read_as_a_rulings_only_document() -> None:
    """Property: writing an empty selection is not the way to hold rulings alone; the key is omitted instead."""
    with pytest.raises(SelectionArtifactError, match="selection"):
        SelectionArtifact(_document(selection=[], dependence=[]))


@pytest.mark.parametrize("statistic", ["", "a.b", "a b", "a=b", "ünï", "a/b"])
def test_a_statistic_key_outside_the_charset_is_refused(statistic: str) -> None:
    """Property: a ruling key is one run of letters, digits, underscore and hyphen, so any other key is refused."""
    with pytest.raises(SelectionArtifactError):
        SelectionArtifact(_document(pooling={statistic: dict(RULING)}))


@pytest.mark.parametrize("statistic", ["rainfall_depth", "Rain-2", "x"])
def test_a_statistic_key_inside_the_charset_is_admitted(statistic: str) -> None:
    """Property: the same call that refuses an outside key admits one inside the charset."""
    artifact = SelectionArtifact(_document(pooling={statistic: dict(RULING)}))

    assert artifact.pooling_ruling(statistic) is not None


@pytest.mark.parametrize("field_name", ["decision", "writer"])
@pytest.mark.parametrize("value", ["", "   ", 3, None, ["user"]])
def test_a_required_ruling_field_that_is_not_text_is_refused_naming_it(field_name: str, value: object) -> None:
    """Property: an empty, blank or non-text decision or writer is refused and the message names the field."""
    ruling = dict(RULING)
    ruling[field_name] = value

    with pytest.raises(SelectionArtifactError, match=field_name):
        SelectionArtifact(_document(pooling={"rainfall_depth": ruling}))


@pytest.mark.parametrize("field_name", ["decision", "writer"])
def test_an_absent_required_ruling_field_is_refused_naming_it(field_name: str) -> None:
    """Property: a ruling that omits a required field is refused and the message names the field."""
    ruling = dict(RULING)
    del ruling[field_name]

    with pytest.raises(SelectionArtifactError, match=field_name):
        SelectionArtifact(_document(pooling={"rainfall_depth": ruling}))


@pytest.mark.parametrize("value", ["", "  ", 1])
def test_a_present_justification_must_be_non_empty_text(value: object) -> None:
    """Property: the optional field is optional only by absence; a present empty or non-text one is refused."""
    with pytest.raises(SelectionArtifactError, match="justification"):
        SelectionArtifact(_document(pooling={"rainfall_depth": {**RULING, "justification": value}}))


def test_a_fourth_ruling_field_is_refused() -> None:
    """Property: a ruling is exactly the three fields, so the test statistic a decision was taken on has no place in it."""
    with pytest.raises(SelectionArtifactError, match="p_value"):
        SelectionArtifact(_document(pooling={"rainfall_depth": {**RULING, "p_value": 0.2}}))


@pytest.mark.parametrize("pooling", ["pooled", ["rainfall_depth"], 3])
def test_a_pooling_value_that_is_not_a_table_is_refused(pooling: object) -> None:
    """Property: the pooling key holds a table keyed by statistic and nothing else."""
    with pytest.raises(SelectionArtifactError, match="pooling"):
        SelectionArtifact(_document(pooling=pooling))


def test_a_ruling_entry_that_is_not_a_table_is_refused() -> None:
    """Property: an entry under a statistic is a table of fields, not text."""
    with pytest.raises(SelectionArtifactError, match="rainfall_depth"):
        SelectionArtifact(_document(pooling={"rainfall_depth": "pool them"}))


def test_identities_are_required_beside_a_selection_and_optional_beside_rulings_alone() -> None:
    """Property: the same empty identities table is refused when a selection is held and admitted when it is not."""
    bare = _with_selection(stamp={"inputs": {"a": "b"}, "seeds": {"swg": dict(SEED_DOCUMENT)}, "identities": {}})
    with pytest.raises(SelectionArtifactError, match="identities"):
        SelectionArtifact(bare)

    assert SelectionArtifact(_document()).stamp.identities == {}


def test_an_unnamed_top_level_key_is_still_refused_beside_pooling() -> None:
    """Property: adding the pooling key does not open the document's key set to any other key."""
    with pytest.raises(SelectionArtifactError, match="rulings"):
        SelectionArtifact(_document(rulings={}))


def test_the_previous_version_literal_is_refused() -> None:
    """Property: a document claiming the earlier form is refused, because the pooling table belongs to the new one."""
    with pytest.raises(SelectionArtifactError, match="modelled-selection"):
        SelectionArtifact(_document(rule="modelled-selection:1"))


def test_the_stop_is_met_by_a_ruling_alone_and_unmet_by_a_fit_alone() -> None:
    """Property: an entry is met by a ruling on its statistic whether or not any fit exists, and a fit never meets one."""
    ruled = SelectionArtifact(_document())
    fitted_only = _with_selection()
    del fitted_only["pooling"]
    fitted = SelectionArtifact(fitted_only)

    entries = ("compound.rainfall_depth", "rain_only.rainfall_depth", "compound.surge_height")
    assert missing_entries(entries, ruled) == ("compound.surge_height",)
    assert missing_entries(entries, fitted) == entries
    assert missing_entries(entries, None) == entries
    assert missing_entries((), None) == ()


def test_the_stop_reads_the_statistic_after_the_dot_and_never_the_event_class() -> None:
    """Property: a ruling keyed by an event class's name does not meet an entry whose statistic is another name."""
    artifact = SelectionArtifact(_document(pooling={"compound": dict(RULING)}))

    assert missing_entries(("compound.rainfall_depth",), artifact) == ("compound.rainfall_depth",)


def _estate(tmp_path: Path, toolkit: ToolkitCopy) -> Estate:
    """A full estate: the three keys' directories, the declaration and the configuration."""
    root = tmp_path / "estate"
    project_directory = root / "projects" / "smoke"
    project_directory.mkdir(parents=True)
    (root / "config").mkdir(parents=True)
    run_output = tmp_path / "run"
    run_output.mkdir()
    bindings = root / "config" / "paths_test.toml"
    bindings.write_text(
        f'rule = "path-bindings:1"\n\n[paths]\n"{PROJECT}.project_directory" = "{project_directory}"\n',
        encoding="utf-8",
    )
    (project_directory / "toolkit_revision.toml").write_text(
        f'rule = "toolkit-revision:1"\ncommit = "{toolkit.commit}"\n', encoding="utf-8"
    )
    configuration = root / "config" / "run.toml"
    configuration.write_text(
        'rule = "main-configuration:1"\n'
        f'estate_root = "{root}"\n'
        'bindings = "config/paths_test.toml"\n'
        f'project = "{PROJECT}"\n'
        'mode = "local"\n'
        "seed = 12345\n\n[local]\ncores = 1\n"
        '\n[event_occurrence_modelling]\nyear_start = "01-01"\nmissing_day_limit = 10\nsynthetic_years = 1000\nreserve = 0.5\ndraw_limit = 1000000\n\n[marginal_distribution_fitting]\n'
        'fit_metric_set = "legacy-scales"\n'
        'gof_pvalue_calibration = "legacy-screen"\n'
        "pvalue_thresholds = [0.05, 0.1]\n",
        encoding="utf-8",
    )
    return Estate(
        root=root,
        project_directory=project_directory,
        configuration=configuration,
        bindings=bindings,
        run_output=run_output,
    )


_RULINGS_ONLY_TOML = """rule = "modelled-selection:4"

[stamp.inputs]
a = "b"

[stamp.seeds.swg]
run_seed = 1
spawn_key = [458101277, 1142124451]
wildcards = {}
bit_generator = "PCG64"
extensions = []

[stamp.identities]

[pooling.rainfall_depth]
decision = "pool the events of one record"
writer = "user"
"""


def _prepare(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, text: str | None):
    """Prepare a run over an estate whose selection key names a file holding `text`, or no file when `text` is None."""
    toolkit = committed_copy(tmp_path / "toolkit")
    estate = _estate(tmp_path, toolkit)
    selection_path = estate.project_directory / "selection.toml"
    if text is not None:
        selection_path.write_text(text, encoding="utf-8")
    bind_three_keys(estate, selection_path)
    monkeypatch.setattr(pre_run, "running_package_directory", lambda: toolkit.package)
    record = prepare_run(MainConfiguration.load(estate.configuration), estate.configuration)
    return record, estate, selection_path


def test_the_preparation_step_records_the_path_of_a_rulings_only_document(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Property: a rulings-only document is recorded by path, with the kept-absent state and the shortened list, and read back unchanged."""
    record, estate, selection_path = _prepare(tmp_path, monkeypatch, _RULINGS_ONLY_TOML)

    assert record.selection == str(selection_path)
    assert record.judgement == "kept-absent"
    assert record.targets == compute_targets("none", False)
    assert read_run_start(estate.run_output / RUN_START_FILE) == record
    assert compute_targets("complete", False) != record.targets


def test_the_preparation_step_records_no_path_and_the_shortened_list_for_no_document(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Property: with no document at all the record names no path, keeps the judgement and carries the shortened list."""
    record, _, _ = _prepare(tmp_path, monkeypatch, None)

    assert record.selection is None
    assert record.judgement == "kept-absent"
    assert record.targets == compute_targets("none", False)


def test_the_preparation_step_refuses_a_rulings_only_document_with_a_malformed_ruling(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Property: a rulings-only document is validated like any other, so a blank decision stops the run naming the document."""
    text = _RULINGS_ONLY_TOML.replace('decision = "pool the events of one record"', 'decision = ""')

    with pytest.raises(PreRunError, match="selection"):
        _prepare(tmp_path, monkeypatch, text)


def test_the_file_reader_and_the_constructor_agree_on_a_rulings_only_document(tmp_path: Path) -> None:
    """Property: the TOML reader returns the artifact the constructor builds from the same facts."""
    path = tmp_path / "selection.toml"
    path.write_text(_RULINGS_ONLY_TOML, encoding="utf-8")
    loaded = load_selection(path)

    assert loaded.readiness == "none"
    assert loaded.pooling_ruling("rainfall_depth") == SelectionArtifact(_document()).pooling_ruling("rainfall_depth")
