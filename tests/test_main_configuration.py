"""Check the main configuration's form: one versioned file, six required fields, the optional pre-refactor toggle and the conditional tables.

Each refusal here is worth asserting only if it fires on the input an easier implementation would
admit. The easier implementation is a plain `tomllib.load` whose values are read where they are used,
and it admits every defect below: a key nothing reads, a relative estate root, an absolute binding
path, a project with three segments, a mode this code cannot launch, and a limit that is a boolean.
Those are the inputs the checks are written against.

The loading tests go through a real file, because the property that matters to an operator is that a
refusal names the FILE as well as the field: an in-memory mapping cannot show that the path is
attached. The direct-construction tests then show the same value checks are reachable without a file,
which is what keeps a hand-built configuration validated.

Every check names the wrong implementation it is red under, because a check that cannot fail for the
reason it claims constrains nothing.
"""

from __future__ import annotations

import dataclasses
import json
from collections.abc import Mapping
from pathlib import Path

import pytest

import multidriver_swg.run_configuration.main_configuration as main_configuration
from multidriver_swg import pairs
from multidriver_swg.run_configuration.main_configuration import (
    INTERVAL_FORM_NAMES,
    LEGACY_CANDIDATE_GRID,
    MAIN_CONFIGURATION_RULE,
    MODES,
    PATH_KEY_KINDS,
    ComputeSystemTables,
    DependenceModellingConfiguration,
    EventOccurrenceModellingConfiguration,
    JudgementConfiguration,
    LocalConfiguration,
    MainConfiguration,
    MainConfigurationError,
    MarginalDistributionFittingConfiguration,
    TimeseriesSynthesisConfiguration,
    TimeseriesSynthesisDecisionConfiguration,
    VersionStackingConfiguration,
    _event_frequency_assessment_value,
)
from multidriver_swg.run_configuration.path_resolver import PathKey, PathResolutionError
from multidriver_swg.run_configuration.selection_artifact import FitSetting

# A sentinel for a test that removes a key from the conforming document. `None` cannot serve: it is a
# value a malformed document can legitimately carry, and the refusal for an absent field and the one
# for a null field would then be the same input.
_ABSENT = object()

# The two commitments the module states in its own words. The docstring check below asserts these exact
# sentences, so a later editor dropping one makes the check red rather than leaving the module silent.
ONE_FILE_PER_MACHINE = (
    "One run configuration file exists per machine and project, and it is held by the estate rather than the toolkit, "
    "so a second machine adds its own file and edits none."
)
NO_MACHINE_VALUE_IN_THE_TOOLKIT = (
    "No tracked toolkit file holds a machine-specific value: the configuration states every value the run reads from "
    "this machine, and the toolkit's only route to it is a path the caller supplies."
)

# The compute-system table every conforming document carries, and the value it loads to. The table is
# required, so a fixture without it is refused before any other field is read, and every check below
# that asserts a different refusal needs it present.
_MARGINAL_DISTRIBUTION_FITTING = {
    "fit_metric_set": "legacy-scales",
    "gof_pvalue_calibration": "legacy-screen",
    "pvalue_thresholds": [0.05, 0.1],
}

_EVENT_OCCURRENCE_MODELLING = {
    "year_start": "01-01",
    "missing_day_limit": 10,
    "synthetic_years": 1000,
    "reserve": 0.5,
    "draw_limit": 1000000,
}

_EVENT_OCCURRENCE_MODELLING_VALUE = EventOccurrenceModellingConfiguration(
    year_start="01-01",
    missing_day_limit=10,
    synthetic_years=1000,
    reserve=0.5,
    draw_limit=1000000,
)

_MARGINAL_DISTRIBUTION_FITTING_VALUE = MarginalDistributionFittingConfiguration(
    fit_metric_set="legacy-scales",
    gof_pvalue_calibration="legacy-screen",
    pvalue_thresholds=(0.05, 0.1),
)


def _document(*, mode: str = "local", **overrides: object) -> dict[str, object]:
    """A conforming local configuration, with `overrides` applied and `_ABSENT` removing a key."""
    document: dict[str, object] = {
        "rule": MAIN_CONFIGURATION_RULE,
        "estate_root": "/estate",
        "bindings": "config/paths_this_machine.toml",
        "project": "somewhere.river",
        "mode": mode,
        "seed": 12345,
        "local": {"cores": 4},
        "marginal_distribution_fitting": dict(_MARGINAL_DISTRIBUTION_FITTING),
        "event_occurrence_modelling": dict(_EVENT_OCCURRENCE_MODELLING),
    }
    for key, value in overrides.items():
        if value is _ABSENT:
            document.pop(key, None)
        else:
            document[key] = value
    return document


def _hpc_document(mode: str, **slurm_overrides: object) -> dict[str, object]:
    """A conforming document in one HPC mode, carrying the tables that mode reads, with `slurm_overrides` applied.

    An override value of `_ABSENT` removes the key, so a test can assert the refusal for a table that
    omits the very limit its mode reads.
    """
    slurm: dict[str, object] = {
        "partition": "compute",
        "account": "allocation",
        "default": {"cpus": 2, "memory_mb": 2000, "time_minutes": 60},
        "engine": {"cpus": 1, "memory_mb": 1000, "time_minutes": 30},
        "allocation": {
            "cpus": 8,
            "memory_mb": 8000,
            "time_minutes": 120,
            "engine_cpus": 1,
            "engine_memory_mb": 1000,
        },
    }
    if mode == "batch_job":
        slurm["jobs"] = 8
    for key, value in slurm_overrides.items():
        if value is _ABSENT:
            slurm.pop(key, None)
        else:
            slurm[key] = value
    return _document(mode=mode, local=_ABSENT, slurm=slurm)


def _toml_scalar(value: object) -> str:
    """Render one value as a TOML scalar.

    Strings go through `json.dumps`, whose basic-string escapes coincide with a TOML basic string's for
    every value these tests write; a value outside that overlap would need a real writer, and carrying a
    dependency for a fixture is not worth it.
    """
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int | float):
        return repr(value) if isinstance(value, float) else str(value)
    return json.dumps(value)


def _toml(document: Mapping[str, object]) -> str:
    """Render `document` as the TOML this form uses, scalars before tables and nested tables recursively."""
    lines: list[str] = []

    def render(table: Mapping[str, object], prefix: str) -> None:
        for key, value in table.items():
            if not isinstance(value, dict) and not (
                isinstance(value, list) and value and all(isinstance(item, dict) for item in value)
            ):
                lines.append(f"{key} = {_toml_scalar(value)}")
        for key, value in table.items():
            if isinstance(value, dict):
                lines.append("")
                lines.append(f"[{prefix}{key}]")
                render(value, f"{prefix}{key}.")
            elif isinstance(value, list) and value and all(isinstance(item, dict) for item in value):
                for item in value:
                    lines.append("")
                    lines.append(f"[[{prefix}{key}]]")
                    render(item, f"{prefix}{key}.")

    render(document, "")
    return "\n".join(lines) + "\n"


def _written(tmp_path: Path, document: Mapping[str, object]) -> Path:
    """Write `document` to a file in `tmp_path` and return the path."""
    path = tmp_path / "run_configuration.toml"
    path.write_text(_toml(document), encoding="utf-8")
    return path


def _refused(tmp_path: Path, document: Mapping[str, object]) -> str:
    """Load `document` from a file, assert a refusal was raised, and return its message."""
    path = _written(tmp_path, document)
    with pytest.raises(MainConfigurationError) as caught:
        MainConfiguration.load(path)
    return str(caught.value)


def test_a_conforming_local_configuration_loads_and_carries_every_field(tmp_path: Path) -> None:
    """Property: a conforming local file loads, and every field of the form is readable from the result.

    Class: every file stating the five required fields and a `[local]` table with a positive core count,
    whose estate root is absolute and whose binding path is relative.
    Why it is required: the loader is the only route to a run's configuration, so a conforming file it
    refused would make every run impossible, and a field it silently dropped would be a setting the
    operator wrote and no code read.
    What kills it: reading a field from the wrong table, defaulting one of the five required fields, or
    dropping the `[judgement]` default so an absent table raises.
    Second correct implementation: one that reads the document into a mapping and then constructs the
    same value fields; it returns an equal configuration.
    """
    configuration = MainConfiguration.load(_written(tmp_path, _document()))

    assert configuration == MainConfiguration(
        rule=MAIN_CONFIGURATION_RULE,
        estate_root="/estate",
        bindings="config/paths_this_machine.toml",
        project="somewhere.river",
        mode="local",
        seed=12345,
        marginal_distribution_fitting=_MARGINAL_DISTRIBUTION_FITTING_VALUE,
        event_occurrence_modelling=_EVENT_OCCURRENCE_MODELLING_VALUE,
        judgement=JudgementConfiguration(),
        local=LocalConfiguration(cores=4),
        slurm=None,
    )


@pytest.mark.parametrize("mode", MODES)
def test_every_mode_the_form_names_loads_from_its_own_required_fields(tmp_path: Path, mode: str) -> None:
    """Property: each of the three modes loads from a document carrying exactly the fields that mode reads.

    Class: one conforming document per mode — `local` with `[local] cores`, `batch_job` with `[slurm]`
    connection, `[slurm.default]`, `[slurm.engine]` and `jobs`, `1_job_many_srun_tasks` with `[slurm]`
    connection, `[slurm.default]` and `[slurm.allocation]`.
    Why it is required: the conditional table is the one place a mode's requirements live, so a mode
    whose own document were refused would be unlaunchable.
    What kills it: requiring `jobs` or `[slurm.engine]` in the single-allocation mode, requiring
    `[slurm.allocation]` in the batch mode, or demanding both modes' tables in each.
    Second correct implementation: requirements checked per mode in a dispatch table rather than in
    branches; the same three documents load.
    """
    document = _document() if mode == "local" else _hpc_document(mode)

    configuration = MainConfiguration.load(_written(tmp_path, document))

    assert configuration.mode == mode


@pytest.mark.parametrize(
    "overrides",
    [
        pytest.param({"rule": _ABSENT}, id="absent"),
        pytest.param({"rule": "main-configuration:2"}, id="another-version"),
        pytest.param({"rule": 7}, id="not-text"),
    ],
)
def test_the_rule_header_is_a_fixed_literal_compared_exactly(tmp_path: Path, overrides: dict[str, object]) -> None:
    """Property: `rule` is refused unless it is the literal `main-configuration:1`, and the refusal names the field and the file.

    Class: absent, another version, and a non-text value.
    Why it is required: the header exists so a later change to the form is loud; a tolerant read would
    let an older file drop the field a newer form added.
    What kills it: `startswith("main-configuration")`, or reading `rule` as an optional field.
    Second correct implementation: comparing against the module constant at any point in the load.
    """
    document = _document(**overrides)

    message = _refused(tmp_path, document)

    assert "'rule'" in message
    assert str(tmp_path / "run_configuration.toml") in message


@pytest.mark.parametrize(
    "estate_root",
    [
        pytest.param("estate", id="relative"),
        pytest.param("", id="empty"),
        pytest.param(7, id="not-text"),
    ],
)
def test_estate_root_is_refused_unless_it_is_an_absolute_non_empty_path(tmp_path: Path, estate_root: object) -> None:
    """Property: `estate_root` is refused unless it is non-empty absolute text, naming the field and the file.

    Class: a relative path, an empty path, and a non-text value.
    Why it is required: a relative root resolves against the working directory a run happens to start in,
    so the same file would name different estates on two invocations.
    What kills it: accepting a relative path, or defaulting the root.
    Second correct implementation: `Path(value).is_absolute()` on a constructed path; the same three
    inputs are refused.
    """
    message = _refused(tmp_path, _document(estate_root=estate_root))

    assert "'estate_root'" in message


@pytest.mark.parametrize(
    "bindings",
    [
        pytest.param("/config/paths_this_machine.toml", id="absolute"),
        pytest.param("", id="empty"),
        pytest.param(7, id="not-text"),
    ],
)
def test_bindings_is_refused_unless_it_is_a_relative_non_empty_path(tmp_path: Path, bindings: object) -> None:
    """Property: `bindings` is refused unless it is non-empty text relative to the estate root.

    Class: an absolute path, an empty path, and a non-text value.
    Why it is required: the field composes with `estate_root` into one location, so an absolute value
    carries a second, uncomposed statement of where the estate is — the leak the two fields exist to
    prevent.
    What kills it: accepting an absolute path, or resolving it against the working directory.
    Second correct implementation: checking the value against `PurePath.is_absolute()`; the same three
    inputs are refused.
    """
    message = _refused(tmp_path, _document(bindings=bindings))

    assert "'bindings'" in message


@pytest.mark.parametrize(
    "project",
    [
        pytest.param("somewhere", id="one-segment"),
        pytest.param("somewhere.river.extra", id="three-segments"),
        pytest.param("somewhere.riv/er", id="separator-in-segment"),
        pytest.param("somewhere.shared", id="reserved-project"),
        pytest.param("some where.river", id="space-in-segment"),
        pytest.param(7, id="not-text"),
    ],
)
def test_project_is_refused_unless_it_is_two_path_key_segments(tmp_path: Path, project: object) -> None:
    """Property: `project` is refused unless it is `domain.project`, two segments of the key charset, the second not `shared`.

    Class: one segment, three segments, a separator inside a segment, the reserved project name, a space,
    and a non-text value.
    Why it is required: the project is what the three fixed path keys are built from, so a spelling the
    key grammar refuses would fail later at construction, and one the grammar admits but the resolver
    reserves would shadow a domain's shared directory.
    What kills it: passing the field through unvalidated, or validating the segment count only — which
    admits `somewhere.riv/er`.
    Second correct implementation: validating the whole two-segment spelling against the key grammar in
    one step; the same six inputs are refused.
    """
    message = _refused(tmp_path, _document(project=project))

    assert "'project'" in message


@pytest.mark.parametrize(
    "mode",
    [
        pytest.param("distributed", id="unimplemented"),
        pytest.param("", id="empty"),
        pytest.param(4, id="not-text"),
    ],
)
def test_mode_is_refused_unless_the_form_names_it(tmp_path: Path, mode: object) -> None:
    """Property: `mode` is refused unless it is one of the three launch bindings this code holds.

    Class: an unimplemented mode name, an empty value, and a non-text value.
    Why it is required: a mode selects a launch binding, and an unknown name would reach a branch with
    no binding behind it.
    What kills it: accepting any text and letting a later `if` fall through to a default launch.
    Second correct implementation: a `Literal` type with an explicit membership check; the same inputs
    are refused.
    """
    message = _refused(tmp_path, _document(mode=mode, local={"cores": 4}))

    assert "'mode'" in message


@pytest.mark.parametrize("mode", ["batch_job", "1_job_many_srun_tasks"])
def test_an_hpc_mode_requires_the_slurm_table_and_its_connection_fields(tmp_path: Path, mode: str) -> None:
    """Property: each HPC mode refuses a document with no `[slurm]` table, and one whose table omits a connection field.

    Class: the two HPC modes crossed with three omissions — the table, `partition` and `account`.
    Why it is required: every HPC launch reads the connection, so a configuration omitting it would start
    no work, and the refusal must name the field the mode reads rather than the table alone.
    What kills it: requiring the connection only in `batch_job`, or defaulting a missing partition.
    Second correct implementation: a per-mode required-field list checked in one loop; the same six
    cases are refused.
    """
    omissions: list[tuple[str, object]] = [("slurm", _ABSENT)]
    omissions += [(field, _ABSENT) for field in ("partition", "account")]

    for field, value in omissions:
        document = _document(mode=mode, local=_ABSENT) if field == "slurm" else _hpc_document(mode, **{field: value})
        message = _refused(tmp_path, document)
        assert "'slurm." in message


@pytest.mark.parametrize(
    ("mode", "omitted", "field"),
    [
        pytest.param("batch_job", "jobs", "slurm.jobs", id="batch-job-without-jobs"),
        pytest.param("batch_job", "engine", "slurm.engine", id="batch-job-without-engine"),
        pytest.param("1_job_many_srun_tasks", "allocation", "slurm.allocation", id="one-allocation-without-allocation"),
        pytest.param("batch_job", "default", "slurm.default", id="batch-job-without-default"),
        pytest.param("1_job_many_srun_tasks", "default", "slurm.default", id="one-allocation-without-default"),
    ],
)
def test_each_hpc_mode_requires_the_tables_it_reads(tmp_path: Path, mode: str, omitted: str, field: str) -> None:
    """Property: `batch_job` requires `jobs` and `[slurm.engine]`, `1_job_many_srun_tasks` requires `[slurm.allocation]`, and both require `[slurm.default]`, each refusal naming the field.

    Class: each HPC mode with the table it reads removed from an otherwise conforming document.
    Why it is required: the request tables are optional fields of the table, so only the mode can require
    one, and a run started without it would invent a request or an allocation.
    What kills it: requiring the allocation in the batch mode, or requiring neither table.
    Second correct implementation: one mode-to-field mapping consulted once; the same documents are refused
    with the same field names.
    """
    message = _refused(tmp_path, _hpc_document(mode, **{omitted: _ABSENT}))

    assert repr(field) in message


@pytest.mark.parametrize(
    ("document", "field"),
    [
        pytest.param(_document(local={"cores": 0}), "local.cores", id="cores-zero"),
        pytest.param(_document(local={"cores": -2}), "local.cores", id="cores-negative"),
        pytest.param(_document(local={"cores": True}), "local.cores", id="cores-boolean"),
        pytest.param(_document(local={"cores": "4"}), "local.cores", id="cores-text"),
        pytest.param(_hpc_document("batch_job", jobs=False), "slurm.jobs", id="jobs-boolean"),
        pytest.param(
            _hpc_document("batch_job", default={"cpus": 0, "memory_mb": 2000, "time_minutes": 60}),
            "slurm.default.cpus",
            id="default-cpus-zero",
        ),
        pytest.param(
            _hpc_document("batch_job", default={"cpus": 2, "memory_mb": True, "time_minutes": 60}),
            "slurm.default.memory_mb",
            id="default-memory-boolean",
        ),
        pytest.param(
            _hpc_document("1_job_many_srun_tasks", rows={"event_frequency_fit": {"time_minutes": -1}}),
            "slurm.rows.event_frequency_fit.time_minutes",
            id="row-override-negative",
        ),
        pytest.param(
            _hpc_document(
                "1_job_many_srun_tasks",
                allocation={
                    "cpus": 8,
                    "memory_mb": 8000,
                    "time_minutes": 120,
                    "engine_cpus": 0,
                    "engine_memory_mb": 1000,
                },
            ),
            "slurm.allocation.engine_cpus",
            id="allocation-share-zero",
        ),
        pytest.param(
            _hpc_document("batch_job", engine={"cpus": 1, "memory_mb": 1000, "time_minutes": "30"}),
            "slurm.engine.time_minutes",
            id="engine-time-text",
        ),
    ],
)
def test_a_limit_is_refused_unless_it_is_a_positive_integer(
    tmp_path: Path, document: Mapping[str, object], field: str
) -> None:
    """Property: every numeric limit is refused unless it is a positive integer, a boolean included, naming the field.

    Class: zero, a negative value, a boolean and a text spelling, over the limits the form carries from the
    top table through each nested request table.
    Why it is required: `bool` is an `int` subclass, so an integer check alone admits `cores = true` as
    one core, and a scheduler cannot honour zero, a negative count or text as a limit.
    What kills it: `isinstance(value, int)` without the boolean exclusion, or a `>= 0` bound.
    Second correct implementation: comparing a converted value against `1` and the type separately; the
    same documents are refused.
    """
    message = _refused(tmp_path, document)

    assert repr(field) in message


def test_the_old_top_level_time_and_cpu_keys_leave_with_no_alias(tmp_path: Path) -> None:
    """Property: `slurm.time_minutes` and `slurm.cpus_per_task` are refused as unnamed keys and are not read as aliases.

    Class: a conforming HPC document carrying either old key at the top of `[slurm]`.
    Why it is required: the request tables replace both keys; an alias would make a stale machine file read
    one row's time as every row's, hiding which spelling the run used.
    What kills it: keeping either key in the closed table set, or reading it as a default.
    Second correct implementation: any closed set that omits both; each document is refused naming the key.
    """
    for key, value in (("time_minutes", 60), ("cpus_per_task", 4)):
        message = _refused(tmp_path, _hpc_document("batch_job", **{key: value}))

        assert repr(key) in message


@pytest.mark.parametrize(
    ("table", "key"),
    [
        pytest.param("default", "threads", id="default-table"),
        pytest.param("engine", "threads", id="engine-table"),
        pytest.param("allocation", "threads", id="allocation-table"),
    ],
)
def test_an_unnamed_key_inside_a_slurm_request_table_is_refused(tmp_path: Path, table: str, key: str) -> None:
    """Property: a key the form does not name inside a `[slurm]` request table is refused, naming the table and the key.

    Class: one extra key in each nested request table.
    Why it is required: the closed set of the outer table does not reach inside its tables, and an unnamed
    key is a setting its writer believes is live while nothing reads it.
    What kills it: validating the outer table's keys only.
    Second correct implementation: one closed-set check applied to each nested table; each document is refused.
    """
    document = _hpc_document("1_job_many_srun_tasks")
    slurm = dict(document["slurm"])  # type: ignore[arg-type]
    nested = dict(slurm[table])  # type: ignore[arg-type]
    nested[key] = 1
    slurm[table] = nested
    document["slurm"] = slurm

    message = _refused(tmp_path, document)

    assert key in message
    assert f"slurm.{table}" in message


def test_an_unnamed_top_level_key_is_refused(tmp_path: Path) -> None:
    """Property: a top-level key the form does not name is refused, naming the key.

    Class: any conforming document carrying one extra top-level scalar — here `threads`.
    Why it is required: an unnamed key is a setting its writer believes is live while nothing reads it,
    and a run configured by a value no code reads is a run whose configuration lies.
    What kills it: iterating only the keys the loader wants, so every extra key is silently dropped.
    Second correct implementation: comparing the document's key set with the form's closed set; the same
    document is refused.
    """
    message = _refused(tmp_path, _document(threads=8))

    assert "threads" in message


@pytest.mark.parametrize(
    ("table", "key"),
    [
        pytest.param("judgement", "threshold", id="judgement"),
        pytest.param("local", "threads", id="local"),
        pytest.param("marginal_distribution_fitting", "threshold", id="marginal_distribution_fitting"),
        pytest.param("slurm", "queue", id="slurm"),
        pytest.param("version_stacking", "rerun", id="version_stacking"),
        pytest.param("dependence_modelling", "grid", id="dependence_modelling"),
    ],
)
def test_an_unnamed_key_inside_a_named_table_is_refused(tmp_path: Path, table: str, key: str) -> None:
    """Property: a key the form does not name inside `[judgement]`, `[local]`, `[slurm]` or `[version_stacking]` is refused, naming the table and the key.

    Class: one extra key in each of the four tables the form names.
    Why it is required: the closed key set of the top level does not reach inside the tables, and a
    setting written into one of them is exactly the value its author expects to be read.
    What kills it: validating the top-level keys only.
    Second correct implementation: one closed-set check applied to each table; the same four documents
    are refused.
    """
    document = _document()
    document[table] = {**document.get(table, {}), key: "value"}

    message = _refused(tmp_path, document)

    assert key in message
    assert table in message


@pytest.mark.parametrize(
    "table",
    ["judgement", "local", "marginal_distribution_fitting", "slurm", "version_stacking", "dependence_modelling"],
)
def test_a_named_table_that_is_not_a_table_is_refused(tmp_path: Path, table: str) -> None:
    """Property: a named table given as a scalar is refused, naming the field.

    Class: each of the three tables rendered as text.
    Why it is required: the loader reads keys inside each table, and a scalar would either raise an
    uncaught attribute error or be ignored while the writer believed their settings were read.
    What kills it: `document.get(table, {})` without a type check.
    Second correct implementation: reading each table through a helper that narrows the type; the same
    three documents are refused.
    """
    message = _refused(tmp_path, _document(**{table: "not-a-table"}))

    assert repr(table) in message


@pytest.mark.parametrize("value", ["", "   ", 7])
def test_automatic_selection_is_refused_unless_it_is_non_empty_text(tmp_path: Path, value: object) -> None:
    """Property: `[judgement] automatic_selection` is optional, and when present is refused unless it is non-empty text.

    Class: an empty string, whitespace only, and a non-text value, against the same document without the
    table as the admitted control.
    Why it is required: the field names a procedure that would choose the models without a human, so an
    empty name names no procedure while looking like a configuration that delegates.
    What kills it: admitting any present value, or requiring the field so a kept judgement stage cannot
    be expressed.
    Second correct implementation: a `strip()`-based emptiness check; the same three values are refused
    and the absent table is admitted.
    """
    document = _document(judgement={"automatic_selection": value})

    message = _refused(tmp_path, document)

    assert "'judgement.automatic_selection'" in message

    admitted = MainConfiguration.load(_written(tmp_path, _document(judgement={"automatic_selection": "nearest"})))
    assert admitted.judgement.automatic_selection == "nearest"

    omitted = MainConfiguration.load(_written(tmp_path, _document()))
    assert omitted.judgement.automatic_selection is None


def test_a_file_that_is_not_valid_toml_is_refused_naming_the_path(tmp_path: Path) -> None:
    """Property: a file that does not parse is refused with its path in the message.

    Class: any text that is not TOML.
    Why it is required: the object exists only once parsing succeeds, so this refusal is the loader's own
    and must name the file an operator has to fix.
    What kills it: letting `TOMLDecodeError` escape, which names no file in this module's terms and
    belongs to a different exception hierarchy.
    Second correct implementation: catching the decoder error around any read of the text; the same input
    is refused.
    """
    path = tmp_path / "broken.toml"
    path.write_text("rule = [unclosed\n", encoding="utf-8")

    with pytest.raises(MainConfigurationError) as caught:
        MainConfiguration.load(path)

    assert str(path) in str(caught.value)


def test_a_missing_file_is_left_to_the_operating_system(tmp_path: Path) -> None:
    """Property: a path that does not exist raises the operating system's error rather than this module's refusal.

    Class: any path naming no file.
    Why it is required: the operating system's message already names the file, and this form's refusal
    set has no row for an unreadable path — a wrapper would report a refusal the contract does not carry
    and would hide the path behind a second message.
    What kills it: wrapping `read_text` in a `try` that raises `MainConfigurationError`.
    Second correct implementation: none — the contract is that the error is not wrapped, so any wrapper
    is red.
    """
    with pytest.raises(FileNotFoundError):
        MainConfiguration.load(tmp_path / "absent.toml")


def test_direct_construction_is_validated_and_the_value_is_frozen() -> None:
    """Property: a hand-built configuration is refused for the same defects a file is, and an admitted one cannot be mutated.

    Class: a relative estate root and a project with one segment built directly, plus a conforming
    instance whose field is reassigned.
    Why it is required: the value fields are public, so a caller can construct the type without a file;
    validation reachable only through `load` would leave that call path unchecked.
    What kills it: moving the estate-root or project check into `load`, or dropping `frozen=True` from
    the dataclass.
    Second correct implementation: validation in `__post_init__` or in a `__setattr__` guard; the
    conforming instance is frozen and the two defective ones are refused either way.
    """
    with pytest.raises(MainConfigurationError):
        MainConfiguration(
            rule=MAIN_CONFIGURATION_RULE,
            estate_root="estate",
            bindings="config/paths.toml",
            project="somewhere.river",
            mode="local",
            seed=12345,
            marginal_distribution_fitting=_MARGINAL_DISTRIBUTION_FITTING_VALUE,
            event_occurrence_modelling=_EVENT_OCCURRENCE_MODELLING_VALUE,
            local=LocalConfiguration(cores=4),
        )

    with pytest.raises(MainConfigurationError):
        MainConfiguration(
            rule=MAIN_CONFIGURATION_RULE,
            estate_root="/estate",
            bindings="config/paths.toml",
            project="somewhere",
            mode="local",
            seed=12345,
            marginal_distribution_fitting=_MARGINAL_DISTRIBUTION_FITTING_VALUE,
            event_occurrence_modelling=_EVENT_OCCURRENCE_MODELLING_VALUE,
            local=LocalConfiguration(cores=4),
        )

    configuration = MainConfiguration(
        rule=MAIN_CONFIGURATION_RULE,
        estate_root="/estate",
        bindings="config/paths.toml",
        project="somewhere.river",
        mode="local",
        seed=12345,
        marginal_distribution_fitting=_MARGINAL_DISTRIBUTION_FITTING_VALUE,
        event_occurrence_modelling=_EVENT_OCCURRENCE_MODELLING_VALUE,
        local=LocalConfiguration(cores=4),
    )
    with pytest.raises(dataclasses.FrozenInstanceError):
        configuration.mode = "batch_job"  # type: ignore[misc]


def test_the_three_fixed_path_keys_are_built_from_the_project() -> None:
    """Property: `path_keys` returns the three fixed kinds in order as keys of this project, and `path_key` refuses a kind outside the grammar.

    Class: the conforming project `somewhere.river`, plus a kind carrying a separator.
    Why it is required: three consumers resolve these keys, so each must be constructed the same way and
    from the project the configuration validated rather than from a respelled string.
    What kills it: returning the kinds as strings, or building the key from the unvalidated field without
    the key grammar.
    Second correct implementation: constructing each `PathKey` from its segments rather than through
    `parse`; the same values and the same refusal result.
    """
    configuration = MainConfiguration(
        rule=MAIN_CONFIGURATION_RULE,
        estate_root="/estate",
        bindings="config/paths.toml",
        project="somewhere.river",
        mode="local",
        seed=12345,
        marginal_distribution_fitting=_MARGINAL_DISTRIBUTION_FITTING_VALUE,
        event_occurrence_modelling=_EVENT_OCCURRENCE_MODELLING_VALUE,
        local=LocalConfiguration(cores=4),
    )

    assert configuration.path_keys() == tuple(
        PathKey(domain="somewhere", project="river", kind=kind) for kind in PATH_KEY_KINDS
    )
    assert [key.kind for key in configuration.path_keys()] == list(PATH_KEY_KINDS)

    with pytest.raises(PathResolutionError):
        configuration.path_key("run/output")


def test_the_module_docstring_states_the_two_commitments() -> None:
    """Property: the module docstring contains the two sentences this form implements, and names the three tables and the refusal root.

    Class: any version of the docstring, searched whole.
    Why it is required: the statements are the deliverable text, and a docstring reduced to a description
    of the fields would leave the reason the file exists unstated for the next editor.
    What kills it: deleting or rephrasing either sentence, or ceasing to name the three tables.
    Second correct implementation: the sentences at any position in any surrounding prose — the check
    asserts containment, so it constrains neither order nor the wording around them.
    """
    docstring = main_configuration.__doc__ or ""

    assert ONE_FILE_PER_MACHINE in docstring
    assert NO_MACHINE_VALUE_IN_THE_TOOLKIT in docstring
    assert "[judgement]" in docstring
    assert "[local]" in docstring
    assert "[marginal_distribution_fitting]" in docstring
    assert "[slurm]" in docstring
    assert "[version_stacking]" in docstring
    assert "MainConfigurationError" in docstring


def test_the_form_names_exactly_the_modes_and_path_key_kinds_the_documentation_lists() -> None:
    """Property: `MODES` and `PATH_KEY_KINDS` are the tuples the module publishes, and each is non-empty and repetition-free.

    Class: the two constants themselves.
    Why it is required: the documentation and the loader both read them, so a duplicated entry would make
    `path_keys()` return a key twice and a mode list with a repeat would make one branch unreachable.
    What kills it: appending a name to one tuple without the other appearing in the docs table, or a
    duplicated member.
    Second correct implementation: tuples declared in any order; the checks are set-based and order-blind
    for distinctness, order-sensitive only where `MODES[0]` is read.
    """
    assert MODES == ("local", "batch_job", "1_job_many_srun_tasks")
    assert PATH_KEY_KINDS == ("run_output", "project_directory", "selection")
    assert len(set(MODES)) == len(MODES)
    assert len(set(PATH_KEY_KINDS)) == len(PATH_KEY_KINDS)


def test_an_hpc_document_with_an_optional_request_table_present_is_admitted(tmp_path: Path) -> None:
    """Property: a request table the mode does not require is admitted and validated when it is present.

    Class: `batch_job` carrying `[slurm.allocation]` as well as `[slurm.engine]`, and
    `1_job_many_srun_tasks` carrying `jobs` as well as `[slurm.allocation]`.
    Why it is required: each request table is named by the outer form, so a configuration that states both
    is not outside it; requiring a writer to delete a table because their mode does not read it would be a
    refusal this form does not state.
    What kills it: refusing an unnamed-for-this-mode table, or accepting it unvalidated while refusing a
    required one.
    Second correct implementation: validating every present table and requiring only the mode's own; both
    documents load.
    """
    batch = MainConfiguration.load(_written(tmp_path, _hpc_document("batch_job")))
    single = MainConfiguration.load(_written(tmp_path, _hpc_document("1_job_many_srun_tasks", jobs=4)))

    assert batch.slurm is not None and batch.slurm.allocation is not None
    assert single.slurm is not None and single.slurm.jobs == 4


def test_a_local_document_carrying_a_complete_slurm_table_is_admitted(tmp_path: Path) -> None:
    """Property: a local run may carry a complete `[slurm]` table, which is read without being required.

    Class: the conforming local document plus a `[slurm]` table holding the connection, the default
    request and the other request tables.
    Why it is required: the table is a named field, so a local configuration that also states a cluster
    connection is not outside the form; the mode decides what is REQUIRED, not what may be present.
    What kills it: refusing `[slurm]` whenever the mode is local.
    Second correct implementation: none beyond admitting the named table; the document loads with both
    tables populated.
    """
    default = {"cpus": 2, "memory_mb": 2000, "time_minutes": 60}
    configuration = MainConfiguration.load(
        _written(tmp_path, _document(slurm={"partition": "compute", "account": "allocation", "default": default}))
    )

    assert configuration.local == LocalConfiguration(cores=4)
    assert configuration.slurm is not None
    assert configuration.slurm.default is not None
    assert (configuration.slurm.default.cpus, configuration.slurm.default.memory_mb) == (2, 2000)


def test_a_slurm_table_missing_a_connection_field_is_refused_in_a_local_run_too(tmp_path: Path) -> None:
    """Property: a `[slurm]` table present at all must carry both connection fields, whatever the mode.

    Class: the conforming local document plus a `[slurm]` table omitting `account`.
    Why it is required: the table's own form names the two fields, so a partial table is a writer's
    belief that a setting is live; if a local run could carry part of it, the same document copied to an
    HPC mode would be read differently from how it looked.
    What kills it: requiring the connection only when the mode is an HPC mode, which admits the partial
    table here.
    Second correct implementation: validating the table's own fields at construction; the same document is
    refused.
    """
    message = _refused(tmp_path, _document(slurm={"partition": "compute"}))

    assert "'slurm.account'" in message


def test_an_absent_version_stacking_table_is_the_refusing_default_and_a_present_one_is_read(tmp_path: Path) -> None:
    """Property: with no `[version_stacking]` table the configuration holds no rerun rule and refuses mixed versions; a present table is read value for value.

    Class: the conforming document without the table, with a full table, and with an empty one.
    Why it is required: the refusal is the default and the override an explicit act, so an absent table must
    mean "no rerun, no override"; and the two values the pre-run step and the command read must arrive as
    written, in order.
    What kills it: a default of `true`, a loader that drops the table, or one that sorts the rule names.
    Second correct implementation: a table read through any helper; the same three configurations result.
    """
    absent = MainConfiguration.load(_written(tmp_path, _document()))
    assert absent.version_stacking == VersionStackingConfiguration()
    assert absent.version_stacking.rerun_rules == ()
    assert absent.version_stacking.allow_mixed_versions is False

    present = MainConfiguration.load(
        _written(
            tmp_path,
            _document(
                version_stacking={
                    "rerun_rules": ["observed_record_assembly", "marginal_distribution_fitting"],
                    "allow_mixed_versions": True,
                }
            ),
        )
    )
    assert present.version_stacking == VersionStackingConfiguration(
        rerun_rules=("observed_record_assembly", "marginal_distribution_fitting"), allow_mixed_versions=True
    )

    empty = MainConfiguration.load(_written(tmp_path, _document(version_stacking={})))
    assert empty.version_stacking == VersionStackingConfiguration()


@pytest.mark.parametrize(
    ("table", "field_name"),
    [
        pytest.param({"rerun_rules": "observed_record_assembly"}, "version_stacking.rerun_rules", id="text-list"),
        pytest.param({"rerun_rules": 7}, "version_stacking.rerun_rules", id="integer-list"),
        pytest.param({"rerun_rules": [7]}, "version_stacking.rerun_rules", id="non-text-name"),
        pytest.param({"rerun_rules": [""]}, "version_stacking.rerun_rules", id="empty-name"),
        pytest.param({"rerun_rules": ["a", "  "]}, "version_stacking.rerun_rules", id="blank-name"),
        pytest.param({"allow_mixed_versions": "true"}, "version_stacking.allow_mixed_versions", id="text-flag"),
        pytest.param({"allow_mixed_versions": 1}, "version_stacking.allow_mixed_versions", id="integer-flag"),
    ],
)
def test_a_version_stacking_value_of_the_wrong_kind_is_refused_naming_its_field(
    tmp_path: Path, table: dict[str, object], field_name: str
) -> None:
    """Property: a rule list that is not a list of non-empty text and a flag that is not a boolean are each refused, naming the field in the configuration's spelling, from a file and by construction.

    Class: a list given as text or a number, three malformed names, and the flag as text and as `1`.
    Why it is required: `1` is a Python `int` that is also truthy, so an unchecked flag would admit mixed
    versions on a value the writer did not mean as a boolean; a text list would iterate by character and name
    rules that do not exist.
    What kills it: `bool(value)` instead of a type test, or iterating a string as a list.
    Second correct implementation: validation in the loader only; the construction half would then be red.
    """
    message = _refused(tmp_path, _document(version_stacking=table))

    assert repr(field_name) in message

    with pytest.raises(MainConfigurationError):
        VersionStackingConfiguration(**table)  # type: ignore[arg-type]


_ONE_SETTING = {
    "selection_criterion": "aic",
    "parametric_method": "itau",
    "tree_criterion": "rho",
    "select_trunc_lvl": False,
}


def test_an_absent_dependence_modelling_table_is_the_legacy_grid_of_48_settings(tmp_path: Path) -> None:
    """Property: with no `[dependence_modelling]` table, or a table without `candidate_grid`, the grid is the 48 settings the legacy method searched, in nested order, each with an empty conditioning set.

    Class: the conforming document without the table, and with an empty one.
    Why it is required: the default is the legacy search, so a run that names no grid compares exactly what the
    legacy method compared; a shorter or reordered default would change which settings are compared with no
    word in the file.
    What kills it: a default of an empty or one-setting grid, a set-ordered grid, or a missing truncation value.
    Second correct implementation: a grid built by any loop order that yields the same sequence.
    """
    absent = MainConfiguration.load(_written(tmp_path, _document()))
    empty_table = MainConfiguration.load(_written(tmp_path, _document(dependence_modelling={})))

    for configuration in (absent, empty_table):
        grid = configuration.dependence_modelling.candidate_grid
        assert grid == LEGACY_CANDIDATE_GRID
        assert len(grid) == 48
        assert len(set(grid)) == 48
        assert all(setting.conditioning_set == () for setting in grid)
        assert grid[0] == FitSetting("loglik", "mle", "tau", True)
        assert grid[1] == FitSetting("loglik", "mle", "tau", False)
        assert grid[2] == FitSetting("loglik", "mle", "hoeffd", True)
        assert grid[8] == FitSetting("loglik", "itau", "tau", True)
        assert grid[-1] == FitSetting("bic", "itau", "mcor", False)


def test_a_present_candidate_grid_is_read_in_the_order_written(tmp_path: Path) -> None:
    """Property: a written grid replaces the default and keeps its order and each conditioning set.

    Class: two settings, the second carrying a conditioning set under an untruncated vine.
    Why it is required: the grid is the list the diagnostics compare, so a reordered or dropped entry would
    compare something the operator did not write.
    What kills it: sorting or de-duplicating through a set, or ignoring `conditioning_set`.
    Second correct implementation: any reading that keeps the array's order; the same value results.
    """
    second = {**_ONE_SETTING, "parametric_method": "mle", "conditioning_set": ["rainfall_depth"]}
    configuration = MainConfiguration.load(
        _written(tmp_path, _document(dependence_modelling={"candidate_grid": [dict(_ONE_SETTING), second]}))
    )

    assert configuration.dependence_modelling == DependenceModellingConfiguration(
        candidate_grid=(
            FitSetting("aic", "itau", "rho", False),
            FitSetting("aic", "mle", "rho", False, ("rainfall_depth",)),
        )
    )


@pytest.mark.parametrize(
    ("table", "needle"),
    [
        pytest.param({"candidate_grid": "all"}, "candidate_grid", id="text"),
        pytest.param({"candidate_grid": []}, "candidate_grid", id="empty"),
        pytest.param({"candidate_grid": [dict(_ONE_SETTING), dict(_ONE_SETTING)]}, "repeats", id="repeated"),
        pytest.param({"candidate_grid": [{**_ONE_SETTING, "tree_criterion": "kendall"}]}, "tree_criterion", id="value"),
        pytest.param(
            {"candidate_grid": [{k: v for k, v in _ONE_SETTING.items() if k != "tree_criterion"}]},
            "tree_criterion",
            id="missing-key",
        ),
        pytest.param({"candidate_grid": [{**_ONE_SETTING, "structure": "c_vine"}]}, "structure", id="unnamed-key"),
        pytest.param(
            {"candidate_grid": [{**_ONE_SETTING, "conditioning_set": ["x"], "select_trunc_lvl": True}]},
            "untruncated",
            id="conditioning-under-truncation",
        ),
    ],
)
def test_an_empty_repeating_or_malformed_candidate_grid_is_refused(
    tmp_path: Path, table: dict[str, object], needle: str
) -> None:
    """Property: an empty grid, a repeated setting and a malformed entry are each refused, naming the field.

    Class: a grid given as text, an empty array, two equal settings, an out-of-set value, a missing control,
    an unnamed key and a conditioning set beside truncation.
    Why it is required: an empty grid compares nothing, and a repeated setting would be fitted and tested
    twice for one model; a malformed entry would otherwise reach the diagnostics as a setting nobody checked.
    What kills it: treating an empty list as the default, or comparing entries by position instead of value.
    Second correct implementation: validation in the loader only; the construction half below would then be red.
    """
    document = _document(dependence_modelling=table)
    path = tmp_path / "run_configuration.toml"
    if table["candidate_grid"] == []:
        path.write_text(_toml(_document()) + "\n[dependence_modelling]\ncandidate_grid = []\n", encoding="utf-8")
    else:
        path.write_text(_toml(document), encoding="utf-8")
    with pytest.raises(MainConfigurationError) as caught:
        MainConfiguration.load(path)

    assert needle in str(caught.value)
    assert "dependence_modelling" in str(caught.value)


def test_a_hand_built_candidate_grid_is_validated_at_construction() -> None:
    """Property: constructing the table with an empty grid, a repeated setting or a non-setting entry is refused, and a list is stored as a tuple.

    Class: the construction route, which the file route does not reach.
    Why it is required: a hand-built configuration must not hold a grid the loader would refuse.
    What kills it: validating only inside the loader.
    Second correct implementation: validation in `__post_init__` as here, or in a factory every caller uses.
    """
    setting = FitSetting("aic", "itau", "rho", False)

    with pytest.raises(MainConfigurationError, match="empty"):
        DependenceModellingConfiguration(candidate_grid=())
    with pytest.raises(MainConfigurationError, match="repeats"):
        DependenceModellingConfiguration(candidate_grid=(setting, setting))
    with pytest.raises(MainConfigurationError, match="FitSetting"):
        DependenceModellingConfiguration(candidate_grid=(dict(_ONE_SETTING),))  # type: ignore[arg-type]
    assert DependenceModellingConfiguration(candidate_grid=[setting]).candidate_grid == (setting,)  # type: ignore[arg-type]


# A `[timeseries_synthesis]` table as an operator writes it: two decisions with a parameter each, and the ordered
# lag methods. TOML text, because the helper above renders one level of nesting only.
_TIMESERIES_SYNTHESIS_TOML = """
[timeseries_synthesis.donor]
route = "legacy_two_search"

[timeseries_synthesis.donor.parameters]
neighbours = 5
scaled = true

[timeseries_synthesis.tide]
route = "month_matched_any_year"

[timeseries_synthesis.tide.parameters]
recent_years = [2010, 2011]
window_hours = 6.5

[timeseries_synthesis.lag_supply]
methods = ["fitted_lag_draw", "configured_lag"]
"""

_TIMESERIES_SYNTHESIS_VALUE = TimeseriesSynthesisConfiguration(
    decisions=(
        TimeseriesSynthesisDecisionConfiguration("donor", "legacy_two_search", {"neighbours": 5, "scaled": True}),
        TimeseriesSynthesisDecisionConfiguration(
            "tide", "month_matched_any_year", {"recent_years": (2010, 2011), "window_hours": 6.5}
        ),
    ),
    lag_supply_methods=("fitted_lag_draw", "configured_lag"),
)


def _load_with(tmp_path: Path, extra_toml: str, **overrides: object) -> MainConfiguration:
    """Load a conforming document followed by `extra_toml`, which carries the tables the helper cannot render.

    A file naming `[timeseries_synthesis]` must also carry `[reconciliation]`, so a case that names the first and not the
    second is given a complete tolerance table for every registered pair.
    """
    from multidriver_swg.boundary_condition_output.reconciliation import registered_pair_names

    if "[timeseries_synthesis" in extra_toml and "[reconciliation" not in extra_toml:
        extra_toml += "".join(
            f"\n[reconciliation.{pair}]\nrtol = 0.0\natol = 0.05\n" for pair in registered_pair_names()
        )
    path = tmp_path / "run_configuration.toml"
    path.write_text(_toml(_document(**overrides)) + extra_toml, encoding="utf-8")
    return MainConfiguration.load(path)


def _refused_with(tmp_path: Path, extra_toml: str, **overrides: object) -> str:
    """Load a conforming document followed by `extra_toml`, assert a refusal, and return its message."""
    with pytest.raises(MainConfigurationError) as caught:
        _load_with(tmp_path, extra_toml, **overrides)
    return str(caught.value)


def _registry_holding_pairs(monkeypatch: pytest.MonkeyPatch, *identifiers: str) -> None:
    """Make the pair registry hold exactly `identifiers`, without walking the package."""
    monkeypatch.setattr(main_configuration, "populate_pair_registry", lambda: None)
    monkeypatch.setattr(pairs, "registered_pairs", lambda: {identifier: {} for identifier in identifiers})


def test_a_timeseries_synthesis_table_round_trips_through_the_compute_system_tables(tmp_path: Path) -> None:
    """Property: the file's `[timeseries_synthesis]` table loads to the value stated, and its document reads back to an equal value.

    Class: a table naming two decisions with scalar, list and boolean parameters and an ordered method list.
    Why it is required: the record and the provenance file carry the selection through `compute_system_tables()`,
    so a table the document form cannot read back would leave a record that names a different run.
    What kills it: dropping a parameter or the method order on the way to the document, writing a list as a
    tuple that a JSON record turns into something else, or reading the document back without the table.
    Second correct implementation: a document carrying the sub-tables in another order; the value is equal.
    """
    configuration = _load_with(tmp_path, _TIMESERIES_SYNTHESIS_TOML)

    assert configuration.timeseries_synthesis == _TIMESERIES_SYNTHESIS_VALUE
    tables = configuration.compute_system_tables()
    document = json.loads(json.dumps(tables.to_document()))
    assert document["timeseries_synthesis"] == {
        "donor": {"route": "legacy_two_search", "parameters": {"neighbours": 5, "scaled": True}},
        "tide": {
            "route": "month_matched_any_year",
            "parameters": {"recent_years": [2010, 2011], "window_hours": 6.5},
        },
        "lag_supply": {"methods": ["fitted_lag_draw", "configured_lag"]},
    }
    assert ComputeSystemTables.from_document(document, "the run-start record") == tables


def test_a_configuration_without_the_timeseries_synthesis_table_loads_and_records_none(tmp_path: Path) -> None:
    """Property: the table is optional: a file without it loads, carries no selection and writes no key into the record.

    Class: the conforming document of every run that does not exercise the system.
    Why it is required: a required table would refuse every existing configuration, and a record that wrote an
    empty table would state a selection nobody made.
    What kills it: requiring the table, defaulting it to an empty table, or writing the key as null.
    Second correct implementation: an absent key read as `None` in the document reader; the same outcomes.
    """
    configuration = MainConfiguration.load(_written(tmp_path, _document()))

    assert configuration.timeseries_synthesis is None
    document = configuration.compute_system_tables().to_document()
    assert "timeseries_synthesis" not in document
    assert ComputeSystemTables.from_document(document, "the run-start record").timeseries_synthesis is None


@pytest.mark.parametrize(
    ("decision", "legacy_route", "other_route", "pair"),
    [
        ("donor", "legacy_two_search", "one_event_both_drivers", "timeseries-synthesis.legacy_two_search"),
        ("rainfall", "multiplier_time_stretch", "single_multiplier", "timeseries-synthesis.multiplier_time_stretch"),
        ("ntr", "additive_offset", "peak_ratio", "timeseries-synthesis.additive_offset"),
        ("tide", "legacy_recent_years", "decomposed_window", "timeseries-synthesis.legacy_recent_years"),
    ],
)
def test_selecting_a_legacy_route_derives_the_pre_refactor_side_of_its_pair_and_any_other_route_the_current_side(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    decision: str,
    legacy_route: str,
    other_route: str,
    pair: str,
) -> None:
    """Property: the selected route decides its pair's side: the legacy route runs `pre_refactor`, every other route `current`.

    Class: each decision that has a legacy route, with the legacy route and with another route, over a run that
    asks for no legacy code anywhere else.
    Why it is required: the route is the operator's only statement of the side, so a legacy route that left the
    pair on `current` would run the replacement while the record said the legacy route was selected.
    What kills it: deriving nothing from the table, deriving `pre_refactor` for every route, or ignoring the
    run-wide toggle's default when the decision is not named.
    Second correct implementation: the side computed from a per-decision lookup; the same two sides result.
    """
    _registry_holding_pairs(monkeypatch, pair)

    legacy = _load_with(tmp_path, f'\n[timeseries_synthesis.{decision}]\nroute = "{legacy_route}"\n')
    other = _load_with(tmp_path, f'\n[timeseries_synthesis.{decision}]\nroute = "{other_route}"\n')
    unnamed = _load_with(tmp_path, "")

    assert legacy.side_selection().per_pair == {pair: pairs.PRE_REFACTOR}
    assert other.side_selection().per_pair == {pair: pairs.CURRENT}
    assert unnamed.side_selection().per_pair == {}


def test_a_decision_without_a_legacy_route_derives_no_side_and_an_unregistered_pair_is_not_derived(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Property: a decision with no legacy route contributes no side, and a legacy route's pair is derived only while the registry holds it.

    Class: a `lag_measurement` selection beside a legacy donor selection, with the donor's pair registered and then not.
    Why it is required: the side record refuses an override for a pair nobody registered, so deriving one for an
    unregistered pair would refuse every run at its end-of-run step.
    What kills it: deriving a pair for every named decision, or deriving without asking the registry.
    Second correct implementation: filtering the derived map by the registry after building it; the same result.
    """
    extra = (
        '\n[timeseries_synthesis.donor]\nroute = "legacy_two_search"\n'
        '\n[timeseries_synthesis.lag_measurement]\nroute = "instantaneous_peak"\n'
    )
    configuration = _load_with(tmp_path, extra)

    _registry_holding_pairs(monkeypatch, "timeseries-synthesis.legacy_two_search")
    assert configuration.side_selection().per_pair == {"timeseries-synthesis.legacy_two_search": pairs.PRE_REFACTOR}

    _registry_holding_pairs(monkeypatch)
    assert configuration.side_selection().per_pair == {}


@pytest.mark.parametrize("route", ["legacy_two_search", "one_event_both_drivers"])
def test_a_pre_refactor_pairs_entry_for_a_timeseries_synthesis_decision_pair_is_refused_naming_both_fields(
    tmp_path: Path, route: str
) -> None:
    """Property: `[pre_refactor_pairs]` naming a pair the donor decision's route decides is refused, whichever route is selected, naming both fields.

    Class: the legacy route and another route of the decision, each beside an entry for the pair.
    Why it is required: the pair's side would be stated twice, and which statement a run used would depend on the
    order they were read.
    What kills it: refusing only when the entry disagrees with the derived side, refusing only for the legacy route,
    or naming one of the two fields.
    Second correct implementation: the refusal raised by the loader rather than at construction; the same message.
    """
    pair = "timeseries-synthesis.legacy_two_search"
    extra = f'\n[timeseries_synthesis.donor]\nroute = "{route}"\n\n[pre_refactor_pairs]\n"{pair}" = "current"\n'

    message = _refused_with(tmp_path, extra)

    assert f"pre_refactor_pairs.{pair}" in message
    assert "timeseries_synthesis.donor.route" in message


def test_a_pre_refactor_pairs_entry_is_admitted_when_the_decision_is_not_named_in_the_table(tmp_path: Path) -> None:
    """Property: the duplicate is refused only when the table states the pair's decision; an absent decision leaves the entry the pair's one statement.

    Class: a table naming an unrelated decision beside an entry for the donor pair.
    Why it is required: refusing every entry for these pairs would make the operator's override unusable in a run
    that selects no donor route.
    What kills it: refusing on the pair's identity alone.
    Second correct implementation: the check made against the derived map; the same outcome.
    """
    pair = "timeseries-synthesis.legacy_two_search"
    extra = (
        f'\n[timeseries_synthesis.lag_truncation]\nroute = "none"\n\n[pre_refactor_pairs]\n"{pair}" = "pre_refactor"\n'
    )

    configuration = _load_with(tmp_path, extra)

    assert dict(configuration.pre_refactor_pairs) == {pair: "pre_refactor"}


def test_the_timeseries_synthesis_settings_round_trip_and_are_validated(tmp_path: Path) -> None:
    """The three row settings load from the table, write back to the record, and refuse a bad value."""
    bad = '\n[timeseries_synthesis]\ndiagnostic_record = 1\n\n[timeseries_synthesis.donor]\nroute = "one_event_both_drivers"\n'
    message = _refused_with(tmp_path, bad)
    assert "diagnostic_record" in message
    extra = (
        '\n[timeseries_synthesis]\ndiagnostic_record = true\nvertical_datum = "NAVD88"\ntidal_epoch = "1983-2001"\n'
        '\n[timeseries_synthesis.donor]\nroute = "one_event_both_drivers"\n'
    )
    configuration = _load_with(tmp_path, extra)
    table = configuration.timeseries_synthesis
    assert table is not None
    assert table.diagnostic_record is True and table.vertical_datum == "NAVD88" and table.tidal_epoch == "1983-2001"
    document = configuration.compute_system_tables().to_document()["timeseries_synthesis"]
    assert document["diagnostic_record"] is True
    assert document["vertical_datum"] == "NAVD88" and document["tidal_epoch"] == "1983-2001"


@pytest.mark.parametrize(
    ("extra", "needle"),
    [
        pytest.param('\n[timeseries_synthesis.weather]\nroute = "x"\n', "weather", id="unnamed-decision"),
        pytest.param("\n[timeseries_synthesis.donor]\n", "timeseries_synthesis.donor.route", id="missing-route"),
        pytest.param(
            '\n[timeseries_synthesis.donor]\nroute = "x"\nweight = 1\n', "weight", id="unnamed-key-in-decision"
        ),
        pytest.param(
            '\n[timeseries_synthesis.donor]\nroute = ""\n', "timeseries_synthesis.donor.route", id="blank-route"
        ),
        pytest.param(
            '\n[timeseries_synthesis.donor]\nroute = "x"\n\n[timeseries_synthesis.donor.parameters.nested.deeper]\nb = 1\n',
            "timeseries_synthesis.donor.parameters.nested.deeper",
            id="table-nested-in-parameter-table",
        ),
        pytest.param(
            '\n[timeseries_synthesis.donor]\nroute = "x"\n\n[timeseries_synthesis.donor.parameters]\nlimit = nan\n',
            "timeseries_synthesis.donor.parameters.limit",
            id="non-finite-parameter",
        ),
        pytest.param(
            "\n[timeseries_synthesis.lag_supply]\n", "timeseries_synthesis.lag_supply.methods", id="missing-methods"
        ),
        pytest.param(
            "\n[timeseries_synthesis.lag_supply]\nmethods = []\n",
            "timeseries_synthesis.lag_supply.methods",
            id="empty-methods",
        ),
        pytest.param(
            '\n[timeseries_synthesis.lag_supply]\nmethods = ["configured_lag", "configured_lag"]\n',
            "each method appears once",
            id="repeated-method",
        ),
        pytest.param(
            '\n[timeseries_synthesis.lag_supply]\nmethods = ["configured_lag", 3]\n',
            "entry 1",
            id="non-text-method",
        ),
    ],
)
def test_a_malformed_timeseries_synthesis_table_is_refused_naming_the_field_and_the_file(
    tmp_path: Path, extra: str, needle: str
) -> None:
    """Property: each defect of the table is refused at load, and the refusal names the field and the file read.

    Class: a decision outside the closed set, a missing route, a key the decision does not name, a blank route, a
    nested or non-finite parameter, and a method list that is absent, empty, repeating or holds a non-name.
    Why it is required: the operator repairs a file they cannot see from inside the toolkit, so a refusal that
    names no field or no file leaves them guessing, and an admitted defect reaches the run as a selection nobody meant.
    What kills it: reading the table with `get` and no closed key set, defaulting the route, or storing a method
    list as given.
    Second correct implementation: validation in the loader rather than the value types; the same refusals.
    """
    message = _refused_with(tmp_path, extra)

    assert needle in message
    assert str(tmp_path / "run_configuration.toml") in message


def test_a_hand_built_timeseries_synthesis_table_is_validated_and_held_read_only() -> None:
    """Property: constructing the table or an entry directly refuses what the loader refuses, and the parameters cannot be mutated.

    Class: a decision named twice, an entry of another kind, a decision outside the closed set and a list parameter.
    Why it is required: a hand-built configuration must not hold a selection the loader would refuse, and a mutable
    parameter table would let a validated value change after the run was prepared.
    What kills it: validating only inside the loader, or keeping the caller's dict.
    Second correct implementation: validation in a factory every caller uses; the same refusals.
    """
    entry = TimeseriesSynthesisDecisionConfiguration("donor", "legacy_two_search", {"years": [2010, 2011]})

    assert entry.parameters["years"] == (2010, 2011)
    with pytest.raises(TypeError):
        entry.parameters["years"] = ()  # type: ignore[index]
    with pytest.raises(MainConfigurationError, match="stated twice"):
        TimeseriesSynthesisConfiguration(decisions=(entry, entry))
    with pytest.raises(MainConfigurationError, match="TimeseriesSynthesisDecisionConfiguration"):
        TimeseriesSynthesisConfiguration(decisions=({"route": "x"},))  # type: ignore[arg-type]
    with pytest.raises(MainConfigurationError, match="timeseries_synthesis decision"):
        TimeseriesSynthesisDecisionConfiguration("weather", "x")
    with pytest.raises(MainConfigurationError, match="timeseries_synthesis"):
        dataclasses.replace(
            MainConfiguration.load.__func__.__globals__["MainConfiguration"](  # type: ignore[attr-defined]
                rule=MAIN_CONFIGURATION_RULE,
                estate_root="/estate",
                bindings="b.toml",
                project="somewhere.river",
                mode="local",
                seed=1,
                marginal_distribution_fitting=_MARGINAL_DISTRIBUTION_FITTING_VALUE,
                event_occurrence_modelling=_EVENT_OCCURRENCE_MODELLING_VALUE,
                local=LocalConfiguration(cores=1),
            ),
            timeseries_synthesis={"donor": "x"},
        )


_EFA_TABLE: dict[str, object] = {
    "members": {"rain": True},
    "methods": {"rain": {"24h": ["annual_maxima"]}},
    "plotting_convention": [0.44, 0.44],
    "min_valid_replicate_share": 0.75,
}


def test_a_table_without_the_new_fields_reads_them_as_absent_with_every_interval_form() -> None:
    """Property: omitted interval and legacy fields stay absent, and `interval_forms` takes every registered form.

    Class: a table stating none of the five new keys.
    Why it is required: a current-side run may omit the legacy arguments, and inventing a default for one would
    put a value nobody chose in front of the legacy body.
    What kills it: defaulting a legacy field or a target list, or defaulting `interval_forms` to the empty set.
    Second correct implementation: the fields held in a sub-record that is itself absent.
    """
    table = _event_frequency_assessment_value(_EFA_TABLE)

    assert table.target_return_periods is None
    assert table.interval_forms == INTERVAL_FORM_NAMES
    assert table.pre_refactor_duplicate_values_max_return is None
    assert table.pre_refactor_interval_alpha is None
    assert table.pre_refactor_bootstrap_samples is None
    document = table.to_document()
    assert document["target_return_periods"] is None
    assert document["interval_forms"] == list(INTERVAL_FORM_NAMES)


def test_stated_interval_and_legacy_fields_are_read_and_recorded_in_the_run_start_document() -> None:
    """Property: each stated value survives the read as its own kind and reaches the run-start document.

    Class: a table stating every new key, with whole-number targets mixed with a fractional one.
    Why it is required: the row reads these values from the configuration and the run-start record is what a
    later reader trusts for the choice the run made.
    What kills it: dropping a key on the read, reordering the forms, or omitting a key from `to_document`.
    Second correct implementation: the same keys carried through a mapping and read by name.
    """
    table = _event_frequency_assessment_value(
        {
            **_EFA_TABLE,
            "target_return_periods": [2, 10.5, 100],
            "interval_forms": ["target_return_level"],
            "pre_refactor_duplicate_values_max_return": True,
            "pre_refactor_interval_alpha": 0.05,
            "pre_refactor_bootstrap_samples": 500,
        }
    )

    assert table.target_return_periods == (2.0, 10.5, 100.0)
    assert table.interval_forms == ("target_return_level",)
    assert table.pre_refactor_duplicate_values_max_return is True
    assert table.pre_refactor_interval_alpha == 0.05
    assert table.pre_refactor_bootstrap_samples == 500
    document = table.to_document()
    assert document["target_return_periods"] == [2.0, 10.5, 100.0]
    assert document["interval_forms"] == ["target_return_level"]
    assert document["pre_refactor_duplicate_values_max_return"] is True
    assert document["pre_refactor_interval_alpha"] == 0.05
    assert document["pre_refactor_bootstrap_samples"] == 500


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("target_return_periods", 10),
        ("target_return_periods", "10"),
        ("target_return_periods", [10, 0]),
        ("target_return_periods", [10, -2.0]),
        ("target_return_periods", [True]),
        ("target_return_periods", ["10"]),
        ("target_return_periods", [float("inf")]),
        ("target_return_periods", [float("nan")]),
        ("interval_forms", "target_return_level"),
        ("interval_forms", ["no_such_form"]),
        ("interval_forms", [3]),
        ("interval_forms", ["target_return_level", "target_return_level"]),
        ("pre_refactor_duplicate_values_max_return", 1),
        ("pre_refactor_duplicate_values_max_return", "true"),
        ("pre_refactor_interval_alpha", 0),
        ("pre_refactor_interval_alpha", 1),
        ("pre_refactor_interval_alpha", 1.5),
        ("pre_refactor_interval_alpha", True),
        ("pre_refactor_interval_alpha", "0.05"),
        ("pre_refactor_bootstrap_samples", 0),
        ("pre_refactor_bootstrap_samples", 2.5),
        ("pre_refactor_bootstrap_samples", True),
    ],
)
def test_a_malformed_interval_or_legacy_field_is_refused_naming_it(key: str, value: object) -> None:
    """Property: each new field refuses a value outside its form, and the refusal names the field.

    Class: for every new key, a value of the wrong kind or outside its range, including a boolean where a
    number or integer is expected and a repeated or unregistered interval form.
    Why it is required: the operator repairs a long configuration by the field name, and a boolean is an
    integer in Python, so a bare numeric test would admit `true` as a period, an alpha or a sample count.
    What kills it: skipping the boolean test, accepting a bound as inclusive, or leaving a repeated form unread.
    Second correct implementation: a per-field schema table checked on read; the same refusals result.
    """
    with pytest.raises(MainConfigurationError) as raised:
        _event_frequency_assessment_value({**_EFA_TABLE, key: value})

    assert f"event_frequency_assessment.{key}" in str(raised.value)
