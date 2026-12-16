"""The publication gate: the check table, the no-clobber commit, the staging name and the lock.

Class: NEW CAPABILITY. `gate` does not exist on the pre-change tree, so a pre-change run is a collection error; each test
instead names the plausible wrong implementation it is red under.

The checks the gate runs are the package's own (`counts:check_counts` and the others); the table each test points the
gate at is a file written under `tmp_path`, so a refusal names the gate's behaviour and not another check's.
"""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from multidriver_swg.boundary_condition_output import gate
from multidriver_swg.boundary_condition_output.container import NetCDF4Container
from multidriver_swg.boundary_condition_output.counts import CountRefusal
from multidriver_swg.boundary_condition_output.gate import (
    CheckTableError,
    DestinationRefusal,
    LockRefusal,
    load_check_table,
    publish,
)
from multidriver_swg.boundary_condition_output.identity import IdentityRefusal, identify
from multidriver_swg.boundary_condition_output.reconciliation import registered_pair_names
from multidriver_swg.boundary_condition_output.writer import GateInputs, Publication, PublicationRefusal
from multidriver_swg.boundary_condition_output.year_count import YearCountRefusal

CONTAINER = NetCDF4Container()
INPUTS = GateInputs(
    occurrence_record={"n_synthetic_years": 1},
    route_side="current",
    reconciliation_tolerances={pair: {"rtol": 0.0, "atol": 1e-6} for pair in registered_pair_names()},
)
SLOTS = [("rain", 0, 1), ("rain", 0, 2), ("surge", 0, 1)]
COUNT = "multidriver_swg.boundary_condition_output.counts:check_counts"
YEAR_COUNT = "multidriver_swg.boundary_condition_output.year_count:check_year_count"


def keys(rows: list[tuple[str, int, int]]) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "event_type": pd.Series([row[0] for row in rows], dtype=object),
            "year": np.array([row[1] for row in rows], dtype="int64"),
            "event_number": np.array([row[2] for row in rows], dtype="int64"),
        }
    )


def build(slots: list[tuple[str, int, int]] | None = SLOTS, **attrs: object) -> Publication:
    """A generated-series publication whose series, statistics table and slot table fill the same slots.

    The series holds hourly rain intensity and surge (metres) per event, and the statistics table states the depth and
    the peak (feet) those recompute to, so the reconciliation agrees.
    """
    frame = keys(SLOTS)
    rain = np.array([[1.0, 1.0], [2.0, 0.0], [0.0, 3.0]])
    surge = np.array([[0.3048, 0.0], [0.6096, 0.1], [0.9144, 0.2]])
    dataset = xr.Dataset(
        {
            "depth": (("event",), np.arange(len(SLOTS), dtype="float64")),
            "rain_intensity": (("event", "timestep"), rain),
            "surge": (("event", "timestep"), surge),
        },
        coords={
            **{column: ("event", frame[column].to_numpy()) for column in frame.columns},
            "timestep": pd.date_range("2025-09-01", periods=rain.shape[1], freq="1h"),
        },
        attrs=attrs,
    )
    statistics = frame.assign(depth=1.0, precip_depth_mm=rain.sum(axis=1), surge_peak_ft=surge.max(axis=1) / 0.3048)
    tables: dict[str, pd.DataFrame] = {"statistics": statistics}
    if slots is not None:
        tables["slots"] = keys(slots)
    return Publication(dataset, tables, kind="generated_series", inputs=INPUTS)


def point_gate_at(monkeypatch: pytest.MonkeyPatch, directory: Path, text: str) -> Path:
    """Write `text` as a check table under `directory` and make the gate read it."""
    table = directory / "checks.toml"
    table.write_text(text, encoding="utf-8")
    monkeypatch.setattr(gate, "CHECKS_PATH", table)
    return table


COUNT_TABLE = f'[kinds.generated_series]\nrequired = ["count"]\n\n[checks.count]\nfunction = "{COUNT}"\n'


@pytest.fixture
def count_only(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """An empty destination directory, with the gate pointed at a table (kept apart) requiring the count check."""
    tables = tmp_path / "tables"
    tables.mkdir()
    point_gate_at(monkeypatch, tables, COUNT_TABLE)
    out = tmp_path / "out"
    out.mkdir()
    return out


def listing(directory: Path) -> list[str]:
    return sorted(path.name for path in directory.iterdir())


# --- the check table -------------------------------------------------------------------------------------------------


def test_the_shipped_table_requires_every_landed_check_of_a_generated_series() -> None:
    """The shipped `checks.toml` loads, and a generated series requires each landed check, the reconciliation included.

    Killed by: a table whose generated_series row omits a landed check, so a publication skips it.
    """
    table = load_check_table()

    assert table.required["generated_series"] == ("count", "year_count", "reconciliation", "identity", "attributes")
    assert all(callable(table.functions[name]) for name in table.required["generated_series"])


def test_table_refuses_a_required_name_with_no_row_before_any_check_runs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A kind requiring `count` whose `[checks.count]` row is deleted is refused before any check runs.

    The publication has no slots group, so the count check would refuse it: the refusal being the table's proves the
    order. Killed by: skipping a required name that has no row, so the smaller check set silently runs.
    """
    point_gate_at(
        monkeypatch,
        tmp_path,
        f'[kinds.generated_series]\nrequired = ["count", "year_count"]\n\n[checks.year_count]\nfunction = "{YEAR_COUNT}"\n',
    )
    destination = tmp_path / "series.nc"

    with pytest.raises(CheckTableError, match=r"count.*no \[checks\] row"):
        publish(build(slots=None), destination, CONTAINER)

    assert listing(tmp_path) == ["checks.toml"]


def test_table_refuses_a_kind_the_artifact_table_does_not_declare(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A kind outside `artifact_table.toml` is refused naming it.

    Killed by: accepting any text as a kind, so a misspelt kind is never required to check anything.
    """
    point_gate_at(monkeypatch, tmp_path, COUNT_TABLE.replace("generated_series", "generated_serie"))

    with pytest.raises(CheckTableError, match="generated_serie"):
        publish(build(), tmp_path / "series.nc", CONTAINER)

    assert listing(tmp_path) == ["checks.toml"]


@pytest.mark.parametrize("spec", ["multidriver_swg.no_such_module:check", f"{COUNT.split(':')[0]}:no_such_check"])
def test_table_refuses_a_function_that_does_not_import_before_any_check_runs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, spec: str
) -> None:
    """A check whose function names a missing module or attribute is refused naming the check.

    The publication would fail the count check; the table's refusal arriving first proves the functions are resolved
    before any runs. Killed by: resolving the function lazily, at the call.
    """
    point_gate_at(
        monkeypatch,
        tmp_path,
        f'[kinds.generated_series]\nrequired = ["count", "broken"]\n\n[checks.count]\nfunction = "{COUNT}"\n\n'
        f'[checks.broken]\nfunction = "{spec}"\n',
    )

    with pytest.raises(CheckTableError, match="broken.*does not import"):
        publish(build(slots=None), tmp_path / "series.nc", CONTAINER)


def test_table_refuses_a_row_no_kind_requires(tmp_path: Path) -> None:
    """A `[checks]` row that no kind requires is refused, so a check is never declared and then not run.

    Killed by: a loader that reads only the rows the kinds name.
    """
    table = tmp_path / "checks.toml"
    table.write_text(COUNT_TABLE + f'\n[checks.orphan]\nfunction = "{YEAR_COUNT}"\n', encoding="utf-8")

    with pytest.raises(CheckTableError, match="orphan"):
        load_check_table(table)


def test_table_without_the_publications_kind_refuses_it_and_writes_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A table declaring a valid kind other than the publication's gives it no required set, and it is refused.

    Killed by: treating a kind with no row as having no required checks, which publishes with none run.
    """
    point_gate_at(monkeypatch, tmp_path, COUNT_TABLE.replace("generated_series", "statistics_table"))

    with pytest.raises(CheckTableError, match="no required checks for the kind 'generated_series'"):
        publish(build(), tmp_path / "series.nc", CONTAINER)

    assert listing(tmp_path) == ["checks.toml"]


# --- an existing destination -----------------------------------------------------------------------------------------


def test_existing_destination_is_refused_and_left_byte_identical(count_only: Path) -> None:
    """A destination that exists is refused with its bytes unchanged and nothing else left beside it.

    Killed by: overwriting (the legacy write), or removing the destination along with the staging name.
    """
    destination = count_only / "series.nc"
    destination.write_bytes(b"another publisher's bytes")

    with pytest.raises(DestinationRefusal, match="exists"):
        publish(build(), destination, CONTAINER)

    assert destination.read_bytes() == b"another publisher's bytes"
    assert listing(count_only) == ["series.nc"]


def test_existing_destination_store_directory_is_refused_and_left_intact(count_only: Path) -> None:
    """A destination that is a directory (a store) is refused and its content is untouched.

    Killed by: a `rmtree` of the target, or a test of existence that is true of files only.
    """
    destination = count_only / "series.zarr"
    destination.mkdir()
    (destination / "marker").write_bytes(b"keep")

    with pytest.raises(DestinationRefusal):
        publish(build(), destination, CONTAINER)

    assert (destination / "marker").read_bytes() == b"keep"
    assert listing(count_only) == ["series.zarr"]


# --- the staging name ------------------------------------------------------------------------------------------------


def test_a_failing_check_leaves_nothing_in_the_destination_directory(count_only: Path) -> None:
    """A check that raises leaves neither the destination, a staging name nor a lock.

    Killed by: running the checks after the write, so a refusal leaves the staged file.
    """
    with pytest.raises(CountRefusal):
        publish(build(slots=None), count_only / "series.nc", CONTAINER)

    assert listing(count_only) == []


def test_staging_is_a_private_sibling_name_and_is_removed_when_the_write_fails(
    count_only: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The write goes to `{destination}.staging-{uuid}` beside the destination, a new name per call, and a failed write
    removes it.

    Killed by: writing straight to the destination (a crash leaves a partial file at the final path), one shared staging
    name two publishers collide on, and a staging name left behind by a failed write.
    """
    destination = count_only / "series.nc"
    seen: list[Path] = []
    real_write = gate.write_file

    def failing_write(publication: Publication, path: Path, container: NetCDF4Container) -> None:
        real_write(publication, path, container)
        seen.append(path)
        raise OSError("disk full")

    monkeypatch.setattr(gate, "write_file", failing_write)
    for _ in range(2):
        with pytest.raises(OSError, match="disk full"):
            publish(build(), destination, CONTAINER)

    first, second = seen
    assert first.parent == destination.parent
    assert first.name.startswith("series.nc.staging-")
    assert first != second
    assert listing(count_only) == []


# --- the late writer, the lock and the single commit -----------------------------------------------------------------


def test_late_writer_file_created_after_the_checks_is_refused_at_the_commit(
    count_only: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A destination another publisher creates after this publisher's checks pass is refused at the commit.

    The other publisher's bytes are unchanged and only this publisher's staging name and lock are removed.

    Killed by: checking for the destination only before the checks (check-then-act), and a rename that clobbers.
    """
    destination = count_only / "series.nc"
    real_write = gate.write_file

    def write_then_compete(publication: Publication, path: Path, container: NetCDF4Container) -> None:
        real_write(publication, path, container)
        destination.write_bytes(b"the late writer")

    monkeypatch.setattr(gate, "write_file", write_then_compete)
    with pytest.raises(DestinationRefusal, match="exists"):
        publish(build(), destination, CONTAINER)

    assert destination.read_bytes() == b"the late writer"
    assert listing(count_only) == ["series.nc"]


def test_late_writer_directory_created_after_the_checks_is_refused_and_kept(
    count_only: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A late writer's empty directory at the destination is refused and kept, not replaced by the rename.

    Killed by: relying on `os.rename` to fail, which replaces an empty directory.
    """
    destination = count_only / "series.zarr"
    real_write = gate.write_file

    def write_then_compete(publication: Publication, path: Path, container: NetCDF4Container) -> None:
        real_write(publication, path, container)
        destination.mkdir()

    monkeypatch.setattr(gate, "write_file", write_then_compete)
    with pytest.raises(DestinationRefusal):
        publish(build(), destination, CONTAINER)

    assert destination.is_dir()
    assert listing(count_only) == ["series.zarr"]


def test_lock_left_in_place_is_refused_naming_its_path_and_is_not_removed(count_only: Path) -> None:
    """A lock file left at `{destination}.lock` is refused naming its path; the lock stays and nothing is written.

    Killed by: ignoring the lock, and a refusal that deletes a lock this publisher did not create.
    """
    lock = count_only / "series.nc.lock"
    lock.write_bytes(b"")

    with pytest.raises(LockRefusal) as refusal:
        publish(build(), count_only / "series.nc", CONTAINER)

    assert str(lock) in str(refusal.value)
    assert listing(count_only) == ["series.nc.lock"]


def test_lock_taken_after_the_checks_is_refused_and_left_for_its_owner(
    count_only: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A lock another publisher takes between this publisher's checks and its commit is refused, and stays.

    Killed by: creating the lock without `O_EXCL`, which takes a lock another publisher already holds.
    """
    lock = count_only / "series.nc.lock"
    real_write = gate.write_file

    def write_then_lock(publication: Publication, path: Path, container: NetCDF4Container) -> None:
        real_write(publication, path, container)
        lock.write_bytes(b"")

    monkeypatch.setattr(gate, "write_file", write_then_lock)
    with pytest.raises(LockRefusal, match=r"series\.nc\.lock"):
        publish(build(), count_only / "series.nc", CONTAINER)

    assert listing(count_only) == ["series.nc.lock"]


def test_commits_once_and_releases_the_lock(count_only: Path) -> None:
    """Control: with no competing publisher the publication commits once and leaves only the destination.

    A second publish to the same destination is then refused with the first publication's bytes unchanged.

    Killed by: a gate that refuses every publication, a lock never released and a second commit that clobbers.
    """
    destination = count_only / "series.nc"
    publish(build(), destination, CONTAINER)

    assert listing(count_only) == ["series.nc"]
    with xr.open_dataset(destination, engine="netcdf4") as root:
        assert root["event_number"].to_numpy().tolist() == [1, 2, 1]
    committed = destination.read_bytes()

    with pytest.raises(DestinationRefusal):
        publish(build(), destination, CONTAINER)

    assert destination.read_bytes() == committed
    assert listing(count_only) == ["series.nc"]


# --- the shipped table, end to end -----------------------------------------------------------------------------------


def registered(**overrides: object) -> Publication:
    """A generated series carrying the minimum attributes, its year count and the identifier of its content."""
    attrs: dict[str, object] = {
        "Conventions": "CF-1.11, ACDD-1.3",
        "title": "t",
        "summary": "s",
        "source": "x",
        "product_version": "1",
        "naming_authority": "a",
        "id_scheme": "multidriver-swg-id:1.0",
        "scenario_id": "s1",
        "n_synthetic_years": np.int64(1),
    }
    attrs.update(overrides)
    pub = build(**attrs)
    dataset = pub.dataset.copy(deep=False)
    dataset.attrs = {**dataset.attrs, "id": identify(pub)}
    return Publication(dataset, pub.tables, kind=pub.kind, inputs=pub.inputs)


def test_shipped_table_publishes_a_publication_that_passes_every_check(tmp_path: Path) -> None:
    """Control: a publication that is counted, year-matched, registered and carries its own identifier publishes.

    Killed by: a shipped table naming a check that refuses valid input, so no generated series can be published.
    """
    destination = tmp_path / "series.nc"

    publish(registered(), destination, CONTAINER)

    assert listing(tmp_path) == ["series.nc"]


@pytest.mark.parametrize(
    ("fault", "refusal"),
    [("year_count", YearCountRefusal), ("identity", IdentityRefusal), ("count", CountRefusal)],
)
def test_shipped_table_refuses_each_check_fault_through_publish_and_writes_nothing(
    tmp_path: Path, fault: str, refusal: type[PublicationRefusal]
) -> None:
    """Each shipped check refuses its own fault through `publish`, and the destination directory stays empty.

    Killed by: a gate that runs only some of the table's checks, or that reaches the commit on a refusal.
    """
    good = registered()
    if fault == "year_count":
        faulty = Publication(
            good.dataset.assign_attrs(n_synthetic_years=np.int64(2)), good.tables, kind=good.kind, inputs=good.inputs
        )
    elif fault == "identity":
        faulty = Publication(
            good.dataset.assign_attrs(id="sha256:" + "0" * 64), good.tables, kind=good.kind, inputs=good.inputs
        )
    else:
        faulty = Publication(
            good.dataset, {"statistics": good.tables["statistics"]}, kind=good.kind, inputs=good.inputs
        )

    with pytest.raises(refusal):
        publish(faulty, tmp_path / "series.nc", CONTAINER)

    assert listing(tmp_path) == []
