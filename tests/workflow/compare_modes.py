"""Compare two completed runs by the values of the outputs their rows declare.

    python tests/workflow/compare_modes.py RUN_A RUN_B

`RUN_A` and `RUN_B` are run output directories, usually of one configuration run under two modes. For every row of
the graph, each declared output is read from both: a JSON file as its parsed value and a netCDF file as its
dimensions and datasets, group by group, without CF decoding. Numbers must be equal, with no tolerance; two
missing values (NaN) are equal. Each difference is printed with its path.

Every output either run was to build must be in both runs; only an output neither run targets may be absent from
both. The view directories are compared for presence only (they are HTML pages).

HTML pages, the identity records beside the outputs and the resource-use record are not compared: they state
when, where and by what a value was computed, not the value.

A run is refused when its end-of-run record is missing, names a stub implementation, or belongs to a run that
ended at a judgement. The exit status is 0 when the runs are equal, 1 when they differ and 2 when a run is
refused.
"""

from __future__ import annotations

import argparse
import json
import math
import sys
from collections.abc import Iterator, Sequence
from pathlib import Path

import netCDF4
import numpy as np
import xarray as xr

from multidriver_swg.workflow.attempt import attempt_directory, current_claim, read_ended
from multidriver_swg.workflow.end_of_run import END_OF_RUN_RECORD, RESOURCE_USE_FILE
from multidriver_swg.workflow.exercised_set import PROVENANCE_FILE
from multidriver_swg.workflow.graph import IDENTITY_FILE
from multidriver_swg.workflow.run_graph import run_graph
from multidriver_swg.workflow.run_start import RUN_START_FILE, RunStart, read_run_start

EXIT_EQUAL = 0
EXIT_DIFFERENT = 1
EXIT_REFUSED = 2

# The outputs no comparison reads, by file name; HTML pages are left out by their suffix.
LEFT_OUT = frozenset({IDENTITY_FILE, RESOURCE_USE_FILE})

STUB_IMPLEMENTATION = "stub"


class RefusedRunError(Exception):
    """A run output whose values may not stand for a completed run."""


def completed_run(run: Path) -> RunStart:
    """Return the run-start record of the completed run at `run`, refusing any other run output."""
    record_path = run / END_OF_RUN_RECORD / PROVENANCE_FILE
    if not record_path.is_file():
        raise RefusedRunError(f"{run} holds no end-of-run record at {record_path}")
    record = json.loads(record_path.read_text(encoding="utf-8"))
    identities = record["rule_identities"]
    if identities is None:
        raise RefusedRunError(f"{run}: the end-of-run record names no implementation for any row")
    stubbed = sorted(row for row, entry in identities.items() if entry["implementation"] == STUB_IMPLEMENTATION)
    if stubbed:
        raise RefusedRunError(f"{run}: the end-of-run record names a stub for row(s) {', '.join(stubbed)}")

    run_start = read_run_start(run / RUN_START_FILE)
    # A judgement cuts rows from what the end-of-run step waits for, and leaves the run-start record's targets whole.
    cut = sorted(set(run_start.targets) - set(record["inputs"]["targets"]) - {END_OF_RUN_RECORD})
    claim = current_claim(run)
    ended = None if claim is None else read_ended(attempt_directory(run, claim.identity))
    if cut or (ended is not None and ended.outcome == "judgement"):
        unbuilt = f": it did not build {', '.join(cut)}" if cut else ""
        raise RefusedRunError(f"{run} ended at a judgement{unbuilt}")
    if claim is not None and (ended is None or ended.outcome != "completed"):
        raise RefusedRunError(f"{run}: the current attempt {claim.identity} did not end as completed")
    return run_start


def declared_outputs(run_start: RunStart) -> Iterator[str]:
    """Yield the run-relative path of every output a row of the run's graph declares."""
    for spec in run_graph(run_start):
        for output in spec.outputs:
            yield f"{spec.name}/{output}"


def json_differences(first: object, second: object, path: str) -> Iterator[str]:
    """Yield each difference between two parsed JSON values, with its path."""
    if isinstance(first, dict) and isinstance(second, dict):
        for key in sorted(first.keys() | second.keys()):
            if key not in first or key not in second:
                yield f"{path}.{key}: only in the {'first' if key in first else 'second'} run"
            else:
                yield from json_differences(first[key], second[key], f"{path}.{key}")
    elif isinstance(first, list) and isinstance(second, list):
        if len(first) != len(second):
            yield f"{path}: {len(first)} item(s) != {len(second)} item(s)"
        else:
            for index, (left, right) in enumerate(zip(first, second, strict=True)):
                yield from json_differences(left, right, f"{path}[{index}]")
    elif not _same_scalar(first, second):
        yield f"{path}: {first!r} != {second!r}"


def _same_scalar(first: object, second: object) -> bool:
    # `True == 1` in Python, and a JSON boolean is not a number.
    if isinstance(first, bool) != isinstance(second, bool):
        return False
    if isinstance(first, float) and isinstance(second, float) and math.isnan(first) and math.isnan(second):
        return True
    return first == second


def _groups(path: Path) -> dict[str, dict[str, int]]:
    """Return the dimensions of every group of the netCDF file at `path`, by group path, the root first."""
    found: dict[str, dict[str, int]] = {}

    def walk(group, where: str) -> None:
        found[where] = {name: len(dimension) for name, dimension in group.dimensions.items()}
        for name, child in group.groups.items():
            walk(child, f"{where.rstrip('/')}/{name}")

    with netCDF4.Dataset(path) as root:
        walk(root, "/")
    return found


def netcdf_differences(first: Path, second: Path, label: str) -> Iterator[str]:
    """Yield each difference between two netCDF files: groups, dimensions, attributes and variables."""
    groups = _groups(first)
    other = _groups(second)
    if groups.keys() != other.keys():
        yield f"{label}: groups {sorted(groups)} != {sorted(other)}"
        return
    for group in groups:
        yield from json_differences(groups[group], other[group], f"{label}:{group} dimensions")
        with (
            xr.open_dataset(first, group=group, engine="netcdf4", decode_cf=False) as left,
            xr.open_dataset(second, group=group, engine="netcdf4", decode_cf=False) as right,
        ):
            yield from dataset_differences(left, right, f"{label}:{group}")


def dataset_differences(first: xr.Dataset, second: xr.Dataset, path: str) -> Iterator[str]:
    """Yield each difference between two datasets: attributes and variables."""
    yield from _attribute_differences(first.attrs, second.attrs, f"{path} attributes")
    for name in sorted(map(str, first.variables.keys() | second.variables.keys())):
        where = f"{path} {name}"
        if name not in first.variables or name not in second.variables:
            yield f"{where}: only in the {'first' if name in first.variables else 'second'} run"
            continue
        left, right = first.variables[name], second.variables[name]
        yield from _attribute_differences(left.attrs, right.attrs, f"{where} attributes")
        if left.dims != right.dims or left.shape != right.shape or left.dtype != right.dtype:
            yield f"{where}: {left.dims} {left.shape} {left.dtype} != {right.dims} {right.shape} {right.dtype}"
            continue
        yield from _array_differences(left.values, right.values, where)


def _attribute_differences(first: dict, second: dict, path: str) -> Iterator[str]:
    def plain(attributes: dict) -> dict:
        return {
            str(key): value.tolist() if isinstance(value, np.ndarray | np.generic) else value
            for key, value in attributes.items()
        }

    yield from json_differences(plain(first), plain(second), path)


def _array_differences(first: np.ndarray, second: np.ndarray, path: str) -> Iterator[str]:
    """Yield one line naming how many elements differ and the first of them."""
    unequal = np.asarray(first != second)
    if first.dtype.kind in "fc":
        unequal &= ~(np.isnan(first) & np.isnan(second))
    if not unequal.any():
        return
    index = tuple(int(position) for position in np.argwhere(unequal)[0])
    yield (
        f"{path}{list(index)}: {first[index]!r} != {second[index]!r} "
        f"({int(unequal.sum())} of {unequal.size} element(s) differ)"
    )


def compare(first: Path, second: Path) -> list[str]:
    """Return every difference between the declared outputs of two completed runs; refuse any other run."""
    run_starts = (completed_run(first), completed_run(second))
    targeted = {target for run_start in run_starts for target in run_start.targets} - {END_OF_RUN_RECORD}
    declared = (output for run_start in run_starts for output in declared_outputs(run_start))
    differences: list[str] = []
    for output in dict.fromkeys([*declared, *sorted(targeted)]):
        left, right = first / output, second / output
        if not left.exists() and not right.exists():
            if output in targeted:
                differences.append(f"{output}: in neither run")
        elif not left.exists() or not right.exists():
            differences.append(f"{output}: only in the {'first' if left.exists() else 'second'} run")
        elif left.is_dir() or right.is_dir():
            if left.is_dir() != right.is_dir():
                differences.append(f"{output}: a directory in only the {'first' if left.is_dir() else 'second'} run")
        elif left.name in LEFT_OUT or left.suffix == ".html":
            continue
        elif left.suffix == ".json":
            values = (json.loads(path.read_text(encoding="utf-8")) for path in (left, right))
            differences.extend(json_differences(*values, f"{output}: $"))
        elif left.suffix == ".nc":
            differences.extend(netcdf_differences(left, right, output))
        else:
            raise RefusedRunError(f"no comparison reads the declared output {output}: it is neither JSON nor netCDF")
    return differences


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("first", type=Path, metavar="RUN_A")
    parser.add_argument("second", type=Path, metavar="RUN_B")
    arguments = parser.parse_args(argv)
    try:
        differences = compare(arguments.first, arguments.second)
    except RefusedRunError as refusal:
        print(f"refused: {refusal}", file=sys.stderr)
        return EXIT_REFUSED
    for difference in differences:
        print(difference)
    if differences:
        return EXIT_DIFFERENT
    print(f"equal: {arguments.first} {arguments.second}")
    return EXIT_EQUAL


if __name__ == "__main__":
    sys.exit(main())
