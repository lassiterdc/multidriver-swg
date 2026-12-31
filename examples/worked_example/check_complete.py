#!/usr/bin/env python3
"""Check that a prepared worked-example destination completed and did not rebuild on a second start.

    python examples/worked_example/check_complete.py {destination}

The destination is the directory `setup.py` prepared.  The check reads the run's end-of-run record, confirms that the
record names every row of the toolkit's graph and that no row ran the stub body, confirms that the design-storm catalog
holds a delivered event for each of its targets, then starts the same configuration a second time and confirms that the second start ran no computing row.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Final

_CLONE_SOURCE = Path(__file__).resolve().parents[2] / "src"
if str(_CLONE_SOURCE) not in sys.path:
    sys.path.insert(0, str(_CLONE_SOURCE))

from multidriver_swg.boundary_condition_output.tables import read_table  # noqa: E402
from multidriver_swg.monte_carlo_design_storms.catalog_contract import TARGETS_TABLE  # noqa: E402
from multidriver_swg.workflow.graph import GRAPH  # noqa: E402

END_OF_RUN_RECORD: Final = Path("end_of_run") / "record" / "provenance.json"
IDENTITY_FILE: Final = "implementation_identity.json"
CATALOG: Final = Path("boundary_condition_output_design") / "design_storm_catalog.nc"
STUB_IMPLEMENTATION: Final = "stub"
REQUIRED_ROWS: Final = tuple(rule.name for rule in GRAPH)


class CompletionError(Exception):
    """A run output that does not show the complete worked example."""


def _provenance(run_output: Path) -> dict[str, object]:
    path = run_output / END_OF_RUN_RECORD
    if not path.is_file():
        raise CompletionError(f"the run output {run_output} holds no end-of-run record at {path}")
    document = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(document, dict):
        raise CompletionError(f"the end-of-run record {path} is not one JSON object")
    return document


def _check_record(run_output: Path) -> None:
    provenance = _provenance(run_output)
    identities = provenance.get("rule_identities")
    if not isinstance(identities, dict):
        raise CompletionError("the end-of-run record carries no rule_identities table")
    missing = sorted(set(REQUIRED_ROWS) - set(identities))
    if missing:
        raise CompletionError(f"the end-of-run record names no identity for row(s) {missing}")
    stubbed = sorted(
        row
        for row, entry in identities.items()
        if isinstance(entry, dict) and entry.get("implementation") == STUB_IMPLEMENTATION
    )
    if stubbed:
        raise CompletionError(f"the end-of-run record names stub implementation(s) for row(s) {stubbed}")


def _check_catalog(run_output: Path) -> None:
    path = run_output / CATALOG
    if not path.is_file():
        raise CompletionError(f"the run output {run_output} holds no design-storm catalog at {path}")
    targets = read_table(path, TARGETS_TABLE)
    if targets.empty:
        raise CompletionError(f"the design-storm catalog {path} holds no target")
    undelivered = sorted(targets.loc[~(targets["delivered"] >= 1), "target_id"])
    if undelivered:
        raise CompletionError(f"the design-storm catalog holds no delivered event for target(s) {undelivered}")


def _second_start(destination: Path) -> None:
    clone = Path(__file__).resolve().parents[2]
    environment = dict(os.environ)
    source = str(clone / "src")
    environment["PYTHONPATH"] = (
        source if not environment.get("PYTHONPATH") else source + os.pathsep + environment["PYTHONPATH"]
    )
    completed = subprocess.run(
        [sys.executable, "-m", "multidriver_swg.workflow", str(destination / "config" / "run.toml")],
        cwd=clone,
        env=environment,
        capture_output=True,
        text=True,
        check=False,
    )
    if completed.returncode != 0:
        raise CompletionError(
            f"the second start exited {completed.returncode}:\n{completed.stdout[-2000:]}\n{completed.stderr[-2000:]}"
        )


def _row_writes(run_output: Path) -> dict[str, int]:
    """When each row last wrote the identity it leaves beside its outputs, in nanoseconds."""
    return {row: (run_output / row / IDENTITY_FILE).stat().st_mtime_ns for row in REQUIRED_ROWS}


def check(destination: Path) -> None:
    run_output = Path(destination) / "run"
    _check_record(run_output)
    _check_catalog(run_output)
    before = _row_writes(run_output)
    _second_start(Path(destination))
    after = _row_writes(run_output)
    rebuilt = sorted(row for row, written in after.items() if written != before.get(row))
    if rebuilt:
        raise CompletionError(f"the second start ran computing row(s) {rebuilt}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("destination", type=Path, help="the directory setup.py prepared")
    arguments = parser.parse_args(argv)
    try:
        check(arguments.destination)
    except (CompletionError, OSError, json.JSONDecodeError) as error:
        print(f"incomplete: {error}", file=sys.stderr)
        return 1
    print(f"complete: {arguments.destination}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
