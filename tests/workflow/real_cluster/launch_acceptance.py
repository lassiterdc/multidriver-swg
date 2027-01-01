"""Start one acceptance run with the command and wait until it has ended.

    python tests/workflow/real_cluster/launch_acceptance.py CONFIG [--resume]

The run is started exactly as a user starts it, `python -m multidriver_swg.workflow CONFIG`, in this process's
environment. A `local` run has ended when the command returns. A cluster run has only been submitted then, so
`status` is asked until it names a condition the attempt cannot leave.

The run output must be empty, so that no value of an earlier run can stand in for one of this run; `--resume`
starts again on an output that holds a run, which is how a run stopped at a judgement is continued.

The exit status is 0 when the command completed a `local` run, or the attempt ended as `completed` or
`ended at a judgement`, and 1 otherwise. Which of the two a run reached, and whether its values agree with another
run's, is for `compare_modes.py` to say.
"""

from __future__ import annotations

import argparse
import subprocess
import sys
import time
from collections.abc import Sequence
from pathlib import Path

from multidriver_swg.run_configuration.main_configuration import MainConfiguration
from multidriver_swg.workflow.cli import EXIT_COMPLETED, EXIT_SUBMITTED
from multidriver_swg.workflow.condition import COMPLETED, FAILED, JUDGEMENT, STOPPED
from multidriver_swg.workflow.modes import run_output_directory

COMMAND = (sys.executable, "-m", "multidriver_swg.workflow")

ENDED = (COMPLETED, JUDGEMENT, STOPPED, FAILED)


def launch(configuration_path: Path, *, resume: bool, poll_seconds: float, wait_seconds: float) -> int:
    """Start the run of `configuration_path`, wait for its end and return 0 when it ended without a failure."""
    run_output = run_output_directory(MainConfiguration.load(configuration_path))
    if not resume and run_output.is_dir() and any(run_output.iterdir()):
        print(f"refused: the run output {run_output} is not empty", file=sys.stderr)
        return 1
    started = subprocess.run([*COMMAND, str(configuration_path)], check=False).returncode
    if started == EXIT_COMPLETED:
        return 0
    if started != EXIT_SUBMITTED:
        print(f"the command exited {started}", file=sys.stderr)
        return 1

    deadline = time.monotonic() + wait_seconds
    while True:
        status = subprocess.run(
            [*COMMAND, "status", str(configuration_path)], capture_output=True, text=True, check=False
        )
        condition = next(iter(status.stdout.splitlines()), "")
        # `unknown` is not an end: a failed scheduler query answers it, and the next one may succeed.
        if condition in ENDED:
            print(status.stdout, end="")
            return 0 if condition in (COMPLETED, JUDGEMENT) else 1
        if time.monotonic() >= deadline:
            print(status.stdout, end="")
            print(status.stderr, end="", file=sys.stderr)
            print(f"the run had not ended after {wait_seconds:g} seconds; it has not been stopped", file=sys.stderr)
            return 1
        time.sleep(poll_seconds)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("configuration", type=Path, metavar="CONFIG")
    parser.add_argument("--resume", action="store_true", help="start again on a run output that holds a run")
    parser.add_argument("--poll-seconds", type=float, default=60.0, help="seconds between two status queries")
    parser.add_argument("--wait-seconds", type=float, default=86400.0, help="how long to wait for a cluster run")
    arguments = parser.parse_args(argv)
    return launch(
        arguments.configuration,
        resume=arguments.resume,
        poll_seconds=arguments.poll_seconds,
        wait_seconds=arguments.wait_seconds,
    )


if __name__ == "__main__":
    sys.exit(main())
