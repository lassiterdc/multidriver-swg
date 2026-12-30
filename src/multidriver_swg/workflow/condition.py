"""The condition of the current attempt, read from the attempt's files and from SLURM.

The condition is one word, or the phrase `ended at a judgement`, chosen as the first line of the table below
that holds, read from top to bottom:

1. `unknown` — a scheduler query failed, a job of the attempt's name could not be read, or the submission is
   unanswered: `claims/{n}.submit` says `submitting` and none of a job number or refusal in
   `submission.json`, a job number in `claims/{n}.run` or `attempts/{identity}/jobs/`, or
   `attempts/{identity}/resolved.json` is on record;
2. `running` — the engine job or a row's job of this attempt runs or is ending;
3. `waiting` — no job runs and at least one job of the attempt is queued, or the submit fence has not yet been
   taken;
4. `completed` — no job is left and this attempt's `ended.json` says `completed`;
5. `ended at a judgement` — no job is left and this attempt's `ended.json` says `judgement`;
6. `stopped` — no job is left and `stop` closed the submit fence or left its mark on an attempt whose
   submission is answered or resolved;
7. `failed` — every other case with an answered submission: a refusal, an engine that failed, or no job left
   with nothing saying how the attempt ended.

`completed`, `ended at a judgement`, `stopped` and `failed` allow a new start; `unknown`, `running` and
`waiting` do not. The pure function `condition_of` states the table over values, and `inspect_attempt` reads
the values from the run output and the scheduler and returns them with the live jobs `status` prints. Every
query by the attempt's name leaves each job number it finds in `attempts/{identity}/jobs/`, so a job whose
number was never written can still be found on the next query.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from multidriver_swg.workflow.attempt import (
    FENCE_CLOSED,
    SUBMIT_SUBMITTING,
    AttemptError,
    Claim,
    Job,
    SlurmQueryError,
    attempt_directory,
    current_claim,
    query_attempt_jobs,
    read_ended,
    read_fence,
    read_job_numbers,
    read_submission,
    recorded_job_numbers,
    resolved_path,
    run_fence_path,
    stop_mark_path,
    submit_fence_path,
)

UNKNOWN = "unknown"
RUNNING = "running"
WAITING = "waiting"
COMPLETED = "completed"
JUDGEMENT = "ended at a judgement"
STOPPED = "stopped"
FAILED = "failed"
CONDITIONS = (UNKNOWN, RUNNING, WAITING, COMPLETED, JUDGEMENT, STOPPED, FAILED)


@dataclass(frozen=True)
class ConditionFacts:
    """The facts the table reads: fences, answer, resolution, stop mark, live jobs, ending and query result."""

    submit_fence: str | None = None
    run_fence: str | None = None
    answer: str | None = None
    job_numbers: tuple[str, ...] = ()
    resolved: bool = False
    stop_mark: bool = False
    running_jobs: tuple[str, ...] = ()
    queued_jobs: tuple[str, ...] = ()
    ended: str | None = None
    engine_exit: int | None = None
    query_failed: bool = False


@dataclass(frozen=True)
class AttemptInspection:
    """What one inspection found: the current claim, the facts read, the condition and the live jobs."""

    claim: Claim | None
    facts: ConditionFacts
    condition: str
    jobs: tuple[Job, ...] = ()


def condition_of(facts: ConditionFacts) -> str:
    """Return the first condition of the table that holds for `facts`."""
    if facts.query_failed:
        return UNKNOWN
    unanswered = facts.submit_fence == SUBMIT_SUBMITTING and not (
        facts.answer in ("job", "refused") or facts.job_numbers or facts.resolved
    )
    if unanswered:
        return UNKNOWN
    if facts.running_jobs:
        return RUNNING
    if facts.queued_jobs:
        return WAITING
    if facts.submit_fence is None:
        return WAITING
    succeeded = facts.engine_exit in (None, 0)
    if facts.ended == "completed" and succeeded:
        return COMPLETED
    if facts.ended == "judgement" and succeeded:
        return JUDGEMENT
    answered_or_resolved = facts.answer in ("job", "refused") or facts.resolved or bool(facts.job_numbers)
    if facts.submit_fence == FENCE_CLOSED or (facts.stop_mark and answered_or_resolved):
        return STOPPED
    return FAILED


def inspect_attempt(run_output: str | Path) -> AttemptInspection:
    """Read the current attempt's facts and scheduler jobs and return its condition and live jobs."""
    root = Path(run_output)
    try:
        claim = current_claim(root)
    except AttemptError:
        return AttemptInspection(claim=None, facts=ConditionFacts(query_failed=True), condition=UNKNOWN)
    if claim is None:
        return AttemptInspection(claim=None, facts=ConditionFacts(), condition=FAILED)
    directory = attempt_directory(root, claim.identity)
    submit_fence = read_fence(submit_fence_path(root, claim.number))
    run_fence = read_fence(run_fence_path(root, claim.number))
    submission = read_submission(directory)
    answer = None if submission is None else submission.answer
    live: tuple[Job, ...] = ()
    query_failed = False
    try:
        jobs = query_attempt_jobs(
            claim.identity,
            recorded_job_numbers(root, claim, directory),
            attempt_dir=directory,
            start_time=claim.time,
        )
    except (SlurmQueryError, AttemptError):
        query_failed = True
        jobs = ()
    else:
        live = tuple(job for job in jobs if job.running or job.queued)
    ended = read_ended(directory)
    stop_mark = stop_mark_path(directory).exists()
    resolved = resolved_path(directory).exists()
    numbers: set[str] = set(read_job_numbers(directory))
    if run_fence and run_fence != FENCE_CLOSED:
        numbers.add(run_fence)
    facts = ConditionFacts(
        submit_fence=submit_fence,
        run_fence=run_fence,
        answer=answer,
        job_numbers=tuple(sorted(numbers)),
        resolved=resolved,
        stop_mark=stop_mark,
        running_jobs=tuple(job.job_id for job in live if job.running),
        queued_jobs=tuple(job.job_id for job in live if job.queued),
        ended=None if ended is None else ended.outcome,
        engine_exit=None if ended is None else ended.exit_code,
        query_failed=query_failed,
    )
    return AttemptInspection(
        claim=claim,
        facts=facts,
        condition=condition_of(facts),
        jobs=live,
    )


def condition(run_output: str | Path) -> str:
    """Return the current attempt's condition: the first line of the table that holds."""
    return inspect_attempt(run_output).condition


__all__ = [
    "COMPLETED",
    "CONDITIONS",
    "FAILED",
    "JUDGEMENT",
    "RUNNING",
    "STOPPED",
    "UNKNOWN",
    "WAITING",
    "AttemptInspection",
    "ConditionFacts",
    "condition",
    "condition_of",
    "inspect_attempt",
]
