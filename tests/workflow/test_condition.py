"""Check the condition table over every combination of the facts it reads.

The table is a pure function of the facts on record: the submit and run fences, the submission's answer,
the numbers left by queries, resolution, the stop mark, jobs queued or running, the ending record and the
query result. The test walks the whole product and checks that each combination maps to the first line that
holds, and that no unanswered submission ever maps to a condition that admits a new start.
"""

from __future__ import annotations

from itertools import product

from multidriver_swg.workflow.attempt import ADMITS_NEW_START
from multidriver_swg.workflow.condition import (
    COMPLETED,
    FAILED,
    JUDGEMENT,
    RUNNING,
    STOPPED,
    UNKNOWN,
    WAITING,
    ConditionFacts,
    condition_of,
)


def _expected(facts: ConditionFacts) -> str:
    """State the first line of the table that holds, independently of the module's implementation."""
    if facts.query_failed:
        return UNKNOWN
    unanswered = (
        facts.submit_fence == "submitting"
        and facts.answer not in ("job", "refused")
        and not facts.job_numbers
        and not facts.resolved
    )
    if unanswered:
        return UNKNOWN
    if facts.running_jobs:
        return RUNNING
    if facts.queued_jobs:
        return WAITING
    if facts.submit_fence is None:
        return WAITING
    if facts.ended == "completed" and facts.engine_exit in (None, 0):
        return COMPLETED
    if facts.ended == "judgement" and facts.engine_exit in (None, 0):
        return JUDGEMENT
    answered = facts.answer in ("job", "refused") or bool(facts.job_numbers) or facts.resolved
    if facts.submit_fence == "closed" or (facts.stop_mark and answered):
        return STOPPED
    return FAILED


def test_every_combination_of_facts_gives_the_first_line_that_holds() -> None:
    submit_fences = (None, "submitting", "closed")
    answers = (None, "job", "refused", "no_answer")
    number_sets = ((), ("123",))
    booleans = (False, True)
    ended_outcomes = (None, "completed", "judgement", "failed")
    exits = (None, 0, 1)
    for (
        submit_fence,
        answer,
        numbers,
        resolved,
        stop_mark,
        running,
        queued,
        ended,
        exit_code,
        query_failed,
    ) in product(
        submit_fences,
        answers,
        number_sets,
        booleans,  # resolved
        booleans,  # stop mark
        booleans,  # running job
        booleans,  # queued job
        ended_outcomes,
        exits,
        booleans,  # query failed
    ):
        facts = ConditionFacts(
            submit_fence=submit_fence,
            run_fence=None if not numbers else numbers[0],
            answer=answer,
            job_numbers=numbers,
            resolved=resolved,
            stop_mark=stop_mark,
            running_jobs=("123",) if running else (),
            queued_jobs=("123",) if queued else (),
            ended=ended,
            engine_exit=exit_code,
            query_failed=query_failed,
        )
        got = condition_of(facts)
        assert got == _expected(facts), facts
        if submit_fence == "submitting" and answer not in ("job", "refused") and not numbers and not resolved:
            assert got == UNKNOWN, facts
            assert got not in ADMITS_NEW_START, facts


def test_a_scheduler_query_failure_is_unknown_whatever_else_is_on_record() -> None:
    for facts in (
        ConditionFacts(query_failed=True),
        ConditionFacts(query_failed=True, submit_fence="closed", ended="completed", stop_mark=True),
        ConditionFacts(query_failed=True, answer="job", running_jobs=("1",)),
    ):
        assert condition_of(facts) == UNKNOWN


def test_completed_and_judgement_need_the_engine_exit_to_be_zero() -> None:
    for outcome, expected in (("completed", COMPLETED), ("judgement", JUDGEMENT)):
        assert (
            condition_of(ConditionFacts(submit_fence="submitting", answer="job", ended=outcome, engine_exit=0))
            == expected
        )
        assert (
            condition_of(ConditionFacts(submit_fence="submitting", answer="job", ended=outcome, engine_exit=1))
            == FAILED
        )


def test_an_unanswered_submission_is_never_stopped_by_elapsed_time_or_a_mark_alone() -> None:
    facts = ConditionFacts(submit_fence="submitting", stop_mark=True, run_fence="closed")
    assert condition_of(facts) == UNKNOWN
    assert condition_of(ConditionFacts(**{**facts.__dict__, "resolved": True})) == STOPPED
    assert condition_of(ConditionFacts(**{**facts.__dict__, "answer": "job"})) == STOPPED
