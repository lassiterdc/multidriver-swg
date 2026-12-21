"""Check the replication summary's counts, eligibility, conditional rate and interval rules."""

from __future__ import annotations

import pytest

from multidriver_swg.generator_validation.record import record_document, validate_record
from multidriver_swg.generator_validation.replication import (
    DESCRIPTIVE_REASON,
    NO_REPLICATE_ATTEMPTED,
    NO_REPLICATE_TESTED,
    ReplicateDesign,
    ReplicateOutcome,
    ReplicationError,
    outcome_from_tau_result,
    summarize_replicates,
)

DESIGN_WITHOUT_INTERVAL = ReplicateDesign("one comparison against the pooled published sample", False, False)
DESIGN_WITH_INTERVAL = ReplicateDesign("independent simulation of one cell design", True, True)


def _row_with_summary(summary: dict[str, object]) -> dict[str, object]:
    return {
        "row_kind": "test",
        "comparison_kind": "statistic_distribution",
        "event_class": "rain",
        "statistic": "depth",
        "cell_id": "statistic_distribution:rain:depth",
        "method_identity": {"side": "current", "divergences": []},
        "test": "Kolmogorov-Smirnov",
        "null_hypothesis": "the samples share one distribution",
        "decision_rule": "no run verdict",
        "reuse_qualification": "descriptive",
        "status": "tested",
        "statistic_value": 0.2,
        "sample_sizes": {"n_1": 8, "n_2": 8},
        "replicate_count": 2,
        "replication_summary": summary,
    }


def test_two_nominal_tau_replicates_have_no_eligible_decision_and_no_rate() -> None:
    """A nominal tau result is tested and never eligible; under descriptive the cell has eligible zero and a reason."""
    outcomes = [
        ReplicateOutcome("tested", rejected=True, calibration="nominal"),
        ReplicateOutcome("tested", rejected=False, calibration="nominal"),
    ]
    for reuse in ("descriptive", "held_out_years"):
        summary = summarize_replicates(
            outcomes,
            replicate_design=DESIGN_WITH_INTERVAL,
            reuse_qualification=reuse,
        )
        assert summary["attempted"] == 2 and summary["tested"] == 2 and summary["eligible"] == 0
        assert "rate" not in summary and "rate_interval" not in summary
        assert "rejection_count" not in summary
        assert summary["reason"] == (
            DESCRIPTIVE_REASON if reuse == "descriptive" else "no tested replicate carries a decision"
        )
        validate_record(record_document([_row_with_summary(summary)]))


def test_descriptive_keeps_eligible_zero_even_with_a_matched_rejection() -> None:
    """Under descriptive a matched rejection and a nominal result give tested 2, eligible 0 and no rate or interval."""
    outcomes = [
        ReplicateOutcome("tested", rejected=True, calibration="matched"),
        ReplicateOutcome("tested", rejected=False, calibration="nominal"),
    ]
    descriptive = summarize_replicates(
        outcomes, replicate_design=DESIGN_WITH_INTERVAL, reuse_qualification="descriptive"
    )
    assert (descriptive["attempted"], descriptive["tested"], descriptive["eligible"]) == (2, 2, 0)
    assert "rate" not in descriptive and "rate_interval" not in descriptive
    assert descriptive["reason"] == DESCRIPTIVE_REASON

    qualified = summarize_replicates(
        outcomes, replicate_design=DESIGN_WITH_INTERVAL, reuse_qualification="held_out_years"
    )
    assert (qualified["attempted"], qualified["tested"], qualified["eligible"]) == (2, 2, 1)
    assert qualified["rejection_count"] == 1
    assert qualified["rate"] == 1.0
    lower, upper = qualified["rate_interval"]
    assert 0.0 <= lower <= 1.0 and lower <= 1.0 <= upper
    validate_record(record_document([{**_row_with_summary(qualified), "reuse_qualification": "held_out_years"}]))


def test_two_untested_replicates_have_no_rate_and_name_why() -> None:
    """Two untested replicates leave tested and eligible zero, carry the reason and publish no rate or interval."""
    summary = summarize_replicates(
        [ReplicateOutcome("not tested"), ReplicateOutcome("not tested")],
        replicate_design=DESIGN_WITH_INTERVAL,
    )
    assert (summary["attempted"], summary["tested"], summary["eligible"]) == (2, 0, 0)
    assert summary["reason"] == NO_REPLICATE_TESTED
    assert "rate" not in summary and "rate_interval" not in summary
    empty = summarize_replicates([], replicate_design=DESIGN_WITHOUT_INTERVAL)
    assert empty["attempted"] == 0 and empty["reason"] == NO_REPLICATE_ATTEMPTED


def test_the_rate_divides_by_eligible_replicates_and_counts_zero_rejections_as_zero() -> None:
    """One rejection and one untested replicate give 1/1; two eligible non-rejections give the defined rate 0/2."""
    one_of_one = summarize_replicates(
        [
            ReplicateOutcome("tested", rejected=True, calibration="matched"),
            ReplicateOutcome("not tested"),
        ],
        replicate_design=DESIGN_WITHOUT_INTERVAL,
        reuse_qualification="held_out_years",
    )
    assert (one_of_one["attempted"], one_of_one["tested"], one_of_one["eligible"]) == (2, 1, 1)
    assert (one_of_one["rejection_count"], one_of_one["rate"]) == (1, 1.0)
    assert "rate_interval" not in one_of_one  # the design does not state conditional independence

    zero_of_two = summarize_replicates(
        [
            ReplicateOutcome("tested", rejected=False, calibration="matched"),
            ReplicateOutcome("tested", rejected=False, calibration="matched"),
        ],
        replicate_design=DESIGN_WITH_INTERVAL,
        reuse_qualification="held_out_years",
    )
    assert (zero_of_two["eligible"], zero_of_two["rejection_count"], zero_of_two["rate"]) == (2, 0, 0.0)
    assert "rate_interval" in zero_of_two


def test_an_interval_is_attached_only_when_the_design_states_both_conditions() -> None:
    """The binomial interval appears only for a design stating independence and one rejection probability."""
    outcomes = [
        ReplicateOutcome("tested", rejected=True, calibration="matched"),
        ReplicateOutcome("tested", rejected=False, calibration="matched"),
    ]
    for design, expected in (
        (DESIGN_WITH_INTERVAL, True),
        (DESIGN_WITHOUT_INTERVAL, False),
        (ReplicateDesign("independent but different probabilities", True, False), False),
        (ReplicateDesign("dependent but one probability", False, True), False),
    ):
        summary = summarize_replicates(outcomes, replicate_design=design, reuse_qualification="held_out_years")
        assert ("rate_interval" in summary) is expected
        validate_record(record_document([{**_row_with_summary(summary), "reuse_qualification": "held_out_years"}]))


def test_outcome_from_tau_result_reads_status_calibration_and_decision() -> None:
    """A nominal tau result carries no decision; a matched one carries its rejection."""

    class _Result:
        status = "tested"
        calibration = "nominal"
        result = "reject"

    nominal = outcome_from_tau_result(_Result())
    assert (nominal.status, nominal.rejected, nominal.calibration) == ("tested", None, "nominal")
    matched = outcome_from_tau_result({"status": "tested", "calibration": "matched", "result": "reject"})
    assert (matched.status, matched.rejected, matched.calibration) == ("tested", True, "matched")
    untested = outcome_from_tau_result({"status": "not tested", "calibration": "nominal", "result": None})
    assert (untested.status, untested.rejected) == ("not tested", None)


@pytest.mark.parametrize(
    "call",
    [
        lambda: ReplicateOutcome("unknown"),
        lambda: ReplicateOutcome("not tested", rejected=True),
        lambda: ReplicateOutcome("tested", calibration="other"),
        lambda: ReplicateDesign("", True, True),
        lambda: ReplicateDesign("x", 1, True),
        lambda: summarize_replicates(["not an outcome"], replicate_design=DESIGN_WITH_INTERVAL),
        lambda: summarize_replicates([], replicate_design="design"),
        lambda: summarize_replicates([], replicate_design=DESIGN_WITH_INTERVAL, reuse_qualification=""),
    ],
)
def test_malformed_outcomes_and_designs_are_refused(call) -> None:
    """A malformed outcome, design or argument is refused rather than turning into a count or a rate."""
    with pytest.raises(ReplicationError):
        call()
