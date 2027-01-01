"""Reviewer check of the two event-occurrence placeholder graph rows against DR-12 and table T5.

The expectations are written from the approved table T5, not from the rows in `graph.py`.
"""

from __future__ import annotations

from multidriver_swg.workflow.graph import GRAPH, downstream_of, judgement_rules, rule_named
from multidriver_swg.workflow.pre_run import compute_targets
from multidriver_swg.workflow.report_items import OCCURRENCE
from multidriver_swg.workflow.rule_bodies import RULE_BODIES


def test_t5_rows_match_the_approved_table() -> None:
    """Property: both rows carry exactly the reads, outputs, stage, system and report items of T5.

    Class: the two new rows. What kills it: a swapped read, a dropped output or a wrong stage.
    """
    counts = rule_named("event_occurrence_counts")
    cands = rule_named("event_occurrence_candidates")
    assert counts.system == cands.system == "event-occurrence-modelling"
    assert counts.reads == ("observed_record.json", "event_set.json")
    assert set(counts.outputs) == {
        "observed_occurrence.json",
        "simulated_occurrence.json",
        "event_slots.json",
        "occurrence_figures.html",
    }
    assert counts.selection_stage == "none"
    assert [(i.output, i.category) for i in counts.report_items] == [("occurrence_figures.html", "Event occurrence")]
    assert set(cands.reads) == {"event_slots.json", "joint_model.json", "accepted_marginals.json", "event_set.json"}
    assert set(cands.outputs) == {"candidate_pools.json", "rejected_draws.json", "candidate_figures.html"}
    assert cands.selection_stage == "complete"
    assert [(i.output, i.category) for i in cands.report_items] == [("candidate_figures.html", "Event occurrence")]
    assert OCCURRENCE == "Event occurrence"


def test_repointed_readers_and_no_retired_name() -> None:
    """Property: the two readers read the T5 files, and no row names the retired row or artifact."""
    ts = rule_named("timeseries_synthesis")
    assert set(ts.reads) == {
        "joint_model.json",
        "event_slots.json",
        "candidate_pools.json",
        "observed_record.json",
        "observed_tide.json",
        "observed_donor_index.json",
        "event_set.json",
    }
    fl = rule_named("event_frequency_labelling")
    assert set(fl.reads) == {
        "exceedance_fits.json",
        "event_set.json",
        "synthetic_forcing.nc",
        "synthesis_statistics.nc",
        "joint_model.json",
        "accepted_marginals.json",
        "observed_occurrence.json",
        "simulated_occurrence.json",
    }
    assert "event_occurrence_modelling" not in {r.name for r in GRAPH}
    assert not any("occurrence_model." in f for r in GRAPH for f in (*r.reads, *r.outputs))


def test_placement_staging_and_registered_bodies() -> None:
    """Property: candidates follow dependence_modelling and feed synthesis; counts are built at `marginals`, candidates only at `complete`; both have their bodies."""
    names = [r.name for r in GRAPH]
    assert names.index("event_occurrence_candidates") > names.index("dependence_modelling")
    assert names.index("event_occurrence_candidates") < names.index("timeseries_synthesis")
    assert names.index("event_occurrence_counts") > names.index("combined_event_identification")
    judged = {r.name for r in judgement_rules()}
    assert "event_occurrence_candidates" in judged
    assert "event_occurrence_counts" not in judged
    assert "timeseries_synthesis" in {r.name for r in downstream_of("event_occurrence_candidates")}
    assert "event_frequency_labelling" in {r.name for r in downstream_of("event_occurrence_counts")}

    def built(readiness: str) -> set[str]:
        return {t.split("/", 1)[0] for t in compute_targets(readiness, False)}

    assert "event_occurrence_counts" not in built("none")
    assert "event_occurrence_counts" in built("marginals")
    assert "event_occurrence_candidates" not in built("marginals")
    assert "event_occurrence_candidates" in built("complete")
    for name in ("event_occurrence_counts", "event_occurrence_candidates"):
        assert RULE_BODIES[name].implementation == "event-occurrence-modelling"
