"""Check the synthesis row declares the statistics table beside the forcing file and the labelling row reads it.

Expectations are written from the approved decision: a second output on the one row, the row's reads and
stage unchanged, no body registered for it, and the labelling row reads the statistics table.
"""

from __future__ import annotations

from multidriver_swg.workflow.graph import GRAPH, rule_named
from multidriver_swg.workflow.rule_bodies import RULE_BODIES, STUB_BODY, body_for

STATISTICS = "synthesis_statistics.json"
FORCING = "synthetic_forcing.json"


def test_row_declares_forcing_then_statistics() -> None:
    """Property: the row's outputs are exactly the forcing file then the statistics table.

    What kills it: a dropped second output, a renamed file or the forcing file displaced.
    """
    assert rule_named("timeseries_synthesis").outputs == (FORCING, STATISTICS)


def test_row_reads_and_stage_unchanged() -> None:
    """Property: adding the output touches neither the reads nor the selection stage."""
    row = rule_named("timeseries_synthesis")
    assert row.reads == ("joint_model.json", "event_slots.json", "candidate_pools.json", "observed_record.json")
    assert row.selection_stage == "complete"
    assert row.system == "timeseries-synthesis"


def test_statistics_output_is_declared_once_and_read_by_the_labelling_row() -> None:
    """Property: the statistics file is produced by the synthesis row and read by the labelling row alone."""
    producers = [r.name for r in GRAPH if STATISTICS in r.outputs]
    assert producers == ["timeseries_synthesis"]
    readers = [r.name for r in GRAPH if STATISTICS in r.reads]
    assert readers == ["event_frequency_labelling"]


def test_synthesis_body_stays_the_stub() -> None:
    """Property: no body is registered for the row, so it runs the stub that writes every declared output."""
    assert "timeseries_synthesis" not in RULE_BODIES
    assert body_for("timeseries_synthesis") is STUB_BODY
