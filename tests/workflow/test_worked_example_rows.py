"""The first rows of the worked example, computed from the record the example writes."""

from __future__ import annotations

import json

from tests.workflow.conftest import ToolkitCopy, run_example_until


def test_the_example_identifies_every_event_class_with_depths_in_millimetres(toolkit_copy: ToolkitCopy, tmp_path):
    destination = tmp_path / "example"

    completed = run_example_until(
        toolkit_copy, destination, "combined_event_identification", cache_root=tmp_path / "cache"
    )

    assert completed.returncode == 0, completed.stdout + completed.stderr
    document = json.loads(
        (destination / "run" / "combined_event_identification" / "event_set.json").read_text(encoding="utf-8")
    )
    events = document["events"]
    assert {event["class"] for event in events} == {"rain", "surge", "combined"}
    # The record's largest 24-hour rain is under 100 mm; a sum of five-minute intensities would be twelve times it.
    depths = [
        value for event in events for name, value in event["statistics"].items() if name.endswith("window_depth_24h")
    ]
    assert 40.0 < max(depths) < 100.0
