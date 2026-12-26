"""Run the assembly checkpoint and merge over two conflicting rain products, and over one product alone."""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest

import multidriver_swg.workflow.pre_run as pre_run
from multidriver_swg.combined_event_identification.source_documents import read_per_source_event_sets
from multidriver_swg.combined_event_identification.statistics import StatisticKey
from multidriver_swg.event_frequency_assessment.artifact import assembled_candidates
from multidriver_swg.observed_record_assembly.pooling_licence import pooling_key, read_licence
from multidriver_swg.run_configuration.main_configuration import MainConfiguration
from multidriver_swg.workflow.graph import GRAPH
from multidriver_swg.workflow.run_start import RUN_START_FILE
from tests.workflow.conftest import Estate, ToolkitCopy, bind_three_keys, run_engine

_POOLING_KEY = pooling_key("rain", StatisticKey.parse("trailing_mean@24h"))
_LICENCE = "observed_record_licence/licence.json"
_EVENTS = "per_source_event_selection/per_source_event_sets.json"
_RECORD = "observed_record_assembly/observed_record.json"
_MANIFEST = "observed_record_assembly/assembly_manifest.json"
_SELECTION = """rule = "modelled-selection:4"

[stamp.inputs]
source = "test"

[stamp.seeds]

[stamp.identities.swg]
system = "swg"
implementation = "test"
code_version = "0"
package_versions = { numpy = "2.6.0" }
"""


def _radar(path: Path, rate: int, *, extra_later_event: bool = False) -> None:
    """Write eight separated storms; the lower-priority product replaces its last overlap with a later storm."""
    starts = [6 + 54 * index for index in range(8)]
    if extra_later_event:
        starts[-1] += 54
    values = [0.0] * (22 * 24 * 12)
    for index, start in enumerate(starts):
        values[start * 12 : (start + 24) * 12] = [float(rate + index)] * (24 * 12)
        # Identical, nonconstant peaks isolate the rejection to the 24-hour mean.
        values[start * 12] = float(100 + index)
    pd.DataFrame(
        {"rain_mean": values, "bias_corrected": 1.0},
        index=pd.date_range("2020-01-01", periods=len(values), freq="5min", name="time"),
    ).to_csv(path)


def _bind_products(estate: Estate, *, second: bool) -> Path:
    selection = estate.project_directory / "selection.toml"
    bind_three_keys(estate, selection)
    products = estate.project_directory / "products"
    _radar(products / "radar_rainfall.csv", 25)
    if second:
        other = products / "second.csv"
        _radar(other, 70, extra_later_event=True)
        with estate.bindings.open("a", encoding="utf-8") as bindings:
            bindings.write(f'"smoke.run.second" = "{other}"\n')
        with estate.configuration.open("a", encoding="utf-8") as configuration:
            configuration.write(
                '\n[observed_record_assembly.products.second]\nlegacy_product = "radar_rainfall"\n'
                'priority = 3\npath_key = "smoke.run.second"\n'
            )
    return selection


def _run_assembly(
    estate: Estate,
    toolkit: ToolkitCopy,
    monkeypatch: pytest.MonkeyPatch,
    cache_root: Path,
    targets: tuple[str, ...] | None = (_LICENCE, _RECORD, _MANIFEST),
) -> None:
    """Run the engine to `targets`; `None` keeps the run's own default target."""
    monkeypatch.setattr(pre_run, "running_package_directory", lambda: toolkit.package)
    pre_run.prepare_run(MainConfiguration.load(estate.configuration), estate.configuration)
    if targets is not None:
        run_start = estate.run_output / RUN_START_FILE
        document = json.loads(run_start.read_text(encoding="utf-8"))
        # Keep the engine's dynamic default target but stop the test before unrelated fitting and modelling.
        document["targets"] = list(targets)
        run_start.write_text(json.dumps(document), encoding="utf-8")
    result = run_engine(toolkit, estate, cache_root=cache_root)
    assert result.returncode == 0, result.stdout + result.stderr


def _ruling(decision: str) -> str:
    return (
        f'\n[pooling.{_POOLING_KEY}]\ndecision = "{decision}"\n'
        'writer = "reviewer"\njustification = "Retain both product histories."\n'
    )


def test_rejected_rain_stops_until_the_same_run_has_an_affirmative_ruling(
    tmp_path: Path, estate: Estate, toolkit_copy: ToolkitCopy, monkeypatch: pytest.MonkeyPatch
) -> None:
    selection = _bind_products(estate, second=True)
    selection.write_text(_SELECTION, encoding="utf-8")
    cache = tmp_path / "cache"
    licence = estate.run_output / _LICENCE
    record = estate.run_output / _RECORD
    manifest = estate.run_output / _MANIFEST

    _run_assembly(estate, toolkit_copy, monkeypatch, cache)
    assert read_licence(licence)["required_entries"] == [f"rain.{_POOLING_KEY}"]
    assert not record.exists()
    assert not manifest.exists()
    licence_mtime = licence.stat().st_mtime_ns

    selection.write_text(_SELECTION + _ruling("do-not-pool"), encoding="utf-8")
    _run_assembly(estate, toolkit_copy, monkeypatch, cache)
    assert not record.exists()
    assert not manifest.exists()

    selection.write_text(_SELECTION + _ruling("pool"), encoding="utf-8")
    _run_assembly(estate, toolkit_copy, monkeypatch, cache)

    assert licence.stat().st_mtime_ns == licence_mtime
    events = read_per_source_event_sets(estate.run_output / _EVENTS).rain
    assert events["radar"].events and events["second"].events
    assert [event.event_id for event in assembled_candidates(record)["rain"].events] == [
        *(event.event_id for event in events["radar"].events),
        events["second"].events[-1].event_id,
    ]
    document = json.loads(manifest.read_text(encoding="utf-8"))
    assert document["licence"][_POOLING_KEY] == "reject"
    assert document["rulings"] == {
        _POOLING_KEY: {"decision": "pool", "writer": "reviewer", "justification": "Retain both product histories."}
    }


def test_a_run_stopped_at_the_licence_builds_the_pooling_page_and_runs_no_rule_that_reads_the_fits(
    tmp_path: Path, estate: Estate, toolkit_copy: ToolkitCopy, monkeypatch: pytest.MonkeyPatch
) -> None:
    selection = _bind_products(estate, second=True)
    selection.write_text(_SELECTION, encoding="utf-8")

    _run_assembly(estate, toolkit_copy, monkeypatch, tmp_path / "cache", targets=None)

    page = (estate.run_output / "ids_pooling" / "ids_pooling_view" / "index.html").read_text(encoding="utf-8")
    island = page.split('<script type="application/json" id="ids-data">')[1].split("</script>")[0]
    offered = {(*candidate["key"], candidate["identifier"]) for candidate in json.loads(island)["candidates"]}
    assert offered == {(_POOLING_KEY, "pool"), (_POOLING_KEY, "do-not-pool")}
    assert not (estate.run_output / _RECORD).exists()
    readers = [rule.name for rule in GRAPH if "candidate_marginals.json" in rule.reads]
    assert readers
    assert not [name for name in readers if (estate.run_output / name).exists()]


def test_one_rain_product_clears_the_checkpoint_without_a_pooling_ruling(
    tmp_path: Path, estate: Estate, toolkit_copy: ToolkitCopy, monkeypatch: pytest.MonkeyPatch
) -> None:
    _bind_products(estate, second=False)
    _run_assembly(estate, toolkit_copy, monkeypatch, tmp_path / "cache")

    licence = read_licence(estate.run_output / _LICENCE)
    assert licence["required_entries"] == []
    assert licence["tests"] == []
    assert licence["annual_counts"] == []
    source_events = read_per_source_event_sets(estate.run_output / _EVENTS).rain["radar"].events
    assert source_events
    assert [event.event_id for event in assembled_candidates(estate.run_output / _RECORD)["rain"].events] == [
        event.event_id for event in source_events
    ]
    manifest = json.loads((estate.run_output / _MANIFEST).read_text(encoding="utf-8"))
    assert manifest["rulings"] == {}
