"""Tests of the assembly manifest: what it names, its order, its refusals and its written form.

Every product, operation, calendar, verdict and ruling below is invented; none reads real data. The tests state what a
manifest records and which inputs it refuses, so they hold under any implementation of the same contract.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import replace

import pandas as pd
import pytest

from multidriver_swg.observed_record_assembly import (
    OPERATIONS,
    GapRepresentation,
    ProductDeclaration,
    ProductIdentity,
)
from multidriver_swg.observed_record_assembly.manifest import compose_manifest, write_manifest
from multidriver_swg.run_configuration.path_resolver import PathKey
from multidriver_swg.run_configuration.selection_artifact import PoolingRuling

RADAR_VERSION = "sha256:" + "a" * 64
LEVEL_VERSION = "sha256:" + "b" * 64


def _declaration(key: str, version: str, step: pd.Timedelta) -> ProductDeclaration:
    """A declaration of one rate column at `step`, identified by `key` and `version`."""
    return ProductDeclaration(
        identity=ProductIdentity(PathKey.parse(key), version),
        step=step,
        units={"rate": "mm/h"},
        status_columns=(),
        time_zone="UTC",
        gap_representation=GapRepresentation.ABSENT_ROW,
    )


def _calendar(covered: list[bool], start: str = "2015-06-01") -> pd.Series:
    """A daily boolean calendar from `start`, covered where `covered` is true."""
    index = pd.date_range(start, periods=len(covered), freq="D")
    return pd.Series(covered, index=index, name="covered")


def _ruling(
    statistic: str, decision: str = "pool", writer: str = "developer", justification: str | None = "j"
) -> PoolingRuling:
    return PoolingRuling(statistic=statistic, decision=decision, writer=writer, justification=justification)


@pytest.fixture
def inputs() -> dict:
    """Two products, two operations (one of several steps), a calendar with a gap and a licence with one ruling."""
    return {
        "products": [
            _declaration("test.radar.rainfall", RADAR_VERSION, pd.Timedelta(minutes=5)),
            _declaration("test.gauge.level", LEVEL_VERSION, pd.Timedelta(hours=1)),
        ],
        "operations": [OPERATIONS["A-6"], OPERATIONS["A-1"]],
        "calendar": _calendar([False, True, True, False, True, False]),
        "licence": {"rainfall_depth": "licensed", "surge": "rejected", "duration": "licensed"},
        "rulings": {"surge": _ruling("surge", writer="developer", justification="short record")},
    }


def test_products_carry_identity_path_key_and_input_step_in_the_callers_order(inputs):
    manifest = compose_manifest(**inputs)
    assert manifest["products"] == [
        {"key": "test.radar.rainfall", "version": RADAR_VERSION, "input_step_seconds": 300.0},
        {"key": "test.gauge.level", "version": LEVEL_VERSION, "input_step_seconds": 3600.0},
    ]


def test_operations_keep_the_order_applied_with_product_method_and_both_steps(inputs):
    manifest = compose_manifest(**inputs)
    assert [op["op_id"] for op in manifest["operations"]] == ["A-6", "A-1"]
    for written, declared in zip(manifest["operations"], inputs["operations"], strict=True):
        assert written["product"] == declared.product.value
        assert written["source_step_seconds"] == declared.source_step.total_seconds()
        assert written["target_step_seconds"] == declared.target_step.total_seconds()
    assert manifest["operations"][0]["method"] == "mean"
    # a water-level fill is several steps; the method names each in the order they run
    steps = [step.method.value for step in OPERATIONS["A-1"].steps]
    assert len(steps) > 1
    assert manifest["operations"][1]["method"] == "+".join(steps)


def test_the_calendar_summary_names_covered_days_only_with_the_digest_of_their_dates(inputs):
    manifest = compose_manifest(**inputs)
    expected = hashlib.sha256(b"2015-06-02\n2015-06-03\n2015-06-05\n").hexdigest()
    assert manifest["calendar"] == {
        "first_day": "2015-06-02",
        "last_day": "2015-06-05",
        "day_count": 3,
        "sha256": expected,
    }


def test_the_calendar_digest_changes_when_a_covered_day_moves_with_first_last_and_count_fixed(inputs):
    moved = dict(inputs, calendar=_calendar([False, True, False, True, True, False]))
    assert compose_manifest(**moved)["calendar"]["sha256"] != compose_manifest(**inputs)["calendar"]["sha256"]
    assert compose_manifest(**moved)["calendar"]["day_count"] == 3


def test_an_unsorted_calendar_index_gives_the_same_summary(inputs):
    shuffled = dict(inputs, calendar=inputs["calendar"].iloc[[4, 1, 5, 0, 3, 2]])
    assert compose_manifest(**shuffled)["calendar"] == compose_manifest(**inputs)["calendar"]


def test_licence_lists_every_statistic_with_its_verdict_by_pooling_key(inputs):
    manifest = compose_manifest(**inputs)
    assert manifest["licence"] == {"duration": "licensed", "rainfall_depth": "licensed", "surge": "rejected"}


def test_rulings_carry_decision_writer_and_justification_as_the_document_holds_them(inputs):
    manifest = compose_manifest(**inputs)
    assert manifest["rulings"] == {
        "surge": {"decision": "pool", "writer": "developer", "justification": "short record"}
    }


def test_a_ruling_without_justification_is_recorded_with_none(inputs):
    inputs["rulings"] = {"surge": _ruling("surge", justification=None)}
    assert compose_manifest(**inputs)["rulings"]["surge"]["justification"] is None


def test_no_rulings_gives_an_empty_rulings_mapping(inputs):
    inputs["rulings"] = {}
    assert compose_manifest(**inputs)["rulings"] == {}


def test_the_manifest_holds_no_binding_identifier_and_no_implementation_identity(inputs):
    manifest = compose_manifest(**inputs)
    assert set(manifest) == {"products", "operations", "calendar", "licence", "rulings"}


@pytest.mark.parametrize("decision", ["do_not_pool", "Pool", "pool ", "pooled"])
def test_a_ruling_that_is_not_exactly_pool_is_refused(inputs, decision):
    inputs["rulings"] = {"surge": _ruling("surge", decision=decision)}
    with pytest.raises(ValueError, match="surge"):
        compose_manifest(**inputs)


def test_a_ruling_for_a_statistic_the_licence_does_not_cover_is_refused(inputs):
    inputs["rulings"] = {"wind": _ruling("wind")}
    with pytest.raises(ValueError, match="wind"):
        compose_manifest(**inputs)


def test_a_ruling_filed_under_another_statistics_key_is_refused(inputs):
    inputs["rulings"] = {"surge": _ruling("duration")}
    with pytest.raises(ValueError, match="duration"):
        compose_manifest(**inputs)


@pytest.mark.parametrize("verdict", ["", "   ", None, 3])
def test_an_empty_or_non_text_verdict_is_refused(inputs, verdict):
    inputs["licence"] = {**inputs["licence"], "surge": verdict}
    with pytest.raises(ValueError, match="surge"):
        compose_manifest(**inputs)


def test_a_calendar_that_covers_no_day_is_refused(inputs):
    inputs["calendar"] = _calendar([False, False, False])
    with pytest.raises(ValueError, match="no day"):
        compose_manifest(**inputs)


def test_a_calendar_that_is_not_boolean_is_refused(inputs):
    inputs["calendar"] = _calendar([False, True, True]).astype(int)
    with pytest.raises(ValueError, match="boolean"):
        compose_manifest(**inputs)


def test_the_written_manifest_reads_back_equal_with_no_pandas_type_and_ends_in_a_newline(tmp_path, inputs):
    manifest = compose_manifest(**inputs)
    path = tmp_path / "assembly_manifest.json"
    write_manifest(path, manifest)
    text = path.read_text(encoding="utf-8")
    assert text.endswith("\n")
    assert json.loads(text) == manifest


def test_write_manifest_accepts_a_string_path(tmp_path, inputs):
    path = tmp_path / "assembly_manifest.json"
    write_manifest(str(path), compose_manifest(**inputs))
    assert json.loads(path.read_text(encoding="utf-8"))["calendar"]["day_count"] == 3


def test_composing_twice_gives_byte_identical_files(tmp_path, inputs):
    first, second = tmp_path / "a.json", tmp_path / "b.json"
    write_manifest(first, compose_manifest(**inputs))
    write_manifest(second, compose_manifest(**inputs))
    assert first.read_bytes() == second.read_bytes()


def test_written_manifest_preserves_steps_finer_than_a_microsecond(tmp_path, inputs):
    """DR-9: positive sub-microsecond steps must remain distinct in the delivered manifest.

    Truncating to microseconds makes a valid input step look like zero and makes a resampling
    operation look as though it did not change the step. Division by a one-second timedelta
    or conversion from integer nanoseconds would both preserve these values.
    """
    source_step = pd.Timedelta(nanoseconds=250)
    target_step = pd.Timedelta(nanoseconds=500)
    inputs["products"] = [replace(inputs["products"][0], step=source_step)]
    operation = OPERATIONS["A-6"]
    inputs["operations"] = [
        replace(
            operation,
            source_step=source_step,
            target_step=target_step,
            steps=(replace(operation.steps[0], target_step=target_step),),
        )
    ]
    path = tmp_path / "assembly_manifest.json"
    write_manifest(path, compose_manifest(**inputs))
    written = json.loads(path.read_text(encoding="utf-8"))
    applied = written["operations"][0]
    assert (
        written["products"][0]["input_step_seconds"],
        applied["source_step_seconds"],
        applied["target_step_seconds"],
    ) == (2.5e-7, 2.5e-7, 5e-7)
