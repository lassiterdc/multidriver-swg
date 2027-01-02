"""A synthesis run records the same results on one CPU and on several, including rejections and failures."""

from __future__ import annotations

from pathlib import Path

import numpy
import pandas
import pytest
import xarray

from multidriver_swg.boundary_condition_output.container import NetCDF4Container
from multidriver_swg.run_configuration.seed_propagation import seed_keyring
from multidriver_swg.timeseries_synthesis import donors
from multidriver_swg.timeseries_synthesis.orchestrator import (
    Candidate,
    RunInputs,
    Skipped,
    SnapshotGuardReached,
    SynthesisRunFailure,
    synthesize,
)
from multidriver_swg.timeseries_synthesis.run_inputs import build_run_inputs
from tests.timeseries_synthesis.test_design_run_inputs import _build
from tests.timeseries_synthesis.test_orchestrator import (
    ARM,
    CURRENT,
    FAIL,
    FORM,
    LEGACY,
    PASS,
    SKIPPED,
    UNITS,
    PreflightInputs,
    _input,
    _result,
    _return_level,
    _split,
    _stochastic_type,
    log,  # noqa: F401
)
from tests.timeseries_synthesis.test_run_inputs import _configuration, _write_published


def _same(one, many) -> None:
    assert one.series.identical(many.series)
    pandas.testing.assert_frame_equal(one.statistics, many.statistics, check_exact=True)
    if one.diagnostic is None:
        assert many.diagnostic is None
    else:
        pandas.testing.assert_frame_equal(one.diagnostic, many.diagnostic, check_exact=True)


def _drawing(identity: str, keyring) -> Candidate:
    """Fails until its own stream draws high enough, and records the draw as the series value."""
    generator = keyring.object_generator(f"own:{identity}")

    def compose(unit):
        draw = float(generator.random())
        result = _result(PASS if draw > 0.6 else FAIL, identity)
        result.composition.forcing["boundary"] += draw
        return result

    return Candidate(
        form=FORM,
        arm=ARM,
        input=_input(identity),
        provenance_record_id="prov",
        provenance_record_sha256="ab" * 32,
        compose=compose,
        design_event_id=identity,
        units=("a", "b", "c"),
    )


def test_own_streams_split_rejected_and_refused_candidates_match(log):  # noqa: F811
    orders = {"rain": ["r1", "r2"], "ntr": ["n1", "n2"]}
    outputs, origins = [], []
    for cpus in (1, 4):
        keyring = seed_keyring(7, "timeseries_synthesis", {})
        candidates = [_drawing(f"D{i}", keyring) for i in range(12)]
        candidates += [
            _return_level("bad-1", {"a": PASS}, log),
            _return_level("skips", {"a": Skipped(("rain",))}, log),
            _split("S1", orders, {d: dict.fromkeys(orders[d], SKIPPED) for d in orders}, {}, log),
            _split(
                "S2",
                orders,
                {d: dict.fromkeys(orders[d], donors.Attempt.PASSED) for d in orders},
                {("r1", "n1"): FAIL, ("r2", "n2"): PASS},
                log,
            ),
        ]
        run = RunInputs((PreflightInputs(FORM, ARM),), LEGACY, UNITS, return_level=candidates, diagnostic_record=True)
        outputs.append(synthesize(run, None, keyring, cpus=cpus))
        origins.append(keyring.origin())
    _same(*outputs)
    assert origins[0] == origins[1]
    assert {"emitted", "rejected"} <= set(outputs[0].statistics["candidate_outcome"])


def test_a_shortfall_records_the_same_failure(log):  # noqa: F811
    records = []
    for cpus in (1, 4):
        group = _stochastic_type("rain", [{"a": PASS}, {"a": FAIL}, {"a": PASS}], [2000, 2001, 2002], log)
        run = RunInputs((PreflightInputs(FORM, ARM),), LEGACY, UNITS, stochastic=[group])
        with pytest.raises(SynthesisRunFailure) as raised:
            synthesize(run, None, log, cpus=cpus)
        records.append(raised.value.record)
    assert records[0] == records[1]


@pytest.mark.parametrize("policy, expected", [(LEGACY, SynthesisRunFailure), (CURRENT, SnapshotGuardReached)])
def test_the_first_raising_candidate_in_order_raises_its_own_refusal(log, policy, expected):  # noqa: F811
    def guarded(name):
        def compose(unit):
            raise SnapshotGuardReached(name)

        return Candidate(
            form=FORM,
            arm=ARM,
            input=_input(name),
            provenance_record_id="prov",
            provenance_record_sha256="ab" * 32,
            compose=compose,
            design_event_id=name,
            units=("a",),
        )

    messages = []
    for cpus in (1, 4):
        candidates = [_return_level("ok", {"a": PASS}, log), guarded("first"), guarded("second")]
        run = RunInputs((PreflightInputs(FORM, ARM),), policy, UNITS, return_level=candidates)
        with pytest.raises(expected) as raised:
            synthesize(run, None, log, cpus=cpus)
        messages.append(str(raised.value))
    assert messages[0] == messages[1]
    assert "first" in messages[0]


def test_published_two_search_candidates_match(tmp_path: Path) -> None:
    configuration = _configuration(
        routes={
            "donor": ("legacy_two_search", {"n_neighbors": 1}),
            "tide": ("legacy_recent_years", {"recent_years": 1, "shift_window_hours": 6.0}),
        }
    )
    paths = _write_published(tmp_path)
    outputs, origins = [], []
    for cpus in (1, 4):
        keyring = seed_keyring(7, "timeseries_synthesis", {})
        run = build_run_inputs(paths, configuration, keyring)
        outputs.append(synthesize(run, configuration, keyring, cpus=cpus))
        origins.append(keyring.origin())
    _same(*outputs)
    assert origins[0] == origins[1]


def test_design_candidates_match(tmp_path: Path) -> None:
    outputs, origins = [], []
    for cpus in (1, 4):
        run, keyring = _build(tmp_path / str(cpus))
        outputs.append(synthesize(run, _configuration(), keyring, cpus=cpus))
        origins.append(keyring.origin())
    _same(*outputs)
    assert origins[0] == origins[1]


def test_the_container_writes_what_to_netcdf_writes(tmp_path: Path) -> None:
    dataset = xarray.Dataset(
        {f"e{i}__rain": (f"t{i}", numpy.arange(3.0 + i), {"event_key": f"e{i}", "units": "mm/h"}) for i in range(4)}
        | {"flag": ("n", numpy.array([True, False])), "name": ("n", numpy.array(["a", "bb"], dtype=object))}
        | {"scalar": ((), 2)},
        coords={f"t{i}": pandas.timedelta_range(0, periods=3 + i, freq="1h") for i in range(4)},
        attrs={"rainfall_units": "mm/h"},
    )
    container = NetCDF4Container()
    for name, encoding in container.encoding(dataset).items():
        dataset[name].encoding = encoding
    ours, theirs = tmp_path / "ours.nc", tmp_path / "theirs.nc"
    container.write(dataset, ours)
    dataset.to_netcdf(theirs, format="NETCDF4", engine="netcdf4")
    with xarray.open_dataset(ours) as a, xarray.open_dataset(theirs) as b:
        xarray.testing.assert_identical(a.load(), b.load())
        for name in a.variables:
            for key in ("dtype", "zlib", "shuffle", "complevel", "chunksizes", "_FillValue"):
                assert str(a[name].encoding.get(key)) == str(b[name].encoding.get(key)), (name, key)
