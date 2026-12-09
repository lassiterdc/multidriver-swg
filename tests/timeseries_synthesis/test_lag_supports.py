"""Tests of the reader of the supplied lag-support file: which entries are interpreted, what an entry is refused for, and how a fit draws.

The files are written in each test from invented lags; nothing here depends on a recorded dataset.
"""

from __future__ import annotations

import json

import numpy
import pytest

from multidriver_swg.timeseries_synthesis.lag_supports import (
    FitEntry,
    LagDeclarations,
    LagSupportError,
    SampleEntry,
    parse_lag_supports,
    read_lag_supports,
)

DECLARED = {
    "peak_definition": "instantaneous_peak",
    "sign_convention": "ntr_peak_minus_rain_peak",
    "ntr_basis": "separated",
    "units": "hours",
}


def _sample(key="surge", values=(1.0, 2.0, 4.0), **extra):
    return {"key": key, "sample_identity": "s1", "values": list(values), "declarations": DECLARED, **extra}


def _fit(key="surge", **extra):
    entry = {
        "key": key,
        "fit_identifier": "f1",
        "fit_sample_identity": "s1",
        "distribution": "uniform",
        "parameters": [0.0, 10.0],
        "declarations": DECLARED,
    }
    entry.update(extra)
    return entry


def test_a_section_the_run_does_not_reach_is_never_interpreted():
    document = {"samples": [_sample()], "fits": [{"key": "surge", "distribution": "no_such_family"}]}
    supports = parse_lag_supports(document, sample=True, fit=False)
    assert supports.sample("surge").values == (1.0, 2.0, 4.0)
    assert supports.fit("surge") is None and not supports.fits_read
    with pytest.raises(LagSupportError, match="fit_identifier"):
        parse_lag_supports(document, sample=True, fit=True)


def test_a_file_is_read_from_disk_with_entries_addressed_by_key(tmp_path):
    path = tmp_path / "supports.json"
    path.write_text(json.dumps({"samples": [_sample("a"), _sample(["rain", "surge"])], "fits": [_fit("a")]}))
    supports = read_lag_supports(path, sample=True, fit=True)
    assert supports.sample(("rain", "surge")).key == ("rain", "surge")
    assert supports.fit("a").fit_identifier == "f1"
    assert supports.fit("b") is None


def test_an_unreadable_or_non_json_file_is_refused_naming_the_file(tmp_path):
    with pytest.raises(LagSupportError, match="missing.json"):
        read_lag_supports(tmp_path / "missing.json", sample=True, fit=True)
    broken = tmp_path / "broken.json"
    broken.write_text("{")
    with pytest.raises(LagSupportError, match="not JSON"):
        read_lag_supports(broken, sample=True, fit=True)


@pytest.mark.parametrize(
    ("document", "field"),
    [
        ({"samples": [_sample(), _sample()]}, "key"),
        ({"samples": [_sample(values=[])]}, "values"),
        ({"samples": [_sample(values=[1.0, float("nan")])]}, "values"),
        ({"samples": [_sample(key="")]}, "key"),
        ({"samples": [{"key": "surge", "values": [1.0]}]}, "sample_identity"),
        ({"samples": [_sample(declarations={"units": "hours", "datum": "msl"})]}, "declarations"),
    ],
    ids=["repeated_key", "empty_sample", "non_finite_lag", "blank_key", "missing_identity", "unknown_declaration"],
)
def test_a_malformed_sample_entry_is_refused_naming_the_field(document, field):
    with pytest.raises(LagSupportError) as caught:
        parse_lag_supports(document, sample=True, fit=False)
    assert caught.value.field == field


@pytest.mark.parametrize(
    ("changes", "field"),
    [
        ({"distribution": "no_such_family"}, "distribution"),
        ({"distribution": "bernoulli"}, "distribution"),
        ({"parameters": [0.0, -1.0]}, "parameters"),
        ({"parameters": [0.0, float("inf")]}, "parameters"),
        ({"fit_identifier": " "}, "fit_identifier"),
    ],
    ids=["unknown_family", "discrete_family", "invalid_scale", "non_finite_parameter", "blank_fit_identifier"],
)
def test_a_malformed_fit_entry_is_refused_naming_the_field(changes, field):
    with pytest.raises(LagSupportError) as caught:
        parse_lag_supports({"fits": [_fit(**changes)]}, sample=False, fit=True)
    assert caught.value.field == field


def test_an_absent_declaration_reads_as_none_rather_than_as_a_default():
    document = {"samples": [{"key": "k", "sample_identity": "s", "values": [1]}]}
    supports = parse_lag_supports(document, sample=True, fit=False)
    assert supports.sample("k").declarations == LagDeclarations()


def test_a_fit_reports_the_support_its_distribution_has_mass_on():
    fit = FitEntry("k", "f", "s", "uniform", (2.0, 6.0))
    assert fit.admissible_support() == (2.0, 8.0)
    assert fit.mass_between(2.0, 5.0) == pytest.approx(0.5)


def test_a_truncated_draw_lies_inside_the_observed_support_and_repeats_under_one_seed():
    fit = FitEntry("k", "f", "s", "norm", (0.0, 10.0))
    draws = [fit.draw(numpy.random.default_rng(7), (-1.0, 1.0)) for _ in range(2)]
    assert draws[0] == draws[1]
    generator = numpy.random.default_rng(3)
    many = [fit.draw(generator, (-1.0, 1.0)) for _ in range(200)]
    assert all(-1.0 <= value <= 1.0 for value in many)
    assert min(many) < -0.5 and max(many) > 0.5


def test_an_untruncated_draw_stays_inside_the_admissible_support():
    fit = FitEntry("k", "f", "s", "uniform", (2.0, 6.0))
    generator = numpy.random.default_rng(1)
    assert all(2.0 <= fit.draw(generator) <= 8.0 for _ in range(200))


def test_truncation_to_a_range_the_fit_gives_no_probability_is_refused():
    fit = FitEntry("k", "f", "s", "uniform", (0.0, 1.0))
    with pytest.raises(LagSupportError, match="no probability"):
        fit.draw(numpy.random.default_rng(0), (5.0, 6.0))


def test_the_observed_support_is_the_extent_of_the_sample():
    assert SampleEntry("k", "s", (3, -1.5, 2)).observed_support == (-1.5, 3.0)
