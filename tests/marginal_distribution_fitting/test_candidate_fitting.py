"""Check the candidate-fitting rule through its public entry points: the event set it reads and the record it writes.

Every check builds a small synthetic event set in the format the dependence census reads, runs `fit_candidates` under a
chosen table and side selection, and asks a property of the record a consumer reads. Every check names the wrong
implementation it is red under.
"""

from __future__ import annotations

import json
import math
from pathlib import Path
from typing import Any

import numpy as np
import pytest

from multidriver_swg.dispatch import SideSelection
from multidriver_swg.marginal_distribution_fitting.candidate_fitting import (
    ALL_CANDIDATES_SCOPE,
    CHAIN_KINDS,
    FINALISTS_SCOPE,
    FIT_BOUNDS_PAIR,
    GUARANTEED_BOUND,
    SAMPLE_MINIMUM,
    CandidateBoundError,
    CandidateFittingError,
    ChainSpec,
    fit_candidates,
    fit_single_sample,
    guaranteed_bound,
    read_event_set,
    sample_minimum_bound,
    write_candidate_record,
)
from multidriver_swg.marginal_distribution_fitting.fit_metrics import LEGACY_SCALES, REAL_SPACE_LIKELIHOOD
from multidriver_swg.marginal_distribution_fitting.gof_calibration import (
    LEGACY_SCREEN_ROUTE,
    PARAMETRIC_BOOTSTRAP_ROUTE,
    Quantizer,
)
from multidriver_swg.marginal_distribution_fitting.vocabulary import FAMILY_VOCABULARY
from multidriver_swg.run_configuration.main_configuration import MarginalDistributionFittingConfiguration
from multidriver_swg.run_configuration.seed_propagation import seed_keyring

CLASS = "surge"
STATISTIC = "peak"
OTHER_STATISTIC = "duration"
THRESHOLDS = (0.05, 0.1)
PRE_REFACTOR_BOUNDS = SideSelection(per_pair={FIT_BOUNDS_PAIR: "pre_refactor"})
BOUND = 1.5


def _values(size: int = 24, low: float = 3.0, seed: int = 11) -> list[float]:
    """A fixed positive sample from a seeded generator, every value above `low`."""
    return [float(v) for v in low + np.random.default_rng(seed).gamma(3.0, 1.5, size=size)]


def _event_set(
    path: Path,
    values: list[float | None] | None = None,
    *,
    bounds: dict[str, Any] | None = None,
    quantizers: dict[str, Any] | None = None,
    other: list[float | None] | None = None,
) -> Path:
    """Write an event set of one class holding `values` of `STATISTIC`, optionally `OTHER_STATISTIC`, and the optional tables."""
    held = _values() if values is None else values
    events = []
    for index, value in enumerate(held):
        statistics: dict[str, Any] = {STATISTIC: value}
        if other is not None:
            statistics[OTHER_STATISTIC] = other[index]
        events.append({"id": f"e{index}", "class": CLASS, "statistics": statistics})
    document: dict[str, Any] = {"events": events}
    if bounds is not None:
        document["guaranteed_lower_bounds"] = bounds
    if quantizers is not None:
        document["quantizers"] = quantizers
    path.write_text(json.dumps(document), encoding="utf-8")
    return path


def _table(
    *,
    metrics: str = REAL_SPACE_LIKELIHOOD,
    calibration: str = LEGACY_SCREEN_ROUTE,
    replicates: int = 9,
    finalists: int | None = None,
    thresholds: tuple[float, float] = THRESHOLDS,
) -> MarginalDistributionFittingConfiguration:
    return MarginalDistributionFittingConfiguration(
        metrics, calibration, thresholds, bootstrap_replicates=replicates, calibration_finalists=finalists
    )


def _record(
    path: Path,
    table: MarginalDistributionFittingConfiguration | None = None,
    sides: SideSelection | None = None,
    seed: int = 5,
) -> dict[str, Any]:
    return fit_candidates(
        path,
        table or _table(),
        sides or SideSelection(),
        seed_keyring(seed, "marginal_distribution_fitting", {}),
    )


def _statistic(record: dict[str, Any], statistic: str = STATISTIC) -> dict[str, Any]:
    return record["classes"][CLASS]["statistics"][statistic]


def _bounded(tmp_path: Path, name: str = "e.json", values: list[float | None] | None = None) -> Path:
    """An event set that publishes a guaranteed lower bound below its sample."""
    return _event_set(tmp_path / name, values, bounds={CLASS: {STATISTIC: BOUND}})


@pytest.fixture(scope="module")
def bounded_record(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    """The record of the default sample under a published lower bound, the legacy screen and real-space metrics, built once."""
    return _record(_bounded(tmp_path_factory.mktemp("bounded")))


def test_the_grid_fits_the_unbounded_and_the_shifted_chains_and_keys_each_by_its_four_parts(
    bounded_record: dict[str, Any],
) -> None:
    """Property: with a published bound the record holds the plain, Box-Cox, shifted and shifted Box-Cox chains, and each key reads class.statistic.family.chain with no fit value in it.

    Class: a sample above its guaranteed lower bound, the current side. Red under a grid that drops the Box-Cox
    variant or the shift, a family outside the vocabulary, or a key built from anything but the identifier's parts.
    """
    candidates = _statistic(bounded_record)["candidates"]
    assert {c["family"] for c in candidates} <= set(FAMILY_VOCABULARY)
    assert len({c["family"] for c in candidates}) > 1
    assert {tuple(c["chain"]) for c in candidates} >= {("identity",), ("boxcox",), ("shift",), ("shift", "boxcox")}
    for candidate in candidates:
        assert (
            candidate["fit_identifier"] == f"{CLASS}.{STATISTIC}.{candidate['family']}.{'+'.join(candidate['chain'])}"
        )
    assert len({c["fit_identifier"] for c in candidates}) == len(candidates)


def test_a_statistic_is_fitted_to_the_events_that_hold_it_and_the_sample_size_is_published(tmp_path: Path) -> None:
    """Property: a listed null and an unlisted statistic are both missing, and every candidate publishes the count of the values it was fitted to.

    Class: 24 events of which 4 hold a null for `peak` and 6 list no `duration`. Red under a fit that counts the class's
    events as the sample size, treats null as zero, or fills the missing statistic from another.
    """
    peak: list[float | None] = [*_values(24)]
    for position in (2, 9, 14, 20):
        peak[position] = None
    duration: list[float | None] = [*_values(24, low=1.0, seed=3)]
    for position in (0, 5, 6, 7, 8, 23):
        duration[position] = None
    path = _event_set(tmp_path / "e.json", peak, other=duration)

    record = _record(path)

    held_peak, held_duration = sum(v is not None for v in peak), sum(v is not None for v in duration)
    assert held_peak != held_duration != len(peak)
    assert record["classes"][CLASS]["events"] == len(peak)
    assert _statistic(record)["sample_size"] == held_peak
    assert _statistic(record, OTHER_STATISTIC)["sample_size"] == held_duration
    for statistic in (STATISTIC, OTHER_STATISTIC):
        block = _statistic(record, statistic)
        assert block["candidates"]
        assert {c["sample_size"] for c in block["candidates"]} == {block["sample_size"]}


def test_every_statistic_of_every_class_is_fitted_from_the_event_set_alone(tmp_path: Path) -> None:
    """Property: two statistics of one class and a second class all appear in the record, keyed by class then statistic.

    Class: a two-class event set, no selection given. Red under a rule that fits only a first statistic or class, or
    that asks for a selection naming the modelled statistics.
    """
    events = [
        {"id": f"a{i}", "class": "surge", "statistics": {"peak": v, "duration": v + 1.0}}
        for i, v in enumerate(_values(12))
    ] + [{"id": f"b{i}", "class": "rain", "statistics": {"peak": v * 2.0}} for i, v in enumerate(_values(12, seed=9))]
    path = tmp_path / "e.json"
    path.write_text(json.dumps({"events": events}), encoding="utf-8")

    record = _record(path)

    assert set(record["classes"]) == {"surge", "rain"}
    assert set(record["classes"]["surge"]["statistics"]) == {"peak", "duration"}
    assert set(record["classes"]["rain"]["statistics"]) == {"peak"}
    assert record["classes"]["rain"]["events"] == 12


def test_the_record_states_per_statistic_that_the_choice_is_not_calibrated_and_names_no_winner(tmp_path: Path) -> None:
    """Property: each statistic carries the not-calibrated statement, and no field names a winner or a p-value for the search.

    Class: a two-statistic event set. Red under a record that publishes a best fit, a selection-level p, or omits
    the statement on one statistic.
    """
    record = _record(_event_set(tmp_path / "e.json", other=_values(24, seed=4)))

    for statistic in (STATISTIC, OTHER_STATISTIC):
        block = _statistic(record, statistic)
        assert "not calibrated" in block["choice_calibrated"]
        assert not {"winner", "best", "selected", "search_pvalue", "pvalue"} & set(block)
    assert not {"winner", "best", "selected"} & set(record)


def test_the_thresholds_are_written_beside_every_calibration_in_the_tables_order(tmp_path: Path) -> None:
    """Property: the table's two thresholds are in the record and inside each candidate's calibration block.

    Class: thresholds (0.03, 0.2) under the legacy screen. Red under a record that writes other thresholds, one
    threshold, or that leaves the thresholds off the candidate.
    """
    record = _record(_event_set(tmp_path / "e.json"), _table(thresholds=(0.03, 0.2)))

    assert record["pvalue_thresholds"] == [0.03, 0.2]
    candidates = _statistic(record)["candidates"]
    assert candidates
    assert all(c["calibration"]["pvalue_thresholds"] == [0.03, 0.2] for c in candidates)


def test_a_shifted_candidate_records_the_guaranteed_bound_and_its_source_and_an_unshifted_one_neither(
    bounded_record: dict[str, Any],
) -> None:
    """Property: on the current side a shifted candidate records the published bound and `guaranteed-bound`.

    Class: a published lower bound of 1.5 below a sample whose minimum is above 3. Red under a bound taken from the
    sample minimum, a bound recorded without its source, or an unshifted candidate that carries a bound.
    """
    assert min(_values()) != BOUND

    candidates = _statistic(bounded_record)["candidates"]

    shifted = [c for c in candidates if "shift" in c["chain"]]
    plain = [c for c in candidates if "shift" not in c["chain"]]
    assert shifted and plain
    assert all(c["bound_source"] == GUARANTEED_BOUND and c["bound"] == BOUND for c in shifted)
    assert all(c["bound_source"] is None and c["bound"] is None for c in plain)


def test_the_pre_refactor_side_reads_the_class_sample_minimum_whatever_the_event_set_publishes(tmp_path: Path) -> None:
    """Property: under the pre-refactor side a shifted candidate records the sample minimum and `sample-minimum`, ignoring a published bound.

    Class: an event set publishing a bound of 1.5, and one publishing none, both under the pre-refactor selection. Red
    under a pre-refactor side that refuses for want of a table or that reads the published bound.
    """
    values = _values()

    for path in (_bounded(tmp_path, "with.json", values), _event_set(tmp_path / "without.json", values)):
        record = _record(path, sides=PRE_REFACTOR_BOUNDS)
        shifted = [c for c in _statistic(record)["candidates"] if "shift" in c["chain"]]
        assert shifted
        assert all(c["bound_source"] == SAMPLE_MINIMUM and c["bound"] == min(values) for c in shifted)
        assert record["routes"]["fit_bounds_side"] == "pre_refactor"


@pytest.mark.parametrize(
    ("bounds", "fragment"),
    [
        (None, "no guaranteed bounds"),
        ({"other-class": {STATISTIC: 0.0}}, "no guaranteed bound for this class and statistic"),
        ({CLASS: {OTHER_STATISTIC: 0.0}}, "no guaranteed bound for this class and statistic"),
        ({CLASS: {STATISTIC: 100.0}}, "violates"),
    ],
)
def test_a_shifted_candidate_is_refused_before_fitting_naming_the_class_and_statistic(
    tmp_path: Path, bounds: dict[str, Any] | None, fragment: str
) -> None:
    """Property: with no table, no entry for the class or the statistic, or a bound the sample violates, the shifted chains are refused and named, and none is fitted.

    Class: each of four refusal causes. Red under a refusal that omits the class or the statistic from the message,
    that fits the shifted chains anyway, or that also drops the chains needing no bound.
    """
    block = _statistic(_record(_event_set(tmp_path / "e.json", bounds=bounds)))

    shifted_refusals = [r for r in block["refused_chains"] if "shift" in r["chain"]]
    assert shifted_refusals
    for refusal in shifted_refusals:
        assert repr(CLASS) in refusal["reason"] and repr(STATISTIC) in refusal["reason"]
        assert fragment in refusal["reason"]
    assert not [c for c in block["candidates"] if "shift" in c["chain"]]
    assert ("identity",) in {tuple(c["chain"]) for c in block["candidates"]}


def test_a_sample_below_a_published_lower_bound_refuses_the_bounded_chains_and_one_on_it_does_not(
    tmp_path: Path,
) -> None:
    """Property: a value equal to the bound is admitted, and a value below it refuses the shift.

    Class: a bound equal to the sample minimum, then a bound just above it. Red under a strict comparison that refuses
    the boundary, or a check that never compares the sample with the bound.
    """
    values = _values()
    on_bound = _event_set(tmp_path / "on.json", values, bounds={CLASS: {STATISTIC: min(values)}})
    above = _event_set(tmp_path / "above.json", values, bounds={CLASS: {STATISTIC: min(values) + 1e-3}})

    admitted = _statistic(_record(on_bound))
    refused = _statistic(_record(above))

    assert [c for c in admitted["candidates"] if "shift" in c["chain"]]
    assert not [c for c in refused["candidates"] if "shift" in c["chain"]]


def test_the_bound_functions_return_the_published_bound_or_refuse_as_the_pair_states() -> None:
    """Property: the current side returns the published bound or refuses with the named error; the pre-refactor side returns the class minimum below and no upper bound for a statistic of the class's own.

    Class: direct calls of the two registered functions. Red under a current side that falls back to the minimum, or a
    pre-refactor side that invents an upper bound.
    """
    sample = np.asarray(_values())
    samples = {CLASS: {STATISTIC: sample}}

    assert guaranteed_bound(samples, CLASS, STATISTIC, {CLASS: {STATISTIC: 2.0}}, "lower").value == 2.0
    with pytest.raises(CandidateBoundError, match=CLASS):
        guaranteed_bound(samples, CLASS, STATISTIC, None, "lower")
    with pytest.raises(CandidateBoundError, match=STATISTIC):
        guaranteed_bound(samples, CLASS, STATISTIC, {CLASS: {}}, "lower")
    assert sample_minimum_bound(samples, CLASS, STATISTIC, None, "lower").value == float(sample.min())
    with pytest.raises(CandidateBoundError):
        sample_minimum_bound(samples, CLASS, STATISTIC, None, "upper")


def test_the_pre_refactor_upper_bound_is_the_other_driver_classs_smallest_thresholded_value() -> None:
    """Property: the legacy reflection of a cross-driver statistic is about the other driver's smallest event.

    Class: a rain event's surge peak and a surge event's rain window depth, then the same with no event of the other
    class. Red under a bound read from the reflected sample itself, or one offered where the other class is empty.
    """
    samples = {
        "rain": {"window_depth_12h": np.asarray([54.0, 80.0]), "surge_peak": np.asarray([0.4, 1.9])},
        "surge": {"peak": np.asarray([3.1, 2.6]), "rain_window_depth_12h": np.asarray([3.0, 20.0])},
    }

    assert sample_minimum_bound(samples, "rain", "surge_peak", None, "upper").value == 2.6
    assert sample_minimum_bound(samples, "surge", "rain_window_depth_12h", None, "upper").value == 54.0
    for event_class, statistic in (("rain", "surge_peak"), ("surge", "rain_window_depth_12h")):
        with pytest.raises(CandidateBoundError, match="holds none"):
            sample_minimum_bound({event_class: samples[event_class]}, event_class, statistic, None, "upper")


def test_finalists_calibrate_only_the_lowest_bic_candidates_and_the_statistic_says_so(
    tmp_path: Path, bounded_record: dict[str, Any]
) -> None:
    """Property: with `calibration_finalists` = k only the k candidates of lowest BIC carry a calibration, and the statistic names the scope.

    Class: k = 3 against the uncapped record. Red under a cap that calibrates the first k in grid order, that keeps
    all of them, or that does not state the scope.
    """
    capped = _statistic(_record(_bounded(tmp_path), _table(finalists=3)))
    full = _statistic(bounded_record)

    assert capped["calibration_scope"] == FINALISTS_SCOPE and capped["calibration_finalists"] == 3
    assert full["calibration_scope"] == ALL_CANDIDATES_SCOPE
    calibrated = {c["fit_identifier"] for c in capped["candidates"] if c["calibration"] is not None}
    ranked = sorted(
        (c for c in full["candidates"] if c["metrics"]["bic"] is not None), key=lambda c: c["metrics"]["bic"]
    )
    assert calibrated == {c["fit_identifier"] for c in ranked[:3]}
    assert all(c["calibration"] is not None for c in full["candidates"])


def test_a_candidates_bootstrap_p_value_does_not_depend_on_which_other_candidates_ran(tmp_path: Path) -> None:
    """Property: the bootstrap p-value of a candidate is the same whether every candidate was calibrated or only two finalists.

    Class: one seed, the parametric bootstrap, the uncapped run against `calibration_finalists` = 2. Red under one
    shared generator drawn in grid order, where capping the candidates changes the stream each one reads.
    """
    path = _bounded(tmp_path, values=_values(18))
    bootstrap: dict[str, Any] = {"calibration": PARAMETRIC_BOOTSTRAP_ROUTE, "replicates": 9}

    capped = _statistic(_record(path, _table(finalists=2, **bootstrap), seed=21))
    full = _statistic(_record(path, _table(**bootstrap), seed=21))

    by_identifier = {c["fit_identifier"]: c["calibration"] for c in full["candidates"]}
    calibrated = [c for c in capped["candidates"] if c["calibration"] is not None]
    assert len(calibrated) == 2
    for candidate in calibrated:
        assert candidate["calibration"] == by_identifier[candidate["fit_identifier"]]
        assert candidate["calibration"]["route"] == PARAMETRIC_BOOTSTRAP_ROUTE


def test_one_seed_reproduces_the_record_and_another_seed_moves_the_bootstrap_p_values(tmp_path: Path) -> None:
    """Property: one seed gives an identical record and another seed changes it.

    Class: the parametric bootstrap under two seeds. Red under a rule that ignores the keyring's seed, or draws from
    global state.
    """
    path = _bounded(tmp_path, values=_values(18))
    table = _table(calibration=PARAMETRIC_BOOTSTRAP_ROUTE, finalists=1)

    first, again, other = _record(path, table, seed=1), _record(path, table, seed=1), _record(path, table, seed=2)

    assert first == again
    assert first != other


def test_the_legacy_routes_carry_the_legacy_scales_and_screens_and_a_declined_row_is_null(tmp_path: Path) -> None:
    """Property: under the pre-refactor routes each candidate carries a legacy-route metrics block or null, and the legacy screens as its calibration.

    Class: the `legacy-scales` and `legacy-screen` routes. Red under a record that writes real-space metrics under
    the legacy route, or that raises for a candidate the legacy function declines.
    """
    record = _record(_bounded(tmp_path), _table(metrics=LEGACY_SCALES, calibration=LEGACY_SCREEN_ROUTE))

    candidates = _statistic(record)["candidates"]
    assert record["routes"]["fit_metric_set"] == LEGACY_SCALES
    assert all(c["metrics"] is None or c["metrics"]["route"] == LEGACY_SCALES for c in candidates)
    assert any(c["metrics"] is not None for c in candidates)
    assert all(c["calibration"]["route"] == LEGACY_SCREEN_ROUTE for c in candidates)


def test_a_statistic_no_event_holds_is_published_with_a_zero_sample_and_no_candidate(tmp_path: Path) -> None:
    """Property: a statistic whose every entry is null publishes sample_size 0 and no candidates, and the record is still written.

    Class: all-null `duration` beside a fittable `peak`. Red under a rule that raises for the empty sample, or that
    omits the statistic so the acceptance rule cannot tell it was seen.
    """
    record = _record(_event_set(tmp_path / "e.json", other=[None] * 24))

    empty = _statistic(record, OTHER_STATISTIC)
    assert empty["sample_size"] == 0 and empty["candidates"] == []
    assert _statistic(record)["candidates"]


def test_a_zero_byte_event_set_and_any_other_unreadable_file_is_refused(tmp_path: Path) -> None:
    """Property: a zero-byte file, a missing file, non-JSON, a document with no events list and a repeated event id are each refused as a `CandidateFittingError`, and a zero-byte file gives no record.

    Class: five event-set files. Red under a reader that reads the stub's empty output as an empty document, or accepts a
    document it cannot read as an event set.
    """
    empty = tmp_path / "empty.json"
    empty.write_bytes(b"")
    with pytest.raises(CandidateFittingError):
        _record(empty)

    bad = tmp_path / "bad.json"
    bad.write_text("{not json", encoding="utf-8")
    no_events = tmp_path / "none.json"
    no_events.write_text("{}", encoding="utf-8")
    repeated = tmp_path / "dup.json"
    repeated.write_text(json.dumps({"events": [{"id": "a", "class": "c", "statistics": {}}] * 2}), encoding="utf-8")
    for refused in (empty, tmp_path / "missing.json", bad, no_events, repeated):
        with pytest.raises(CandidateFittingError):
            read_event_set(refused)


def test_the_event_set_reader_refuses_a_malformed_bound_or_quantizer_naming_where_and_reads_a_good_one(
    tmp_path: Path,
) -> None:
    """Property: a bound that is not a finite number and a quantizer that is not a step object are refused naming the statistic, and a good quantizer is read.

    Class: a string bound, a boolean bound, a quantizer with an unknown field, and a valid quantizer. Red under a
    reader that coerces `"2"` to a bound or `true` to 1, or that drops an unknown quantizer field silently.
    """
    for index, bad_bounds in enumerate(({CLASS: {STATISTIC: "2"}}, {CLASS: {STATISTIC: True}})):
        with pytest.raises(CandidateFittingError, match=STATISTIC):
            read_event_set(_event_set(tmp_path / f"b{index}.json", bounds=bad_bounds))
    bad_quantizer = _event_set(tmp_path / "q.json", quantizers={CLASS: {STATISTIC: {"step": 0.5, "extra": 1}}})
    with pytest.raises(CandidateFittingError, match=STATISTIC):
        read_event_set(bad_quantizer)

    good = _event_set(tmp_path / "g.json", quantizers={CLASS: {STATISTIC: {"step": 0.5, "rounding": "floor"}}})

    assert read_event_set(good).quantizers[CLASS][STATISTIC] == Quantizer(0.5, 0.0, "floor")


def test_the_single_sample_fit_applies_the_bound_as_its_shift_and_refuses_a_sample_it_cannot_fit() -> None:
    """Property: a shifted fit carries a shift of minus the bound and reports the family's parameters; a one-value and a non-finite sample are refused.

    Class: a shift of -1.5, a one-value sample and a sample with a NaN. Red under a shift applied with the wrong sign
    and a fit that returns parameters for a sample it cannot estimate.
    """
    sample = np.asarray(_values())

    fit = fit_single_sample(sample, "gamma", ChainSpec(shift=-BOUND))

    assert len(fit.parameters) == 3
    assert fit.chain_map.chain[0].amount == -BOUND
    assert float(fit.chain_map.chain[0].forward(np.asarray([BOUND]))[0]) == 0.0
    for refused in (np.asarray([1.0]), np.asarray([1.0, float("nan"), 2.0])):
        with pytest.raises(CandidateFittingError):
            fit_single_sample(refused, "gamma", ChainSpec())


def test_the_written_record_parses_under_a_strict_reader_and_writes_infinity_as_text(
    tmp_path: Path, bounded_record: dict[str, Any]
) -> None:
    """Property: the written file holds no `NaN` or `Infinity` token and reads back to the record, an infinite bound written as the string "-inf".

    Class: a record holding unbounded real intervals. Red under a writer that emits bare `Infinity`, which another
    reader cannot parse.
    """
    record = bounded_record
    out = tmp_path / "candidate_marginals.json"

    write_candidate_record(out, record)

    def forbid(token: str) -> None:
        raise AssertionError(f"the record writes the bare token {token}")

    assert json.loads(out.read_text(encoding="utf-8"), parse_constant=forbid) == record
    assert any(c["real_interval"][0] == "-inf" for c in _statistic(record)["candidates"])


def test_the_grid_crosses_each_bound_direction_with_and_without_a_box_cox_power() -> None:
    """Property: the grid holds the unbounded, lower-bounded and upper-bounded chain kinds, each with and without Box-Cox.

    Class: the module's grid constant. Red under a grid that drops the Box-Cox variant of a bounded chain.
    """
    bounds = {kind.bound for kind in CHAIN_KINDS}
    assert {(kind.bound, kind.boxcox) for kind in CHAIN_KINDS} == {(b, x) for b in bounds for x in (False, True)}
    assert None in bounds and len(bounds) == 3 and math.isfinite(len(CHAIN_KINDS))


def test_a_guaranteed_lower_bound_of_zero_gives_each_fit_identifier_once_and_records_the_skipped_chains(
    tmp_path: Path,
) -> None:
    """Property: a bound of 0 shifts nothing, so the shifted chains are listed as refused with that reason and no identifier repeats.

    Class: an event set publishing the lower bound 0 for a positive sample. Red under a grid that fits the zero shift
    under the unshifted chain's identifier (the keyed calibration then refuses the repeated identifier).
    """
    record = _record(_event_set(tmp_path / "zero.json", bounds={CLASS: {STATISTIC: 0.0}}))
    entry = _statistic(record)
    identifiers = [c["fit_identifier"] for c in entry["candidates"]]
    assert len(set(identifiers)) == len(identifiers)
    assert not any(c["bound_source"] for c in entry["candidates"])
    zero = [r for r in entry["refused_chains"] if "lower bound is 0" in r["reason"]]
    assert sorted(r["chain"] for r in zero) == [["boxcox"], ["identity"]]
