"""Tests of the pre-selection rule: one record per grid setting for each class, the CVM result with its seed, the screen,
the tau results and the settings that give one model.

The inputs are the fixtures of this folder: `rain` (three statistics, 12 complete events) and `surge` (two statistics, 9
complete events), both under rank pseudo-observations. Every test that counts replicates uses a small B and a small
number of tau draws so the file runs in seconds; the figures the module names are checked as constants.
"""

from __future__ import annotations

import inspect
import json
import math
from pathlib import Path

import numpy as np
import pytest

from multidriver_swg.dependence_modelling import diagnostics
from multidriver_swg.dependence_modelling.artifact import serialise
from multidriver_swg.dependence_modelling.cvm import (
    CANDIDATE_REPLICATES,
    CDF_POINTS,
    NOT_APPLICABLE,
    SCREENED,
    cvm_test,
)
from multidriver_swg.dependence_modelling.diagnostics import (
    CALIBRATION_LABEL,
    LOW_POWER_STATEMENT,
    DiagnosticsError,
    pre_selection,
    setting_key,
    write_diagnostics,
)
from multidriver_swg.dependence_modelling.fit import FitError, refit
from multidriver_swg.dependence_modelling.fit_input import read_fit_input
from multidriver_swg.dependence_modelling.sampling import sample
from multidriver_swg.generator_validation import shared_tests
from multidriver_swg.generator_validation.routes import resolve_routes
from multidriver_swg.run_configuration import DependenceSelection, FitIdentifier, FitSetting, seeded_generator

FIXTURES = Path(__file__).parent / "fixtures"
VOCABULARY = json.loads((FIXTURES / "modelled_statistics.json").read_text(encoding="utf-8"))
ACCEPTED = FIXTURES / "accepted_marginals.json"
COPULA = FIXTURES / "copula_input.json"

# Three selection criteria with and without truncation: six settings, listed so that no order of fitted values equals it.
GRID = tuple(
    FitSetting(criterion, "mle", "tau", truncation)
    for criterion in ("bic", "loglik", "aic")
    for truncation in (True, False)
)
B = 3
ROUTES = resolve_routes({"tau_statistic": "kendall_tau_b"})


@pytest.fixture(scope="module", autouse=True)
def _small_draws():
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(diagnostics, "TAU_SAMPLES", 20)
        patch.setattr(diagnostics, "MARGIN_SAMPLES", 3)
        patch.setattr(diagnostics, "MARGIN_NULL", 2)
        yield


def _generator_for(seed=7):
    return lambda name: seeded_generator(seed, "dependence_modelling", {"event_class": name})[0]


@pytest.fixture(scope="module")
def records(_small_draws):
    return pre_selection(ACCEPTED, COPULA, GRID, _generator_for(), vocabulary=VOCABULARY, replicates=B, routes=ROUTES)


def _table(name):
    rows = json.loads(COPULA.read_text(encoding="utf-8"))["classes"][name]["rows"]
    return np.array(rows)


def test_a_published_input_with_no_selection_leaves_one_record_per_grid_setting_for_each_class_keyed_by_the_setting(
    records,
):
    assert list(records) == ["rain", "surge"]
    for entries in records.values():
        assert [entry["key"] for entry in entries] == [setting_key(setting) for setting in GRID]
        for entry, setting in zip(entries, GRID, strict=True):
            assert entry["setting"] == {
                "selection_criterion": setting.selection_criterion,
                "parametric_method": setting.parametric_method,
                "tree_criterion": setting.tree_criterion,
                "select_trunc_lvl": setting.select_trunc_lvl,
                "conditioning_set": [],
            }
            assert {"log_likelihood", "aic", "bic", "cvm", "margin_screen", "pairwise_tau"} <= set(entry)


def test_the_records_follow_the_grids_order_and_are_not_sorted_by_any_fitted_value(records):
    for entries in records.values():
        for field in ("aic", "bic", "log_likelihood"):
            values = [entry[field] for entry in entries]
            assert values != sorted(values) or len(set(values)) == 1
        p_values = [entry["cvm"]["p_value"] for entry in entries]
        assert p_values != sorted(p_values) or len(set(p_values)) == 1


def test_the_information_criteria_are_those_of_the_refit_vine_on_the_table_it_was_fitted_to(records):
    for name, entries in records.items():
        table = _table(name)
        for entry, setting in zip(entries, GRID, strict=True):
            vine = refit(name, VOCABULARY[name], table, setting, np.random.default_rng(0)).vinecop()
            assert entry["log_likelihood"] == vine.loglik(table)
            assert entry["aic"] == vine.aic(table) and entry["bic"] == vine.bic(table)


def test_a_calibrated_cvm_result_states_b_the_standard_error_the_seed_and_the_conventions(records):
    for entries in records.values():
        for entry in entries:
            cvm = entry["cvm"]
            assert cvm["status"] == "calibrated" and cvm["B"] == B and cvm["n_failed"] == 0
            assert cvm["first_failure"] is None
            assert 1 / (B + 1) <= cvm["p_value"] <= 1.0
            assert cvm["standard_error"] == pytest.approx(math.sqrt(cvm["p_value"] * (1 - cvm["p_value"]) / B))
            assert cvm["verdict"] in ("reject", "fail to reject")
            assert cvm["label"] == CALIBRATION_LABEL and "not calibrated for the choice among settings" in cvm["label"]
            assert (cvm["cdf_points"], cvm["empirical_denominator"]) == (CDF_POINTS, "n + 1")
            assert set(cvm["generator_seed"]) == {"entropy", "spawn_key", "state"}


def test_the_seed_names_the_stream_and_the_state_the_candidates_test_started_from_and_replaying_it_gives_the_result(
    records,
):
    generator, origin = seeded_generator(7, "dependence_modelling", {"event_class": "rain"})
    entries = records["rain"]
    seeds = [entry["cvm"]["generator_seed"] for entry in entries]
    assert all(seed["entropy"] == generator.bit_generator.seed_seq.entropy for seed in seeds)
    assert all(seed["spawn_key"] == list(generator.bit_generator.seed_seq.spawn_key) for seed in seeds)
    # the first candidate's test starts from the untouched stream: the fit draws nothing
    assert seeds[0]["state"] == json.loads(json.dumps(generator.bit_generator.state))
    # the stream advances through the candidates, so each later candidate states a state of its own
    assert len({json.dumps(seed["state"], sort_keys=True) for seed in seeds}) == len(seeds)
    for entry, setting in zip(entries[:3], GRID[:3], strict=True):
        replay = np.random.default_rng(0)
        replay.bit_generator.state = entry["cvm"]["generator_seed"]["state"]
        fitted = refit("rain", VOCABULARY["rain"], _table("rain"), setting, replay)
        result = cvm_test(fitted, _table("rain"), "rank", B, diagnostics.ALPHA, replay)
        assert result.statistic == entry["cvm"]["statistic"] and result.p_value == entry["cvm"]["p_value"]


def test_a_class_draws_from_one_generator_obtained_once_and_the_classes_have_their_own_streams(records):
    calls = []

    def generator_for(name):
        calls.append(name)
        return _generator_for()(name)

    pre_selection(ACCEPTED, COPULA, GRID[:2], generator_for, vocabulary=VOCABULARY, replicates=B, routes=ROUTES)
    assert calls == ["rain", "surge"]
    assert (
        records["rain"][0]["cvm"]["generator_seed"]["spawn_key"]
        != records["surge"][0]["cvm"]["generator_seed"]["spawn_key"]
    )


def test_the_margin_screen_is_not_applicable_under_the_rank_route_and_says_why(records):
    for entries in records.values():
        for entry in entries:
            screen = entry["margin_screen"]
            assert screen["status"] == NOT_APPLICABLE and screen["results"] == []
            assert "uniform by construction" in screen["reason"]


def _fitted_marginal_copula(tmp_path):
    document = json.loads(COPULA.read_text(encoding="utf-8"))
    for entry in document["classes"].values():
        entry["route"] = "fitted-marginal"
    path = tmp_path / "copula.json"
    path.write_text(json.dumps(document), encoding="utf-8")
    return path


def _fitted_accepted(tmp_path):
    """The accepted marginals of the fixtures with the fit each identifier names: a unit gamma, identity chain."""
    document = json.loads(ACCEPTED.read_text(encoding="utf-8"))
    for entry in document["classes"].values():
        for fit in entry["accepted"].values():
            fit.update(family="gamma", parameters=[2.0, 0.0, 1.0], chain=["identity"], chain_constants={}, bound=None)
    path = tmp_path / "accepted.json"
    path.write_text(json.dumps(document), encoding="utf-8")
    return path


def test_under_the_fitted_marginal_route_the_screen_runs_and_the_cvm_result_is_calibrated_by_refitting_the_marginals(
    tmp_path,
):
    out = pre_selection(
        _fitted_accepted(tmp_path),
        _fitted_marginal_copula(tmp_path),
        GRID[:1],
        _generator_for(),
        vocabulary=VOCABULARY,
        replicates=B,
        routes=ROUTES,
    )
    for name, entries in out.items():
        (entry,) = entries
        cvm = entry["cvm"]
        assert cvm["status"] == "calibrated" and cvm["n_failed"] == 0, cvm["first_failure"]
        assert 0 < cvm["p_value"] <= 1 and cvm["standard_error"] is not None and cvm["verdict"] is not None
        assert cvm["label"] == CALIBRATION_LABEL and cvm["B"] == B and cvm["generator_seed"]["entropy"] == 7
        screen = entry["margin_screen"]
        assert screen["status"] == SCREENED
        assert {result["statistic"] for result in screen["results"]} == set(VOCABULARY[name])
        assert all(0 < result["p_value"] <= 1 for result in screen["results"])


def test_the_pairwise_tau_results_are_those_of_the_imported_test_one_per_pair_of_statistics(records):
    assert diagnostics.pairwise_tau_test is shared_tests.pairwise_tau_test
    assert not any(
        "kendalltau" in inspect.getsource(member)
        for _, member in inspect.getmembers(diagnostics, inspect.isfunction)
        if member.__module__ == diagnostics.__name__
    )
    pairs = [pair["columns"] for pair in records["rain"][0]["pairwise_tau"]["pairs"]]
    assert pairs == [["volume", "intensity"], ["volume", "duration"], ["intensity", "duration"]]
    assert [pair["columns"] for pair in records["surge"][0]["pairwise_tau"]["pairs"]] == [
        ["surge_peak", "surge_volume"]
    ]
    for entries in records.values():
        for pair in entries[0]["pairwise_tau"]["pairs"]:
            assert pair["status"] == "tested" and pair["result"] is None and 0 < pair["p_value"] <= 1
    assert records["rain"][0]["pairwise_tau"]["n_samples"] == 20


def test_each_record_names_the_other_settings_that_gave_the_same_model(records):
    for name, entries in records.items():
        texts = [
            json.dumps(
                refit(name, VOCABULARY[name], _table(name), setting, np.random.default_rng(0)).model, sort_keys=True
            )
            for setting in GRID
        ]
        for position, entry in enumerate(entries):
            expected = [
                setting_key(GRID[other])
                for other, text in enumerate(texts)
                if other != position and text == texts[position]
            ]
            assert entry["same_model_settings"] == expected
    # surge has two statistics, so every setting selects the independence model: one model, six settings
    assert all(len(entry["same_model_settings"]) == len(GRID) - 1 for entry in records["surge"])
    assert any(entry["same_model_settings"] == [] for entry in records["rain"])


def test_every_record_carries_the_low_power_sentence(records):
    for entries in records.values():
        assert all(entry["low_power"] == LOW_POWER_STATEMENT for entry in entries)
    assert "low power in the joint upper tail" in LOW_POWER_STATEMENT


def test_the_candidate_replicates_default_to_ninety_nine():
    assert inspect.signature(pre_selection).parameters["replicates"].default == CANDIDATE_REPLICATES == 99


def test_the_output_file_is_written_in_the_serialisation_of_the_joint_models_and_only_when_every_class_is_done(
    tmp_path, records
):
    path = tmp_path / "dependence_diagnostics.json"
    written = pre_selection(
        ACCEPTED, COPULA, GRID, _generator_for(), vocabulary=VOCABULARY, replicates=B, output=path, routes=ROUTES
    )
    assert written == records
    assert path.read_bytes() == serialise(records).encode("utf-8")
    assert json.loads(path.read_text(encoding="utf-8")) == json.loads(json.dumps(records))

    other = tmp_path / "other.json"
    write_diagnostics(other, records)
    assert other.read_bytes() == path.read_bytes()

    refused = tmp_path / "refused.json"
    with pytest.raises(DiagnosticsError):
        pre_selection(ACCEPTED, COPULA, [], _generator_for(), vocabulary=VOCABULARY, output=refused, routes=ROUTES)
    assert not refused.exists()


def test_a_grid_that_is_empty_repeats_a_setting_or_holds_a_non_setting_is_refused():
    with pytest.raises(DiagnosticsError, match="no setting"):
        pre_selection(ACCEPTED, COPULA, [], _generator_for(), vocabulary=VOCABULARY, routes=ROUTES)
    with pytest.raises(DiagnosticsError, match="more than once"):
        pre_selection(
            ACCEPTED, COPULA, [GRID[0], GRID[1], GRID[0]], _generator_for(), vocabulary=VOCABULARY, routes=ROUTES
        )
    with pytest.raises(DiagnosticsError, match="not a FitSetting"):
        pre_selection(ACCEPTED, COPULA, [GRID[0], "aic"], _generator_for(), vocabulary=VOCABULARY, routes=ROUTES)


@pytest.mark.parametrize("generator", [7, None, np.random.RandomState(1)])
def test_a_class_generator_that_is_not_a_generator_is_refused(generator):
    with pytest.raises(TypeError, match="Generator"):
        pre_selection(
            ACCEPTED, COPULA, GRID[:1], lambda name: generator, vocabulary=VOCABULARY, replicates=B, routes=ROUTES
        )


def test_a_setting_that_conditions_on_a_statistic_the_class_lacks_is_refused_naming_the_statistic():
    conditioned = FitSetting("aic", "mle", "tau", False, ("depth",))
    with pytest.raises(FitError, match="depth"):
        pre_selection(
            ACCEPTED, COPULA, [conditioned], _generator_for(), vocabulary=VOCABULARY, replicates=B, routes=ROUTES
        )


def test_the_accepted_input_is_read_as_the_final_fit_reads_it(records):
    placeholder = [
        DependenceSelection(
            name,
            tuple(FitIdentifier(name, statistic, "gamma", ("identity",)) for statistic in statistics),
            GRID[0],
        )
        for name, statistics in VOCABULARY.items()
    ]
    inputs = read_fit_input(ACCEPTED, COPULA, VOCABULARY, placeholder)
    for name, fit_input in inputs.items():
        assert fit_input.route == "rank" and fit_input.table.shape == _table(name).shape
        assert len(records[name]) == len(GRID)


def test_a_missing_statistic_in_the_input_is_refused_before_any_candidate_is_fitted(tmp_path):
    document = json.loads(COPULA.read_text(encoding="utf-8"))
    document["classes"]["rain"]["count"] = None
    broken = tmp_path / "copula.json"
    broken.write_text(json.dumps(document), encoding="utf-8")
    calls = []
    with pytest.raises(ValueError, match="count"):
        pre_selection(
            ACCEPTED,
            broken,
            GRID,
            lambda name: calls.append(name) or _generator_for()(name),
            vocabulary=VOCABULARY,
            routes=ROUTES,
        )
    assert calls == []


def test_each_record_publishes_the_simulated_sample_of_its_model_and_the_observed_rows(records):
    for name, entries in records.items():
        for entry, setting in zip(entries, GRID, strict=True):
            assert entry["observed_pseudo_observations"] == {
                "statistics": VOCABULARY[name],
                "rows": _table(name).tolist(),
            }
            published = entry["simulated_sample"]
            assert published["statistics"] == VOCABULARY[name] and published["n"] == 1000
            replay = np.random.default_rng(0)
            replay.bit_generator.state = published["generator_seed"]["state"]
            fitted = refit(name, VOCABULARY[name], _table(name), setting, np.random.default_rng(0))
            assert published["rows"] == sample(fitted, 1000, replay).tolist()


def test_the_sampling_pass_moves_no_field_that_existed_before_it(records, monkeypatch):
    monkeypatch.setattr(diagnostics, "_publish_samples", lambda *arguments: None)
    without = pre_selection(
        ACCEPTED, COPULA, GRID, _generator_for(), vocabulary=VOCABULARY, replicates=B, routes=ROUTES
    )
    added = {"simulated_sample", "observed_pseudo_observations"}
    assert without == {
        name: [{field: value for field, value in entry.items() if field not in added} for entry in entries]
        for name, entries in records.items()
    }
