"""Tests of the stored models of the original run: the reader through a path key, the draws with the original seed and the
original copula input and the agreement with a re-fit.

The stored files are written here as the original run wrote them, the vine library's own JSON text, from vines fitted to
the fixture tables, so each test runs the installed library on real model text. The tests on the estate's files (the three
stored models and the original copula input) run when the environment names a binding document and the keys that resolve.
Without them they are skipped with their reason, and under `MULTIDRIVER_SWG_REQUIRE_ESTATE=1` the same absence is a failure,
so a run that must prove the two routes cannot pass by skipping them.
"""

from __future__ import annotations

import hashlib
import json
import os
import warnings
from pathlib import Path

import numpy as np
import pytest
import pyvinecopulib as pv
from scipy import stats

from multidriver_swg.dependence_modelling.artifact import JointModelArtifact
from multidriver_swg.dependence_modelling.fit import refit
from multidriver_swg.dependence_modelling.pre_refactor_models import (
    DRAW_THREADS,
    LEGACY_SEED,
    ORIGINAL_FIT_SETTINGS,
    STORED_MODEL_TYPES,
    StoredModel,
    StoredModelsError,
    compare_models,
    copula_input_file_name,
    legacy_draws,
    read_original_copula_input,
    read_stored_models,
    stored_file_name,
)
from multidriver_swg.dependence_modelling.seed import vine_seeds
from multidriver_swg.run_configuration import FitSetting
from multidriver_swg.run_configuration.path_resolver import (
    BINDING_RULE,
    PathBindings,
    PathKey,
    PathResolutionError,
    UnboundPathKeyError,
    load_bindings,
)

FIXTURES = Path(__file__).parent / "fixtures"
SETTING = FitSetting("aic", "mle", "tau", False)
KEY = PathKey.parse("test.fits.vinecop_folder")
STATISTICS = {
    "rain": ("volume", "intensity", "duration"),
    "surge": ("surge_peak", "surge_volume"),
}


def _table(name):
    rows = json.loads((FIXTURES / "copula_input.json").read_text(encoding="utf-8"))["classes"][name]["rows"]
    return np.array(rows)


def _refit(name, setting=SETTING):
    return refit(name, STATISTICS[name], _table(name), setting, np.random.default_rng(0))


@pytest.fixture
def stored_folder(tmp_path):
    """Three stored files as the original run wrote them: the library's JSON text of a vine, one file per event type."""
    folder = tmp_path / "fits"
    folder.mkdir()
    sources = {"compound_events": "rain", "rain_events": "rain", "surge_events": "surge"}
    for event_type, source in sources.items():
        (folder / stored_file_name(event_type)).write_text(_refit(source).vinecop().to_json(), encoding="utf-8")
    return folder


def _bindings(folder):
    return PathBindings({"rule": BINDING_RULE, "paths": {str(KEY): str(folder)}}), "bindings.toml"


def test_the_three_stored_models_are_read_through_the_path_key_and_keyed_by_event_type(stored_folder):
    bindings, document = _bindings(stored_folder)
    models = read_stored_models(KEY, bindings, document)
    assert tuple(models) == STORED_MODEL_TYPES == ("compound_events", "rain_events", "surge_events")
    for event_type, model in models.items():
        assert isinstance(model, StoredModel) and model.event_type == event_type
        assert model.path == stored_folder / f"vinecop_params_{event_type}.json"
        assert model.text == model.path.read_text(encoding="utf-8")
        assert json.loads(model.vine.to_json()) == model.content()
    assert models["surge_events"].vine.dim == 2 and models["rain_events"].vine.dim == 3


def test_a_key_the_binding_document_does_not_bind_is_refused_by_the_resolver_and_no_path_is_guessed(tmp_path):
    bindings = PathBindings({"rule": BINDING_RULE, "paths": {"other.project.kind": str(tmp_path)}})
    with pytest.raises(UnboundPathKeyError, match="other.project.kind"):
        read_stored_models(KEY, bindings, "bindings.toml")


def test_a_folder_lacking_a_stored_file_is_refused_naming_the_missing_files(stored_folder):
    (stored_folder / stored_file_name("rain_events")).unlink()
    bindings, document = _bindings(stored_folder)
    with pytest.raises(StoredModelsError, match="vinecop_params_rain_events.json"):
        read_stored_models(KEY, bindings, document)


@pytest.mark.parametrize("text", ["not json", '{"not": "a vine"}', "[]"])
def test_a_stored_file_the_library_cannot_load_is_refused_naming_the_file(stored_folder, text):
    (stored_folder / stored_file_name("surge_events")).write_text(text, encoding="utf-8")
    bindings, document = _bindings(stored_folder)
    with pytest.raises(StoredModelsError, match="vinecop_params_surge_events.json"):
        read_stored_models(KEY, bindings, document)


def test_the_legacy_draw_is_the_libraries_own_seeding_with_the_literal_seed_on_one_thread(stored_folder):
    model = read_stored_models(KEY, *_bindings(stored_folder))["rain_events"]
    assert (LEGACY_SEED, DRAW_THREADS) == (24, 1)
    drawn = legacy_draws(model, 50)
    assert drawn.shape == (50, 3)
    assert np.array_equal(drawn, model.vine.sample(50, seeds=[24], num_threads=1))
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", DeprecationWarning)
        assert np.array_equal(drawn, model.vine.simulate(50, seeds=[24], num_threads=1))
    assert np.array_equal(drawn, legacy_draws(model, 50))
    assert not np.array_equal(drawn, model.vine.sample(50, seeds=[25], num_threads=1))


def test_the_legacy_draw_names_the_seed_and_the_thread_count_of_every_library_call():
    calls = []

    class Recorder:
        def simulate(self, n, **kwargs):
            calls.append((n, kwargs))
            return np.zeros((n, 2))

    legacy_draws(Recorder(), 7)
    assert calls == [(7, {"seeds": [24], "num_threads": 1})]


@pytest.mark.parametrize("size", [0, -1, True, 2.5, None])
def test_a_draw_size_that_is_not_a_positive_whole_number_is_refused(stored_folder, size):
    model = read_stored_models(KEY, *_bindings(stored_folder))["surge_events"]
    with pytest.raises(StoredModelsError, match="number of vectors"):
        legacy_draws(model, size)


def test_a_stored_model_and_a_re_fit_of_its_own_input_under_its_own_setting_are_identical_and_draw_the_same(
    stored_folder,
):
    stored = read_stored_models(KEY, *_bindings(stored_folder))["rain_events"]
    agreement = compare_models(stored, _refit("rain"), 200)
    assert agreement.identical and agreement.same_structure
    assert agreement.max_parameter_difference == 0.0 and agreement.max_draw_difference == 0.0
    assert agreement.n_draws == 200 and agreement.agrees(0.0)


def _perturbed(stored, amount):
    """The stored model with the three parameters of its first parametric pair copula moved by `amount`."""
    content = stored.content()
    parameters = content["pair copulas"]["tree0"]["pc0"]["par"]
    parameters["data"] = [value + amount for value in parameters["data"]]
    text = json.dumps(content)
    return StoredModel(stored.event_type, stored.path, text, pv.Vinecop.from_json(text))


def test_a_stored_model_whose_numbers_differ_slightly_agrees_within_a_tolerance_and_not_below_it(stored_folder):
    stored = read_stored_models(KEY, *_bindings(stored_folder))["rain_events"]
    refitted = _refit("rain")
    moved = _perturbed(stored, 1e-6)
    agreement = compare_models(moved, refitted, 200)
    assert not agreement.identical and agreement.same_structure
    assert 0 < agreement.max_parameter_difference <= 2e-6
    assert agreement.agrees(1e-3) and not agreement.agrees(1e-9)


def test_a_stored_model_of_another_structure_agrees_with_nothing_and_reports_an_infinite_difference(stored_folder):
    stored = read_stored_models(KEY, *_bindings(stored_folder))["surge_events"]
    agreement = compare_models(stored, _refit("rain"), 50)
    assert not agreement.identical and not agreement.same_structure
    assert agreement.max_parameter_difference == float("inf") and not agreement.agrees(1e9)


def test_a_re_fit_under_another_setting_that_selects_another_model_is_told_apart_from_a_stored_one(stored_folder):
    stored = read_stored_models(KEY, *_bindings(stored_folder))["rain_events"]
    other = _refit("rain", FitSetting("loglik", "mle", "tau", True))
    same_model = stored.content() == other.model
    agreement = compare_models(stored, other, 100)
    assert agreement.identical == same_model


def test_the_agreement_is_computed_on_the_joint_model_artifact_the_current_side_publishes(stored_folder):
    stored = read_stored_models(KEY, *_bindings(stored_folder))["rain_events"]
    assert isinstance(_refit("rain"), JointModelArtifact)
    assert compare_models(stored, _refit("rain"), 10).n_draws == 10


REQUIRE_ESTATE = "MULTIDRIVER_SWG_REQUIRE_ESTATE"


def _absent(reason: str):
    """The estate is not there: a failure when the environment requires it, a skip with the reason when it does not."""
    if os.environ.get(REQUIRE_ESTATE) == "1":
        pytest.fail(f"{REQUIRE_ESTATE} is 1 and {reason}", pytrace=False)
    pytest.skip(reason)


def _estate(key_variable: str, read, what: str):
    """`read` applied to the key the environment names under `key_variable`, resolved in the binding document it names."""
    document, key = os.environ.get("MULTIDRIVER_SWG_PATH_BINDINGS"), os.environ.get(key_variable)
    if not document or not key:
        _absent(
            f"the path key of the {what} does not resolve: MULTIDRIVER_SWG_PATH_BINDINGS and {key_variable} "
            "name no binding document and key on this machine"
        )
    try:
        return read(PathKey.parse(key), load_bindings(document), document)
    except PathResolutionError as error:
        _absent(f"the path key of the {what} does not resolve: {error}")


def _estate_models():
    return _estate("MULTIDRIVER_SWG_STORED_FITS_KEY", read_stored_models, "stored fit files")


def _estate_inputs():
    return _estate("MULTIDRIVER_SWG_COPULA_INPUT_KEY", read_original_copula_input, "original copula input")


def test_an_absent_estate_skips_without_the_requiring_variable_and_fails_with_it(monkeypatch):
    monkeypatch.delenv("MULTIDRIVER_SWG_PATH_BINDINGS", raising=False)
    monkeypatch.delenv("MULTIDRIVER_SWG_STORED_FITS_KEY", raising=False)
    monkeypatch.delenv(REQUIRE_ESTATE, raising=False)
    with pytest.raises(pytest.skip.Exception, match="name no binding document"):
        _estate_models()
    monkeypatch.setenv(REQUIRE_ESTATE, "1")
    with pytest.raises(pytest.fail.Exception, match="name no binding document"):
        _estate_models()
    monkeypatch.setenv(REQUIRE_ESTATE, "0")
    with pytest.raises(pytest.skip.Exception):
        _estate_models()


def test_the_three_stored_fit_files_of_the_original_run_read_and_regenerate_their_draws_with_the_legacy_seed():
    models = _estate_models()
    assert tuple(models) == STORED_MODEL_TYPES
    for model in models.values():
        first = legacy_draws(model, 100)
        assert first.shape == (100, model.vine.dim)
        assert np.array_equal(first, legacy_draws(model, 100))


# ---- the original copula input -------------------------------------------------------------------------------------

STORED_SHA256 = {
    "compound_events": "d56a4fe64c82f0bded73af848a454eb1a26c94d73178f28e92042e4f4e757b1b",
    "rain_events": "0b06a50a2bb6ec6fefbff6789b8f5d598d2525148e314c93be38aa2c107cc87e",
    "surge_events": "fbff178ce945e1c9c5b438945e857a27f71b779bd770efeebfea51605c8bf11a",
}
ORIGINAL_ROWS = {"compound_events": 18, "rain_events": 48, "surge_events": 46}

INPUT_HEADER = "event_type,observation_id,data,data_source,cdf_fit,cdf_emp\n"


def _input_file(folder: Path, event_type: str, cells) -> None:
    """A `{type}_empirical_vs_fitted.csv` holding the given `(observation, statistic, cdf_fit)` cells, in the order given."""
    lines = [f"{event_type},{observation},{data},source,{value},0.5\n" for observation, data, value in cells]
    (folder / copula_input_file_name(event_type)).write_text(INPUT_HEADER + "".join(lines), encoding="utf-8")


@pytest.fixture
def input_folder(tmp_path):
    """Three input files: two statistics each, observations 2, 10 and 1 (written out of order), and `rain_events` lacking one value."""
    folder = tmp_path / "inputs"
    folder.mkdir()
    for event_type in STORED_MODEL_TYPES:
        _input_file(
            folder,
            event_type,
            [(2, "b", 0.2), (10, "b", 0.9), (1, "b", 0.1), (2, "a", 0.3), (10, "a", 0.8), (1, "a", 0.4)],
        )
    _input_file(folder, "rain_events", [(2, "b", 0.2), (10, "b", 0.9), (1, "b", 0.1), (2, "a", 0.3), (1, "a", 0.4)])
    return folder


def test_the_original_input_is_the_pivot_the_legacy_reader_builds_columns_and_rows_in_ascending_order(input_folder):
    inputs = read_original_copula_input(KEY, *_bindings(input_folder))
    assert tuple(inputs) == STORED_MODEL_TYPES
    compound = inputs["compound_events"]
    assert compound.statistics == ("a", "b")
    assert compound.table.tolist() == [[0.4, 0.1], [0.3, 0.2], [0.8, 0.9]]  # observations 1, 2, 10: numbers, not text
    assert not compound.table.flags.writeable


def test_a_row_with_a_value_missing_is_dropped_whether_the_cell_is_absent_or_empty(input_folder):
    rain = read_original_copula_input(KEY, *_bindings(input_folder))["rain_events"]
    assert rain.table.tolist() == [[0.4, 0.1], [0.3, 0.2]]
    _input_file(input_folder, "surge_events", [(1, "a", 0.4), (1, "b", 0.1), (2, "a", ""), (2, "b", 0.2)])
    assert read_original_copula_input(KEY, *_bindings(input_folder))["surge_events"].table.tolist() == [[0.4, 0.1]]


def test_a_missing_input_file_is_refused_naming_it_and_an_unbound_key_is_refused_by_the_resolver(
    input_folder, tmp_path
):
    (input_folder / copula_input_file_name("surge_events")).unlink()
    with pytest.raises(StoredModelsError, match="surge_events_empirical_vs_fitted.csv"):
        read_original_copula_input(KEY, *_bindings(input_folder))
    bindings = PathBindings({"rule": BINDING_RULE, "paths": {"other.project.kind": str(tmp_path)}})
    with pytest.raises(UnboundPathKeyError, match="other.project.kind"):
        read_original_copula_input(KEY, bindings, "bindings.toml")


@pytest.mark.parametrize(
    ("cells", "needle"),
    [
        ([(1, "a", 0.1), (1, "a", 0.2)], "repeats the observation"),
        ([(1, "a", "not-a-number")], "not a number"),
    ],
    ids=["duplicate-cell", "text-value"],
)
def test_an_input_file_a_pivot_cannot_place_is_refused_naming_the_line(input_folder, cells, needle):
    _input_file(input_folder, "compound_events", cells)
    with pytest.raises(StoredModelsError, match=needle) as caught:
        read_original_copula_input(KEY, *_bindings(input_folder))
    assert "compound_events_empirical_vs_fitted.csv" in str(caught.value)


def test_an_input_file_lacking_a_column_the_legacy_reader_needs_is_refused_naming_the_column(input_folder):
    (input_folder / copula_input_file_name("compound_events")).write_text(
        "observation_id,data\n1,a\n", encoding="utf-8"
    )
    with pytest.raises(StoredModelsError, match="cdf_fit"):
        read_original_copula_input(KEY, *_bindings(input_folder))


def test_the_original_fit_settings_are_those_of_the_control_test_files_the_stored_files_copy():
    assert {
        "compound_events": FitSetting("loglik", "mle", "hoeffd", False),
        "rain_events": FitSetting("loglik", "mle", "tau", False),
        "surge_events": FitSetting("loglik", "mle", "tau", True),
    } == ORIGINAL_FIT_SETTINGS
    assert tuple(ORIGINAL_FIT_SETTINGS) == STORED_MODEL_TYPES


# ---- the two routes on the original files ---------------------------------------------------------------------------


def test_each_stored_file_is_the_file_the_study_stored_and_its_loglik_on_the_original_input_is_the_one_it_records():
    models, inputs = _estate_models(), _estate_inputs()
    for event_type, model in models.items():
        assert hashlib.sha256(model.path.read_bytes()).hexdigest() == STORED_SHA256[event_type], event_type
        original = inputs[event_type]
        assert len(original.table) == ORIGINAL_ROWS[event_type] == model.content()["nobs_"], event_type
        assert model.vine.loglik(np.asfortranarray(original.table)) == pytest.approx(
            model.content()["loglik"], rel=1e-4
        ), event_type


N_DRAWS = 20_000


def _two_standard_errors(n: int) -> float:
    """Two sampling standard errors of Kendall's tau at `n` observations under independence."""
    return 2 * float(np.sqrt(2 * (2 * n + 5) / (9 * n * (n - 1))))


def test_the_stored_and_the_re_fitted_model_of_each_event_type_agree_in_every_pairwise_kendall_tau_within_two_standard_errors(
    record_property,
):
    """Property: for each original event type, a re-fit on the current library of the original input under the original setting agrees with the stored model in every pairwise Kendall's tau of 20,000 draws each, within two sampling standard errors of tau at the original row count; the structural comparison is reported.

    Class: the three original models. Why: the re-fit does not reproduce the stored parameters on this library, and what the
    two routes must share is the dependence they describe, which tau measures.
    Kills: a re-fit under another setting, a table in another column order, or a stored model read as another event type.
    Second implementation: other seeds for the draws; the bound is statistical, set by the original row count.
    """
    models, inputs = _estate_models(), _estate_inputs()
    generator = np.random.default_rng(20240117)
    for event_type, model in models.items():
        original = inputs[event_type]
        n = len(original.table)
        refitted = refit(event_type, original.statistics, original.table, ORIGINAL_FIT_SETTINGS[event_type], generator)
        agreement = compare_models(model, refitted, 1000)
        record_property(f"compare_models_{event_type}", repr(agreement))
        print(f"{event_type}: compare_models {agreement!r}")
        stored_draws = np.asarray(model.vine.sample(N_DRAWS, seeds=vine_seeds(generator), num_threads=DRAW_THREADS))
        refit_draws = np.asarray(
            refitted.vinecop().sample(N_DRAWS, seeds=vine_seeds(generator), num_threads=DRAW_THREADS)
        )
        bound = _two_standard_errors(n)
        for first in range(stored_draws.shape[1]):
            for second in range(first + 1, stored_draws.shape[1]):
                stored_tau = stats.kendalltau(stored_draws[:, first], stored_draws[:, second])[0]
                refit_tau = stats.kendalltau(refit_draws[:, first], refit_draws[:, second])[0]
                assert abs(stored_tau - refit_tau) <= bound, (
                    f"{event_type}: columns {original.statistics[first]!r} and {original.statistics[second]!r} differ in "
                    f"Kendall's tau by {abs(stored_tau - refit_tau):.4f}, more than {bound:.4f}"
                )
