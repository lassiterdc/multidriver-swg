"""Independent checks of the original copula input reader, the original fit settings and the agreement property of the two routes.

The reader is compared with the legacy reader's own steps (`pandas.read_csv`, `pivot`, `dropna`) written here, on files made here
and, when the environment names them, on the study's three files. The agreement property is written out here from the stated
bound, and shown to separate a re-fit from a model that disagrees, so a test of the property can fail.
"""

from __future__ import annotations

import os
import warnings
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
from scipy import stats

from multidriver_swg.dependence_modelling.fit import refit
from multidriver_swg.dependence_modelling.pre_refactor_models import (
    DRAW_THREADS,
    ORIGINAL_FIT_SETTINGS,
    STORED_MODEL_TYPES,
    StoredModelsError,
    copula_input_file_name,
    read_original_copula_input,
    read_stored_models,
)
from multidriver_swg.dependence_modelling.seed import vine_seeds
from multidriver_swg.run_configuration.path_resolver import (
    BINDING_RULE,
    PathBindings,
    PathKey,
    load_bindings,
)

KEY = PathKey.parse("norfolk.old_swg_reproduction.copula_input_marginal_fits")
HEADER = "event_type,observation_id,data,data_source,cdf_fit,cdf_emp\n"


def _legacy(path: Path) -> pd.DataFrame:
    """The legacy reader's steps: the three columns, a pivot of `cdf_fit` by observation and statistic, rows with a gap dropped."""
    frame = pd.read_csv(path, float_precision="round_trip")[["observation_id", "data", "cdf_fit"]]
    return frame.pivot(index="observation_id", columns="data", values="cdf_fit").dropna()


def _write(folder: Path, event_type: str, rows) -> Path:
    path = folder / copula_input_file_name(event_type)
    path.write_text(HEADER + "".join(f"{event_type},{o},{d},src,{v},0.5\n" for o, d, v in rows), encoding="utf-8")
    return path


def _folder(tmp_path: Path, rows) -> tuple[Path, PathBindings]:
    folder = tmp_path / "inputs"
    folder.mkdir()
    for event_type in STORED_MODEL_TYPES:
        _write(folder, event_type, rows)
    return folder, PathBindings({"rule": BINDING_RULE, "paths": {str(KEY): str(folder)}})


def test_the_reader_equals_the_legacy_pivot_exactly_on_shuffled_numeric_ids_long_floats_and_gaps(tmp_path):
    """Property: for observation ids that sort differently as numbers and as text, statistics out of order, 17-digit values and cells that are absent or empty, the reader's columns, row order and values equal the legacy pivot with its gaps dropped.

    Class: the layouts a `{type}_empirical_vs_fitted.csv` takes. Why it is required: the order of the columns is the order of the vine's variables, so a different order fits another model.
    Kills: ids sorted as text, statistics in file order, a value rounded on parsing, a gap kept or filled.
    """
    rng = np.random.default_rng(3)
    ids = rng.permutation([1, 2, 3, 9, 10, 11, 100, 101, 7, 20, 21, 5])
    rows = [(int(i), s, repr(float(rng.uniform(1e-6, 1 - 1e-6)))) for i in ids for s in ("zz", "b", "m10", "m9")]
    rows[5] = (rows[5][0], rows[5][1], "")
    del rows[17]
    folder, bindings = _folder(tmp_path, rows)
    legacy = _legacy(folder / copula_input_file_name("rain_events"))
    read = read_original_copula_input(KEY, bindings, "bindings.toml")["rain_events"]
    assert read.statistics == tuple(legacy.columns) == ("b", "m10", "m9", "zz")
    assert np.array_equal(read.table, legacy.to_numpy())
    assert len(read.table) == len(ids) - 2


def test_a_missing_file_is_refused_naming_the_file_and_a_duplicate_cell_is_refused_like_the_pivot(tmp_path):
    """Property: a folder without one of the three files is refused by that file's name, and a repeated observation under one statistic is refused as pandas' pivot refuses it.

    Class: the reader's two refusals the design names or implies. Why it is required: a table that silently drops or merges cells is another input.
    Kills: a missing file read as empty, a duplicate cell averaged or overwritten.
    """
    folder, bindings = _folder(tmp_path, [(1, "a", 0.1), (1, "b", 0.2), (2, "a", 0.3), (2, "b", 0.4)])
    (folder / copula_input_file_name("surge_events")).unlink()
    with pytest.raises(StoredModelsError, match="surge_events_empirical_vs_fitted.csv"):
        read_original_copula_input(KEY, bindings, "bindings.toml")
    _write(folder, "surge_events", [(1, "a", 0.1), (1, "a", 0.2)])
    with pytest.raises(StoredModelsError, match="repeats"):
        read_original_copula_input(KEY, bindings, "bindings.toml")
    with pytest.raises(ValueError, match="duplicate"):
        _legacy(folder / copula_input_file_name("surge_events"))


def test_the_original_fit_settings_are_the_three_the_design_names():
    """Property: each event type's setting is exactly the design's (criterion, method, tree criterion, truncation selection, no conditioning).

    Class: the values themselves, read by field name. Why it is required: the re-fit's agreement with the stored model holds only under the setting the stored file was selected under.
    Kills: any field changed, an event type missing or renamed, a conditioning set added.
    """
    expected = {
        "compound_events": ("loglik", "mle", "hoeffd", False),
        "rain_events": ("loglik", "mle", "tau", False),
        "surge_events": ("loglik", "mle", "tau", True),
    }
    assert set(ORIGINAL_FIT_SETTINGS) == set(expected)
    for event_type, values in expected.items():
        setting = ORIGINAL_FIT_SETTINGS[event_type]
        assert (
            setting.selection_criterion,
            setting.parametric_method,
            setting.tree_criterion,
            setting.select_trunc_lvl,
        ) == values
        assert tuple(setting.conditioning_set) == ()


def _bound(n: int) -> float:
    return 2 * float(np.sqrt(2 * (2 * n + 5) / (9 * n * (n - 1))))


def test_the_bound_is_two_standard_errors_of_tau_under_independence_at_the_original_row_counts():
    """Property: the stated half-width at 18, 48 and 46 rows is 0.345, 0.199 and 0.204 (the ruling cites 0.346, 0.200 and 0.204, rounded up by up to a thousandth), and equals the formula's own value.

    Class: the formula against the ruled figures. Why it is required: the property's strength is its bound; a formula slip loosens or tightens it.
    Kills: a variance written without the (2n+5) term, n in place of n-1, or one standard error.
    """
    assert [_bound(n) for n in (18, 48, 46)] == pytest.approx([0.346, 0.200, 0.204], abs=1.5e-3)
    assert _bound(18) == pytest.approx(2 * np.sqrt(82 / (9 * 18 * 17)), rel=1e-12)


def _estate(variable: str):
    document, key = os.environ.get("MULTIDRIVER_SWG_PATH_BINDINGS"), os.environ.get(variable)
    if not document or not key:
        if os.environ.get("MULTIDRIVER_SWG_REQUIRE_ESTATE") == "1":
            pytest.fail(
                f"the estate is required and {variable} or MULTIDRIVER_SWG_PATH_BINDINGS is not set", pytrace=False
            )
        pytest.skip("the estate's path keys are not named in the environment")
    return PathKey.parse(key), load_bindings(document), document


def test_on_the_study_files_the_reader_equals_the_legacy_pivot_and_is_within_one_unit_in_the_last_place_of_its_default_parser():
    """Property: for each of the study's three input files the reader's columns, rows and values equal the legacy steps written with an exactly rounding parse, and differ from pandas' default parse by at most 2e-16.

    Class: the real files, 18, 48 and 46 complete rows. Why it is required: the fitted models are compared on this table, and the order and values are what the stored log-likelihoods were measured on.
    Kills: a different column or row order, a dropped or kept gap, a value read as another number.
    """
    key, bindings, document = _estate("MULTIDRIVER_SWG_COPULA_INPUT_KEY")
    inputs = read_original_copula_input(key, bindings, document)
    from multidriver_swg.run_configuration.path_resolver import resolve

    folder = resolve(key, bindings, document)
    for event_type, rows in zip(STORED_MODEL_TYPES, (18, 48, 46), strict=True):
        legacy = _legacy(folder / copula_input_file_name(event_type))
        default = pd.read_csv(folder / copula_input_file_name(event_type))[["observation_id", "data", "cdf_fit"]]
        default = default.pivot(index="observation_id", columns="data", values="cdf_fit").dropna()
        assert inputs[event_type].statistics == tuple(legacy.columns)
        assert np.array_equal(inputs[event_type].table, legacy.to_numpy()), event_type
        assert len(legacy) == rows
        assert float(np.max(np.abs(inputs[event_type].table - default.to_numpy()))) <= 2e-16, event_type


def _worst_gap(first_draws: np.ndarray, second_draws: np.ndarray) -> float:
    """The largest gap between the pairwise Kendall's taus of two sets of draws."""
    worst = 0.0
    for first in range(first_draws.shape[1]):
        for second in range(first + 1, first_draws.shape[1]):
            one = stats.kendalltau(first_draws[:, first], first_draws[:, second])[0]
            other = stats.kendalltau(second_draws[:, first], second_draws[:, second])[0]
            worst = max(worst, abs(one - other))
    return worst


def test_the_agreement_property_holds_for_the_re_fit_and_fails_for_a_model_that_disagrees():
    """Property: on the study's files, each re-fit under the original setting is within the bound of the stored model in every pairwise tau of 20,000 draws, and a re-fit of the same table with one column's dependence destroyed is not, for at least one event type.

    Class: the stored models, their re-fits, and a deliberately disagreeing re-fit. Why it is required: an agreement property that no disagreement can break is not a test; the disagreeing model shows this bound and this draw size separate them.
    Kills: a bound so wide or a draw so noisy that a model with no dependence passes; a re-fit under the wrong setting or table order that fails by more than the bound.
    """
    key, bindings, document = _estate("MULTIDRIVER_SWG_COPULA_INPUT_KEY")
    stored_key, stored_bindings, stored_document = _estate("MULTIDRIVER_SWG_STORED_FITS_KEY")
    inputs = read_original_copula_input(key, bindings, document)
    models = read_stored_models(stored_key, stored_bindings, stored_document)
    generator = np.random.default_rng(11)
    broken = []
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        for event_type in STORED_MODEL_TYPES:
            original = inputs[event_type]
            bound = _bound(len(original.table))
            stored_draws = np.asarray(
                models[event_type].vine.sample(20_000, seeds=vine_seeds(generator), num_threads=DRAW_THREADS)
            )
            setting = ORIGINAL_FIT_SETTINGS[event_type]
            good = refit(event_type, original.statistics, original.table, setting, generator)
            good_draws = np.asarray(
                good.vinecop().sample(20_000, seeds=vine_seeds(generator), num_threads=DRAW_THREADS)
            )
            assert _worst_gap(stored_draws, good_draws) <= bound, event_type
            scrambled = original.table.copy()
            scrambled[:, 0] = np.random.default_rng(5).permutation(scrambled[:, 0])
            bad = refit(event_type, original.statistics, scrambled, setting, generator)
            bad_draws = np.asarray(bad.vinecop().sample(20_000, seeds=vine_seeds(generator), num_threads=DRAW_THREADS))
            broken.append(_worst_gap(stored_draws, bad_draws) > bound)
    assert any(broken), "no event type separates a model with a column's dependence destroyed from the stored one"
