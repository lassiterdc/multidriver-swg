"""Probes of the `pyvinecopulib` behaviour the dependence-modelling package relies on, at the declared pin.

Each test states one library behaviour a later module of the package is written against, so a library
version that changes it turns this file red before that module does. The declaration test holds the
runtime dependencies at the exact pins; the probe tests hold the behaviour; the thread tests hold the
one-thread fit and the one-thread draws.
"""

from __future__ import annotations

import itertools
import json
import tomllib
import warnings
from importlib import metadata
from pathlib import Path

import numpy as np
import pytest
import pyvinecopulib as pv
from scipy.stats import rankdata

ROOT = Path(__file__).resolve().parents[2]

PIN = "1.0.1"
SCIPY_PIN = "1.17.1"
# The signed 32-bit range the library accepts for one seed.
SEED_MIN = -(2**31)
SEED_MAX = 2**31 - 1


def _pseudo(table: np.ndarray) -> np.ndarray:
    """Rank pseudo-observations of each column, the form of the copula input."""
    return np.column_stack([rankdata(column) / (len(column) + 1) for column in table.T])


def _sample(seed: int, rows: int, columns: int) -> np.ndarray:
    rng = np.random.default_rng(seed)
    z = rng.standard_normal((rows, columns))
    z[:, 1] += 0.7 * z[:, 0]
    z[:, 2] += 0.5 * z[:, 1]
    if columns > 3:
        z[:, 3] = 0.6 * z[:, 0] + rng.standard_t(4, rows)
    return _pseudo(z)


def _controls(threads: int = 1, **changes) -> pv.FitControlsVinecop:
    return pv.FitControlsVinecop(num_threads=threads, **changes)


@pytest.fixture(scope="module")
def table() -> np.ndarray:
    return _sample(2, 150, 4)


@pytest.fixture(scope="module")
def vine(table) -> pv.Vinecop:
    return pv.Vinecop.from_data(table, controls=_controls(select_trunc_lvl=False))


def test_the_runtime_declaration_names_both_packages_at_the_exact_pins():
    """`[project].dependencies` carries `pyvinecopulib` and `scipy` as exact pins, and the test group agrees.

    Class: REGRESSION -- red on the tree the chunk started from, whose runtime declaration names neither.
    Why: the artifact's reload is exact only at the library version that wrote it, so a floor or a
    range in the runtime declaration lets an installer choose another version.
    What kills it: loosening either pin, or letting the test group pin a different version.
    Second implementation: a declaration spelled with another specifier style reds the exact string
    on purpose, because the pin is the claim.
    """
    project = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    runtime = project["project"]["dependencies"]
    group = project["dependency-groups"]["test"]
    assert f"pyvinecopulib=={PIN}" in runtime, runtime
    assert f"scipy=={SCIPY_PIN}" in runtime, runtime
    assert f"pyvinecopulib=={PIN}" in group, group
    assert f"scipy=={SCIPY_PIN}" in group, group


def test_the_installed_distributions_are_the_pins():
    assert metadata.version("pyvinecopulib") == PIN
    assert metadata.version("scipy") == SCIPY_PIN
    assert pv.__version__ == PIN


def test_the_library_json_has_six_keys_and_reloads_to_the_same_text(vine):
    """`to_json` then `from_json` then `to_json` returns the first text exactly."""
    text = vine.to_json()
    assert sorted(json.loads(text)) == ["loglik", "nobs_", "pair copulas", "structure", "threshold", "var_types"]
    assert pv.Vinecop.from_json(text).to_json() == text


def test_a_fit_is_repeatable_and_a_changed_row_order_changes_the_text(table):
    """The same table under one setting fits to identical text, and the reversed table does not."""
    first = pv.Vinecop.from_data(table, controls=_controls()).to_json()
    assert pv.Vinecop.from_data(table, controls=_controls()).to_json() == first
    assert pv.Vinecop.from_data(table[::-1].copy(), controls=_controls()).to_json() != first


@pytest.mark.parametrize("seed", [SEED_MIN, 0, SEED_MAX])
def test_a_seed_inside_the_signed_32_bit_range_is_accepted(vine, seed):
    assert vine.sample(5, seeds=[seed]).shape == (5, 4)


@pytest.mark.parametrize("seed", [SEED_MAX + 1, SEED_MIN - 1, 2**32 - 1])
def test_a_seed_outside_the_signed_32_bit_range_is_refused(vine, seed):
    with pytest.raises(TypeError):
        vine.sample(5, seeds=[seed])


def test_a_seeded_draw_repeats_and_a_draw_of_n_is_not_the_prefix_of_a_larger_draw(vine):
    """Under one seed the same call repeats exactly, and n rows are not the first n of 2n rows."""
    small = vine.sample(10, seeds=[7])
    large = vine.sample(20, seeds=[7])
    assert np.array_equal(small, vine.sample(10, seeds=[7]))
    assert not np.array_equal(small, large[:10])


# The probe vines: `default_rng(s).uniform(size=(300, 4))` fitted at one fit thread over the family
# set independence, Gaussian, Clayton, Gumbel, Frank and Joe, for s = 0, 1 and 2.
PROBE_FAMILIES = [
    pv.BicopFamily.indep,
    pv.BicopFamily.gaussian,
    pv.BicopFamily.clayton,
    pv.BicopFamily.gumbel,
    pv.BicopFamily.frank,
    pv.BicopFamily.joe,
]


@pytest.fixture(scope="module", params=[0, 1, 2])
def probe_vine(request) -> pv.Vinecop:
    data = np.random.default_rng(request.param).uniform(size=(300, 4))
    return pv.Vinecop.from_data(data, controls=_controls(1, family_set=PROBE_FAMILIES))


def test_seeded_sample_and_cdf_repeat_exactly_at_one_thread(probe_vine):
    """Under one seed at one thread the draw and the Monte Carlo CDF repeat bit for bit."""
    draw = probe_vine.sample(200, seeds=[3], num_threads=1)
    assert np.array_equal(draw, probe_vine.sample(200, seeds=[3], num_threads=1))
    points = probe_vine.sample(50, seeds=[5], num_threads=1)
    first = probe_vine.cdf(points, N=10000, seeds=[9], num_threads=1)
    assert np.array_equal(first, probe_vine.cdf(points, N=10000, seeds=[9], num_threads=1))


def test_the_default_thread_count_of_the_drawing_methods_is_one(probe_vine):
    """`sample`, `cdf` and `sample_conditional` default to one thread, and a call naming none equals one naming 1.

    This is why a call that names `num_threads=DRAW_THREADS` gives the bytes the library gives today.
    """
    for method in (pv.Vinecop.sample, pv.Vinecop.cdf, pv.Vinecop.sample_conditional):
        assert "num_threads: int = 1" in method.__doc__.splitlines()[0], method
    assert np.array_equal(probe_vine.sample(200, seeds=[3]), probe_vine.sample(200, seeds=[3], num_threads=1))
    points = probe_vine.sample(50, seeds=[5])
    assert np.array_equal(
        probe_vine.cdf(points, N=10000, seeds=[9]), probe_vine.cdf(points, N=10000, seeds=[9], num_threads=1)
    )
    given = np.full((4, 1), 0.3)
    assert np.array_equal(
        probe_vine.sample_conditional(given, seeds=[1]),
        probe_vine.sample_conditional(given, seeds=[1], num_threads=1),
    )


@pytest.mark.parametrize("threads", [2, 4, 8])
def test_seeded_cdf_does_not_depend_on_the_thread_count(probe_vine, threads):
    """The Monte Carlo CDF under one seed is identical at every thread count on the probe vines.

    `sample` is deliberately not probed this way: at 1.0.1 it differs in its last digits by thread count on
    one of these vines, which is why every draw call pins one thread.
    """
    points = probe_vine.sample(50, seeds=[5])
    assert np.array_equal(
        probe_vine.cdf(points, N=10000, seeds=[9], num_threads=1),
        probe_vine.cdf(points, N=10000, seeds=[9], num_threads=threads),
    )


def test_the_fitted_model_text_is_identical_at_one_thread_unset_and_four_threads(table):
    """A fit's model JSON is the same at one thread, with the count unset and at four threads."""
    for setting in ({}, {"selection_criterion": "bic", "parametric_method": "itau", "tree_criterion": "hoeffd"}):
        texts = {
            pv.Vinecop.from_data(table, controls=pv.FitControlsVinecop(**setting, **threads)).to_json()
            for threads in ({"num_threads": 1}, {}, {"num_threads": 4})
        }
        assert len(texts) == 1, setting


def test_the_controls_record_does_not_show_one_thread():
    """The library's record reports `num_threads` 0 for 1, 0 and unset, and 2 and 4 as themselves.

    The artifact therefore states the fit thread count in its own field `fit_threads` and keeps this record
    unedited, so a library that starts reporting 1 turns this probe red and the field stays right.
    """
    unset = pv.FitControlsVinecop()
    for controls in (unset, pv.FitControlsVinecop(num_threads=0), pv.FitControlsVinecop(num_threads=1)):
        assert controls.to_dict()["num_threads"] == 0
        assert controls.num_threads == 0
    for count in (2, 4):
        controls = pv.FitControlsVinecop(num_threads=count)
        assert controls.to_dict()["num_threads"] == controls.num_threads == count


def test_a_conditional_draw_reproduces_the_given_column_exactly(vine):
    """The conditioning variable is the last of the vine order, and its column returns exactly as given."""
    given = np.full((6, 1), 0.3)
    drawn = vine.sample_conditional(given, seeds=[1])
    assert drawn.shape == (6, 4)
    assert np.array_equal(drawn[:, int(vine.order[-1]) - 1], given[:, 0])


def test_a_conditioning_set_that_is_not_a_sampling_order_tail_is_refused(vine):
    """Of the ordered pairs of the four variables, the library refuses exactly those that are not a tail.

    The refusal is a `RuntimeError` naming the set as not admissible, and one given variable is admissible
    for every variable.
    """
    refused = admitted = 0
    for variables in itertools.permutations(range(1, 5), 2):
        try:
            vine.sample_conditional(np.full((3, 2), 0.4), seeds=[1], conditioning_set=list(variables))
        except RuntimeError as error:
            assert "not admissible" in str(error)
            refused += 1
        else:
            admitted += 1
    assert refused > 0 and admitted > 0
    for variable in range(1, 5):
        vine.sample_conditional(np.full((3, 1), 0.4), seeds=[1], conditioning_set=[variable])


def test_simulate_is_a_deprecated_alias_of_sample(vine):
    """`simulate` warns and returns what `sample` returns under one seed and thread count."""
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        aliased = vine.simulate(5, seeds=[2], num_threads=1)
    assert any(issubclass(w.category, DeprecationWarning) and "sample" in str(w.message) for w in caught)
    assert np.array_equal(aliased, vine.sample(5, seeds=[2], num_threads=1))


def test_a_batched_cdf_inclusion_exclusion_can_go_negative_where_the_direct_count_is_zero():
    """On the three-variable independence vine at 0.999, the batched sum is -1.1e-16 and the count is 0."""
    independence = pv.Vinecop.from_dimension(3)
    threshold = 0.999
    rows, signs = [], []
    for size in range(4):
        for subset in itertools.combinations(range(3), size):
            row = np.ones(3)
            row[list(subset)] = threshold
            rows.append(row)
            signs.append((-1) ** size)
    batched = float(np.dot(signs, independence.cdf(np.array(rows), N=10000, seeds=[11])))
    counted = float(np.mean(np.all(independence.sample(10000, qrng=True, seeds=[11]) > threshold, axis=1)))
    assert batched == pytest.approx(-1.1102230246251565e-16, abs=1e-18)
    assert counted == 0.0
