"""Equivalence tests of the copula-sampling function of `_utils.py` (lines 421-434), owned by dependence-modelling.

Each test runs the unit's lift (the stored legacy text with declared bindings, on committed synthetic fixtures), asks
the owning system's registered callable for the same output, and compares the two. No callable is registered yet, so
each test fails at its comparison against a placeholder lying outside its licence. The registered callable is called as
`callable(part, inputs)`.

The function samples a fitted vine copula and returns the draws as a table with the observations' columns. The value
test calls it four ways, in this order: twice with no seeds, with a list of seeds, and with one seed. The legacy
unseeded call draws afresh; under the rule for unseeded calls the lift draws each unseeded call's seed from one generator built from the
committed fixture `seed` (`numpy.random.default_rng(seed)`, one `integers(1, 2**31 - 1)` per call, in call order),
and a call that names seeds keeps them. The registered callable receives the same fixture as `inputs["seed"]`, builds
the same generator and does the same, so every table is compared exactly, under the default licence of one part in a
billion; the unit's one register entry (line 431, `LICENSED`: the new code always samples with the run's seeded
generator) is covered by that seeding, so nothing is dropped. The declaration is `seeded` and its value is stored.

The second test, `part="draw-law"`, tests the new routine's 100,000 draws against the law the function specifies: a
sample of the fitted vine copula, through its Rosenblatt transform (four tests at 0.001 each, a seed written here that
is the one `derived_seed` gives for the unit). Its lift lists no `seed` fixture, which `check` refuses beside the
`inputs["seed"]` it adds to a draw-law test; its reference is the copula's json text and the column names.
"""

import json

import numpy as np
import pandas as pd
import pytest
import pyvinecopulib as pv

from multidriver_swg.dependence_modelling import legacy_draw
from multidriver_swg.dependence_modelling.artifact import JointModelArtifact
from multidriver_swg.dispatch import SideSelection, function_for
from tests.correspondence import compare
from tests.equivalence import _support

RULINGS = {"_utils.py:421-434": {431: "LICENSED"}}


@pytest.mark.equivalence(unit="_utils.py:421-434", system="dependence-modelling")
def test_the_copula_sampling_function_returns_the_same_seeded_tables(new_side, request):
    """Equivalence of the tables sampled by two unseeded calls, a call with a list of seeds and a call with one seed."""
    _support.check(request, new_side, compare.Tolerance(rtol=1e-9, atol=0.0))


@pytest.mark.equivalence(unit="_utils.py:421-434", system="dependence-modelling", part="draw-law")
def test_the_copula_sampling_follows_the_fitted_vine_copula(new_side, request):
    """Draw-law test: 100,000 draws of the new sampling routine follow the fitted vine copula."""
    _support.check(request, new_side, _support.vine_copula_law(), seed=210230778)


SIMULATE_PAIR = "dependence-modelling.simulate-from-copula"


def _observations() -> pd.DataFrame:
    return pd.DataFrame(np.random.default_rng(3).uniform(size=(60, 3)), columns=["depth", "peak", "duration"])


def _fitted_vine(observations: pd.DataFrame) -> pv.Vinecop:
    return pv.Vinecop.from_data(np.asfortranarray(observations.to_numpy()), pv.FitControlsVinecop(num_threads=1))


class _RecordingCopula:
    """A copula whose `simulate` records what the legacy function asked of it."""

    def __init__(self):
        self.calls = []

    def simulate(self, n, **kwargs):
        self.calls.append((n, kwargs))
        return np.full((n, 3), 0.5)


def test_the_pre_refactor_side_is_the_legacy_function_and_names_the_seeds_and_one_thread_it_is_given():
    """Property: the selected pre-refactor side hands the library the seeds the caller names, as a list, on one thread, and none when none are named.

    Class: the legacy draw's three call forms (no seeds, a list, one number).
    Why it is required: a run that selects the legacy side reproduces the legacy stream only when its seeds reach the library unchanged, and the one-thread count is the ruled one; a draw that invented a seed would be a different stream with no word said.
    Killed by: dropping `num_threads`, turning a scalar seed into something other than a list, or supplying a seed when none is named.
    """
    legacy = function_for(SIMULATE_PAIR, SideSelection(default_side="pre_refactor"))
    assert legacy is legacy_draw.simulate_from_copula
    observations = _observations()
    copula = _RecordingCopula()

    table = legacy(df_obs=observations, n=5, cop_fitted=copula)
    legacy(df_obs=observations, n=5, cop_fitted=copula, seeds=[7, 11])
    legacy(df_obs=observations, n=5, cop_fitted=copula, seeds=7)

    assert list(table.columns) == list(observations.columns) and table.shape == (5, 3)
    assert copula.calls == [
        (5, {"num_threads": 1}),
        (5, {"seeds": [7, 11], "num_threads": 1}),
        (5, {"seeds": [7], "num_threads": 1}),
    ]


def test_the_current_side_repeats_for_one_generator_state_and_takes_one_integer_from_it_whatever_the_size():
    """Property: the current side returns the same table for the same generator state, advances the generator by exactly one integer for any size, and returns different tables for different states.

    Class: the ledger's `judged_correct_when` for the pair, read as a consumer of the draw sees it.
    Why it is required: a draw that takes more than one integer, or none, makes the run's later draws depend on the size asked for, and one that ignores the generator cannot be replayed from the run's seed.
    Killed by: drawing with a seed of its own, taking one integer per row, or not taking the integer from the caller's generator.
    """
    observations = _observations()
    vine = _fitted_vine(observations)
    artifact = JointModelArtifact(
        event_class="reviewer",
        statistics=tuple(observations.columns),
        fit_setting={},
        fit_controls={},
        fit_threads=1,
        model=json.loads(vine.to_json()),
    )
    current = function_for(SIMULATE_PAIR, SideSelection(default_side="current"))
    assert current is legacy_draw.sample_from_vine

    first = current(observations, 20, artifact, np.random.default_rng(5))
    again = current(observations, 20, artifact, np.random.default_rng(5))
    other = current(observations, 20, artifact, np.random.default_rng(6))
    pd.testing.assert_frame_equal(first, again)
    assert not first.equals(other)
    assert list(first.columns) == list(observations.columns)

    for size in (1, 20, 400):
        used = np.random.default_rng(9)
        current(observations, size, artifact, used)
        twin = np.random.default_rng(9)
        twin.integers(0, 2**31 - 1, endpoint=True)
        assert used.bit_generator.state == twin.bit_generator.state, size
