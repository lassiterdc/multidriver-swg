"""Tests of the sampling surface: seeded draws of a stated size, and conditional draws exact or refused."""

from __future__ import annotations

import itertools
import json

import numpy as np
import pytest
import pyvinecopulib as pv
from scipy.special import ndtr, ndtri
from scipy.stats import rankdata

import multidriver_swg.dependence_modelling as package
from multidriver_swg.dependence_modelling import JointModelArtifact
from multidriver_swg.dependence_modelling.sampling import (
    DRAW_THREADS,
    SamplingError,
    admissible_sets,
    sample,
    sample_conditional,
)
from multidriver_swg.dependence_modelling.seed import vine_seeds

STATISTICS = ("peak", "volume", "duration", "lag")


def _artifact(dimension: int = 4) -> JointModelArtifact:
    """A fitted vine on a chain of positively dependent statistics, saved in the form a consumer reads."""
    raw = np.random.default_rng(0).uniform(size=(120, dimension))
    for column in range(1, dimension):
        raw[:, column] = (raw[:, column] + raw[:, column - 1]) / 2
    table = np.column_stack([rankdata(column) / (len(column) + 1) for column in raw.T])
    vine = pv.Vinecop.from_data(table, controls=pv.FitControlsVinecop(num_threads=1))
    return JointModelArtifact(
        event_class="wet",
        statistics=STATISTICS[:dimension],
        fit_setting={},
        fit_controls={},
        fit_threads=1,
        model=json.loads(vine.to_json()),
    )


@pytest.fixture(scope="module")
def artifact() -> JointModelArtifact:
    return _artifact()


def _subsets(artifact: JointModelArtifact) -> list[tuple[str, ...]]:
    names = artifact.statistics
    return [subset for size in range(1, len(names)) for subset in itertools.combinations(names, size)]


def test_the_draw_has_the_size_asked_for_one_column_per_statistic_and_lies_in_the_unit_cube(artifact):
    for size in (1, 7, 300):
        drawn = sample(artifact, size, np.random.default_rng(1))
        assert drawn.shape == (size, len(artifact.statistics))
        assert np.all((drawn > 0) & (drawn < 1))


def test_a_draw_is_a_function_of_the_model_the_size_and_the_generator_state(artifact):
    first = sample(artifact, 50, np.random.default_rng(3))
    assert np.array_equal(first, sample(artifact, 50, np.random.default_rng(3)))
    assert not np.array_equal(first, sample(artifact, 50, np.random.default_rng(4)))


def test_a_draw_is_not_the_prefix_of_a_larger_draw_so_the_size_is_part_of_what_is_asked(artifact):
    small = sample(artifact, 5, np.random.default_rng(3))
    large = sample(artifact, 50, np.random.default_rng(3))
    assert not np.array_equal(small, large[:5])


def test_each_draw_advances_the_generator_by_one_integer_whatever_its_size(artifact):
    used, twin = np.random.default_rng(8), np.random.default_rng(8)
    for size in (1, 40, 400):
        sample(artifact, size, used)
        vine_seeds(twin)
    assert vine_seeds(used) == vine_seeds(twin)


def test_the_calls_to_the_library_pin_one_thread():
    assert DRAW_THREADS == 1


@pytest.mark.parametrize("size", [0, -3, True, 2.5, "5", None])
def test_a_size_that_is_not_a_positive_whole_number_is_refused(artifact, size):
    generator = np.random.default_rng(2)
    with pytest.raises(SamplingError, match="number of vectors"):
        sample(artifact, size, generator)
    with pytest.raises(SamplingError, match="number of vectors"):
        sample_conditional(artifact, {"peak": 0.4}, size, generator)


@pytest.mark.parametrize("generator", [7, None, [1], np.random.RandomState(1), np.random.SeedSequence(1)])
def test_a_seed_source_that_is_not_a_generator_is_refused(artifact, generator):
    with pytest.raises(TypeError, match="Generator"):
        sample(artifact, 3, generator)
    with pytest.raises(TypeError, match="Generator"):
        sample_conditional(artifact, {"peak": 0.4}, 3, generator)


def test_one_given_statistic_is_admitted_for_every_statistic(artifact):
    sets = admissible_sets(artifact)
    for name in artifact.statistics:
        assert (name,) in sets


def test_the_admissible_sets_are_proper_subsets_in_statistic_order_and_some_set_is_not_admitted(artifact):
    sets = admissible_sets(artifact)
    assert all(0 < len(found) < len(artifact.statistics) for found in sets)
    assert all(list(found) == sorted(found, key=artifact.statistics.index) for found in sets)
    assert 0 < len(set(sets)) < len(_subsets(artifact))


def test_a_conditional_draw_reproduces_a_given_column_exactly_and_draws_the_others(artifact):
    for name in artifact.statistics:
        drawn = sample_conditional(artifact, {name: 0.3}, 40, np.random.default_rng(5))
        column = artifact.statistics.index(name)
        assert drawn.shape == (40, len(artifact.statistics))
        assert np.array_equal(drawn[:, column], np.full(40, 0.3))
        others = np.delete(drawn, column, axis=1)
        assert np.all((others > 0) & (others < 1))
        assert np.all(others.std(axis=0) > 0)


def test_a_given_value_may_be_one_per_vector(artifact):
    values = np.linspace(0.1, 0.9, 9)
    drawn = sample_conditional(artifact, {"volume": values}, 9, np.random.default_rng(5))
    assert np.array_equal(drawn[:, 1], values)


def test_every_admissible_set_is_drawn_with_its_given_columns_reproduced(artifact):
    for found in admissible_sets(artifact):
        given = {name: 0.2 + 0.1 * index for index, name in enumerate(found)}
        drawn = sample_conditional(artifact, given, 12, np.random.default_rng(6))
        for name, value in given.items():
            assert np.array_equal(drawn[:, artifact.statistics.index(name)], np.full(12, value))


def test_a_conditional_draw_does_not_depend_on_the_order_the_given_statistics_are_written_in(artifact):
    found = next(found for found in admissible_sets(artifact) if len(found) == 2)
    forward = {found[0]: 0.2, found[1]: 0.7}
    backward = {found[1]: 0.7, found[0]: 0.2}
    assert np.array_equal(
        sample_conditional(artifact, forward, 10, np.random.default_rng(1)),
        sample_conditional(artifact, backward, 10, np.random.default_rng(1)),
    )


def test_a_conditional_draw_repeats_under_one_generator_state_and_advances_it_by_one_integer(artifact):
    used, twin = np.random.default_rng(9), np.random.default_rng(9)
    first = sample_conditional(artifact, {"peak": 0.6}, 25, used)
    assert np.array_equal(first, sample_conditional(artifact, {"peak": 0.6}, 25, np.random.default_rng(9)))
    vine_seeds(twin)
    assert vine_seeds(used) == vine_seeds(twin)


def test_a_conditional_draw_follows_the_dependence_of_the_model(artifact):
    """The statistics are positively dependent, so a high given peak draws a larger volume than a low one."""
    high = sample_conditional(artifact, {"peak": 0.95}, 400, np.random.default_rng(2))
    low = sample_conditional(artifact, {"peak": 0.05}, 400, np.random.default_rng(2))
    assert high[:, 1].mean() > low[:, 1].mean() + 0.1


def test_an_inadmissible_set_is_refused_naming_the_set_and_the_admissible_sets_and_the_generator_is_untouched(
    artifact,
):
    admitted = set(admissible_sets(artifact))
    refused = next(found for found in _subsets(artifact) if len(found) > 1 and found not in admitted)
    used, untouched = np.random.default_rng(4), np.random.default_rng(4)
    with pytest.raises(SamplingError, match="not admissible") as raised:
        sample_conditional(artifact, dict.fromkeys(refused, 0.5), 5, used)
    message = str(raised.value)
    assert str(list(refused)) in message
    for found in admitted:
        assert str(list(found)) in message
    assert vine_seeds(used) == vine_seeds(untouched)


def test_a_conditional_draw_names_the_refusal_of_every_malformed_request(artifact):
    generator = np.random.default_rng(1)
    with pytest.raises(SamplingError, match="at least one given"):
        sample_conditional(artifact, {}, 5, generator)
    with pytest.raises(SamplingError, match="not statistics of this model"):
        sample_conditional(artifact, {"depth": 0.5}, 5, generator)
    with pytest.raises(SamplingError, match="nothing left to draw"):
        sample_conditional(artifact, dict.fromkeys(artifact.statistics, 0.5), 5, generator)
    for bad in (0.0, 1.0, -0.2, 1.5, float("nan"), float("inf")):
        with pytest.raises(SamplingError, match="strictly between 0 and 1"):
            sample_conditional(artifact, {"peak": bad}, 5, generator)
    with pytest.raises(SamplingError, match="shape"):
        sample_conditional(artifact, {"peak": np.full(4, 0.5)}, 5, generator)


class _StandIn:
    """A vine that records every library call and returns the library's draw with its given columns moved as told.

    `shift` moves the given columns named by `moved` (all of them when `moved` is None) by that many normal scores
    from the value asked for, `nan` replaces them with a value that is not a number, and `error` is raised instead
    of drawing. The other columns are the library's own.
    """

    def __init__(self, real, shift=0.0, nan=False, moved=None, error=None):
        self.real, self.shift, self.nan, self.moved, self.error = real, shift, nan, moved, error
        self.calls = []
        self.raw = None

    def sample_conditional(self, u_cond, **kwargs):
        self.calls.append((u_cond.shape, kwargs))
        if self.error is not None:
            raise self.error
        drawn = np.array(self.real.sample_conditional(u_cond, **kwargs))
        for column, position in enumerate(kwargs["conditioning_set"]):
            if self.moved is not None and column not in self.moved:
                continue
            if self.nan:
                drawn[:, position - 1] = np.nan
            elif self.shift:
                drawn[:, position - 1] = ndtr(ndtri(u_cond[:, column]) + self.shift)
        self.raw = drawn
        return drawn


def _two_given(artifact):
    return next(found for found in admissible_sets(artifact) if len(found) == 2)


def _stand_in(artifact, monkeypatch, **moves):
    stand_in = _StandIn(artifact.vinecop(), **moves)
    monkeypatch.setattr(JointModelArtifact, "vinecop", lambda self: stand_in)
    return stand_in


def _given(artifact, count):
    names = (("peak",) if count == 1 else _two_given(artifact))[:count]
    return {name: 0.3 + 0.2 * index for index, name in enumerate(names)}


@pytest.mark.parametrize("count", [1, 2])
def test_a_successful_conditional_draw_is_one_seeded_library_call_made_with_no_call_before_it(
    artifact, monkeypatch, count
):
    given = _given(artifact, count)
    stand_in = _stand_in(artifact, monkeypatch)
    used, twin = np.random.default_rng(12), np.random.default_rng(12)
    sample_conditional(artifact, given, 6, used)
    assert len(stand_in.calls) == 1
    shape, kwargs = stand_in.calls[0]
    assert shape == (6, count)
    assert kwargs["seeds"] == vine_seeds(twin)
    assert kwargs["num_threads"] == DRAW_THREADS
    assert vine_seeds(used) == vine_seeds(twin)


@pytest.mark.parametrize("count", [1, 2])
@pytest.mark.parametrize("shift", [1e-3, -1e-3, 0.5])
def test_a_returned_given_value_further_than_the_tolerance_refuses_the_whole_draw_and_restores_the_generator(
    artifact, monkeypatch, count, shift
):
    given = _given(artifact, count)
    _stand_in(artifact, monkeypatch, shift=shift)
    used, untouched = np.random.default_rng(5), np.random.default_rng(5)
    with pytest.raises(SamplingError, match="refused"):
        sample_conditional(artifact, given, 8, used)
    assert vine_seeds(used) == vine_seeds(untouched)


@pytest.mark.parametrize("count", [1, 2])
def test_a_returned_given_value_that_is_not_a_number_refuses_the_draw_and_restores_the_generator(
    artifact, monkeypatch, count
):
    given = _given(artifact, count)
    _stand_in(artifact, monkeypatch, nan=True)
    used, untouched = np.random.default_rng(5), np.random.default_rng(5)
    with pytest.raises(SamplingError, match="not finite"):
        sample_conditional(artifact, given, 8, used)
    assert vine_seeds(used) == vine_seeds(untouched)


def test_one_moved_given_column_of_two_refuses_the_draw(artifact, monkeypatch):
    given = _given(artifact, 2)
    for moved in ({0}, {1}):
        _stand_in(artifact, monkeypatch, shift=1e-3, moved=moved)
        with pytest.raises(SamplingError, match="refused"):
            sample_conditional(artifact, given, 8, np.random.default_rng(5))


@pytest.mark.parametrize("count", [1, 2])
def test_a_returned_given_value_within_the_tolerance_is_accepted_with_the_asked_for_value_written_back(
    artifact, monkeypatch, count
):
    given = _given(artifact, count)
    stand_in = _stand_in(artifact, monkeypatch, shift=1e-6)
    drawn = sample_conditional(artifact, given, 8, np.random.default_rng(5))
    for name, value in given.items():
        column = artifact.statistics.index(name)
        assert not np.array_equal(stand_in.raw[:, column], np.full(8, value))
        assert np.array_equal(drawn[:, column], np.full(8, value))


def test_a_moved_row_among_accepted_rows_refuses_the_whole_draw(artifact, monkeypatch):
    class _OneRow(_StandIn):
        def sample_conditional(self, u_cond, **kwargs):
            drawn = super().sample_conditional(u_cond, **kwargs)
            drawn[3, kwargs["conditioning_set"][0] - 1] = 0.99
            return drawn

    stand_in = _OneRow(artifact.vinecop())
    monkeypatch.setattr(JointModelArtifact, "vinecop", lambda self: stand_in)
    with pytest.raises(SamplingError, match="1 of 8 rows"):
        sample_conditional(artifact, {"peak": 0.3}, 8, np.random.default_rng(5))


def test_a_refused_set_is_listed_by_one_row_calls_seeded_from_the_modules_own_generator(artifact, monkeypatch):
    admitted = set(admissible_sets(artifact))
    refused = next(found for found in _subsets(artifact) if len(found) > 1 and found not in admitted)
    stand_in = _stand_in(artifact, monkeypatch)
    used, twin = np.random.default_rng(4), np.random.default_rng(4)
    with pytest.raises(SamplingError, match="not admissible"):
        sample_conditional(artifact, dict.fromkeys(refused, 0.5), 5, used)
    draw, *listing = stand_in.calls
    assert draw[0] == (5, len(refused)) and draw[1]["seeds"] == vine_seeds(twin)
    assert listing
    for shape, kwargs in listing:
        assert shape[0] == 1
        assert kwargs["seeds"] == vine_seeds(np.random.default_rng(0))
        assert kwargs["num_threads"] == DRAW_THREADS
    assert vine_seeds(used) == vine_seeds(np.random.default_rng(4))


def test_a_library_error_that_is_not_an_inadmissible_set_propagates_and_restores_the_generator(artifact, monkeypatch):
    _stand_in(artifact, monkeypatch, error=RuntimeError("the library failed"))
    used = np.random.default_rng(4)
    with pytest.raises(RuntimeError, match="the library failed"):
        sample_conditional(artifact, {"peak": 0.5}, 5, used)
    assert vine_seeds(used) == vine_seeds(np.random.default_rng(4))


def test_the_package_publishes_the_two_draw_operations():
    assert package.sample is sample
    assert package.sample_conditional is sample_conditional
    assert {"sample", "sample_conditional"} <= set(package.__all__)
