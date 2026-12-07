"""Tests of the seed helper: one in-range integer per call from the caller's generator, and one stream per class."""

from __future__ import annotations

import numpy
import pytest
import pyvinecopulib as pv

from multidriver_swg.dependence_modelling.seed import SEED_MAX, class_generator, vine_seeds
from multidriver_swg.run_configuration import seeded_generator

LIBRARY_MIN = -(2**31)


def test_a_seed_is_a_list_of_exactly_one_plain_integer_in_the_range_the_library_accepts():
    generator = numpy.random.default_rng(5)
    for _ in range(2000):
        seeds = vine_seeds(generator)
        assert isinstance(seeds, list) and len(seeds) == 1
        assert type(seeds[0]) is int
        assert LIBRARY_MIN <= seeds[0] <= SEED_MAX


def test_the_library_accepts_the_seed_it_is_given():
    vine = pv.Vinecop.from_dimension(3)
    seeds = vine_seeds(numpy.random.default_rng(1))
    assert vine.sample(4, seeds=seeds, num_threads=1).shape == (4, 3)
    assert vine.cdf(vine.sample(3, seeds=seeds, num_threads=1), N=1000, seeds=seeds, num_threads=1).shape == (3,)


def test_the_same_generator_state_gives_the_same_seed_and_each_call_advances_the_stream():
    first, twin = numpy.random.default_rng(9), numpy.random.default_rng(9)
    drawn = [vine_seeds(first) for _ in range(5)]
    assert drawn == [vine_seeds(twin) for _ in range(5)]
    assert len({seed[0] for seed in drawn}) == 5


def test_a_call_advances_the_generator_by_one_draw_whatever_the_library_does_with_the_seed():
    used, untouched = numpy.random.default_rng(3), numpy.random.default_rng(3)
    vine = pv.Vinecop.from_dimension(3)
    for rows in (2, 50, 500):
        seeds = vine_seeds(used)
        vine.sample(rows, seeds=seeds, num_threads=1)
        assert seeds == vine_seeds(untouched)


@pytest.mark.parametrize(
    "not_a_generator",
    [
        7,
        None,
        "seed",
        [1],
        numpy.random.SeedSequence(1),
        numpy.random.RandomState(1),
        numpy.random.default_rng(1).bit_generator,
    ],
)
def test_anything_that_is_not_a_generator_is_refused(not_a_generator):
    with pytest.raises(TypeError, match="Generator"):
        vine_seeds(not_a_generator)


def test_a_class_generator_is_the_toolkit_generator_keyed_by_the_class_name():
    generator, origin = class_generator(12, "dependence_modelling", "wet")
    expected, expected_origin = seeded_generator(12, "dependence_modelling", {"event_class": "wet"})
    assert origin == expected_origin
    assert origin.wildcards == (("event_class", "wet"),)
    assert vine_seeds(generator) == vine_seeds(expected)


def test_two_classes_draw_different_streams_and_a_class_draws_its_own_whichever_order_they_are_visited_in():
    forward = {name: vine_seeds(class_generator(4, "rule", name)[0]) for name in ("wet", "dry")}
    backward = {name: vine_seeds(class_generator(4, "rule", name)[0]) for name in ("dry", "wet")}
    assert forward == backward
    assert forward["wet"] != forward["dry"]


def test_the_stream_depends_on_the_run_seed_and_the_rule_name():
    base = vine_seeds(class_generator(1, "rule", "wet")[0])
    assert vine_seeds(class_generator(2, "rule", "wet")[0]) != base
    assert vine_seeds(class_generator(1, "other", "wet")[0]) != base
