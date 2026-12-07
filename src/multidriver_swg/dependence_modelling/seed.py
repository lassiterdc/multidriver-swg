"""The seeds this package hands the vine library, drawn from the calling rule's own generator.

The vine library draws its own random numbers when it samples a vine or estimates its distribution function,
and it seeds itself from a list of integers it is given. A call that names no seed draws from the operating
system's entropy and could never be replayed, so every such call in this package passes `seeds` built here from the
generator its rule constructed, and none builds a seed from anywhere else.

ONE INTEGER PER LIBRARY CALL. `vine_seeds` returns a list of exactly one integer, because a list's length is part of
a seed's identity at the library, and draws that integer from the signed 32-bit range the library accepts. A
generator advances by one draw per library call whatever the size of the call, so how many vectors a caller asks
for never moves the stream the next call is seeded from.

ONE GENERATOR PER EVENT CLASS. A rule that serves several event classes in one job keys one generator per class
through the toolkit's seed derivation, with the class name as the wildcard value, so two classes never share a
stream and a class draws the same stream whichever order the classes are visited in.
"""

from __future__ import annotations

import numpy

from multidriver_swg.run_configuration import SeedOrigin, seeded_generator

# The largest integer the library accepts as a seed: the top of the signed 32-bit range. The smallest it accepts is
# below zero, and seeds are drawn from the non-negative half so that a seed reads the same however it is printed.
SEED_MAX = 2**31 - 1


def vine_seeds(generator: numpy.random.Generator) -> list[int]:
    """One seed for one library call, drawn from `generator`, which advances by one draw.

    Refuses anything that is not a `numpy.random.Generator`, because a seed that did not come from a generator the
    calling rule constructed is a stream the run's seed cannot reproduce.
    """
    if not isinstance(generator, numpy.random.Generator):
        raise TypeError(
            f"vine_seeds takes the numpy.random.Generator the calling rule constructed, and was given "
            f"{type(generator).__name__}: a seed from any other source is not reproduced by the run's seed"
        )
    return [int(generator.integers(0, SEED_MAX, endpoint=True))]


def class_generator(seed: int, rule_name: str, event_class: str) -> tuple[numpy.random.Generator, SeedOrigin]:
    """The generator one event class draws through in one rule, and the origin that reproduces its stream.

    The stream depends on the run seed, the rule's name and the class name alone, so it is the same whichever other
    classes the job serves and in whatever order.
    """
    return seeded_generator(seed, rule_name, {"event_class": event_class})
