"""The relaxation that admits a real fit body beside stub rows keeps refusing a system built from different versions.

`mixed_systems` reads a stub beside a real body of its system as that body's build when the code version is the
same, because a system is part real and part stub while its plan lands row by row. These cases pin the other side of
that relaxation: a stub at another code version, two real bodies at two versions and two real bodies under two
package sets are each still a mix, so the relaxation cannot have widened into admitting every system with a stub.
"""

from __future__ import annotations

import pytest

from multidriver_swg.run_configuration.provenance import ImplementationIdentity, PersistedIdentity
from multidriver_swg.workflow.exercised_set import mixed_systems

SYSTEM = "observed-record-assembly"
FIRST_ROW = "observed_record_pre_selection"
SECOND_ROW = "observed_record_assembly"


def _identity(implementation: str, code_version: str, packages: tuple[tuple[str, str], ...] = ()) -> PersistedIdentity:
    return PersistedIdentity(
        identity=ImplementationIdentity(
            system=SYSTEM, implementation=implementation, code_version=code_version, package_versions=packages
        ),
        seed_origin=None,
    )


@pytest.mark.parametrize("stub_first", [True, False], ids=["stub-first", "real-first"])
def test_a_stub_beside_a_real_body_at_the_same_code_version_is_not_a_mix(stub_first: bool) -> None:
    """Property: a stub row and a real row of one system at one code version are one build, in either row order.

    Class: the admitted control of the relaxation. Why: without it a system could never be part real and part stub.
    Kills: a comparison that reads the stub's empty package set or its `stub` implementation as a difference.
    Second implementation: normalising the real body down to the stub instead; the result is still `()`.
    """
    stub = _identity("stub", "abc")
    real = _identity("exceedance-fit", "abc", (("numpy", "2.1.0"),))
    rows = {FIRST_ROW: stub, SECOND_ROW: real} if stub_first else {FIRST_ROW: real, SECOND_ROW: stub}
    assert mixed_systems(rows) == ()


@pytest.mark.parametrize("stub_first", [True, False], ids=["stub-first", "real-first"])
def test_a_stub_at_another_code_version_is_still_a_mix(stub_first: bool) -> None:
    """Property: a stub built at another code version than its system's real body makes the system mixed.

    Class: the refused side of the relaxation, in both row orders. Why: only the implementation and packages are
    read through; the code version is what says two rows were built by different code. Kills: a relaxation that
    drops every stub from the comparison, or one that depends on which row comes first.
    Second implementation: comparing code versions alone; the case still returns the system.
    """
    stub = _identity("stub", "old")
    real = _identity("exceedance-fit", "new", (("numpy", "2.1.0"),))
    rows = {FIRST_ROW: stub, SECOND_ROW: real} if stub_first else {FIRST_ROW: real, SECOND_ROW: stub}
    assert mixed_systems(rows) == (SYSTEM,)


@pytest.mark.parametrize(
    ("first", "second"),
    [
        pytest.param(_identity("exceedance-fit", "a"), _identity("exceedance-fit", "b"), id="code-version"),
        pytest.param(
            _identity("exceedance-fit", "a", (("numpy", "2.1.0"),)),
            _identity("exceedance-fit", "a", (("numpy", "2.4.6"),)),
            id="package-versions",
        ),
    ],
)
def test_two_real_bodies_that_differ_are_still_a_mix(first: PersistedIdentity, second: PersistedIdentity) -> None:
    """Property: two real rows of one system differing in code version or in package versions make it mixed.

    Class: the relaxation does not touch rows that both have a real body. Why: a stub's fields are borrowed from
    the first real row, so an implementation that borrowed from it for the second real row too would hide this.
    Kills: normalising every row to the first real row's identity, not only the stubs.
    Second implementation: grouping by the full dataclass; the result is the same.
    """
    assert mixed_systems({FIRST_ROW: first, SECOND_ROW: second}) == (SYSTEM,)
