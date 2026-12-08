"""Refactor reminders for the units of __utils.py scoped in to event-frequency-assessment.

Each test fails until an equivalence test carrying the same unit key replaces it. No unit of this file has established
execution, so none has an equivalence test yet; each failure message carries the adopted replacement test.
"""

import pytest


@pytest.mark.refactor_reminder(unit="__utils.py:1412-1512", system="event-frequency-assessment")
def test_reminder_1412_1512():
    pytest.fail(
        "refactor reminder: legacy unit __utils.py:1412-1512 is scoped in to event-frequency-assessment and has no equivalence test yet. Replacement: exact plotting positions on a fixed array with explicit alpha and beta; a separate missing-value fixture if that arm is claimed."
    )


@pytest.mark.refactor_reminder(unit="__utils.py:1513-1525", system="event-frequency-assessment")
def test_reminder_1513_1525():
    pytest.fail(
        "refactor reminder: legacy unit __utils.py:1513-1525 is scoped in to event-frequency-assessment and has no equivalence test yet. Replacement: exact conversion with fixed positions, event and year counts and clipping inputs."
    )


@pytest.mark.refactor_reminder(unit="__utils.py:1904-1915", system="event-frequency-assessment")
def test_reminder_1904_1915():
    pytest.fail(
        "refactor reminder: legacy unit __utils.py:1904-1915 is scoped in to event-frequency-assessment and has no equivalence test yet. Replacement: exact normalisation of a named rainfall key."
    )


@pytest.mark.refactor_reminder(unit="__utils.py:1916-1939", system="event-frequency-assessment")
def test_reminder_1916_1939():
    pytest.fail(
        "refactor reminder: legacy unit __utils.py:1916-1939 is scoped in to event-frequency-assessment and has no equivalence test yet. Replacement: exact series result on a fixed series with explicit n_years, alpha, beta and tie switch, observing remapped indices and ties."
    )


@pytest.mark.refactor_reminder(unit="__utils.py:1940-1998", system="event-frequency-assessment")
def test_reminder_1940_1998():
    pytest.fail(
        "refactor reminder: legacy unit __utils.py:1940-1998 is scoped in to event-frequency-assessment and has no equivalence test yet. Replacement: exact assignment on a synthetic event time series with a pinned synthetic-year count and configured durations, or a declared precomputed-statistics seam that does not claim the rolling derivation."
    )


@pytest.mark.refactor_reminder(unit="__utils.py:2023-2126", system="event-frequency-assessment")
def test_reminder_2023_2126():
    pytest.fail(
        "refactor reminder: legacy unit __utils.py:2023-2126 is scoped in to event-frequency-assessment and has no equivalence test yet. Replacement: same-seed exact recompute with numpy's global state restored and a generator-switch negative control; target input and original tables frozen."
    )


@pytest.mark.refactor_reminder(unit="__utils.py:2127-2211", system="event-frequency-assessment")
def test_reminder_2127_2211():
    pytest.fail(
        "refactor reminder: legacy unit __utils.py:2127-2211 is scoped in to event-frequency-assessment and has no equivalence test yet. Replacement: NameError for the name n_years at the first combination call, on aligned NA-free inputs with a valid rainfall statistic and max_waterlevel_m (the NA guard at 2138-2141 exits first otherwise)."
    )


@pytest.mark.refactor_reminder(unit="__utils.py:2212-2339", system="event-frequency-assessment")
def test_reminder_2212_2339():
    pytest.fail(
        "refactor reminder: legacy unit __utils.py:2212-2339 is scoped in to event-frequency-assessment and has no equivalence test yet. Replacement: legacy draw seam only: three calls, each preceded immediately by its own np.random.seed, with seeds s1, s2, s1 in that order; the frames captured at the call on line 2243 equal the expected post-selection subsets E1, E2 and E1 on a stated fixture (E1 different from E2), so the repeated s1 observation equals the first exactly and a call-history-dependent seam fails; numpy's global state is restored after the test, and a generator-switch negative control fails; not a sampler-output or modern draw-law test."
    )


@pytest.mark.refactor_reminder(unit="__utils.py:2340-2387", system="event-frequency-assessment")
def test_reminder_2340_2387():
    pytest.fail(
        "refactor reminder: legacy unit __utils.py:2340-2387 is scoped in to event-frequency-assessment and has no equivalence test yet. Replacement: exact value lookup for the interval's associated-value output, with a distinguishable rain and water-level lookup."
    )


@pytest.mark.refactor_reminder(unit="__utils.py:2432-2496", system="event-frequency-assessment")
def test_reminder_2432_2496():
    pytest.fail(
        "refactor reminder: legacy unit __utils.py:2432-2496 is scoped in to event-frequency-assessment and has no equivalence test yet. Replacement: exact legacy interval aggregation on fixed inputs exercising de-duplication and linear quantiles over bs_id."
    )


@pytest.mark.refactor_reminder(unit="__utils.py:2497-2508", system="event-frequency-assessment")
def test_reminder_2497_2508():
    pytest.fail(
        "refactor reminder: legacy unit __utils.py:2497-2508 is scoped in to event-frequency-assessment and has no equivalence test yet. Replacement: exact AND rank term on fixed samples and alpha, beta, with rows that distinguish any from all; an isolated legacy oracle only, bound apart from the modern-port integration pair and not equated to the current fitted AND probability."
    )


@pytest.mark.refactor_reminder(unit="__utils.py:2509-2519", system="event-frequency-assessment")
def test_reminder_2509_2519():
    pytest.fail(
        "refactor reminder: legacy unit __utils.py:2509-2519 is scoped in to event-frequency-assessment and has no equivalence test yet. Replacement: exact OR rank term on a mixed exceedance fixture with fixed alpha, beta; an isolated legacy oracle only, bound apart from the modern-port integration pair and the current joint query."
    )


@pytest.mark.refactor_reminder(unit="__utils.py:2520-2573", system="event-frequency-assessment")
def test_reminder_2520_2573():
    pytest.fail(
        "refactor reminder: legacy unit __utils.py:2520-2573 is scoped in to event-frequency-assessment and has no equivalence test yet. Replacement: exact isolated AND/OR arithmetic on fixed samples with explicit n_years and settings; this isolated legacy oracle is bound apart from the modern-port integration that ADR-9 registers as the pre-refactor side, and its result is neither modern sampler output nor its draw law."  # planning-ref-ok: adopted replacement text, verbatim
    )


@pytest.mark.refactor_reminder(unit="__utils.py:2574-2592", system="event-frequency-assessment")
def test_reminder_2574_2592():
    pytest.fail(
        "refactor reminder: legacy unit __utils.py:2574-2592 is scoped in to event-frequency-assessment and has no equivalence test yet. Replacement: exact frame including the original index, with explicit settings."
    )
