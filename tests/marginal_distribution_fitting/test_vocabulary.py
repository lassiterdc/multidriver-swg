"""Tests of the fit-family vocabulary: T-4 (one table, one spelling per estimator) and T-13 (the twelve legacy names)."""

from __future__ import annotations

import numpy as np
import pytest
from scipy import stats

from multidriver_swg.marginal_distribution_fitting.vocabulary import (
    FAMILY_VOCABULARY,
    FIXED_LOC_SUFFIX,
    FIXTURE_SPELLING_RECONCILIATION,
    LEGACY_EVENT_KEY_CLASS,
    FamilySpelling,
    LocationPolicy,
    VocabularyError,
    build_vocabulary,
    family_entry,
    legacy_fit_identifier,
    reconcile_fixture_spelling,
)
from multidriver_swg.run_configuration.selection_artifact import FitIdentifier

FREE = LocationPolicy.FREE
FIXED = LocationPolicy.FIXED_AT_SAMPLE_MINIMUM

# The thirteen families of the legacy grid (`__ref_ams_functions.py:329-380`), by `scipy.stats` name.
LEGACY_GRID_FAMILIES = frozenset(
    {
        "genextreme",
        "weibull_min",
        "weibull_max",
        "gumbel_r",
        "gumbel_l",
        "norm",
        "lognorm",
        "t",
        "genpareto",
        "chi",
        "gamma",
        "pearson3",
        "exponpow",
    }
)
# The legacy grid never crossed these with a fixed location (`_b4_selecting_marginals.py:148-149`), or it raises.
NO_FIXED_LOCATION = frozenset({"gamma", "lognorm", "norm", "gumbel_r", "gumbel_l"})

# The twelve final names of `_old_code_to_refactor/_b4_selecting_marginals.py:268-298`, each with its list's class.
LEGACY_FINAL_NAMES = (
    ("surge", "surge_peak_ft_cvm-0.86_notrns_dist-weibull_min_fixed_loc"),
    ("surge", "precip_depth_mm_cvm-0.72_trns_1_ub_dist-genpareto"),
    ("surge", "max_mean_1hrsurge_peak_after_4hrrain_peak_h_cvm-0.85_notrns_dist-gumbel_l"),
    ("surge", "max_4hr_mean_mm_per_hr_cvm-0.91_notrns_dist-genpareto_fixed_loc"),
    ("rain", "surge_peak_ft_cvm-0.96_trns_1_ub_dist-exponpow"),
    ("rain", "precip_depth_mm_cvm-0.96_notrns_dist-weibull_min_fixed_loc"),
    ("rain", "max_mean_1hrsurge_peak_after_16hrrain_peak_h_cvm-0.98_notrns_dist-t"),
    ("rain", "max_4hr_mean_mm_per_hr_cvm-0.96_notrns_dist-chi"),
    ("compound", "surge_peak_ft_cvm-0.94_notrns_dist-weibull_min_fixed_loc"),
    ("compound", "precip_depth_mm_cvm-0.86_notrns_dist-genpareto"),
    ("compound", "max_mean_16hrsurge_peak_after_24hrrain_peak_h_cvm-0.94_notrns_dist-weibull_min"),
    ("compound", "max_4hr_mean_mm_per_hr_cvm-0.97_trns_1_bxcx_dist-t"),
)

EXPECTED_LEGACY_IDENTIFIERS = (
    "surge.surge_peak_ft.weibull_min_fixed_loc.identity",
    "surge.precip_depth_mm.genpareto.reflect",
    "surge.max_mean_1hrsurge_peak_after_4hrrain_peak_h.gumbel_l.identity",
    "surge.max_4hr_mean_mm_per_hr.genpareto_fixed_loc.identity",
    "rain.surge_peak_ft.exponpow.reflect",
    "rain.precip_depth_mm.weibull_min_fixed_loc.identity",
    "rain.max_mean_1hrsurge_peak_after_16hrrain_peak_h.t.identity",
    "rain.max_4hr_mean_mm_per_hr.chi.identity",
    "compound.surge_peak_ft.weibull_min_fixed_loc.identity",
    "compound.precip_depth_mm.genpareto.identity",
    "compound.max_mean_16hrsurge_peak_after_24hrrain_peak_h.weibull_min.identity",
    "compound.max_4hr_mean_mm_per_hr.t.boxcox",
)


def _free(name: str) -> FamilySpelling:
    return FamilySpelling(name, name, FREE, False)


def _fixed(name: str) -> FamilySpelling:
    return FamilySpelling(name + FIXED_LOC_SUFFIX, name, FIXED, False)


# --- T-4: one closed table ----------------------------------------------------------------------------------------


def test_every_row_names_a_scipy_distribution_and_is_keyed_by_its_spelling() -> None:
    assert FAMILY_VOCABULARY
    for spelling, entry in FAMILY_VOCABULARY.items():
        assert entry.spelling == spelling
        assert isinstance(getattr(stats, entry.distribution), stats.rv_continuous)


def test_the_table_holds_the_legacy_families_and_the_fixed_location_twins_the_legacy_grid_offered() -> None:
    free = {e.distribution for e in FAMILY_VOCABULARY.values() if e.location_policy is FREE}
    fixed = {e.distribution for e in FAMILY_VOCABULARY.values() if e.location_policy is FIXED}
    assert free == LEGACY_GRID_FAMILIES
    assert fixed == LEGACY_GRID_FAMILIES - NO_FIXED_LOCATION
    assert len(FAMILY_VOCABULARY) == len(free) + len(fixed)


@pytest.mark.parametrize("distribution", ["gamma", "lognorm"])
def test_no_fixed_location_spelling_for_gamma_or_lognorm(distribution: str) -> None:
    assert distribution + FIXED_LOC_SUFFIX not in FAMILY_VOCABULARY
    with pytest.raises(VocabularyError, match=distribution + FIXED_LOC_SUFFIX):
        family_entry(distribution + FIXED_LOC_SUFFIX)
    with pytest.raises(VocabularyError, match="FitDataError"):
        build_vocabulary([_free(distribution), _fixed(distribution)])


def test_the_premise_of_that_refusal_holds_under_the_installed_scipy() -> None:
    sample = np.random.default_rng(0).gamma(2.0, 1.0, size=50) + 1.0
    for family in (stats.gamma, stats.lognorm):
        # `FitDataError` is not exported by `scipy.stats`, so it is recognised by name.
        with pytest.raises(Exception) as raised:
            family.fit(sample, floc=float(sample.min()))
        assert type(raised.value).__name__ == "FitDataError"


@pytest.mark.parametrize("distribution", ["norm", "gumbel_r", "gumbel_l"])
def test_no_fixed_location_spelling_for_the_two_parameter_families(distribution: str) -> None:
    assert distribution in FAMILY_VOCABULARY
    assert distribution + FIXED_LOC_SUFFIX not in FAMILY_VOCABULARY


def test_a_free_and_a_fixed_spelling_of_one_family_are_two_estimators_and_agree_on_symmetry() -> None:
    free, fixed = family_entry("weibull_min"), family_entry("weibull_min_fixed_loc")
    assert free.distribution == fixed.distribution == "weibull_min"
    assert (free.location_policy, fixed.location_policy) == (FREE, FIXED)
    assert free.estimator != fixed.estimator
    for distribution in LEGACY_GRID_FAMILIES:
        flags = {e.symmetric_about_location for e in FAMILY_VOCABULARY.values() if e.distribution == distribution}
        assert len(flags) == 1
    assert family_entry("t").symmetric_about_location and family_entry("norm").symmetric_about_location
    assert not family_entry("genextreme").symmetric_about_location


def test_location_policy_is_read_from_the_table_not_from_the_spelling() -> None:
    assert family_entry("genpareto_fixed_loc").location_policy is FIXED
    assert family_entry("genpareto").location_policy is FREE


def test_a_table_with_two_spellings_for_one_estimator_is_refused_naming_the_spelling() -> None:
    # The fixture's own spelling of the fixed-location Weibull, added beside the vocabulary's.
    rows = [
        _free("weibull_min"),
        _fixed("weibull_min"),
        FamilySpelling("weibull_fixed_loc", "weibull_min", FIXED, False),
    ]
    with pytest.raises(VocabularyError, match="weibull_fixed_loc"):
        build_vocabulary(rows)
    with pytest.raises(VocabularyError, match="weibull_min"):
        build_vocabulary([_free("weibull_min"), _free("weibull_min")])


def test_a_spelling_that_is_not_its_distribution_name_or_that_name_with_the_suffix_is_refused() -> None:
    with pytest.raises(VocabularyError, match="not 'weibull_min_fixed_loc'"):
        build_vocabulary([FamilySpelling("weibull_min_fixedloc", "weibull_min", FIXED, False)])
    with pytest.raises(VocabularyError, match="not 'norm'"):
        build_vocabulary([FamilySpelling("norm_fixed_loc", "norm", FREE, True)])


def test_a_well_formed_table_is_accepted_and_both_tables_are_read_only() -> None:
    table = build_vocabulary([_free("genpareto"), _fixed("genpareto")])
    assert set(table) == {"genpareto", "genpareto_fixed_loc"}
    with pytest.raises(TypeError):
        table["x"] = _free("x")  # type: ignore[index]
    with pytest.raises(TypeError):
        FAMILY_VOCABULARY["x"] = _free("x")  # type: ignore[index]


def test_a_spelling_the_table_does_not_offer_is_refused_and_never_mapped_to_a_near_one() -> None:
    for spelling in ("weibull", "Weibull_min", "weibull_min_fixed", "gev", " gamma", ""):
        with pytest.raises(VocabularyError, match="not in the vocabulary"):
            family_entry(spelling)


# --- the two fixture spellings --------------------------------------------------------------------------------------


def test_the_fixture_spellings_reconcile_to_one_table_row_each() -> None:
    assert reconcile_fixture_spelling("weibull_fixed_loc") == "weibull_min_fixed_loc"
    assert reconcile_fixture_spelling("genextreme_fixed_loc") == "genextreme_fixed_loc"
    assert family_entry(reconcile_fixture_spelling("weibull_fixed_loc")).distribution == "weibull_min"
    assert family_entry(reconcile_fixture_spelling("genextreme_fixed_loc")).distribution == "genextreme"
    for target in FIXTURE_SPELLING_RECONCILIATION.values():
        assert family_entry(target).location_policy is FIXED


def test_a_fixture_spelling_the_reconciliation_does_not_name_is_refused() -> None:
    # `weibull_min_fixed_loc` is a vocabulary spelling, not a fixture spelling; no pass-through.
    for spelling in ("weibull_min_fixed_loc", "gamma", "weibull"):
        with pytest.raises(VocabularyError, match="not one the reconciliation names"):
            reconcile_fixture_spelling(spelling)


# --- T-13: the twelve legacy names ---------------------------------------------------------------------------------


def test_the_twelve_legacy_final_names_translate_to_the_expected_identifiers() -> None:
    assert len(LEGACY_FINAL_NAMES) == len(EXPECTED_LEGACY_IDENTIFIERS) == 12
    for (event_class, name), expected in zip(LEGACY_FINAL_NAMES, EXPECTED_LEGACY_IDENTIFIERS, strict=True):
        identifier = legacy_fit_identifier(name, event_class)
        assert str(identifier) == expected
        assert FitIdentifier.parse(str(identifier)) == identifier
        assert family_entry(identifier.distribution_family).spelling == identifier.distribution_family


def test_the_goodness_of_fit_value_is_dropped_and_the_family_token_and_suffix_carry_over() -> None:
    low = legacy_fit_identifier("surge_peak_ft_cvm-0.1_notrns_dist-genpareto_fixed_loc", "rain")
    high = legacy_fit_identifier("surge_peak_ft_cvm-1.0_notrns_dist-genpareto_fixed_loc", "rain")
    assert low == high
    assert low.distribution_family == "genpareto_fixed_loc"
    assert low.event_class == "rain"


def test_the_class_comes_from_the_caller_not_from_the_name() -> None:
    name = "precip_depth_mm_cvm-0.86_notrns_dist-genpareto"
    assert legacy_fit_identifier(name, "surge").event_class == "surge"
    assert legacy_fit_identifier(name, "compound").event_class == "compound"
    assert LEGACY_EVENT_KEY_CLASS == {"surge_events": "surge", "rain_events": "rain", "compound_events": "compound"}


def test_a_chain_lists_its_steps_in_the_order_the_legacy_name_writes_them() -> None:
    name = "x_cvm-0.5_trns_4_ub_shift_nrmlz_bxcx_dist-norm"
    assert legacy_fit_identifier(name, "surge").transformation_chain == ("reflect", "shift", "standardize", "boxcox")
    name = "x_cvm-0.5_trns_2_shift_bxcx_dist-norm"
    assert legacy_fit_identifier(name, "surge").transformation_chain == ("shift", "boxcox")
    assert legacy_fit_identifier("x_cvm-0.5_notrns_dist-norm", "surge").transformation_chain == ("identity",)


@pytest.mark.parametrize(
    "name",
    [
        "x_cvm-0.5_trns_2_ub_dist-norm",  # count says 2, one marker
        "x_cvm-0.5_trns_1_dist-norm",  # count says 1, no marker
        "x_cvm-0.5_trns_1_log_dist-norm",  # a marker the legacy name does not use
        "x_cvm-0.5_notrns_dist-weibull_fixed_loc",  # a fixture spelling, not a vocabulary spelling
        "x_cvm-0.5_notrns_dist-gamma_fixed_loc",  # no fixed-location gamma
        "x_cvm-0.5_notrns_dist-lognorm_fixed_loc",
        "x_cvm-0.5_notrns_dist-norm_fixed_loc",  # none for a two-parameter family
        "x_cvm-0.5_notrns_dist-gev",
        "x_notrns_dist-norm",  # no goodness-of-fit field
        "x_cvm-0.5_dist-norm",  # no chain field
        "x_cvm-0.5_notrns_norm",  # no family marker
        "",
    ],
)
def test_a_legacy_name_the_vocabulary_cannot_honour_is_refused(name: str) -> None:
    with pytest.raises(VocabularyError):
        legacy_fit_identifier(name, "surge")
