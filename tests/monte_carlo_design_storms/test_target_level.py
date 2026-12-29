"""Tests of the target level and of the admission that precedes it: T-1, T-2, T-5 and the component-wise targets of T-8.

Expectations are computed from `scipy.stats` and from the closed forms of the two conversions, never from the code
under test. Every refusal is raised by admission or by the level resolver before any stream is built, which the
streams' constructor is made to fail on to show.
"""

from __future__ import annotations

import math
from dataclasses import replace

import pandas as pd
import pytest
from scipy import stats

from multidriver_swg.combined_event_identification.statistics import StatisticKey
from multidriver_swg.dependence_modelling.artifact import EVENT_CLASS_ROLE
from multidriver_swg.event_frequency_assessment.fit import AnnualMaximaFit, FittedStatistic, PeaksOverThresholdFit
from multidriver_swg.event_occurrence_modelling.occurrence_record import SIMULATED, OccurrenceRecord
from multidriver_swg.monte_carlo_design_storms import routes, sampling_config
from multidriver_swg.monte_carlo_design_storms.design_inputs import (
    ANNUAL_MAXIMA,
    DesignInputs,
    InadmissibleConditioningSetError,
    LagStatisticError,
    MixedBasisError,
    MixedPopulationError,
    ModelRoleError,
    OccurrenceBasis,
    StatisticMembershipError,
    UnadmittedSubsetError,
    UnregisteredOccurrenceModelError,
    admit_target,
    margin_from_fitted_statistic,
)
from multidriver_swg.monte_carlo_design_storms.target_level import (
    COMPONENTWISE,
    JOINT_LEVEL_SET,
    UNIVARIATE_LEVEL,
    TargetLevelError,
    resolve_target_level,
)
from tests.monte_carlo_design_storms import (
    DESIGN_COPULA,
    LAG,
    NTR,
    OCCURRENCE,
    PAIR_COPULA,
    RAIN,
    RATE,
    TIMING_COPULA,
    VOLUME,
    admitted,
    config,
    design_inputs,
    design_triple,
    gumbel_pair,
    margin,
    occurrence,
    target,
    timing_triple,
)

AM_KEY = StatisticKey("trailing_mean", "24h")
POT_KEY = StatisticKey("trailing_mean", "6h")
PERIODS = (10.0, 50.0, 100.0)


def _fitted(key, method, fit, identifier):
    return FittedStatistic(
        key=key,
        method=method,
        fit=fit,
        replicates=(),
        observations=(),
        measures={},
        identifier=identifier,
        estimator="mle",
        family=fit.family,
        min_valid_share=0.5,
    )


def _annual_maxima(c0=0.0):
    return _fitted(
        AM_KEY,
        "annual_maxima",
        AnnualMaximaFit(
            family="genextreme", parameters=(0.0, 20.0, 5.0), c0=c0, p0=0.0, year_rule="censored", years=40
        ),
        "fit-am",
    )


def _peaks(exceedances=200):
    return _fitted(
        POT_KEY,
        "peaks_over_threshold",
        PeaksOverThresholdFit(
            family="genpareto", parameters=(0.1, 0.0, 2.0), threshold=5.0, years=40, exceedances=exceedances
        ),
        "fit-pot",
    )


def _univariate(fitted, period):
    name = str(fitted.key)
    raw = {
        "formulation": routes.MCDS_U,
        "return_period": period,
        "statistics": [name],
        "realizations": 1,
        "fits": {name: fitted.identifier},
    }
    parsed = config([raw]).targets[0]
    inputs = DesignInputs((name,), {fitted.identifier: margin_from_fitted_statistic(fitted)}, {}, {})
    return admit_target(parsed, inputs)


@pytest.mark.parametrize("period", PERIODS)
def test_a_univariate_target_is_the_selected_fits_annual_inverse_for_an_annual_maxima_and_a_peaks_fit(period):
    """T-1: the level equals the fit's published annual inverse, and an independent computation from scipy."""
    am, pot = _annual_maxima(), _peaks()
    assert resolve_target_level(_univariate(am, period)).values == {str(AM_KEY): am.annual_level(period)}
    assert resolve_target_level(_univariate(pot, period)).values == {str(POT_KEY): pot.annual_level(period)}
    expected_am = stats.genextreme.ppf(1.0 - 1.0 / period, 0.0, loc=20.0, scale=5.0)
    expected_pot = 5.0 + stats.genpareto.ppf(1.0 + math.log1p(-1.0 / period) / (200 / 40), 0.1, loc=0.0, scale=2.0)
    assert resolve_target_level(_univariate(am, period)).values[str(AM_KEY)] == pytest.approx(expected_am, rel=1e-12)
    assert resolve_target_level(_univariate(pot, period)).values[str(POT_KEY)] == pytest.approx(expected_pot, rel=1e-12)


def test_a_return_period_below_the_valid_support_of_a_fit_is_refused_by_name():
    """T-1: a peaks fit at 0.05 exceedances a year reaches no level at 10 years, and a censored fit none below its censoring."""
    with pytest.raises(TargetLevelError, match=r"fit-pot.*10 years"):
        resolve_target_level(_univariate(_peaks(exceedances=2), 10.0))
    with pytest.raises(TargetLevelError, match=r"fit-am.*2 years"):
        resolve_target_level(_univariate(_annual_maxima(c0=100.0), 2.0))


def test_a_joint_level_is_the_inverse_conversion_to_the_per_event_probability():
    """The level of a joint fitted target carries `p* = -log1p(-1/T)/lambda`, and no univariate value."""
    level = resolve_target_level(admitted(target(routes.MCDS_OR)))
    assert level.kind == JOINT_LEVEL_SET and level.values is None
    assert level.p_star == pytest.approx(-math.log1p(-1.0 / 50.0) / RATE, rel=1e-15)
    assert level.return_period == 50.0 and level.conversion == "poisson_annual" and level.scale == RATE


def test_a_fixed_annual_count_conversion_selected_with_its_count_inverts_through_its_own_closed_form():
    """An explicit conversion reads its own scale: `p* = 1 - (1 - 1/T)^(1/n)` for `n` events a year."""
    raw = target(routes.MCDS_AND, occurrence_conversion="fixed_annual_count", occurrence_count=3)
    inputs = design_inputs(occurrence_records={OCCURRENCE: occurrence("fixed_annual_count")})
    level = resolve_target_level(admitted(raw, inputs=inputs))
    assert level.p_star == pytest.approx(1.0 - (1.0 - 1.0 / 50.0) ** (1.0 / 3.0), rel=1e-12)
    with pytest.raises(Exception, match="occurrence_count"):
        admitted(target(routes.MCDS_AND, occurrence_conversion="fixed_annual_count"), inputs=inputs)


def test_a_per_event_probability_outside_the_unit_interval_is_refused_and_never_snapped():
    """At 0.1 events a year a 2-year target names `p* > 1`, which the conversion refuses by name."""
    slow = design_inputs(occurrence_records={OCCURRENCE: replace(occurrence(), rate=0.1)})
    with pytest.raises(TargetLevelError, match="strictly inside"):
        resolve_target_level(admitted(target(routes.MCDS_OR, return_period=2.0), inputs=slow))


def _componentwise_fixtures():
    base = {"target_definition": routes.COMPONENTWISE_MARGINAL_LEVELS, "occurrence_record": None}
    return {
        "a": target(routes.MCDS_AND, copula=None, **base),
        "b": target(
            routes.MCDS_AND,
            copula=None,
            temporal_structure=routes.TIMING_COPULA,
            timing_copula_identifier=TIMING_COPULA,
            **base,
        ),
        "c": target(routes.MCDS_AND, companions=[VOLUME], copula=DESIGN_COPULA, **base),
        "d": target(
            routes.MCDS_AND,
            copula=None,
            temporal_structure=routes.OBSERVED_EVENT_RESCALING,
            donor_index="donor",
            **base,
        ),
    }


@pytest.mark.parametrize("name", ["a", "b", "c", "d"])
def test_each_component_of_a_componentwise_target_is_its_marginal_inverse_with_a_marginal_label_and_no_joint_return_period(
    name,
):
    """The four fixtures: every component equals its fit's annual inverse at T, labelled per statistic, with no `p*`."""
    admitted_target = admitted(_componentwise_fixtures()[name])
    level = resolve_target_level(admitted_target)
    assert level.kind == COMPONENTWISE
    assert level.p_star is None and level.return_period is None and level.conversion is None
    for statistic in (RAIN, NTR):
        assert level.values[statistic] == admitted_target.margins[statistic].annual_inverse(50.0)
        assert "50" in level.labels[statistic] and "marginal" in level.labels[statistic]
    assert set(level.labels) == {RAIN, NTR}
    assert admitted_target.occurrence is None and admitted_target.conversion is None


def test_a_componentwise_level_is_not_the_joint_level_set():
    """The marginal vector at T sits far from the joint level set at T: its joint exceedance is not the per-event `p*`."""
    from multidriver_swg.dependence_modelling.regular_exceedance import AND, regular_joint_exceedance

    admitted_target = admitted(
        _componentwise_fixtures()["a"], inputs=design_inputs(copulas={PAIR_COPULA: gumbel_pair()})
    )
    level = resolve_target_level(admitted_target)
    u = [admitted_target.margins[name].cdf(level.values[name]) for name in (RAIN, NTR)]
    joint, _ = regular_joint_exceedance(gumbel_pair(), (RAIN, NTR), AND, u)
    assert joint != pytest.approx(-math.log1p(-1.0 / 50.0) / RATE, rel=0.1)


def test_the_componentwise_check_refuses_a_tampered_component_and_a_joint_return_period():
    """The definition's own check is that each component equals its marginal inverse and no joint period is carried."""
    admitted_target = admitted(_componentwise_fixtures()["a"])
    level = resolve_target_level(admitted_target)
    entry = routes.TARGET_DEFINITIONS.get(routes.COMPONENTWISE_MARGINAL_LEVELS)
    with pytest.raises(TargetLevelError, match="marginal inverse"):
        entry.check(replace(level, values={**level.values, RAIN: level.values[RAIN] * 1.01}), admitted_target)
    with pytest.raises(TargetLevelError, match="no p"):
        entry.check(replace(level, return_period=50.0), admitted_target)


def test_the_joint_level_check_refuses_a_probability_that_does_not_return_the_period():
    """The fitted-level check runs the conversion's forward function on `p*` and compares it with `T`."""
    admitted_target = admitted(target(routes.MCDS_OR))
    level = resolve_target_level(admitted_target)
    entry = routes.TARGET_DEFINITIONS.get(routes.FITTED_LEVEL)
    with pytest.raises(TargetLevelError, match="annual return period"):
        entry.check(replace(level, p_star=level.p_star * 1.1), admitted_target)


def test_a_univariate_target_resolves_to_a_univariate_level():
    """The level kind follows the formulation's level read."""
    level = resolve_target_level(admitted(target(routes.MCDS_U)))
    assert level.kind == UNIVARIATE_LEVEL and set(level.values) == {RAIN} and level.p_star is None


def test_a_definition_that_does_not_apply_to_the_formulation_is_refused_at_resolution_too():
    """The resolver holds the definition's formulations even for a target built around the configuration's own check."""
    admitted_target = admitted(target(routes.MCDS_OR))
    forced = replace(admitted_target, target=replace(admitted_target.target, formulation=routes.MCDS_U))
    resolve = routes.TARGET_DEFINITIONS.get(routes.COMPONENTWISE_MARGINAL_LEVELS)
    assert routes.MCDS_U not in resolve.formulations
    forced = replace(
        forced,
        target=replace(forced.target, target_definition=replace(forced.target.target_definition, value=resolve.name)),
    )
    with pytest.raises(TargetLevelError, match="applies to"):
        resolve_target_level(forced)


@pytest.fixture
def no_stream(monkeypatch):
    """Make the construction of any stream fail, so a test that passes drew no random number."""

    def refuse(*args, **kwargs):
        raise AssertionError("a stream was constructed")

    monkeypatch.setattr(sampling_config, "seeded_generator", refuse)


def test_a_joint_target_on_an_annual_maxima_margin_is_refused_as_a_mixed_basis_before_any_draw(no_stream):
    """T-2: an annual-maxima margin under a per-event copula mixes two bases, and the refusal draws nothing."""
    annual = margin(RAIN, stats.gamma(a=2.0, scale=12.0), basis=ANNUAL_MAXIMA)
    with pytest.raises(MixedBasisError, match=ANNUAL_MAXIMA):
        admitted(target(routes.MCDS_OR), inputs=_with_margin(annual))


def _with_margin(replacement):
    held = design_inputs()
    margins = {m.statistic: m for m in held.margins.values()}
    margins[replacement.statistic] = replacement
    return replace(held, margins={m.identifier: m for m in margins.values()})


def test_a_target_whose_inputs_name_two_populations_is_refused_before_any_draw(no_stream):
    """T-2: margins, copula and rate naming two eligible-event populations are refused, naming both."""
    with pytest.raises(MixedPopulationError, match="other-population"):
        admitted(
            target(routes.MCDS_OR),
            inputs=design_inputs(occurrence_records={OCCURRENCE: occurrence(population="other-population")}),
        )
    with pytest.raises(MixedPopulationError, match="other-population"):
        admitted(
            target(routes.MCDS_OR),
            inputs=_with_margin(margin(NTR, stats.lognorm(s=0.5, scale=0.4), population="other-population")),
        )
    with pytest.raises(MixedPopulationError):
        admitted(
            target(routes.MCDS_OR),
            inputs=design_inputs(copulas={PAIR_COPULA: gumbel_pair(population="other-population")}),
        )


def test_a_rain_events_copula_pairs_with_the_records_rain_only_rate_and_other_populations_are_refused(no_stream):
    """A copula fitted on rain events reads the record's rain rate, not its all-events rate; other labels still clash."""
    counts = pd.DataFrame(
        {
            "rain": [2, 4],
            "surge": [1, 1],
            "combined": [2, 2],
            "any": [5, 7],
            "source_year": [1990, 1991],
        }
    )
    record = OccurrenceRecord(SIMULATED, counts, 2, occurrence_model="poisson_annual", population="all_events")
    basis = OccurrenceBasis.from_record(OCCURRENCE, record)
    margins = {
        RAIN: margin(RAIN, stats.gamma(a=2.0, scale=12.0), population="rain_events"),
        NTR: margin(NTR, stats.lognorm(s=0.5, scale=0.4), population="rain_events"),
    }
    inputs = design_inputs(
        margins=margins,
        copulas={PAIR_COPULA: gumbel_pair(population="rain_events")},
        occurrence_records={OCCURRENCE: basis},
    )

    prepared = admitted(target(routes.MCDS_OR), inputs=inputs)

    assert basis.rate == pytest.approx(6.0)
    assert prepared.scale == pytest.approx(3.0)
    assert resolve_target_level(prepared).p_star == pytest.approx(-math.log1p(-1.0 / 50.0) / 3.0, rel=1e-15)
    for other in ("surge_events", "other-population"):
        with pytest.raises(MixedPopulationError, match=other):
            admitted(
                target(routes.MCDS_OR),
                inputs=replace(inputs, occurrence_records={OCCURRENCE: replace(basis, population=other)}),
            )


def test_an_occurrence_model_the_forward_evaluator_does_not_register_is_refused_before_any_draw(no_stream):
    """T-2: an unregistered model, a missing model and a model that is not the selected conversion are each refused."""
    for model, match in (
        ("bernoulli_annual", "not a registered"),
        (None, "declares no occurrence model"),
        ("fixed_annual_count", "differ|annualise on different"),
    ):
        with pytest.raises(UnregisteredOccurrenceModelError, match=match):
            admitted(target(routes.MCDS_OR), inputs=design_inputs(occurrence_records={OCCURRENCE: occurrence(model)}))


def test_a_target_statistic_outside_the_return_period_set_is_refused_by_name(no_stream):
    """T-5: membership is refused, not filtered."""
    with pytest.raises(StatisticMembershipError, match="surge_peak"):
        admitted(target(routes.MCDS_OR, statistics=[RAIN, "surge_peak"], fits={"surge_peak": "x", RAIN: f"fit-{RAIN}"}))
    narrow = design_inputs(return_period_set=(RAIN, NTR))
    with pytest.raises(StatisticMembershipError, match=VOLUME):
        admitted(target(routes.MCDS_U, companions=[VOLUME], copula=DESIGN_COPULA), inputs=narrow)


def test_a_lag_statistic_is_refused_in_a_target_a_companion_and_a_return_period_copula(no_stream):
    """T-5: a time-lag statistic is in no return period, wherever it is named."""
    lagged = {LAG: f"fit-{LAG}"}
    inputs = design_inputs(return_period_set=(RAIN, NTR, VOLUME, LAG))
    with pytest.raises(LagStatisticError, match=LAG):
        admitted(target(routes.MCDS_OR, statistics=[RAIN, LAG], fits={RAIN: f"fit-{RAIN}", **lagged}), inputs=inputs)
    with pytest.raises(LagStatisticError, match=LAG):
        admitted(
            target(routes.MCDS_U, companions=[LAG], copula=DESIGN_COPULA, fits={RAIN: f"fit-{RAIN}", **lagged}),
            inputs=inputs,
        )
    declared = replace(gumbel_pair(statistics=(RAIN, LAG)), model_role="design_storm")
    with pytest.raises(LagStatisticError, match=LAG):
        admitted(
            target(routes.MCDS_OR),
            inputs=design_inputs(copulas={PAIR_COPULA: declared}, return_period_set=(RAIN, NTR, LAG)),
        )


def test_a_return_period_copula_must_be_a_design_storm_model_and_a_timing_copula_an_auxiliary_timing_model(no_stream):
    """T-5 and T-14: the role of each copula is the role of its use."""
    with pytest.raises(ModelRoleError, match=EVENT_CLASS_ROLE):
        admitted(
            target(routes.MCDS_OR), inputs=design_inputs(copulas={PAIR_COPULA: gumbel_pair(role=EVENT_CLASS_ROLE)})
        )
    timing = target(routes.MCDS_OR, temporal_structure=routes.TIMING_COPULA, timing_copula_identifier=TIMING_COPULA)
    with pytest.raises(ModelRoleError, match="auxiliary_timing"):
        admitted(
            timing,
            inputs=design_inputs(copulas={PAIR_COPULA: gumbel_pair(), TIMING_COPULA: design_triple()}),
        )


def test_a_timing_copula_with_a_lag_is_admitted_and_changes_no_return_period(no_stream):
    """T-5 and T-14: the lag copula is admitted under `timing_copula`, and the level is the one `conventional_shapes` gives."""
    plain = admitted(target(routes.MCDS_OR))
    with_timing = admitted(
        target(routes.MCDS_OR, temporal_structure=routes.TIMING_COPULA, timing_copula_identifier=TIMING_COPULA)
    )
    assert LAG in with_timing.timing_copula.statistics and with_timing.copula.statistics == plain.copula.statistics
    assert resolve_target_level(with_timing) == resolve_target_level(plain)


def test_a_timing_copula_on_another_population_is_refused_by_name(no_stream):
    """T-14: the timing copula's population must be the return-period copula's."""
    other = design_inputs(
        copulas={PAIR_COPULA: gumbel_pair(), TIMING_COPULA: timing_triple(population="other-population")}
    )
    with pytest.raises(MixedPopulationError, match="timing copula"):
        admitted(
            target(routes.MCDS_OR, temporal_structure=routes.TIMING_COPULA, timing_copula_identifier=TIMING_COPULA),
            inputs=other,
        )


def test_a_subset_no_evaluator_admits_is_refused_by_name_before_any_draw(no_stream):
    """T-4: a joint pair that is no first-tree edge of the vine is refused, and so is a conditioning set the vine does not admit."""
    triple = design_inputs(copulas={DESIGN_COPULA: design_triple()})
    with pytest.raises(UnadmittedSubsetError, match="no registered evaluator admits"):
        admitted(target(routes.MCDS_OR, statistics=[RAIN, VOLUME], copula=DESIGN_COPULA), inputs=triple)
    inadmissible = target(
        routes.MCDS_AND,
        statistics=[RAIN, VOLUME],
        companions=[NTR],
        copula=DESIGN_COPULA,
        target_definition=routes.COMPONENTWISE_MARGINAL_LEVELS,
        occurrence_record=None,
    )
    with pytest.raises(InadmissibleConditioningSetError, match="admissible sets"):
        admitted(inadmissible, inputs=triple)
    on_edge = target(
        routes.MCDS_AND,
        statistics=[RAIN, NTR],
        companions=[VOLUME],
        copula=DESIGN_COPULA,
        target_definition=routes.COMPONENTWISE_MARGINAL_LEVELS,
        occurrence_record=None,
    )
    assert admitted(on_edge, inputs=triple).copula is not None


def test_admission_refuses_a_read_the_run_does_not_hold():
    """A target that reads a copula the run holds none of is refused, naming the identifier."""
    with pytest.raises(Exception, match="missing-copula"):
        admitted(target(routes.MCDS_OR, copula="missing-copula"))
