"""Tests of the vector contract (ASR-14): coordinate binding, attainability and the entries handed on.

The fixture target binds `rain`, `ntr` and `volume` to roles by statistic identity, unit and duration. The attainability
tests check the constraint both directly (a 12-hour maximum of 60 mm with a 24-hour maximum of 40 mm is refused, and 40 mm
with 60 mm passes) and through real sampled vectors whose margins force the outcome.
"""

from __future__ import annotations

import ast
import hashlib
from collections.abc import Mapping, Sequence
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
from scipy import stats

from multidriver_swg.monte_carlo_design_storms import ledger, routes, timing_draw, vectors
from multidriver_swg.monte_carlo_design_storms.companions import (
    CONDITIONAL_DRAW_REFUSED,
    NOT_DRAWN,
    NOT_PLACED,
    PLACEMENT_REFUSED,
    sample_target,
)
from multidriver_swg.monte_carlo_design_storms.design_inputs import DesignInputs
from multidriver_swg.monte_carlo_design_storms.routes import CoordinateScope
from multidriver_swg.monte_carlo_design_storms.sampling_config import design_event_id
from multidriver_swg.monte_carlo_design_storms.timing_draw import TimingInputs, prepare_timing
from multidriver_swg.monte_carlo_design_storms.vectors import (
    ATTAINABILITY_VIOLATED,
    AUDIT_ROLE,
    HANDED_ON,
    MAXIMUM_ACCUMULATION,
    NTR_DRIVER,
    RAIN_DRIVER,
    REFUSED,
    AttainableRole,
    CompletedAttempt,
    CoordinateBindingError,
    StatisticSpec,
    bind_coordinates,
    bind_target,
    check_attainability,
    complete_attempt,
)
from multidriver_swg.timeseries_synthesis.admission import SynthesisInput
from multidriver_swg.timeseries_synthesis.timing import SIGN_NTR_MINUS_RAIN
from tests.monte_carlo_design_storms import (
    DESIGN_COPULA,
    LAG,
    NTR,
    PAIR_COPULA,
    RAIN,
    SEED,
    TIMING_COPULA,
    VOLUME,
    admitted,
    design_inputs,
    independent_pair,
    margin,
    target,
)

ROLES = (
    AttainableRole("rain_depth", RAIN_DRIVER, RAIN, "mm"),
    AttainableRole("ntr_peak", NTR_DRIVER, NTR, "m"),
    AttainableRole("rain_volume", RAIN_DRIVER, VOLUME, "mm"),
)
SPECS = {RAIN: StatisticSpec(RAIN, "mm"), NTR: StatisticSpec(NTR, "m"), VOLUME: StatisticSpec(VOLUME, "mm")}
LAG_INPUTS = TimingInputs(margin(LAG, stats.norm(loc=1.0, scale=3.0)), SIGN_NTR_MINUS_RAIN)
SERIES = ("acc_short", "acc_long")
PACKAGE = Path(vectors.__file__).parent


def timing_fields() -> dict[str, Any]:
    """The target fields that select the timing-copula structure with its fixture copula."""
    return {"temporal_structure": routes.TIMING_COPULA, "timing_copula_identifier": TIMING_COPULA}


def complete_all(
    raw: dict[str, Any],
    *,
    inputs: DesignInputs | None = None,
    specs: Mapping[str, StatisticSpec] = SPECS,
    roles: Sequence[AttainableRole] = ROLES,
    timing: TimingInputs | None = LAG_INPUTS,
    seed: int = SEED,
) -> tuple[CompletedAttempt, ...]:
    """Sample, bind, plan the timing draw and complete every attempt of one target."""
    prepared = admitted(raw, inputs=inputs, seed=seed)
    binding = bind_target(prepared, specs, roles)
    plan = prepare_timing(prepared, timing)
    return tuple(complete_attempt(prepared, e, binding, seed, plan) for e in sample_target(prepared, seed))


def series_inputs(short, long) -> DesignInputs:
    """Inputs whose two statistics are accumulation maxima on one series with margins `short` and `long`."""
    return design_inputs(
        return_period_set=SERIES,
        margins={SERIES[0]: margin(SERIES[0], short), SERIES[1]: margin(SERIES[1], long)},
        copulas={PAIR_COPULA: independent_pair(SERIES)},
    )


def series_target(**fields: Any) -> dict[str, Any]:
    """A joint target on the two accumulation statistics."""
    return target(
        routes.MCDS_OR,
        statistics=list(SERIES),
        fits={name: f"fit-{name}" for name in SERIES},
        realizations=6,
        **fields,
    )


def series_specs(short_hours: float, long_hours: float) -> tuple[dict[str, StatisticSpec], list[AttainableRole]]:
    """Specs and rain-series roles of the two accumulation statistics at the given window durations."""
    pairs = list(zip(SERIES, (short_hours, long_hours), strict=True))
    specs = {name: StatisticSpec(name, "mm", hours, MAXIMUM_ACCUMULATION) for name, hours in pairs}
    roles = [AttainableRole(f"role_{name}", RAIN_DRIVER, name, "mm", hours) for name, hours in pairs]
    return specs, roles


# --- coordinate binding ------------------------------------------------------------------------------------------


def test_each_coordinate_binds_to_the_role_carrying_its_identity_unit_and_duration():
    """binding is by statistic identity, unit and duration, in the order the coordinates are given."""
    roles = [*ROLES, AttainableRole("rain_12h", RAIN_DRIVER, RAIN, "mm", 12.0)]
    binding = bind_coordinates([RAIN, NTR], SPECS, roles, routes.ATTAINED_ROLES)
    assert [(item.statistic, item.role.name) for item in binding.bound] == [(RAIN, "rain_depth"), (NTR, "ntr_peak")]
    windowed = bind_coordinates([RAIN], {RAIN: StatisticSpec(RAIN, "mm", 12.0)}, roles, routes.ATTAINED_ROLES)
    assert windowed.bound[0].role.name == "rain_12h"


@pytest.mark.parametrize(
    "spec",
    [StatisticSpec(RAIN, "in"), StatisticSpec(RAIN, "mm", 12.0)],
    ids=["another unit", "another duration"],
)
def test_the_default_scope_refuses_a_coordinate_no_role_attains_naming_it_before_any_draw(spec):
    """a coordinate whose unit or duration no role carries is refused by name, listing every such coordinate."""
    with pytest.raises(CoordinateBindingError, match=rf"coordinates \['{RAIN}'\]"):
        bind_coordinates([RAIN, NTR], {RAIN: spec, NTR: SPECS[NTR]}, ROLES, routes.ATTAINED_ROLES)
    with pytest.raises(CoordinateBindingError, match=rf"coordinates \['{RAIN}', '{NTR}'\]"):
        bind_coordinates([RAIN, NTR], {RAIN: spec, NTR: StatisticSpec(NTR, "ft")}, ROLES, routes.ATTAINED_ROLES)


def test_a_binding_is_refused_where_it_is_ambiguous_double_or_holds_a_second_ntr_target():
    """A coordinate two roles carry, a coordinate with no spec and a second NTR target are refused under any scope."""
    twin = [*ROLES, AttainableRole("rain_again", RAIN_DRIVER, RAIN, "mm")]
    with pytest.raises(CoordinateBindingError, match="more than one role"):
        bind_coordinates([RAIN], SPECS, twin, routes.ATTAINED_ROLES)
    with pytest.raises(CoordinateBindingError, match="no statistic spec"):
        bind_coordinates([RAIN, "missing"], SPECS, ROLES, routes.ATTAINED_ROLES)
    two_ntr = [*ROLES, AttainableRole("ntr_b", NTR_DRIVER, "ntr_b", "m")]
    with pytest.raises(CoordinateBindingError, match="one NTR peak target"):
        bind_coordinates(
            [NTR, "ntr_b"], {**SPECS, "ntr_b": StatisticSpec("ntr_b", "m")}, two_ntr, routes.AUDIT_COORDINATES
        )
    with pytest.raises(routes.RouteError, match="not registered"):
        bind_coordinates([RAIN], SPECS, ROLES, "no_such_scope")


def test_the_audit_scope_records_an_unattained_coordinate_as_audit_and_checks_it_against_no_constraint():
    """an audit coordinate carries its drawn value and the role `audit`, never a forcing constraint, with its statement."""
    raw = target(
        routes.MCDS_U,
        companions=[NTR],
        copula=PAIR_COPULA,
        realizations=2,
        coordinate_scope=routes.AUDIT_COORDINATES,
    )
    rain_only = [role for role in ROLES if role.statistic == RAIN]
    attempts = complete_all(raw, roles=rain_only)
    assert [a.outcome for a in attempts] == [HANDED_ON, HANDED_ON]
    entry = attempts[0].vector
    assert entry.ntr_peak_target is None and list(entry.rain_values) == ["rain_depth"]
    assert entry.to_dict()["audit_values"][NTR]["role"] == AUDIT_ROLE
    row = ledger.terminal_row(attempts[0])
    assert row["audit_statistics"] == [NTR] and row["audit_statement"] == vectors.AUDIT_STATEMENT
    assert row["vector"]["audit_values"][NTR]["value"] == attempts[0].envelope.companion_values[NTR]
    ntr_only = [role for role in ROLES if role.statistic == NTR]
    with pytest.raises(CoordinateBindingError, match=rf"coordinates \['{RAIN}'\]"):
        complete_all({**raw, "coordinate_scope": routes.ATTAINED_ROLES}, roles=ntr_only)


@pytest.mark.parametrize("name", routes.COORDINATE_SCOPES.names())
def test_every_registered_coordinate_scope_binds_and_completes_a_vector(name):
    """/ T-15: a fixture target of each registered scope is completed and its row names the scope."""
    attempts = complete_all(target(routes.MCDS_OR, realizations=2, coordinate_scope=name))
    assert [a.outcome for a in attempts] == [HANDED_ON, HANDED_ON]
    rows = [ledger.terminal_row(a) for a in attempts]
    assert {row["coordinate_scope"] for row in rows} == {name}
    assert {row["routes"][routes.COORDINATE_SCOPE] for row in rows} == {name}


def test_a_scope_registered_through_the_contract_binds_and_completes_with_no_module_changed():
    """a test scope is selectable and completes a target, and the package's modules are byte for byte as they were."""
    before = {path.name: hashlib.sha256(path.read_bytes()).hexdigest() for path in PACKAGE.glob("*.py")}
    routes.COORDINATE_SCOPES.register(CoordinateScope("test_scope", "binds as the default scope binds"))
    try:
        attempts = complete_all(target(routes.MCDS_OR, realizations=2, coordinate_scope="test_scope"))
        assert {a.binding.scope for a in attempts} == {"test_scope"} and all(a.outcome == HANDED_ON for a in attempts)
        names = {name for registry in routes.REGISTRIES.values() for name in registry.names()}
        for module in (vectors, timing_draw, ledger):
            tree = ast.parse(Path(module.__file__).read_text(encoding="utf-8"))
            assert {n.value for n in ast.walk(tree) if isinstance(n, ast.Constant) and n.value in names} == set()
    finally:
        routes.COORDINATE_SCOPES.unregister("test_scope")
    assert before == {path.name: hashlib.sha256(path.read_bytes()).hexdigest() for path in PACKAGE.glob("*.py")}


def test_a_role_the_synthesis_route_declares_attainable_is_bound_with_no_change_to_the_scope():
    """extended attainment is the declaration of a further role, and the roles are the whole registration."""
    narrow = [role for role in ROLES if role.statistic != VOLUME]
    with pytest.raises(CoordinateBindingError, match=VOLUME):
        bind_coordinates([RAIN, VOLUME], SPECS, narrow, routes.ATTAINED_ROLES)
    declared = [*narrow, AttainableRole("declared_volume", RAIN_DRIVER, VOLUME, "mm")]
    bound = bind_coordinates([RAIN, VOLUME], SPECS, declared, routes.ATTAINED_ROLES).role_of(VOLUME)
    assert bound.role.name == "declared_volume"


# --- attainability constraints -----------------------------------------------------------------------------------


def _pair_binding(short_hours: float, long_hours: float):
    specs, roles = series_specs(short_hours, long_hours)
    return bind_coordinates(SERIES, specs, roles, routes.ATTAINED_ROLES)


def test_a_60_mm_12_hour_maximum_with_a_40_mm_24_hour_maximum_is_refused_and_the_reverse_passes():
    """T-9 (pre-synthesis half), ASR-14: the longer window cannot hold less than the shorter."""
    binding = _pair_binding(12.0, 24.0)
    refused = check_attainability({SERIES[0]: 60.0, SERIES[1]: 40.0}, binding)
    assert refused.checked and [v.constraint for v in refused.violations] == [vectors.NESTED_ACCUMULATION_ORDER]
    assert refused.violations[0].statistics == SERIES
    assert "60.0" in refused.violations[0].detail and "40.0" in refused.violations[0].detail
    assert check_attainability({SERIES[0]: 40.0, SERIES[1]: 60.0}, binding).violations == ()
    assert check_attainability({SERIES[0]: 40.0, SERIES[1]: 40.0}, binding).violations == ()


def test_a_longer_window_cannot_exceed_the_shorter_windows_that_cover_it():
    """Two 12-hour windows cover 24 hours, so a 24-hour maximum above twice the 12-hour maximum is refused."""
    binding = _pair_binding(12.0, 24.0)
    assert check_attainability({SERIES[0]: 30.0, SERIES[1]: 60.0}, binding).violations == ()
    over = check_attainability({SERIES[0]: 30.0, SERIES[1]: 61.0}, binding)
    assert [v.constraint for v in over.violations] == [vectors.NESTED_ACCUMULATION_BOUND]
    assert check_attainability({SERIES[0]: 1.0, SERIES[1]: 24.0}, _pair_binding(1.0, 24.0)).violations == ()
    assert check_attainability({SERIES[0]: 1.0, SERIES[1]: 24.5}, _pair_binding(1.0, 24.0)).violations != ()
    # a 5-hour window inside 24 hours needs ceil(24 / 5) = 5 windows
    assert check_attainability({SERIES[0]: 1.0, SERIES[1]: 5.0}, _pair_binding(5.0, 24.0)).violations == ()
    assert check_attainability({SERIES[0]: 1.0, SERIES[1]: 5.5}, _pair_binding(5.0, 24.0)).violations != ()


def test_statistics_on_two_series_or_a_non_finite_value_are_judged_apart():
    """The nesting constraints read one driver series and unit; a non-finite value is its own violation."""
    specs = {
        RAIN: StatisticSpec(RAIN, "mm", 12.0, MAXIMUM_ACCUMULATION),
        NTR: StatisticSpec(NTR, "mm", 24.0, MAXIMUM_ACCUMULATION),
    }
    roles = [AttainableRole("r", RAIN_DRIVER, RAIN, "mm", 12.0), AttainableRole("n", NTR_DRIVER, NTR, "mm", 24.0)]
    binding = bind_coordinates([RAIN, NTR], specs, roles, routes.ATTAINED_ROLES)
    assert check_attainability({RAIN: 60.0, NTR: 5.0}, binding).violations == ()
    nonfinite = check_attainability({RAIN: float("nan"), NTR: 5.0}, binding)
    assert [v.constraint for v in nonfinite.violations] == [vectors.FINITE_VALUES]
    with pytest.raises(vectors.VectorError, match="positive hours"):
        StatisticSpec(RAIN, "mm", None, MAXIMUM_ACCUMULATION)


def test_a_sampled_vector_that_violates_a_constraint_is_refused_by_name_and_never_redrawn():
    """T-9 / ASR-14: every attempt keeps its identity; the refusal names the realization and statistics; nothing is replaced."""
    inputs = series_inputs(stats.gamma(a=2.0, scale=12.0), stats.gamma(a=2.0, scale=2.0))
    specs, roles = series_specs(12.0, 24.0)
    attempts = complete_all(series_target(), inputs=inputs, specs=specs, roles=roles, timing=None)
    assert len(attempts) == 6
    assert {a.outcome for a in attempts} == {REFUSED} and {a.reason for a in attempts} == {ATTAINABILITY_VIOLATED}
    first = attempts[0]
    assert first.vector is None and first.envelope.design_event_id in first.detail
    assert all(name in first.detail for name in SERIES)
    prepared = admitted(series_target(), inputs=inputs)
    assert [a.envelope for a in attempts] == list(sample_target(prepared, SEED))
    assert [a.envelope.design_event_id for a in attempts] == [design_event_id(prepared.target, i) for i in range(6)]


def test_the_reverse_assignment_of_the_same_margins_passes_every_attempt():
    """T-9: with the margins on the other durations the longer window holds more, within the covering bound."""
    inputs = series_inputs(stats.gamma(a=2.0, scale=2.0), stats.gamma(a=2.0, scale=12.0))
    specs, roles = series_specs(1.0, 24.0)
    attempts = complete_all(series_target(), inputs=inputs, specs=specs, roles=roles, timing=None)
    assert {a.outcome for a in attempts} == {HANDED_ON}
    assert all(a.attainability.checked and not a.attainability.violations for a in attempts)


# --- the entries ---------------------------------------------------------------------------------------------------


def test_a_handed_on_entry_maps_one_to_one_onto_the_synthesis_input():
    """the entry's synthesis input is the identity, the rain roles in binding order and the NTR peak target."""
    raw = target(routes.MCDS_OR, companions=[VOLUME], copula=DESIGN_COPULA, realizations=3)
    for attempt in complete_all(raw):
        entry, envelope = attempt.vector, attempt.envelope
        assert entry.synthesis_input() == SynthesisInput(
            envelope.design_event_id, ("rain_depth", "rain_volume"), envelope.target_values[NTR]
        )
        assert entry.rain_values == {
            "rain_depth": envelope.target_values[RAIN],
            "rain_volume": envelope.companion_values[VOLUME],
        }
        assert entry.ntr_role == "ntr_peak"
        assert entry.lag_vector().places_lag and entry.lag_vector().delay is None
        assert entry.to_dict()["synthesis_input"] == {
            "identity": envelope.design_event_id,
            "rain_roles": ["rain_depth", "rain_volume"],
            "ntr_peak_target": envelope.target_values[NTR],
        }


def test_a_rain_only_vector_places_no_lag_and_carries_no_ntr_target():
    """a rainfall-only family carries no NTR coordinate, so its lag vector places no lag."""
    for attempt in complete_all(target(routes.MCDS_U, realizations=2)):
        assert attempt.vector.ntr_peak_target is None and not attempt.vector.lag_vector().places_lag


def test_an_envelope_the_sampler_refused_is_terminal_as_it_is_and_checks_nothing():
    """An envelope refused at placement or at the companion draw keeps its values and draws and checks nothing further."""
    raw = target(routes.MCDS_U, companions=[NTR], copula=PAIR_COPULA, realizations=2)
    prepared = admitted(raw)
    binding = bind_target(prepared, SPECS, ROLES)
    base = sample_target(prepared, SEED)[0]
    placement = replace(
        base,
        outcome=PLACEMENT_REFUSED,
        reason="not bracketed",
        target_values={RAIN: NOT_PLACED},
        companion_values={NTR: NOT_DRAWN},
        coordinates={},
    )
    conditional = replace(base, outcome=CONDITIONAL_DRAW_REFUSED, reason="moved", companion_values={NTR: NOT_DRAWN})
    for envelope, reason in ((placement, PLACEMENT_REFUSED), (conditional, CONDITIONAL_DRAW_REFUSED)):
        done = complete_attempt(prepared, envelope, binding, SEED)
        assert (done.outcome, done.reason, done.detail) == (REFUSED, reason, envelope.reason)
        assert done.vector is None and not done.attainability.checked
        assert done.timing.outcome == timing_draw.NOT_APPLICABLE
    assert complete_attempt(prepared, base, binding, SEED).outcome == HANDED_ON


def test_a_target_that_reads_a_timing_copula_cannot_be_completed_without_its_plan():
    """A missing plan is refused by name rather than treated as a target without a lag."""
    prepared = admitted(target(routes.MCDS_OR, realizations=1, **timing_fields()))
    binding = bind_target(prepared, SPECS, ROLES)
    envelope = sample_target(prepared, SEED)[0]
    with pytest.raises(vectors.VectorError, match="no timing plan"):
        complete_attempt(prepared, envelope, binding, SEED)


def test_the_carried_delay_rides_on_the_handed_on_entry_with_its_sign_convention():
    """under the timing-copula structure the entry carries the drawn lag as a `CarriedDelay`."""
    for attempt in complete_all(target(routes.MCDS_OR, realizations=3, **timing_fields())):
        delay = attempt.vector.delay
        assert delay is not None and delay.sign_convention == SIGN_NTR_MINUS_RAIN
        assert delay.value_hours == attempt.timing.lag_hours
        assert attempt.vector.lag_vector().delay == delay and not attempt.vector.lag_vector().needs_method
