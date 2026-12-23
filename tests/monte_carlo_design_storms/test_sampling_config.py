"""Tests of the sampling design: its selections and defaults, its identities, its keyed streams and its read sets.

Each refusal here is made before any draw, because `parse_sampling_design` holds no generator. The read sets are held
against the four component-wise fixtures of the sampler's acceptance criterion (T-11's configuration half), and the
identity and stream tests against T-14's `magnitude_key` and substream half.
"""

from __future__ import annotations

import numpy as np
import pytest

from multidriver_swg.monte_carlo_design_storms import routes, sampling_config
from multidriver_swg.monte_carlo_design_storms.sampling_config import (
    CONFIGURED,
    DEFAULT,
    Read,
    SamplingConfigError,
    design_event_id,
    parse_sampling_design,
    resolve_target_reads,
    substream,
    substream_key,
)
from tests.monte_carlo_design_storms import (
    DESIGN_COPULA,
    DONOR_INDEX,
    NTR,
    OCCURRENCE,
    RAIN,
    SEED,
    TIMING_COPULA,
    VOLUME,
    config,
    target,
)

FIT_RAIN = Read(routes.MARGINAL_FIT, f"fit-{RAIN}")
FIT_NTR = Read(routes.MARGINAL_FIT, f"fit-{NTR}")
FIT_VOLUME = Read(routes.MARGINAL_FIT, f"fit-{VOLUME}")


def _componentwise(**fields):
    fields.setdefault("copula", None)
    return target(
        routes.MCDS_AND, target_definition=routes.COMPONENTWISE_MARGINAL_LEVELS, occurrence_record=None, **fields
    )


# The four component-wise fixtures of the acceptance criterion: (a) no companion and conventional shapes, (b) no
# companion and a timing copula, (c) one companion and conventional shapes, (d) no companion and observed-event rescaling.
FIXTURES = {
    "a": (_componentwise(), {FIT_RAIN, FIT_NTR}),
    "b": (
        _componentwise(temporal_structure=routes.TIMING_COPULA, timing_copula_identifier=TIMING_COPULA),
        {FIT_RAIN, FIT_NTR, Read(routes.TIMING_COPULA_READ, TIMING_COPULA)},
    ),
    "c": (
        _componentwise(companions=[VOLUME], copula=DESIGN_COPULA),
        {FIT_RAIN, FIT_NTR, FIT_VOLUME, Read(routes.DESIGN_STORM_COPULA, DESIGN_COPULA)},
    ),
    "d": (
        _componentwise(temporal_structure=routes.OBSERVED_EVENT_RESCALING, donor_index=DONOR_INDEX),
        {FIT_RAIN, FIT_NTR, Read(routes.OBSERVED_DONOR_INDEX, DONOR_INDEX)},
    ),
}


@pytest.mark.parametrize("name", sorted(FIXTURES))
def test_componentwise_read_set_is_the_union_of_its_three_parts_and_holds_no_occurrence_record(name):
    """Each fixture reads exactly its marginal fits, the copula only for a companion and the temporal input only for its route."""
    raw, expected = FIXTURES[name]
    parsed = config([raw])
    reads = resolve_target_reads(parsed)[parsed.targets[0].target_id]
    assert set(reads.all()) == expected
    assert routes.OCCURRENCE_RECORD not in {read.kind for read in reads.all()}
    assert parsed.targets[0].occurrence_conversion is None and parsed.targets[0].placement is None


def test_design_storm_copula_enters_no_magnitude_part_of_a_componentwise_target():
    """The copula is a companion input, and a timing copula or donor index is a temporal input, never a magnitude one."""
    for name in ("b", "c", "d"):
        raw, _ = FIXTURES[name]
        parsed = config([raw])
        reads = resolve_target_reads(parsed)[parsed.targets[0].target_id]
        assert {read.kind for read in reads.magnitude} == {routes.MARGINAL_FIT}
    parsed = config([FIXTURES["c"][0]])
    companion = resolve_target_reads(parsed)[parsed.targets[0].target_id].companion
    assert Read(routes.DESIGN_STORM_COPULA, DESIGN_COPULA) in companion


def test_read_sets_of_the_other_levels_hold_what_their_definition_declares():
    """A univariate target reads its fit alone, a companion adds the copula, and a joint fitted level adds copula and record."""
    univariate = config([target(routes.MCDS_U)])
    with_companion = config([target(routes.MCDS_U, companions=[NTR], copula=DESIGN_COPULA)])
    joint = config([target(routes.MCDS_OR)])
    read = lambda parsed: set(resolve_target_reads(parsed)[parsed.targets[0].target_id].all())  # noqa: E731
    assert read(univariate) == {FIT_RAIN}
    assert read(with_companion) == {FIT_RAIN, FIT_NTR, Read(routes.DESIGN_STORM_COPULA, DESIGN_COPULA)}
    assert read(joint) == {
        FIT_RAIN,
        FIT_NTR,
        Read(routes.DESIGN_STORM_COPULA, "design-storm-pair"),
        Read(routes.OCCURRENCE_RECORD, OCCURRENCE),
    }


def test_a_read_the_design_names_no_identifier_for_is_refused_before_any_draw():
    """A timing copula route with no timing copula identifier is refused, naming the kind of input."""
    with pytest.raises(SamplingConfigError, match=routes.TIMING_COPULA_READ):
        config([_componentwise(temporal_structure=routes.TIMING_COPULA)])


def test_an_omitted_selection_resolves_to_its_registry_default_with_resolved_by_default():
    """T-8: an MCDS-OR target naming no placement law draws under the default thin-band law, recorded as a default."""
    parsed = config([target(routes.MCDS_OR)]).targets[0]
    assert (
        parsed.placement is not None
        and parsed.placement.value == routes.PLACEMENT_LAWS.default == routes.CONDITIONAL_THIN_BAND
    )
    assert parsed.placement.resolved_by == DEFAULT
    assert parsed.occurrence_conversion is not None and parsed.occurrence_conversion.resolved_by == DEFAULT
    for resolved in (
        parsed.target_definition,
        parsed.coordinate_scope,
        parsed.temporal_structure,
        parsed.return_period_scale,
    ):
        assert resolved.resolved_by == DEFAULT


def test_a_named_selection_is_recorded_as_configured_whether_the_target_or_the_run_named_it():
    """A selection the target names, and one the design names for the run, are both `configured`."""
    by_target = config([target(routes.MCDS_OR, placement=routes.DENSITY_ARC_LENGTH)]).targets[0]
    by_run = config([target(routes.MCDS_OR)], placement=routes.MOST_LIKELY_POINT).targets[0]
    assert (by_target.placement.value, by_target.placement.resolved_by) == (routes.DENSITY_ARC_LENGTH, CONFIGURED)
    assert (by_run.placement.value, by_run.placement.resolved_by) == (routes.MOST_LIKELY_POINT, CONFIGURED)
    assert (
        config([target(routes.MCDS_OR, placement=routes.DENSITY_ARC_LENGTH)], placement=routes.MOST_LIKELY_POINT)
        .targets[0]
        .placement.value
        == routes.DENSITY_ARC_LENGTH
    )


def test_a_univariate_run_needs_no_placement_and_no_occurrence_model_and_is_not_refused():
    """T-8: the only target is MCDS-U, it names neither, and the design is accepted with neither applying."""
    parsed = config([target(routes.MCDS_U)]).targets[0]
    assert parsed.placement is None and parsed.occurrence_conversion is None


def test_a_selection_no_target_uses_is_recorded_as_unused_and_a_used_one_is_not():
    """A run-level placement law and conversion beside only an MCDS-U target are unused; beside an MCDS-OR target they apply."""
    unused = config(
        [target(routes.MCDS_U)], placement=routes.DENSITY_ARC_LENGTH, occurrence_conversion="fixed_annual_count"
    )
    assert dict(unused.unused_selections) == {
        routes.PLACEMENT_LAW: routes.DENSITY_ARC_LENGTH,
        routes.OCCURRENCE_CONVERSION: "fixed_annual_count",
    }
    used = config([target(routes.MCDS_OR)], placement=routes.DENSITY_ARC_LENGTH)
    assert used.unused_selections == ()
    on_target = config([target(routes.MCDS_U, placement=routes.DENSITY_ARC_LENGTH)]).targets[0]
    assert on_target.unused == (routes.PLACEMENT_LAW,)


@pytest.mark.parametrize(
    ("raw", "selections", "decision", "value"),
    [
        (target("MCDS-X"), {}, routes.FORMULATION, "MCDS-X"),
        (target(routes.MCDS_OR, placement="nowhere"), {}, routes.PLACEMENT_LAW, "nowhere"),
        (target(routes.MCDS_OR, target_definition="nowhere"), {}, routes.TARGET_DEFINITION, "nowhere"),
        (target(routes.MCDS_OR, coordinate_scope="nowhere"), {}, routes.COORDINATE_SCOPE, "nowhere"),
        (target(routes.MCDS_OR, temporal_structure="nowhere"), {}, routes.TEMPORAL_STRUCTURE, "nowhere"),
        (target(routes.MCDS_OR, occurrence_conversion="nowhere"), {}, routes.OCCURRENCE_CONVERSION, "nowhere"),
        (target(routes.MCDS_OR, return_period_scale="nowhere"), {}, routes.RETURN_PERIOD_SCALE, "nowhere"),
        (target(routes.MCDS_U), {routes.PLACEMENT_LAW: "nowhere"}, routes.PLACEMENT_LAW, "nowhere"),
        (target(routes.MCDS_U), {routes.OCCURRENCE_CONVERSION: "nowhere"}, routes.OCCURRENCE_CONVERSION, "nowhere"),
    ],
)
def test_an_unregistered_selection_is_refused_naming_the_decision_and_the_value_even_when_unused(
    raw, selections, decision, value
):
    """T-8: the refusal names the decision and the value received, and an unregistered run-level selection is refused unused."""
    with pytest.raises(ValueError) as refused:
        config([raw], **selections)
    assert decision in str(refused.value) and repr(value) in str(refused.value)


def test_a_target_with_no_formulation_is_refused_and_a_default_never_replaces_an_unregistered_selection():
    """The formulation has no default, and `ensemble_empirical_nearest` is an extension point refused with its contract."""
    raw = target(routes.MCDS_OR)
    del raw["formulation"]
    with pytest.raises(SamplingConfigError, match="no formulation"):
        config([raw])
    with pytest.raises(routes.RouteError, match="extension point") as refused:
        config([target(routes.MCDS_OR, target_definition="ensemble_empirical_nearest")])
    assert "generator-independence" in str(refused.value)


def test_average_recurrence_paired_with_poisson_annual_is_refused_by_name():
    """T-8: the average-recurrence scale is a different estimand the poisson_annual conversion does not state."""
    with pytest.raises(SamplingConfigError, match=routes.AVERAGE_RECURRENCE):
        config([target(routes.MCDS_OR, return_period_scale=routes.AVERAGE_RECURRENCE)])
    with pytest.raises(SamplingConfigError, match=routes.AVERAGE_RECURRENCE):
        config([target(routes.MCDS_U, return_period_scale=routes.AVERAGE_RECURRENCE)])


@pytest.mark.parametrize(
    ("fields", "match"),
    [
        ({"return_period": 1.0}, "above one year"),
        ({"return_period": True}, "finite number"),
        ({"statistics": [RAIN]}, "names 1 statistics"),
        ({"statistics": [RAIN, RAIN]}, "more than once"),
        ({"companions": [RAIN]}, "both a target statistic and a companion"),
        ({"realizations": 0}, "at least one"),
        ({"design_products": ["unknown"]}, "design_products"),
        ({"design_products": [routes.MOST_LIKELY_DESIGN_STORM], "realizations": 2}, "draws no attempt"),
        ({"fits": {RAIN: "fit-rain"}}, "no fit"),
        ({"nonsense": 1}, "holds only"),
        ({"target_definition": routes.COMPONENTWISE_MARGINAL_LEVELS}, "applies to"),
    ],
)
def test_a_malformed_target_is_refused_before_any_draw(fields, match):
    """Each defect of a target is refused by name, and the refusal is a configuration refusal, not a draw."""
    base = target(routes.MCDS_OR)
    if "target_definition" in fields:
        base = target(routes.MCDS_OR)
    with pytest.raises(SamplingConfigError, match=match):
        config([{**base, **fields}])


def test_two_targets_with_one_identity_are_refused():
    """A design that configures one target twice is refused, because the catalog keys its rows by `target_id`."""
    with pytest.raises(SamplingConfigError, match="share the target identifier"):
        config([target(routes.MCDS_OR), target(routes.MCDS_OR)])


def _temporal_triple():
    return [
        target(routes.MCDS_OR),
        target(routes.MCDS_OR, temporal_structure=routes.TIMING_COPULA, timing_copula_identifier=TIMING_COPULA),
        target(routes.MCDS_OR, temporal_structure=routes.OBSERVED_EVENT_RESCALING, donor_index=DONOR_INDEX),
    ]


def test_targets_differing_only_in_temporal_structure_share_a_magnitude_key_and_keep_distinct_target_ids():
    """T-14: one `magnitude_key`, three `target_id`s, and three rows in one run with no collision."""
    together = config(_temporal_triple())
    keys = {candidate.magnitude_key for candidate in together.targets}
    ids = {candidate.target_id for candidate in together.targets}
    assert len(keys) == 1 and len(ids) == len(together.targets)
    for single in _temporal_triple():
        alone = config([single]).targets[0]
        assert alone.magnitude_key in keys


@pytest.mark.parametrize(
    "change",
    [
        {"return_period": 60.0},
        {"statistics": [NTR, RAIN]},
        {"placement": routes.DENSITY_ARC_LENGTH},
        {"coordinate_scope": routes.AUDIT_COORDINATES},
        {"fits": {RAIN: "other-fit", NTR: f"fit-{NTR}", VOLUME: f"fit-{VOLUME}"}},
        {"copula": "another-copula"},
        {"formulation": routes.MCDS_AND},
    ],
)
def test_the_magnitude_key_moves_with_every_field_of_the_magnitude_identity(change):
    """A change to any field the magnitude identity holds moves the key, so no two magnitudes share a stream."""
    base = target(routes.MCDS_OR)
    assert config([{**base, **change}]).targets[0].magnitude_key != config([base]).targets[0].magnitude_key


def test_placement_and_companion_substreams_are_paired_across_temporal_structures_and_timing_is_not():
    """T-14: identical placement and companion seeds in all three runs, and a timing stream keyed on the `target_id`."""
    targets = config(_temporal_triple()).targets
    for name in (sampling_config.PLACEMENT_SUBSTREAM, sampling_config.COMPANION_SUBSTREAM):
        origins = [substream(SEED, candidate, name, 2)[1] for candidate in targets]
        assert origins[0] == origins[1] == origins[2]
    timing = [substream(SEED, candidate, sampling_config.TIMING_SUBSTREAM, 2)[1] for candidate in targets]
    assert len({origin.wildcards for origin in timing}) == len(targets)
    keys = [substream_key(candidate, sampling_config.TIMING_SUBSTREAM, 2) for candidate in targets]
    assert all("target_id" in key and "magnitude_key" not in key for key in keys)


def test_a_stream_depends_on_the_seed_the_substream_and_the_attempt_and_on_no_other_target():
    """A target's stream is the same beside another target and differs by seed, substream name and attempt index."""
    alone = config([target(routes.MCDS_OR)]).targets[0]
    beside = config([target(routes.MCDS_U, return_period=20.0), target(routes.MCDS_OR)]).targets[1]
    draw = lambda t, seed=SEED, name="placement", attempt=0: substream(seed, t, name, attempt)[0].random(4)  # noqa: E731
    assert np.array_equal(draw(alone), draw(beside))
    assert not np.array_equal(draw(alone), draw(alone, seed=SEED + 1))
    assert not np.array_equal(draw(alone), draw(alone, name="companion"))
    assert not np.array_equal(draw(alone), draw(alone, attempt=1))
    with pytest.raises(SamplingConfigError, match="substream"):
        substream_key(alone, "unknown", 0)


def test_design_event_ids_are_unique_across_targets_sharing_a_magnitude_key_and_depend_on_the_attempt():
    """The identity of an attempt is derived from the `target_id` and the attempt index alone."""
    targets = config(_temporal_triple()).targets
    ids = {design_event_id(candidate, index) for candidate in targets for index in range(4)}
    assert len(ids) == 4 * len(targets)
    assert design_event_id(targets[0], 1) == design_event_id(config(_temporal_triple()).targets[0], 1)


def test_resolve_target_reads_is_pure_and_keyed_by_target():
    """Two calls agree and need only the configuration: no run input is held to compute a read set."""
    parsed = config(_temporal_triple())
    first = resolve_target_reads(parsed)
    assert first == resolve_target_reads(parsed)
    assert set(first) == {candidate.target_id for candidate in parsed.targets}


def test_the_design_and_the_seed_are_checked_before_anything_is_built():
    """A design with unknown keys, no targets or a bad seed is refused."""
    with pytest.raises(SamplingConfigError, match="holds only"):
        parse_sampling_design({"targets": [target()], "surplus": 1}, seed=SEED)
    with pytest.raises(SamplingConfigError, match="non-empty list"):
        parse_sampling_design({"targets": []}, seed=SEED)
    with pytest.raises(SamplingConfigError, match="seed"):
        parse_sampling_design({"targets": [target()]}, seed=-1)
