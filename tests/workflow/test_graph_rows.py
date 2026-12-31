"""Check the graph against table T-rows: the nine new rows' names, reads, outputs and declared settings.

The expectations are written from the approved table T-rows (iteration 9 of the design run) and from the
approved decisions DR-3 (a file is named by its real form), DR-6 (a row declares the selection parts and
method pairs it reads) and DR-7 (the new `simulated_event_typing` row), not from the table in `graph.py`.
Each check names the wrong graph it is red under.
"""

from __future__ import annotations

from pathlib import Path

import pytest

import multidriver_swg.workflow.graph as graph
from multidriver_swg.monte_carlo_design_storms import routes
from multidriver_swg.workflow.design_graph import build_graph
from multidriver_swg.workflow.graph import (
    GRAPH,
    SELECTION_PARTS,
    GraphLookupError,
    ReachedRead,
    RuleSpec,
    output_classes,
    rule_named,
)
from tests.monte_carlo_design_storms import DONOR_INDEX, config, target

REPO_ROOT = Path(__file__).resolve().parents[2]

LARGE_OUTPUT_CLASS = "Run outputs too large to track"
OUTPUT_CLASS = "Run reports, figures and outputs small enough to track"
IDENTITY_CLASS = "Run provenance records"

# Table T-rows: the nine new bodies, with the reads, outputs, owning system, configuration tables and
# selection parts each row declares. The "Settings and choices it declares" column states the table and,
# for `dependence_modelling`, the selection part; the rest of the selection parts and pairs are DR-6's.
T_ROWS = {
    "dependence_modelling": {
        "system": "dependence-modelling",
        "reads": ("accepted_marginals.json", "copula_input.json", "event_set.json"),
        "outputs": ("joint_model.json", "fit_input_census.json"),
        "selection_parts": ("dependence",),
        "configuration_table": None,
        "optional_tables": (),
    },
    "event_occurrence_counts": {
        "system": "event-occurrence-modelling",
        "reads": ("observed_record.json", "event_set.json"),
        "outputs": (
            "observed_occurrence.json",
            "simulated_occurrence.json",
            "event_slots.json",
            "occurrence_figures.html",
        ),
        "selection_parts": (),
        "configuration_table": "event_occurrence_modelling",
        "optional_tables": (),
    },
    "event_occurrence_candidates": {
        "system": "event-occurrence-modelling",
        "reads": ("event_slots.json", "joint_model.json", "accepted_marginals.json", "event_set.json"),
        "outputs": ("candidate_pools.json", "rejected_draws.json", "candidate_figures.html"),
        "selection_parts": (),
        "configuration_table": "event_occurrence_modelling",
        "optional_tables": ("combined_event_identification",),
    },
    "timeseries_synthesis": {
        "system": "timeseries-synthesis",
        "reads": (
            "joint_model.json",
            "event_slots.json",
            "candidate_pools.json",
            "observed_record.json",
            "observed_tide.json",
            "observed_donor_index.json",
            "event_set.json",
        ),
        "outputs": ("synthetic_forcing.nc", "synthesis_statistics.nc"),
        "selection_parts": (),
        "configuration_table": "timeseries_synthesis",
        "optional_tables": (),
    },
    "simulated_event_typing": {
        "system": "combined-event-identification",
        "reads": (
            "event_set.json",
            "per_source_event_sets.json",
            "event_slots.json",
            "synthesis_statistics.nc",
            "accepted_marginals.json",
        ),
        "outputs": ("simulated_labels.json", "commensurability.json"),
        "selection_parts": (),
        "configuration_table": "combined_event_identification",
        "optional_tables": (),
    },
    "generator_validation": {
        "system": "generator-validation",
        "reads": (
            "observed_record.json",
            "event_set.json",
            "observed_occurrence.json",
            "simulated_occurrence.json",
            "event_slots.json",
            "candidate_pools.json",
            "rejected_draws.json",
            "synthesis_statistics.nc",
            "synthetic_forcing.nc",
            "simulated_labels.json",
            "commensurability.json",
            "modelled_statistics.json",
        ),
        "outputs": ("validation_results.json",),
        "selection_parts": (),
        "configuration_table": "generator_validation",
        "optional_tables": (),
    },
    "boundary_condition_output": {
        "system": "boundary-condition-output",
        "reads": (
            "synthetic_forcing.nc",
            "synthesis_statistics.nc",
            "observed_occurrence.json",
            "simulated_occurrence.json",
            "event_slots.json",
        ),
        "outputs": ("boundary_conditions.nc",),
        "selection_parts": (),
        "configuration_table": "reconciliation",
        "optional_tables": (),
    },
    "timeseries_synthesis_design": {
        "system": "monte-carlo-design-storms",
        "reads": ("design_storm_attempts.json", "design_storm_modal_vectors.json"),
        "outputs": ("design_storm_forcing.nc", "design_storm_synthesis_statistics.nc"),
        "selection_parts": (),
        "configuration_table": "monte_carlo_design_storms",
        "optional_tables": ("timeseries_synthesis",),
    },
    "boundary_condition_output_design": {
        "system": "monte-carlo-design-storms",
        "reads": (
            "design_storm_targets.json",
            "design_storm_attempts.json",
            "design_storm_modal_vectors.json",
            "design_storm_forcing.nc",
            "design_storm_synthesis_statistics.nc",
        ),
        "outputs": ("design_storm_catalog.nc",),
        "selection_parts": (),
        "configuration_table": "monte_carlo_design_storms",
        "optional_tables": (),
    },
}

# The stems of the six netCDF filenames whose old `.json` spelling DR-3 removes: none is left anywhere in
# `src`, `tests` or `docs`. The extension is joined here rather than written out so this test's own source
# does not carry a name it forbids.
OLD_NETCDF_STEMS = (
    "synthetic_forcing",
    "synthesis_statistics",
    "boundary_conditions",
    "design_storm_forcing",
    "design_storm_outcomes",
    "design_storm_catalog",
)

# The rows of table T-units: each may be split into units of work and so may use several CPUs.
MULTI_CPU_ROWS = {
    "event_frequency_fit",
    "marginal_distribution_fitting",
    "dependence_diagnostics",
    "event_occurrence_candidates",
    "timeseries_synthesis",
    "timeseries_synthesis_design",
    "event_frequency_labelling",
    "generator_validation",
    "monte_carlo_design_storms",
}


def _design_rows() -> tuple[RuleSpec, ...]:
    return build_graph(config([target(routes.MCDS_OR)]))


def test_the_plain_graph_rows_match_table_t_rows_in_names_reads_outputs_and_settings() -> None:
    """Property: each of the nine T-rows rows carries the approved system, reads, outputs, selection parts and configuration tables.

    What kills it: a renamed file, a dropped or extra read, a wrong output, a missing table, or a row that
    lists another row's configuration table.
    """
    for name, expected in T_ROWS.items():
        row = rule_named(name)
        assert row.system == expected["system"], name
        assert row.reads == expected["reads"], name
        assert row.outputs == expected["outputs"], name
        assert row.selection_parts == expected["selection_parts"], name
        assert row.configuration_table == expected["configuration_table"], name
        assert row.optional_configuration_tables == expected["optional_tables"], name


def test_the_timeseries_synthesis_row_reaches_the_lag_support_table_only_when_the_run_does() -> None:
    """Property: `timeseries_synthesis` declares `lag_supports.json` as a reached read, not a fixed one, and no other row reaches it."""
    row = rule_named("timeseries_synthesis")
    assert row.reached_reads == (
        ReachedRead("lag_supports.json", "multidriver_swg.timeseries_synthesis.timing:lag_supports_reached"),
    )
    assert "lag_supports.json" not in row.reads


def test_the_design_graph_rows_match_table_t_rows() -> None:
    """Property: in the design table the branch rows keep their outputs, the publisher reads the five branch files plus the sampler's reads, and synthesis reads the observed record and donor index only when the target reaches them.

    What kills it: a design table that drops a branch read or adds a rescued read unconditionally.
    """
    plain = _design_rows()
    rows = {rule.name: rule for rule in plain}

    for name in ("monte_carlo_design_storms", "timeseries_synthesis_design", "boundary_condition_output_design"):
        assert rows[name].outputs == rule_named(name).outputs, name
    assert rows["timeseries_synthesis_design"].reads == T_ROWS["timeseries_synthesis_design"]["reads"]
    sampler_reads = set(rows["monte_carlo_design_storms"].reads)
    assert sampler_reads
    assert set(rows["boundary_condition_output_design"].reads) == (
        set(T_ROWS["boundary_condition_output_design"]["reads"]) | sampler_reads
    )
    assert "observed_donor_index.json" not in rows["timeseries_synthesis_design"].reads

    rescaled = {
        rule.name: rule
        for rule in build_graph(
            config(
                [
                    target(
                        routes.MCDS_OR,
                        temporal_structure=routes.OBSERVED_EVENT_RESCALING,
                        donor_index=DONOR_INDEX,
                    )
                ]
            )
        )
    }
    assert {"observed_record.json", "observed_tide.json", "observed_donor_index.json", "event_set.json"} <= set(
        rescaled["timeseries_synthesis_design"].reads
    )


def test_the_simulation_typing_row_stands_after_synthesis_and_its_owner_is_combined_event_identification() -> None:
    """Property: `simulated_event_typing` is owned by `combined-event-identification`, sits after `timeseries_synthesis`, and reads only rows that precede it.

    What kills it: placing it before synthesis, giving it the wrong system, or reading an artifact no preceding row declares.
    """
    names = [rule.name for rule in GRAPH]
    assert names.index("simulated_event_typing") == names.index("timeseries_synthesis") + 1
    row = rule_named("simulated_event_typing")
    assert row.system == "combined-event-identification"
    produced: set[str] = set()
    for rule in GRAPH:
        assert set(rule.reads) <= produced, rule.name
        produced |= set(rule.outputs)


def test_marginal_acceptance_writes_modelled_statistics_and_validation_reads_it() -> None:
    """Property: `marginal_acceptance` declares `modelled_statistics.json`, and `generator_validation` reads it."""
    assert "modelled_statistics.json" in rule_named("marginal_acceptance").outputs
    assert "modelled_statistics.json" in rule_named("generator_validation").reads


def test_generator_validation_reads_twelve_files_and_no_boundary_conditions() -> None:
    """Property: `generator_validation` reads the twelve files its own design names, and no longer reads `boundary_conditions.nc`."""
    reads = rule_named("generator_validation").reads
    assert len(reads) == len(set(reads)) == 12
    assert "boundary_conditions.nc" not in reads
    assert "synthetic_forcing.nc" in reads and "synthesis_statistics.nc" in reads


def test_multi_cpu_is_true_exactly_on_the_rows_of_table_t_units() -> None:
    """Property: `multi_cpu` is true on the T-units rows and false on every other row."""
    assert {rule.name for rule in GRAPH if rule.multi_cpu} == MULTI_CPU_ROWS


def test_every_selection_part_and_side_pair_is_one_the_graph_declares_and_the_parts_are_known() -> None:
    """Property: every row's selection parts are in `SELECTION_PARTS`, and every declared side pair is a registered pair identifier.

    What kills it: a typo in a part or pair name that would silently digest `None` forever.
    """
    from multidriver_swg import pairs
    from multidriver_swg.run_configuration.main_configuration import populate_pair_registry

    populate_pair_registry()
    registered = set(pairs.registered_pairs())
    for rule in GRAPH:
        assert set(rule.selection_parts) <= set(SELECTION_PARTS), rule.name
        assert set(rule.side_pairs) <= registered, rule.name


def test_output_classes_lists_every_new_netcdf_output_under_the_large_output_class() -> None:
    """Property: every `.nc` output is listed with the register's large-output class and every other declared output with the small-output class."""
    listing = output_classes()
    by_output = {output: cls for _, output, cls in listing}
    for row in GRAPH:
        for output in row.outputs:
            expected = LARGE_OUTPUT_CLASS if output.endswith(".nc") else OUTPUT_CLASS
            assert by_output[output] == expected, output
    assert by_output["synthetic_forcing.nc"] == LARGE_OUTPUT_CLASS
    assert by_output["boundary_conditions.nc"] == LARGE_OUTPUT_CLASS
    assert by_output["simulated_labels.json"] == OUTPUT_CLASS
    assert by_output["implementation_identity.json"] == IDENTITY_CLASS


def test_no_json_name_of_a_netcdf_file_is_left_in_src_tests_or_docs() -> None:
    """Property: none of the six old `.json` netCDF filenames stands in a text file under `src`, `tests` or `docs`.

    What kills it: a renamed graph output with a reader, a fixture or a document still holding the old name.
    """
    offenders: list[str] = []
    for folder in ("src", "tests", "docs"):
        for path in (REPO_ROOT / folder).rglob("*"):
            if not path.is_file() or "__pycache__" in path.parts or ".egg-info" in str(path):
                continue
            try:
                text = path.read_text(encoding="utf-8")
            except (UnicodeDecodeError, OSError):
                continue
            for stem in OLD_NETCDF_STEMS:
                if stem + ".json" in text:
                    offenders.append(f"{path.relative_to(REPO_ROOT)}: {stem}.json")
    assert offenders == []


@pytest.mark.parametrize(
    ("field", "value", "match"),
    [
        ("selection_parts", ("not_a_part",), "selection part"),
        ("selection_parts", ("selection", "selection"), "repeats a selection part"),
        ("side_pairs", ("no_dot_pair",), "side pair"),
        ("side_pairs", ("a.b", "a.b"), "repeats a side pair"),
        ("multi_cpu", "yes", "multi_cpu"),
    ],
)
def test_a_row_refuses_a_malformed_selection_part_side_pair_or_multi_cpu(field: str, value: object, match: str) -> None:
    """Property: a selection part outside `SELECTION_PARTS`, a repeated part or pair, a malformed pair identifier and a non-boolean `multi_cpu` are each refused naming the row and the field."""
    arguments: dict[str, object] = {"name": "probe", "system": "probe", "outputs": ("probe.json",)}
    arguments[field] = value
    with pytest.raises(GraphLookupError, match=match) as caught:
        RuleSpec(**arguments)  # type: ignore[arg-type]
    assert "probe" in str(caught.value)
    assert graph.SELECTION_PARTS == SELECTION_PARTS
