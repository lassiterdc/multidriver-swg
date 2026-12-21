"""Check the comparison cells, their per-cell generators, and the rows they contribute."""

from __future__ import annotations

import itertools
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from multidriver_swg.generator_validation import cells as cells_module
from multidriver_swg.generator_validation import routes as routes_module
from multidriver_swg.generator_validation.cells import (
    Cell,
    CellGeneratorError,
    CellGenerators,
    build_cell_generators,
    build_cells,
    cell_generators,
    rows_for_cells,
)
from multidriver_swg.generator_validation.inputs import (
    ObservedEvent,
    OccurrenceCounts,
    SimulatedEvent,
    ValidationInputs,
    read_inputs,
)
from multidriver_swg.generator_validation.qualification import (
    PAIR_DISTRIBUTION,
    STATISTIC_DISTRIBUTION,
    YEARLY_COUNTS,
)
from multidriver_swg.generator_validation.record import record_document, validate_record, write_validation_results
from multidriver_swg.generator_validation.routes import (
    TWO_SAMPLE_BATTERY_DECISION,
    Route,
    resolve_routes,
)
from multidriver_swg.run_configuration.routes import RouteEntry
from multidriver_swg.run_configuration.seed_propagation import seed_keyring
from tests.generator_validation.fixtures import write_complete_run


@pytest.fixture(scope="module")
def complete_inputs(tmp_path_factory: pytest.TempPathFactory) -> ValidationInputs:
    paths = write_complete_run(tmp_path_factory.mktemp("complete_run"))
    return read_inputs(paths)


@pytest.fixture
def fast_cells(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cells_module, "TAU_SAMPLES", 19)
    monkeypatch.setattr(cells_module, "CELL_REPLICATES", 1)


def _occurrence(kind: str, counts: dict[str, list[int]]) -> OccurrenceCounts:
    rows = []
    for index in range(len(counts["rain"])):
        row = {column: counts[column][index] for column in ("rain", "surge", "compound")}
        row["any"] = sum(row.values())
        rows.append(row)
    return OccurrenceCounts(kind, len(rows), tuple(rows))


def _one_class_inputs(
    *,
    statistics: tuple[str, ...] = ("peak",),
    observed: list[dict[str, float | None]],
    simulated: list[dict[str, float | None]],
) -> ValidationInputs:
    return ValidationInputs(
        paths={},
        observed_record={},
        observed_events=tuple(ObservedEvent(f"obs-{index}", "rain", values) for index, values in enumerate(observed)),
        observed_occurrence=_occurrence("observed", {"rain": [1, 2], "surge": [0, 0], "compound": [0, 0]}),
        simulated_occurrence=_occurrence("simulated", {"rain": [1, 1], "surge": [0, 0], "compound": [0, 0]}),
        slots=(),
        candidate_pools={},
        rejected_draws={},
        synthesis_statistics=pd.DataFrame(),
        synthetic_forcing=xr.Dataset(),
        simulated_labels={},
        simulated_events=tuple(
            SimulatedEvent(f"rain_0_{index + 1}", "rain", values) for index, values in enumerate(simulated)
        ),
        commensurability={},
        modelled_statistics={"rain": statistics},
    )


def _routes(**table: object):
    return resolve_routes({"tau_statistic": "kendall_tau_b", **table})


def test_build_cells_equals_the_modelled_statistics_and_published_classes(complete_inputs: ValidationInputs) -> None:
    """The cell list is one stat cell and pair cell per class and one yearly-counts cell, in a deterministic order."""
    first = build_cells(complete_inputs)
    second = build_cells(complete_inputs)
    assert first == second
    assert len({cell.cell_id for cell in first}) == len(first)
    expected: list[tuple[str, str, str, str | None]] = []
    for event_class, statistics in complete_inputs.modelled_statistics.items():
        for statistic in statistics:
            expected.append((STATISTIC_DISTRIBUTION, event_class, statistic, None))
        for first_stat, second_stat in itertools.combinations(statistics, 2):
            expected.append((PAIR_DISTRIBUTION, event_class, first_stat, second_stat))
        expected.append((YEARLY_COUNTS, event_class, YEARLY_COUNTS, None))
    got = [(cell.comparison_kind, cell.event_class, cell.statistic, cell.paired_statistic) for cell in first]
    assert set(got) == set(expected) and len(got) == len(expected)
    assert {kind for kind, _, _, _ in got} == {STATISTIC_DISTRIBUTION, PAIR_DISTRIBUTION, YEARLY_COUNTS}


def test_cell_generators_use_two_distinct_keys_and_refuse_one_shared_stream() -> None:
    """Each cell gets `cell:{id}:inputs` and `cell:{id}:test`; using the input stream as the test stream is refused."""
    cells = (Cell("statistic_distribution:rain:peak", STATISTIC_DISTRIBUTION, "rain", "peak"),)
    keyring = seed_keyring(123, "generator_validation", {})
    built = build_cell_generators(keyring, cells)
    pair = built["statistic_distribution:rain:peak"]
    assert isinstance(pair, CellGenerators)
    assert pair.inputs is not pair.test
    identifiers = [identifier for identifier, _digest in keyring.origin().extensions]
    assert identifiers == [
        "cell:statistic_distribution:rain:peak:inputs",
        "cell:statistic_distribution:rain:peak:test",
    ]
    other = build_cell_generators(seed_keyring(123, "generator_validation", {}), cells)
    assert other["statistic_distribution:rain:peak"].inputs.bit_generator.state == pair.inputs.bit_generator.state
    assert other["statistic_distribution:rain:peak"].test.bit_generator.state == pair.test.bit_generator.state
    with pytest.raises(CellGeneratorError, match="test generator"):
        CellGenerators(pair.inputs, pair.inputs)
    with pytest.raises(CellGeneratorError, match="object_generator"):
        cell_generators(object(), cells[0])
    with pytest.raises(CellGeneratorError, match="more than once|already has"):
        build_cell_generators(keyring, cells)


def test_rows_for_cells_validate_and_every_row_is_descriptive(
    complete_inputs: ValidationInputs, fast_cells: None, tmp_path: Path
) -> None:
    """Every cell contributes test rows that validate, are descriptive, and carry no p-value, level or decision."""
    cells = build_cells(complete_inputs)
    keyring = seed_keyring(7, "generator_validation", {})
    generators = build_cell_generators(keyring, cells)
    routes = _routes()
    rows = rows_for_cells(complete_inputs, routes, generators)
    assert {row["cell_id"] for row in rows} == {cell.cell_id for cell in cells}
    kinds = {row["comparison_kind"] for row in rows}
    assert kinds == {STATISTIC_DISTRIBUTION, PAIR_DISTRIBUTION, YEARLY_COUNTS}
    for row in rows:
        assert row["row_kind"] == "test"
        assert row["reuse_qualification"] == "descriptive"
        for forbidden in ("p_value", "p_value_bound", "level", "decision"):
            assert forbidden not in row
        assert row["sample_sizes"]
        summary = row["replication_summary"]
        assert summary["eligible"] == 0
        assert "rate" not in summary and "rate_interval" not in summary
        assert summary["reason"]
        if row["comparison_kind"] == PAIR_DISTRIBUTION:
            assert row["paired_statistic"] and "percentile" in row
        else:
            assert "paired_statistic" not in row
    path = tmp_path / "validation_results.json"
    write_validation_results(path, rows)
    assert path.exists()
    validate_record(record_document(rows))


def test_rows_for_cells_covers_a_single_class_with_every_cell_kind(fast_cells: None) -> None:
    """One statistic gives a statistic cell and a yearly-counts cell; two give one pair cell too."""
    inputs = _one_class_inputs(
        statistics=("peak", "depth"),
        observed=[{"peak": 1.0, "depth": 2.0}, {"peak": 3.0, "depth": 4.0}, {"peak": 5.0, "depth": 6.0}],
        simulated=[{"peak": 2.0, "depth": 2.5}, {"peak": 4.0, "depth": 4.5}, {"peak": 6.0, "depth": 6.5}],
    )
    cells = build_cells(inputs)
    assert len(cells) == 4
    keyring = seed_keyring(11, "generator_validation", {})
    rows = rows_for_cells(inputs, _routes(), build_cell_generators(keyring, cells))
    assert all(row["status"] == "tested" for row in rows)
    validate_record(record_document(rows))


def test_the_validation_cell_honours_the_selected_two_sample_battery_without_state(
    complete_inputs: ValidationInputs, fast_cells: None
) -> None:
    """The selected `manuscript_six` route returns six rows without Welch's t; a later default returns seven."""
    cells = build_cells(complete_inputs)
    target = "statistic_distribution:rain:rainfall_depth"
    six_routes = _routes(two_sample_battery="manuscript_six")
    default_routes = _routes()
    six = rows_for_cells(
        complete_inputs, six_routes, build_cell_generators(seed_keyring(3, "generator_validation", {}), cells)
    )
    default = rows_for_cells(
        complete_inputs, default_routes, build_cell_generators(seed_keyring(3, "generator_validation", {}), cells)
    )
    six_names = [row["test"] for row in six if row["cell_id"] == target]
    default_names = [row["test"] for row in default if row["cell_id"] == target]
    welch = "Welch’s t-test (unequal variances)"
    assert len(six_names) == 6 and welch not in six_names
    assert len(default_names) == 7 and welch in default_names


def test_the_pair_record_is_descriptive_under_both_report_routes(fast_cells: None) -> None:
    """Under descriptive both report routes publish the pair's statistic, sizes and percentile and no decision fields."""
    inputs = _one_class_inputs(
        statistics=("a", "b"),
        observed=[{"a": 1.0, "b": 2.0}, {"a": 2.0, "b": 3.0}, {"a": 3.0, "b": 5.0}],
        simulated=[{"a": 1.5, "b": 2.5}, {"a": 2.5, "b": 4.5}, {"a": 3.5, "b": 5.5}],
    )
    cells = build_cells(inputs)
    pair_cell = next(cell for cell in cells if cell.comparison_kind == PAIR_DISTRIBUTION)
    for report_route in ("monte_carlo_p_value", "percentile_only"):
        routes = _routes(tau_report=report_route)
        rows = rows_for_cells(
            inputs,
            routes,
            build_cell_generators(seed_keyring(5, "generator_validation", {}), cells),
        )
        pair_rows = [item for item in rows if item["cell_id"] == pair_cell.cell_id]
        assert len(pair_rows) == 1
        row = pair_rows[0]
        assert row["comparison_kind"] == PAIR_DISTRIBUTION
        assert row["statistic"] == "a" and row["paired_statistic"] == "b"
        assert "percentile" in row and "statistic_value" in row and "sample_sizes" in row
        assert row["calibration"] == "nominal"
        for forbidden in ("p_value", "p_value_bound", "level", "decision"):
            assert forbidden not in row
        validate_record(record_document([row]))


def test_an_empty_class_yields_not_tested_rows_with_reasons(fast_cells: None) -> None:
    """An empty observed or simulated sample gives not-tested rows carrying their reason and no decision."""
    inputs = _one_class_inputs(statistics=("a", "b"), observed=[], simulated=[])
    cells = build_cells(inputs)
    rows = rows_for_cells(inputs, _routes(), build_cell_generators(seed_keyring(13, "generator_validation", {}), cells))
    sample_rows = [row for row in rows if row["comparison_kind"] != YEARLY_COUNTS]
    assert sample_rows and all(row["status"] == "not tested" for row in sample_rows)
    assert all(row["reason"] for row in sample_rows)
    assert all("percentile" not in row for row in sample_rows)
    validate_record(record_document(rows))


def _install_randomized_route(monkeypatch: pytest.MonkeyPatch):
    def permutation_mean_difference(a, b, generator, settings):
        assert generator is not None
        n_resamples = int(settings["n_resamples"])
        observed = float(pd.Series(a).mean() - pd.Series(b).mean())
        combined = pd.concat([pd.Series(a), pd.Series(b)]).to_numpy()
        first = len(a)
        at_least = 0
        for _ in range(n_resamples):
            permuted = generator.permutation(combined)
            difference = float(permuted[:first].mean() - permuted[first:].mean())
            at_least += int(abs(difference) >= abs(observed))
        return observed, (1 + at_least) / (n_resamples + 1), None

    def validate(settings):
        if set(settings) != {"n_resamples"}:
            raise ValueError("the only setting is n_resamples")
        value = settings["n_resamples"]
        if isinstance(value, bool) or not isinstance(value, int) or value < 1:
            raise ValueError("n_resamples must be a positive whole number")
        return dict(settings)

    specs = (("Permutation mean difference", True, permutation_mean_difference),)
    route = Route(
        RouteEntry(TWO_SAMPLE_BATTERY_DECISION, "permutation_test", lambda: specs, known_issues=()),
        interface=specs,
        randomized=True,
        validate_settings=validate,
    )
    registries = {
        **routes_module.REGISTRIES,
        TWO_SAMPLE_BATTERY_DECISION: {
            **routes_module.TWO_SAMPLE_BATTERY_ROUTES,
            "permutation_test": route,
        },
    }
    monkeypatch.setattr(routes_module, "REGISTRIES", registries)
    return resolve_routes(
        {
            "tau_statistic": "kendall_tau_b",
            "two_sample_battery": {"route": "permutation_test", "settings": {"n_resamples": 99}},
        }
    )


def test_a_randomized_battery_route_leaves_the_cell_input_stream_unchanged(
    complete_inputs: ValidationInputs, fast_cells: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """One seed gives identical rows, leaves global state alone, and advances only the test generated stream."""
    randomized = _install_randomized_route(monkeypatch)
    cells = build_cells(complete_inputs)
    target = "statistic_distribution:rain:rainfall_depth"

    def numpy_state():
        state = np.random.get_state()
        return (state[0], state[1].copy(), state[2], state[3], state[4])

    def same_state(left, right) -> bool:
        return left[0] == right[0] and np.array_equal(left[1], right[1]) and left[2:] == right[2:]

    def run(routes):
        keyring = seed_keyring(17, "generator_validation", {})
        generators = build_cell_generators(keyring, cells)
        before = numpy_state()
        rows = rows_for_cells(complete_inputs, routes, generators)
        assert same_state(before, numpy_state())
        return rows, generators[target].inputs.bit_generator.state

    one, one_inputs = run(randomized)
    two, two_inputs = run(randomized)
    assert one == two
    assert one_inputs == two_inputs
    legacy, legacy_inputs = run(_routes())
    assert legacy_inputs == one_inputs
    target_rows = [row for row in one if row["cell_id"] == target]
    assert {row["test"] for row in target_rows} == {"Permutation mean difference"}
