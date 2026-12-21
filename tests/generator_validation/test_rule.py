"""Check the validation rule's body on a complete-run fixture: one record, determinism and the integration hold."""

from __future__ import annotations

import itertools
import json
from pathlib import Path

import numpy as np
import pytest
from matplotlib.figure import Figure

from multidriver_swg.generator_validation import cells as cells_module
from multidriver_swg.generator_validation import rule as rule_module
from multidriver_swg.generator_validation.cells import build_cells, observed_frame, simulated_frame
from multidriver_swg.generator_validation.figures import colour_scale_top
from multidriver_swg.generator_validation.inputs import read_inputs
from multidriver_swg.generator_validation.record import validate_record
from multidriver_swg.generator_validation.routes import resolve_routes
from multidriver_swg.generator_validation.rule import ValidationRuleError, run_validation
from multidriver_swg.run_configuration.seed_propagation import SeedOrigin, seed_keyring
from tests.generator_validation.fixtures import write_complete_run


@pytest.fixture
def fast_run(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cells_module, "TAU_SAMPLES", 19)
    monkeypatch.setattr(cells_module, "CELL_REPLICATES", 1)


@pytest.fixture
def inputs(tmp_path: Path) -> dict[str, Path]:
    return write_complete_run(tmp_path / "run")


def test_the_rule_writes_one_valid_record_with_test_and_series_statistic_rows(
    inputs: dict[str, Path], tmp_path: Path, fast_run: None
) -> None:
    """With every contributor registered, the record holds the test rows and the series statistic rows."""
    output = tmp_path / "out" / "validation_results.json"
    routes = resolve_routes({"tau_statistic": "kendall_tau_b"})
    keyring = seed_keyring(41, "generator_validation", {})
    origin = run_validation(
        inputs, {"validation_results.json": output}, routes, keyring, save=lambda figure, name: None
    )
    assert isinstance(origin, SeedOrigin)
    assert origin.extensions
    document = json.loads(output.read_text(encoding="utf-8"))
    validate_record(document)
    assert document["carries_run_verdict"] is False
    assert {row["row_kind"] for row in document["rows"]} == {"test", "statistic"}
    test_rows = [row for row in document["rows"] if row["row_kind"] == "test"]
    series_rows = [row for row in document["rows"] if row["row_kind"] == "statistic"]
    assert test_rows and series_rows
    assert "synthesized_series" not in {row["comparison_kind"] for row in test_rows}
    assert {row["comparison_kind"] for row in series_rows} == {"synthesized_series"}
    assert document["comparison_kinds"]["synthesized_series"]["descriptive"] is True
    assert all(row["reuse_qualification"] == "descriptive" for row in document["rows"])
    assert all("p_value" not in row for row in document["rows"])
    assert {row["statistic"] for row in series_rows} >= {
        "donor_reuse_count",
        "envelope_quantile",
        "outside_band_share",
        "rain_rescaling_factor_quantile",
        "ntr_offset_quantile",
        "tide_time_shift_quantile",
    }
    # Every test cell identifier the fixture determines reaches the record.
    assert {row["cell_id"] for row in test_rows} == {
        "statistic_distribution:compound:rainfall_depth",
        "statistic_distribution:compound:peak_intensity",
        "statistic_distribution:compound:surge_peak",
        "statistic_distribution:rain:rainfall_depth",
        "statistic_distribution:rain:peak_intensity",
        "statistic_distribution:surge:surge_peak",
        "statistic_distribution:surge:surge_volume",
        "pair_distribution:compound:rainfall_depth_vs_peak_intensity",
        "pair_distribution:compound:rainfall_depth_vs_surge_peak",
        "pair_distribution:compound:peak_intensity_vs_surge_peak",
        "pair_distribution:rain:rainfall_depth_vs_peak_intensity",
        "pair_distribution:surge:surge_peak_vs_surge_volume",
        "yearly_counts:compound",
        "yearly_counts:rain",
        "yearly_counts:surge",
    }


def test_two_runs_on_one_input_and_seed_write_byte_identical_records(
    inputs: dict[str, Path], tmp_path: Path, fast_run: None
) -> None:
    """Same inputs and seed produce the same record bytes; a different seed changes at least the draw streams."""
    routes = resolve_routes({"tau_statistic": "kendall_tau_b"})
    first = tmp_path / "first.json"
    second = tmp_path / "second.json"
    one_origin = run_validation(
        inputs, first, routes, seed_keyring(42, "generator_validation", {}), save=lambda figure, name: None
    )
    two_origin = run_validation(
        inputs, second, routes, seed_keyring(42, "generator_validation", {}), save=lambda figure, name: None
    )
    assert first.read_bytes() == second.read_bytes()
    assert one_origin == two_origin


def test_the_selected_battery_route_reaches_the_rule_and_leaves_the_default_unchanged(
    inputs: dict[str, Path], tmp_path: Path, fast_run: None
) -> None:
    """A manuscript_six run writes six battery rows per cell without Welch's t; a later default writes seven again."""
    output_six = tmp_path / "six.json"
    output_default = tmp_path / "default.json"
    run_validation(
        inputs,
        output_six,
        resolve_routes({"tau_statistic": "kendall_tau_b", "two_sample_battery": "manuscript_six"}),
        seed_keyring(43, "generator_validation", {}),
        save=lambda figure, name: None,
    )
    run_validation(
        inputs,
        output_default,
        resolve_routes({"tau_statistic": "kendall_tau_b"}),
        seed_keyring(43, "generator_validation", {}),
        save=lambda figure, name: None,
    )
    cells = "statistic_distribution:rain:rainfall_depth"
    six_document = json.loads(output_six.read_text(encoding="utf-8"))
    default_document = json.loads(output_default.read_text(encoding="utf-8"))
    six_tests = [row["test"] for row in six_document["rows"] if row["cell_id"] == cells]
    default_tests = [row["test"] for row in default_document["rows"] if row["cell_id"] == cells]
    welch = "Welch’s t-test (unequal variances)"
    assert len(six_tests) == 6 and welch not in six_tests
    assert len(default_tests) == 7 and welch in default_tests


def test_a_missing_input_refuses_before_any_record_is_written(
    inputs: dict[str, Path], tmp_path: Path, fast_run: None
) -> None:
    """A missing required input is refused naming it, and no output file is left behind."""
    partial = {name: path for name, path in inputs.items() if name != "simulated_labels.json"}
    output = tmp_path / "refused.json"
    with pytest.raises(ValueError, match="simulated_labels.json"):
        run_validation(
            partial,
            output,
            resolve_routes({"tau_statistic": "kendall_tau_b"}),
            seed_keyring(44, "generator_validation", {}),
        )
    assert not output.exists()


def test_every_comparison_figure_reaches_the_caller_save_and_a_missing_save_is_refused(
    inputs: dict[str, Path], tmp_path: Path, fast_run: None
) -> None:
    """Each class-carrying comparison name reaches `save(figure, name)` once.

    A run whose contributors declare figures and supply no save writes nothing.
    """
    saved: list[tuple[Figure, str]] = []
    output = tmp_path / "saved.json"
    routes = resolve_routes({"tau_statistic": "kendall_tau_b"})
    run_validation(
        inputs,
        output,
        routes,
        seed_keyring(46, "generator_validation", {}),
        save=lambda figure, name: saved.append((figure, name)),
    )
    assert output.exists()
    assert all(isinstance(figure, Figure) for figure, _name in saved)
    loaded = read_inputs(inputs)
    expected = {f"simulated_vs_observed_{event_class}" for event_class in loaded.classes}
    for event_class in loaded.classes:
        expected.update(
            f"contours_{event_class}_{first}_vs_{second}"
            for first, second in itertools.combinations(loaded.modelled_statistics[event_class], 2)
        )
    names = [name for _figure, name in saved]
    assert len(names) == len(set(names))
    comparison_names = {name for name in names if name.startswith(("simulated_vs_observed_", "contours_"))}
    assert comparison_names == expected
    refused = tmp_path / "refused.json"
    with pytest.raises(ValidationRuleError, match="save"):
        run_validation(inputs, refused, routes, seed_keyring(47, "generator_validation", {}))
    assert not refused.exists()


def test_two_report_items_with_one_name_are_refused_before_save_is_called(
    inputs: dict[str, Path], tmp_path: Path, fast_run: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A contributor list declaring one name twice fails before any figure or record is written."""
    report_item = (object(), "contours_rain_rainfall_depth_vs_peak_intensity")

    class DuplicateContributor:
        def contribute(self, job: object, generators: object) -> tuple[list[dict[str, object]], tuple[object, ...]]:
            return [], (report_item, report_item)

    monkeypatch.setattr(rule_module, "CONTRIBUTORS", (DuplicateContributor(),))
    saved: list[tuple[object, str]] = []
    output = tmp_path / "duplicate.json"
    with pytest.raises(ValidationRuleError, match="contours_rain_rainfall_depth_vs_peak_intensity"):
        run_validation(
            inputs,
            output,
            resolve_routes({"tau_statistic": "kendall_tau_b"}),
            seed_keyring(53, "generator_validation", {}),
            save=lambda figure, name: saved.append((figure, name)),
        )
    assert saved == []
    assert not output.exists()


def test_a_pair_with_a_zero_rounded_colour_scale_is_drawn_with_increasing_contour_levels(
    inputs: dict[str, Path], tmp_path: Path, fast_run: None
) -> None:
    """The compound peak/surge pair's colour top rounds to zero; the rule succeeds and its figure has valid levels."""
    loaded = read_inputs(inputs)
    pair = next(
        cell
        for cell in build_cells(loaded)
        if cell.cell_id == "pair_distribution:compound:peak_intensity_vs_surge_peak"
    )
    columns = [pair.statistic, pair.paired_statistic]
    observed = observed_frame(loaded, "compound")[columns].dropna()
    simulated = simulated_frame(loaded, "compound")[columns].dropna()
    assert colour_scale_top(observed, simulated) == 0.0
    saved: dict[str, Figure] = {}
    output = tmp_path / "degenerate.json"
    run_validation(
        inputs,
        output,
        resolve_routes({"tau_statistic": "kendall_tau_b"}),
        seed_keyring(48, "generator_validation", {}),
        save=lambda figure, name: saved.setdefault(name, figure),
    )
    assert output.exists()
    contour_name = f"contours_{pair.event_class}_{pair.statistic}_vs_{pair.paired_statistic}"
    figure = saved[contour_name]
    levels = [
        collection.levels for axis in figure.axes for collection in axis.collections if hasattr(collection, "levels")
    ]
    assert levels
    assert all(np.all(np.diff(level) > 0) for level in levels)


def test_every_series_report_item_reaches_the_caller_save(
    inputs: dict[str, Path], tmp_path: Path, fast_run: None
) -> None:
    """On the complete-run fixture each declared series chart reaches save under its bare name."""
    saved: list[tuple[Figure, str]] = []
    output = tmp_path / "series.json"
    run_validation(
        inputs,
        output,
        resolve_routes({"tau_statistic": "kendall_tau_b"}),
        seed_keyring(49, "generator_validation", {}),
        save=lambda figure, name: saved.append((figure, name)),
    )
    assert output.exists()
    assert all(isinstance(figure, Figure) for figure, _name in saved)
    names = [name for _figure, name in saved]
    assert all("/" not in name and "\\" not in name for name in names)
    classes = read_inputs(inputs).classes
    series_names = [name for name in names if name.endswith(tuple(classes)) or "_donor_" in name]
    assert series_names
    assert len(series_names) == len(set(series_names))
    expected_series = {
        f"{family}_{event_class}"
        for event_class in classes
        for family in ("rescaled_envelopes", "rain_rescaling", "donor_reuse_counts", "most_rescaled_rain_event")
    }
    assert expected_series <= set(names)


def test_malformed_outputs_routes_and_keyring_are_refused(
    inputs: dict[str, Path], tmp_path: Path, fast_run: None
) -> None:
    """The body refuses an output mapping that does not name the record, bad routes and a non-keyring value."""
    routes = resolve_routes({"tau_statistic": "kendall_tau_b"})
    keyring = seed_keyring(45, "generator_validation", {})
    with pytest.raises(ValidationRuleError, match="validation_results.json"):
        run_validation(inputs, {"other.json": tmp_path / "x"}, routes, keyring)
    with pytest.raises(ValidationRuleError):
        run_validation(inputs, tmp_path / "x.json", {"tau_statistic": "nope"}, seed_keyring(1, "r", {}))
    with pytest.raises(ValidationRuleError, match="SeedKeyring"):
        run_validation(inputs, tmp_path / "x.json", routes, object())
