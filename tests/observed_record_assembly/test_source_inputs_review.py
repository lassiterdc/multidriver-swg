"""Independent tests of the declared source inputs of the observed record.

Each test states one behaviour (the index rule, the four refusals, the gauge marker pair, the normalisation to record
units, the version of an identity, the radar figure and its quantity, the runtime declaration) and checks the delivered
code against it, without reusing the helpers of `test_source_inputs.py`.
"""

from __future__ import annotations

import ast
import hashlib
import inspect
import tomllib
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from multidriver_swg import dispatch, pairs
from multidriver_swg.observed_record_assembly import (
    DeliveredProduct,
    GapRepresentation,
    LegacyProduct,
    ProductDeclaration,
    ProductIdentity,
    RainQuantity,
    StepDisagreementError,
    UndeclaredInputError,
    UnnamedGapRepresentationError,
    UnnamedTimeZoneError,
    UnnamedUnitsError,
    adapt_gauge_rainfall,
    adapt_radar_rainfall,
    marked_hour_as_missing,
    marked_hour_as_zero,
    radar_rainfall_figure,
    rain_depth_per_step,
    read_legacy_product,
    to_record_units,
)
from multidriver_swg.run_configuration.path_resolver import PathKey

ROOT = Path(__file__).resolve().parents[2]
KEY = PathKey.parse("review.product.table")
IDENTITY = ProductIdentity(KEY, "sha256:" + "a" * 64)
PAIR = "observed-record-assembly.gauge-missing-hour"


def _declaration(**changes) -> ProductDeclaration:
    fields = {
        "identity": IDENTITY,
        "step": pd.Timedelta(hours=1),
        "units": {"rate": "mm/h"},
        "status_columns": (),
        "time_zone": "UTC",
        "gap_representation": GapRepresentation.ABSENT_ROW,
    }
    return ProductDeclaration(**{**fields, **changes})


def _frame(stamps) -> pd.DataFrame:
    return pd.DataFrame({"rate": np.arange(len(stamps), dtype=float)}, index=pd.DatetimeIndex(stamps))


def test_absent_row_admits_whole_multiples_of_the_step_and_refuses_the_rest():
    declaration = _declaration()
    DeliveredProduct(declaration, _frame(["2015-06-01 00:00", "2015-06-01 01:00", "2015-06-01 04:00"]))
    for stamps in (
        ["2015-06-01 00:00", "2015-06-01 00:30"],  # off the step grid
        ["2015-06-01 00:00", "2015-06-01 01:00", "2015-06-01 01:00"],  # a duplicated stamp
        ["2015-06-01 01:00", "2015-06-01 00:00"],  # not increasing
    ):
        with pytest.raises(StepDisagreementError):
            DeliveredProduct(declaration, _frame(stamps))


def test_missing_value_admits_only_gaps_equal_to_the_step():
    declaration = _declaration(gap_representation=GapRepresentation.MISSING_VALUE)
    DeliveredProduct(declaration, _frame(["2015-06-01 00:00", "2015-06-01 01:00", "2015-06-01 02:00"]))
    with pytest.raises(StepDisagreementError):
        DeliveredProduct(declaration, _frame(["2015-06-01 00:00", "2015-06-01 01:00", "2015-06-01 03:00"]))


def test_the_five_refusals_are_named_and_share_one_root():
    for leaf in (StepDisagreementError, UnnamedUnitsError, UnnamedTimeZoneError, UnnamedGapRepresentationError):
        assert issubclass(leaf, UndeclaredInputError)
    assert issubclass(UndeclaredInputError, ValueError)
    with pytest.raises(StepDisagreementError):
        _declaration(step=pd.Timedelta(0))
    with pytest.raises(UnnamedUnitsError):
        _declaration(units={"rate": "furlongs"})
    with pytest.raises(UnnamedUnitsError):
        _declaration(units={})
    with pytest.raises(UnnamedUnitsError):
        _declaration(status_columns=("rate",))
    with pytest.raises(UnnamedTimeZoneError):
        _declaration(time_zone="PST")
    with pytest.raises(UnnamedGapRepresentationError):
        _declaration(gap_representation="absent_row")
    with pytest.raises(UnnamedTimeZoneError):
        DeliveredProduct(_declaration(), _frame(["2015-06-01 00:00", "2015-06-01 01:00"]).tz_localize("UTC"))


def test_a_table_with_an_undeclared_or_missing_column_is_refused():
    index = pd.DatetimeIndex(["2015-06-01 00:00", "2015-06-01 01:00"])
    with pytest.raises(UndeclaredInputError):
        DeliveredProduct(_declaration(), pd.DataFrame({"rate": [1.0, 2.0], "extra": [1, 2]}, index=index))
    with pytest.raises(UndeclaredInputError):
        DeliveredProduct(_declaration(), pd.DataFrame({"other": [1.0, 2.0]}, index=index))


def test_a_marked_gauge_hour_is_missing_by_default_and_zero_on_the_legacy_side():
    frame = pd.DataFrame({"DATE": pd.to_datetime(["2015-06-01 00:00"]), "HPCP": [999.99]})
    default = adapt_gauge_rainfall(frame, IDENTITY)
    assert default.values["HPCP"].isna().all()
    assert default.declaration.gap_representation is GapRepresentation.MISSING_VALUE
    legacy = adapt_gauge_rainfall(frame, IDENTITY, marker_handler=marked_hour_as_zero)
    assert legacy.values["HPCP"].tolist() == [0.0]
    assert inspect.signature(adapt_gauge_rainfall).parameters["marker_handler"].default is marked_hour_as_missing
    selected = dispatch.function_for(PAIR, dispatch.SideSelection())
    assert selected is marked_hour_as_missing
    assert dispatch.function_for(PAIR, dispatch.SideSelection(default_side=pairs.PRE_REFACTOR)) is marked_hour_as_zero


def test_the_marker_pair_keeps_the_index_and_every_other_reading():
    series = pd.Series([0.5, 999.99, 0.0], index=pd.date_range("2015-06-01", periods=3, freq="h"), name="HPCP")
    for side in (marked_hour_as_missing, marked_hour_as_zero):
        out = side(series)
        assert out.index.equals(series.index)
        assert out.iloc[0] == 0.5 and out.iloc[2] == 0.0
    assert series.iloc[1] == 999.99  # the pre-refactor side does not write into its argument


def test_the_gauge_adaptor_drops_exact_duplicates_and_refuses_a_stamp_still_duplicated():
    stamps = pd.to_datetime(["2015-06-01 00:00", "2015-06-01 00:00", "2015-06-01 01:00"])
    ok = adapt_gauge_rainfall(pd.DataFrame({"DATE": stamps, "HPCP": [0.1, 0.1, 0.2]}), IDENTITY)
    assert len(ok.values) == 2
    with pytest.raises(UndeclaredInputError):
        adapt_gauge_rainfall(pd.DataFrame({"DATE": stamps, "HPCP": [0.1, 0.3, 0.2]}), IDENTITY)


def test_the_gauge_adaptor_refuses_a_step_that_is_not_the_declared_hour():
    stamps = pd.date_range("2015-06-01", periods=5, freq="30min")
    with pytest.raises(StepDisagreementError):
        adapt_gauge_rainfall(pd.DataFrame({"DATE": stamps, "HPCP": np.zeros(5)}), IDENTITY)


def test_to_record_units_converts_a_gauge_depth_and_its_zone():
    frame = pd.DataFrame({"DATE": pd.to_datetime(["2015-06-01 00:00", "2015-06-01 01:00"]), "HPCP": [0.1, 0.2]})
    product = to_record_units(adapt_gauge_rainfall(frame, IDENTITY))
    assert product.declaration.time_zone == "UTC"
    assert dict(product.declaration.units) == {"HPCP": "mm/h"}
    assert product.values.index.tz is None
    assert list(product.values.index) == list(pd.to_datetime(["2015-06-01 05:00", "2015-06-01 06:00"]))
    np.testing.assert_allclose(product.values["HPCP"].to_numpy(), [2.54, 5.08])
    assert product.declaration.identity == IDENTITY


def test_to_record_units_leaves_a_rate_a_level_and_a_status_column_alone():
    index = pd.DatetimeIndex(["2015-06-01 00:00", "2015-06-01 00:02"], name="date_time")
    radar = adapt_radar_rainfall(
        pd.DataFrame({"rain_mean": [1.0, 2.0], "bias_corrected": [True, True]}, index=index), IDENTITY
    )
    out = to_record_units(radar)
    pd.testing.assert_frame_equal(out.values, radar.values)
    assert tuple(out.declaration.status_columns) == ("bias_corrected",)


def test_a_missing_gauge_reading_stays_missing_through_the_conversion():
    frame = pd.DataFrame({"DATE": pd.to_datetime(["2015-06-01 00:00", "2015-06-01 01:00"]), "HPCP": [999.99, 0.2]})
    product = to_record_units(adapt_gauge_rainfall(frame, IDENTITY))
    assert np.isnan(product.values["HPCP"].iloc[0])
    assert product.declaration.gap_representation is GapRepresentation.MISSING_VALUE


def test_the_version_of_a_read_product_is_the_sha256_of_the_bytes_read(tmp_path):
    path = tmp_path / "radar.csv"
    path.write_text("time,rain_mean,bias_corrected\n2015-06-01 00:00,1.0,True\n2015-06-01 00:02,2.0,True\n")
    product = read_legacy_product(LegacyProduct.RADAR_RAINFALL, path, KEY)
    assert product.declaration.identity.version == "sha256:" + hashlib.sha256(path.read_bytes()).hexdigest()
    assert product.declaration.identity.key == KEY
    path.write_text(path.read_text() + "2015-06-01 00:04,3.0,True\n")
    again = read_legacy_product(LegacyProduct.RADAR_RAINFALL, path, KEY)
    assert again.declaration.identity.version != product.declaration.identity.version


def test_a_product_identity_refuses_a_literal_key_and_a_malformed_version():
    with pytest.raises((TypeError, ValueError)):
        ProductIdentity("review.product.table", "sha256:" + "a" * 64)
    with pytest.raises(ValueError):
        ProductIdentity(KEY, "md5:" + "a" * 32)
    with pytest.raises(ValueError):
        ProductIdentity(KEY, "sha256:" + "A" * 64)


def test_the_radar_figure_draws_the_rate_by_default_and_the_depth_per_step_on_request():
    stamps = pd.date_range("2015-06-01", periods=4, freq="2min", name="date_time")
    frame = pd.DataFrame({"rain_mean": [12.0, 24.0, 36.0, 48.0], "bias_corrected": [True] * 4}, index=stamps)
    product = adapt_radar_rainfall(frame, IDENTITY)
    rate = radar_rainfall_figure(product)
    assert rate.axes[0].get_ylabel() == "precipitation intensity"
    np.testing.assert_allclose(
        np.asarray(rate.axes[0].lines[0].get_ydata(), dtype=float), frame["rain_mean"].to_numpy()
    )
    depth = radar_rainfall_figure(product, quantity=RainQuantity.DEPTH)
    assert depth.axes[0].get_ylabel() == "precipitation depth"
    np.testing.assert_allclose(
        np.asarray(depth.axes[0].lines[0].get_ydata(), dtype=float), frame["rain_mean"].to_numpy() * 2 / 60
    )
    assert [member.name for member in RainQuantity] == ["RATE", "DEPTH"]
    with pytest.raises(ValueError):
        radar_rainfall_figure(product, quantity="volume")


def test_the_depth_per_step_is_the_rate_times_the_declared_step_in_hours_and_is_named_mm():
    stamps = pd.date_range("2015-06-01", periods=3, freq="2min", name="date_time")
    radar = adapt_radar_rainfall(
        pd.DataFrame({"rain_mean": [30.0, 0.0, 15.0], "bias_corrected": [True] * 3}, index=stamps), IDENTITY
    )
    depth = rain_depth_per_step(radar)
    assert depth.name == "mm"
    np.testing.assert_allclose(depth.to_numpy(), [1.0, 0.0, 0.5])
    assert depth.index.equals(radar.values.index)
    gauge = adapt_gauge_rainfall(pd.DataFrame({"DATE": pd.to_datetime(["2015-06-01 00:00"]), "HPCP": [0.1]}), IDENTITY)
    with pytest.raises(ValueError):
        rain_depth_per_step(gauge)


def test_a_gauge_delivery_holding_a_marked_hour_and_an_absent_row_is_refused():
    stamps = pd.to_datetime(["2015-06-01 00:00", "2015-06-01 01:00", "2015-06-01 03:00"])
    with pytest.raises(StepDisagreementError):
        adapt_gauge_rainfall(pd.DataFrame({"DATE": stamps, "HPCP": [0.1, 999.99, 0.2]}), IDENTITY)


def test_the_radar_figure_returns_a_figure_and_registers_nothing_with_pyplot():
    import sys

    stamps = pd.date_range("2015-06-01", periods=3, freq="2min", name="date_time")
    frame = pd.DataFrame({"rain_mean": [1.0, 2.0, 3.0], "bias_corrected": [True] * 3}, index=stamps)
    before = set(sys.modules["matplotlib.pyplot"].get_fignums()) if "matplotlib.pyplot" in sys.modules else set()
    figure = radar_rainfall_figure(adapt_radar_rainfall(frame, IDENTITY))
    after = set(sys.modules["matplotlib.pyplot"].get_fignums()) if "matplotlib.pyplot" in sys.modules else set()
    assert before == after
    assert figure.get_dpi() == 300 and tuple(figure.get_size_inches()) == (6.0, 4.0)


def test_every_module_importing_a_plotting_library_is_a_drawing_module():
    """Every module that imports a plotting library is one of the drawing modules the design names.

    The eighteen are the record's figure module, the combined-event package's two chart modules, the three modules of
    the dependence-modelling package that draw (the legacy fit checks' figures, the legacy source comparison's figures
    and the current source comparison's), the generator-validation package's three figure modules (the battery helper,
    the pairwise comparison figures and the series figures), the event-occurrence row bodies' page module, and the
    interactive decision support package's eight modules under `figures/` (the shared SVG helper and the frequency,
    marginal, missing-fraction, source-scatter, statistic-pair, threshold-sweep and vine goodness-of-fit figures), and
    each is named by its path under the package, which tells two modules of one basename apart. A module of another
    name importing a plotting library is refused, and the scan asserts it reached at least one drawing module so a path
    or parse that found nothing cannot pass as agreement.
    """
    importers = set()
    package = ROOT / "src" / "multidriver_swg"
    for path in package.rglob("*.py"):
        for node in ast.walk(ast.parse(path.read_text())):
            names = []
            if isinstance(node, ast.Import):
                names = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom) and node.module:
                names = [node.module]
            if any(name.split(".")[0] in {"matplotlib", "seaborn", "plotly"} for name in names):
                importers.add(path.relative_to(package).as_posix())
    assert importers, "the scan reached no importer of a plotting library, so it judges none of the drawing modules"
    assert importers <= {
        "observed_record_assembly/figures.py",
        "combined_event_identification/statistics.py",
        "combined_event_identification/surge_selection.py",
        "dependence_modelling/legacy_comparison.py",
        "dependence_modelling/legacy_fit_tests.py",
        "dependence_modelling/source_comparison.py",
        "generator_validation/figures.py",
        "generator_validation/comparison_figures.py",
        "generator_validation/series_figures.py",
        "workflow/bodies/event_occurrence.py",
        "interactive_decision_support/figures/_svg.py",
        "interactive_decision_support/figures/frequency.py",
        "interactive_decision_support/figures/marginal.py",
        "interactive_decision_support/figures/missing_fraction.py",
        "interactive_decision_support/figures/source_scatter.py",
        "interactive_decision_support/figures/statistic_pair.py",
        "interactive_decision_support/figures/threshold_sweep.py",
        "interactive_decision_support/figures/vine_gof.py",
    }


def test_no_computing_module_of_the_subpackage_imports_dispatch_or_a_star():
    for path in (ROOT / "src" / "multidriver_swg" / "observed_record_assembly").glob("*.py"):
        tree = ast.parse(path.read_text())
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom):
                assert node.module != "multidriver_swg.dispatch", path
                assert all(alias.name != "*" for alias in node.names), path


def test_the_runtime_declaration_names_the_expected_runtime_distributions():
    expected = [
        "joblib",
        "jsonschema",
        "lmoments3",
        "matplotlib",
        "netCDF4",
        "numpy",
        "pandas",
        "pyvinecopulib",
        "scikit-learn",
        "scipy",
        "snakemake",
        "threadpoolctl",
        "tomlkit",
        "xarray",
        "zarr",
    ]
    project = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]
    names = sorted(
        entry.split("[")[0].split(">")[0].split("=")[0].split("<")[0].strip() for entry in project["dependencies"]
    )
    assert names == expected
    assert len(names) == len(project["dependencies"])
    assert pairs.EXPECTED_PAIR_COUNT >= 1
    ledger = tomllib.loads((ROOT / "src" / "multidriver_swg" / "divergence_ledger.toml").read_text())
    entry = [p for p in ledger["pair"] if p["id"] == PAIR]
    assert len(entry) == 1 and entry[0]["diverges"] is True
    for key in ("changed", "why", "judged_correct_when"):
        assert entry[0][key].strip()
