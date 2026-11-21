"""Tests of the declared input form, its four refusals, the five legacy adaptors and the normalisation to record units.

Every table below is invented in the form `pandas.read_csv` returns for the legacy file; none reads real data. The tests state
what a delivered product is and which declarations are refused, so they hold under any implementation of the same form.
"""

from __future__ import annotations

import hashlib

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
    adapt_gridded_rainfall,
    adapt_radar_rainfall,
    adapt_water_level_6min,
    adapt_water_level_hourly,
    marked_hour_as_missing,
    marked_hour_as_zero,
    radar_rainfall_figure,
    rain_depth_per_step,
    read_legacy_product,
    source_inputs,
    to_record_units,
)
from multidriver_swg.run_configuration.path_resolver import PathKey

KEY = PathKey.parse("test.product.table")
VERSION = "sha256:" + "0" * 64
IDENTITY = ProductIdentity(KEY, VERSION)
START = "2015-06-01 00:00"


def _declaration(**changes) -> ProductDeclaration:
    """A declaration of one rate column at an hourly step, with any field replaced by `changes`."""
    fields = {
        "identity": IDENTITY,
        "step": pd.Timedelta(hours=1),
        "units": {"rate": "mm/h"},
        "status_columns": (),
        "time_zone": "UTC",
        "gap_representation": GapRepresentation.ABSENT_ROW,
    }
    return ProductDeclaration(**{**fields, **changes})


def _hourly(stamps) -> pd.DataFrame:
    """A one-column table of rates on the given time stamps."""
    return pd.DataFrame({"rate": np.arange(len(stamps), dtype=float)}, index=pd.DatetimeIndex(stamps))


def test_a_product_with_a_unique_increasing_index_of_whole_steps_is_delivered_under_both_gap_representations():
    """A dense hourly table is delivered whichever way gaps are represented, and keeps its values.

    Class: NEW CAPABILITY -- the form accepts a table that agrees with its declaration.
    Why: every later step reads a `DeliveredProduct`, so the accepted case is the one every other test builds on.
    What kills it: a validator that refuses a well-formed table, or one that rewrites the values it validates.
    """
    table = _hourly(pd.date_range(START, periods=4, freq="1h"))

    for representation in GapRepresentation:
        delivered = DeliveredProduct(_declaration(gap_representation=representation), table)
        assert delivered.values is table


def test_absent_rows_may_leave_gaps_of_whole_steps_and_missing_value_rows_may_not():
    """A table with a two-hour hole is delivered when gaps are absent rows and refused when they are missing-value rows.

    Class: NEW CAPABILITY -- the index rule is stated per gap representation.
    Why: under `MISSING_VALUE` a gap is a row, so a hole in the index contradicts the declaration.
    What kills it: applying one gap rule to both representations.
    """
    holed = _hourly(["2015-06-01 00:00", "2015-06-01 01:00", "2015-06-01 04:00"])

    DeliveredProduct(_declaration(gap_representation=GapRepresentation.ABSENT_ROW), holed)
    with pytest.raises(StepDisagreementError):
        DeliveredProduct(_declaration(gap_representation=GapRepresentation.MISSING_VALUE), holed)


@pytest.mark.parametrize(
    "stamps",
    [
        ["2015-06-01 00:00", "2015-06-01 01:00", "2015-06-01 01:00"],
        ["2015-06-01 01:00", "2015-06-01 00:00", "2015-06-01 02:00"],
        ["2015-06-01 00:00", "2015-06-01 01:30", "2015-06-01 03:00"],
    ],
    ids=["duplicated stamp", "decreasing", "offset not a whole step"],
)
@pytest.mark.parametrize("representation", list(GapRepresentation))
def test_a_duplicated_decreasing_or_off_step_index_is_refused_under_either_gap_representation(stamps, representation):
    """Each index that breaks the rule is a `StepDisagreementError`, and it is an `UndeclaredInputError`.

    Class: NEW CAPABILITY -- the refusal names the disagreement between a declared step and an index.
    Why: a duplicated stamp is a gap of zero, and a stamp off the step lattice has no row it could belong to.
    What kills it: dropping the unique, increasing or whole-multiple clause of the rule.
    """
    with pytest.raises(StepDisagreementError) as refused:
        DeliveredProduct(_declaration(gap_representation=representation), _hourly(stamps))

    assert isinstance(refused.value, UndeclaredInputError)


@pytest.mark.parametrize("step", [pd.Timedelta(0), pd.Timedelta(hours=-1), 3600])
def test_a_step_that_is_not_a_positive_timedelta_is_refused(step):
    """A zero, a negative or a non-Timedelta step is a `StepDisagreementError`.

    Class: NEW CAPABILITY -- no function infers a step, so a missing or unusable one stops the product.
    What kills it: defaulting an unusable step to the data's most common gap.
    """
    with pytest.raises(StepDisagreementError):
        _declaration(step=step)


def test_a_unit_outside_the_table_a_column_without_a_unit_and_a_status_column_with_one_are_refused():
    """Each fault of the units is an `UnnamedUnitsError`.

    Class: NEW CAPABILITY -- units are a closed table and every value column has one.
    Why: a status column measures nothing, so a unit on it states a quantity that is not there.
    What kills it: accepting a free-form unit, a value column absent from `units`, or a unit on a status column.
    """
    table = pd.DataFrame({"rate": [1.0, 2.0], "extra": [1.0, 2.0]}, index=pd.date_range(START, periods=2, freq="1h"))

    with pytest.raises(UnnamedUnitsError):
        _declaration(units={"rate": "furlongs"})
    with pytest.raises(UnnamedUnitsError):
        _declaration(units={})
    with pytest.raises(UnnamedUnitsError):
        _declaration(units={"rate": "mm/h"}, status_columns=("rate",))
    with pytest.raises(UnnamedUnitsError):  # `extra` is neither a value column nor a status column
        DeliveredProduct(_declaration(), table)
    with pytest.raises(UnnamedUnitsError):  # a declared status column the table lacks
        DeliveredProduct(_declaration(status_columns=("flag",)), table.loc[:, ["rate"]])


def test_a_time_zone_outside_the_table_and_an_index_that_carries_a_zone_are_refused():
    """Each fault of the zone is an `UnnamedTimeZoneError`.

    Class: NEW CAPABILITY -- zones are a closed table and a delivered index is naive in the declared zone.
    What kills it: accepting `America/New_York`, or an index that already holds a zone the declaration does not name.
    """
    aware = _hourly(pd.date_range(START, periods=3, freq="1h", tz="UTC"))

    with pytest.raises(UnnamedTimeZoneError):
        _declaration(time_zone="America/New_York")
    with pytest.raises(UnnamedTimeZoneError):
        DeliveredProduct(_declaration(), aware)


@pytest.mark.parametrize("representation", [None, "absent_row", 0])
def test_a_gap_representation_that_is_not_a_member_is_refused(representation):
    """Anything but one of the two members is an `UnnamedGapRepresentationError`.

    Class: NEW CAPABILITY -- a gap representation is stated, never defaulted.
    What kills it: accepting a string spelling of a member, or `None` as a default.
    """
    with pytest.raises(UnnamedGapRepresentationError):
        _declaration(gap_representation=representation)


def test_the_four_named_refusals_share_one_root_and_the_vocabularies_are_what_the_legacy_forms_use():
    """The four leaves derive from `UndeclaredInputError`, and `UNITS` and `TIME_ZONES` equal the legacy declarations'.

    Class: NEW CAPABILITY -- the closed tables are the domain of the five legacy products and nothing wider.
    Why: a table wider than its domain would admit a product no adaptor describes; a narrower one refuses a legacy file.
    What kills it: adding a unit or zone no legacy row uses, or removing one a row uses.
    """
    leaves = (StepDisagreementError, UnnamedUnitsError, UnnamedTimeZoneError, UnnamedGapRepresentationError)
    assert all(issubclass(leaf, UndeclaredInputError) for leaf in leaves)
    forms = source_inputs.LEGACY_FORMS.values()
    assert set(source_inputs.UNITS) == {unit for form in forms for unit in form.units.values()}
    assert set(source_inputs.TIME_ZONES) == {form.time_zone for form in forms}
    assert set(source_inputs.LEGACY_FORMS) == set(LegacyProduct) == set(source_inputs.LEGACY_READ_ARGUMENTS)


def test_a_product_identity_refuses_a_key_that_is_not_a_path_key_and_a_version_that_is_not_a_digest():
    """An identity carries a `PathKey` and a `sha256:` digest.

    Class: NEW CAPABILITY -- the key is the caller's, so this package writes no estate vocabulary.
    What kills it: accepting a string key, which would let a literal key into a product.
    """
    with pytest.raises(TypeError):
        ProductIdentity("test.product.table", VERSION)
    for version in ("1.0", "sha256:abc", "sha256:" + "G" * 64):
        with pytest.raises(ValueError):
            ProductIdentity(KEY, version)


def _radar_frame() -> pd.DataFrame:
    """Six five-minute radar rows as `read_csv(parse_dates=True, index_col="time")` returns them."""
    index = pd.date_range(START, periods=6, freq="5min", name="time")
    return pd.DataFrame(
        {"bias_corrected": [1.1, 2.2, 3.3, 4.4, 5.5, 6.6], "rain_mean": [1.0, 2.0, 3.0, 4.0, 5.0, 6.0]}, index=index
    )


def test_the_radar_adaptor_delivers_the_rate_with_bias_corrected_as_a_status_column():
    """The rate is the one value column in mm/h, `bias_corrected` is a status column delivered as read, the step is 5 min.

    Class: NEW CAPABILITY -- one adaptor for the radar file.
    Why: a status column that was read as a rate would enter a calendar and an operation.
    What kills it: declaring `bias_corrected` as a value column, or altering its values.
    """
    delivered = adapt_radar_rainfall(_radar_frame(), IDENTITY)

    assert delivered.declaration.step == pd.Timedelta(minutes=5)
    assert dict(delivered.declaration.units) == {"rain_mean": "mm/h"}
    assert delivered.declaration.status_columns == ("bias_corrected",)
    assert delivered.declaration.time_zone == "UTC"
    assert delivered.values.index.name == "date_time"
    assert delivered.values["bias_corrected"].tolist() == [1.1, 2.2, 3.3, 4.4, 5.5, 6.6]


def test_an_adaptor_refuses_a_file_whose_most_common_gap_is_not_the_declared_step():
    """An hourly file delivered as radar is a `StepDisagreementError`, though its index is a valid hourly lattice.

    Class: NEW CAPABILITY -- the legacy most common gap is compared with the declared step.
    Why: the declaration must agree with the file; an index that is a multiple of five minutes does not prove it.
    What kills it: dropping the comparison, which would deliver the hourly file under a five-minute declaration.
    """
    hourly = _radar_frame().iloc[:1].copy()
    hourly = pd.concat([hourly] * 4)
    hourly.index = pd.date_range(START, periods=4, freq="1h", name="time")

    with pytest.raises(StepDisagreementError):
        adapt_radar_rainfall(hourly, IDENTITY)


def test_the_gridded_adaptor_delivers_one_rate_at_an_hourly_step():
    """The gridded file delivers `rain_mean` in mm/h at 1 h and drops every other column.

    Class: NEW CAPABILITY -- one adaptor for the gridded file.
    What kills it: delivering a column the form does not declare.
    """
    index = pd.date_range(START, periods=4, freq="1h", name="time")
    frame = pd.DataFrame({"rain_mean": [1.0, 2.0, 3.0, 4.0], "other": 9.0}, index=index)

    delivered = adapt_gridded_rainfall(frame, IDENTITY)

    assert list(delivered.values.columns) == ["rain_mean"]
    assert delivered.declaration.step == pd.Timedelta(hours=1)


def test_the_two_water_level_adaptors_deliver_level_tide_and_surge_in_feet():
    """The 6-minute file delivers three feet columns at 6 min; the hourly file renames two of them and keeps `tide_ft`.

    Class: NEW CAPABILITY -- the adaptors of the two water-level files.
    What kills it: leaving `waterlevel_ft_hrly` or `surge_ft_hrly` unrenamed.
    """
    six = pd.DataFrame(
        {"waterlevel_ft": [1.0, 2.0, 3.0], "tide_ft": [0.5, 1.0, 1.5], "surge_ft": [0.5, 1.0, 1.5]},
        index=pd.date_range(START, periods=3, freq="6min", name="date_time"),
    )
    hourly = pd.DataFrame(
        {"waterlevel_ft_hrly": [1.0, 2.0, 3.0], "tide_ft": [0.5, 1.0, 1.5], "surge_ft_hrly": [0.5, 1.0, 1.5]},
        index=pd.date_range(START, periods=3, freq="1h", name="date_time"),
    )

    delivered_six = adapt_water_level_6min(six, IDENTITY)
    delivered_hourly = adapt_water_level_hourly(hourly, IDENTITY)

    assert delivered_six.declaration.step == pd.Timedelta(minutes=6)
    assert list(delivered_hourly.values.columns) == ["waterlevel_ft", "tide_ft", "surge_ft"]
    assert set(delivered_hourly.declaration.units.values()) == {"ft"}
    with pytest.raises(UndeclaredInputError):
        adapt_water_level_6min(six.drop(columns="tide_ft"), IDENTITY)


def _gauge_frame() -> pd.DataFrame:
    """Six hourly gauge readings in inches as `read_csv(parse_dates=["DATE"])` returns them: a marked hour and a repeated row."""
    table = pd.DataFrame(
        {"DATE": pd.date_range(START, periods=6, freq="1h"), "HPCP": [0.1, 0.2, 999.99, 0.0, 0.3, 0.1]}
    )
    return pd.concat([table, table.iloc[[4]]], ignore_index=True)


def test_the_gauge_adaptor_drops_exact_duplicates_and_delivers_a_marked_hour_as_missing():
    """A repeated row is dropped, the marked hour is missing, and the delivery declares its gaps as missing-value rows.

    Class: NEW CAPABILITY -- a marked hour is a missing reading on the current side.
    Why: a zero at an hour the gauge did not measure states that no rain fell.
    What kills it: replacing the marker by zero by default, or keeping the repeated row.
    """
    delivered = adapt_gauge_rainfall(_gauge_frame(), IDENTITY)

    values = delivered.values["HPCP"]
    assert len(values) == 6
    assert np.isnan(values.iloc[2]) and values.drop(values.index[2]).notna().all()
    assert delivered.declaration.gap_representation is GapRepresentation.MISSING_VALUE
    assert delivered.declaration.time_zone == "EST"
    assert dict(delivered.declaration.units) == {"HPCP": "in"}


def test_a_gauge_file_with_no_marked_hour_declares_absent_rows():
    """Without a marker the gauge delivery declares absent rows, and a hole in its index is accepted.

    Class: NEW CAPABILITY -- the gauge gap representation follows the delivery.
    What kills it: declaring `MISSING_VALUE` for every gauge file, which refuses a hole the file legitimately has.
    """
    frame = pd.DataFrame(
        {"DATE": pd.to_datetime(["2015-06-01 00:00", "2015-06-01 01:00", "2015-06-01 04:00"]), "HPCP": [0.1, 0.0, 0.2]}
    )

    assert adapt_gauge_rainfall(frame, IDENTITY).declaration.gap_representation is GapRepresentation.ABSENT_ROW


def test_the_two_sides_of_the_marker_pair_are_chosen_through_the_dispatch_and_differ_only_at_a_marked_hour():
    """The pre-refactor side leaves 0.0 at a marked hour, the current side a missing value; both are registered as one pair.

    Class: NEW CAPABILITY -- the legacy zero is reachable only through a side selection that names the legacy side.
    Why: the default selection is the current side, so a zero cannot appear without a setting someone wrote.
    What kills it: a default handler that is the legacy side, or a pair registered under another id.
    """
    pair = "observed-record-assembly.gauge-missing-hour"
    legacy = dispatch.function_for(pair, dispatch.SideSelection(default_side=pairs.PRE_REFACTOR))
    current = dispatch.function_for(pair, dispatch.SideSelection())
    series = pd.Series([0.1, 999.99, 0.2], index=pd.date_range(START, periods=3, freq="1h"), name="HPCP")

    assert legacy is marked_hour_as_zero and current is marked_hour_as_missing
    assert legacy(series).tolist() == [0.1, 0.0, 0.2]
    assert np.isnan(current(series).iloc[1]) and current(series).iloc[[0, 2]].tolist() == [0.1, 0.2]
    assert series.iloc[1] == 999.99  # neither side changes its argument
    delivered = adapt_gauge_rainfall(_gauge_frame(), IDENTITY, marker_handler=legacy)
    assert delivered.values["HPCP"].iloc[2] == 0.0


def test_a_one_row_gauge_frame_holding_the_marker_is_delivered_with_that_hour_missing():
    """A frame of one marked row is delivered, its only hour is missing, and the legacy side reads 0.0 for it.

    Class: NEW CAPABILITY -- a day whose only gauge reading is the marker is not a reading on the current side.
    Why: a one-row table has no gap to compare with the step, and the marker must still be a missing value.
    What kills it: a step comparison that fails on fewer than two rows, or a marker kept as a reading.
    """
    frame = pd.DataFrame({"DATE": pd.to_datetime(["2015-06-01 05:00"]), "HPCP": [999.99]})

    current = adapt_gauge_rainfall(frame, IDENTITY)
    legacy = adapt_gauge_rainfall(frame, IDENTITY, marker_handler=marked_hour_as_zero)

    assert current.values["HPCP"].isna().all() and legacy.values["HPCP"].tolist() == [0.0]


def test_to_record_units_converts_inches_per_step_to_rate_and_est_to_naive_utc():
    """A gauge depth of 0.1 in over an hour is 2.54 mm/h and the index moves five hours later and loses its zone.

    Class: NEW CAPABILITY -- one function converts units and zone for every product.
    Why: the legacy conversion localizes to EST, multiplies by 25.4 and divides by the step in hours.
    What kills it: dividing by the step in minutes, or converting the zone the wrong way.
    """
    frame = pd.DataFrame({"DATE": pd.date_range(START, periods=3, freq="1h"), "HPCP": [0.1, 0.2, 0.3]})

    converted = to_record_units(adapt_gauge_rainfall(frame, IDENTITY))

    assert converted.values["HPCP"].tolist() == pytest.approx([2.54, 5.08, 7.62], rel=1e-12)
    assert dict(converted.declaration.units) == {"HPCP": "mm/h"}
    assert converted.declaration.time_zone == "UTC"
    assert converted.values.index.tz is None
    assert converted.values.index[0] == pd.Timestamp("2015-06-01 05:00")


def test_to_record_units_leaves_a_rate_a_level_and_a_status_column_alone_and_converts_nothing_twice():
    """A radar product keeps its rates and its status column; converting a converted product changes nothing.

    Class: NEW CAPABILITY -- the conversion is idempotent on record units.
    What kills it: scaling a rate again, or converting a status column.
    """
    delivered = adapt_radar_rainfall(_radar_frame(), IDENTITY)

    once = to_record_units(delivered)
    twice = to_record_units(once)

    pd.testing.assert_frame_equal(once.values, delivered.values, check_freq=False)
    pd.testing.assert_frame_equal(twice.values, once.values, check_freq=False)
    assert twice.declaration.units == once.declaration.units


def test_to_record_units_agrees_with_converting_after_the_legacy_resampling():
    """Converting before or after an hourly-to-five-minute carry gives one series, because EST is a whole-hour offset.

    Class: NEW CAPABILITY -- the conversion commutes with the change of step.
    What kills it: a zone or unit conversion that depends on the step the series has when it is converted.
    """
    frame = pd.DataFrame({"DATE": pd.date_range(START, periods=4, freq="1h"), "HPCP": [0.1, 0.0, 0.2, 0.3]})
    delivered = adapt_gauge_rainfall(frame, IDENTITY)

    before = to_record_units(delivered).values["HPCP"].resample("5min").ffill()
    series = delivered.values["HPCP"].copy()
    series.index = series.index.tz_localize("EST")
    after = (series * 25.4 / 1.0).resample("5min").ffill()
    after.index = after.index.tz_convert("UTC").tz_localize(None)

    pd.testing.assert_series_equal(before, after, check_freq=False)


def test_the_reader_names_a_product_by_the_digest_of_the_bytes_it_read(tmp_path):
    """The version is the sha256 of the file's bytes, and a changed file changes it.

    Class: NEW CAPABILITY -- the identity a licence and a manifest later name moves when the file does.
    What kills it: a version computed from the path, the modification time or the parsed values.
    """
    path = tmp_path / "radar.csv"
    path.write_text("time,bias_corrected,rain_mean\n2015-06-01 00:00:00,1.1,1.0\n2015-06-01 00:05:00,2.2,2.0\n")

    first = read_legacy_product(LegacyProduct.RADAR_RAINFALL, path, KEY)
    path.write_text(path.read_text() + "2015-06-01 00:10:00,3.3,3.0\n")
    second = read_legacy_product(LegacyProduct.RADAR_RAINFALL, path, KEY)

    expected = "sha256:" + hashlib.sha256(path.read_bytes()).hexdigest()
    assert second.declaration.identity.version == expected
    assert first.declaration.identity.version != second.declaration.identity.version
    assert first.declaration.identity.key == KEY and len(second.values) == 3


def test_the_radar_figure_draws_one_line_returns_a_figure_and_leaves_no_plotting_state():
    """The figure holds one line of the rates from 2015 on, 6 by 4 inches at 300 dpi, and pyplot opens no figure.

    Class: NEW CAPABILITY -- the figure module returns figures and saves nothing.
    Why: a caller saves; a figure left in pyplot's registry is state the next test or run inherits.
    What kills it: building the figure with pyplot, drawing every year, or refusing a product with two rate columns open.
    """
    import matplotlib.pyplot as pyplot

    delivered = adapt_radar_rainfall(_radar_frame(), IDENTITY)

    figure = radar_rainfall_figure(delivered)

    assert pyplot.get_fignums() == []
    axes = figure.axes[0]
    assert len(axes.lines) == 1
    assert axes.lines[0].get_ydata().tolist() == [1.0, 2.0, 3.0, 4.0, 5.0, 6.0]
    assert (figure.get_size_inches().tolist(), figure.get_dpi()) == ([6.0, 4.0], 300.0)
    assert (axes.get_xlabel(), axes.get_ylabel()) == ("date time", "precipitation intensity")
    two_rates = DeliveredProduct(
        _declaration(units={"a": "mm/h", "b": "mm/h"}),
        pd.DataFrame({"a": [1.0, 2.0], "b": [1.0, 2.0]}, index=pd.date_range(START, periods=2, freq="1h")),
    )
    with pytest.raises(ValueError):
        radar_rainfall_figure(two_rates)


def test_the_radar_figure_draws_the_rate_by_default_and_the_depth_per_step_on_request():
    """The default line is the mm/h column; `DEPTH` draws that column times the step in hours, labelled as a depth.

    Class: NEW CAPABILITY -- one function draws either display the developer asked for.
    Why: the legacy cell drew the depth per step, and the default display is the rate.
    What kills it: a default that draws the depth, a depth that is the rate unchanged, or a label that does not change.
    """
    delivered = adapt_radar_rainfall(_radar_frame(), IDENTITY)

    rate_axes = radar_rainfall_figure(delivered).axes[0]
    depth_axes = radar_rainfall_figure(delivered, quantity=RainQuantity.DEPTH).axes[0]

    np.testing.assert_allclose(rate_axes.lines[0].get_ydata(), [1.0, 2.0, 3.0, 4.0, 5.0, 6.0])
    np.testing.assert_allclose(depth_axes.lines[0].get_ydata(), np.array([1.0, 2.0, 3.0, 4.0, 5.0, 6.0]) * 5 / 60)
    assert rate_axes.get_ylabel() == "precipitation intensity"
    assert depth_axes.get_ylabel() == "precipitation depth"
    assert list(RainQuantity) == [RainQuantity.RATE, RainQuantity.DEPTH]
    with pytest.raises(ValueError):
        radar_rainfall_figure(delivered, quantity="inches")


def test_the_depth_per_step_is_the_rate_times_the_declared_step_in_hours_and_is_named_mm():
    """A 5-minute radar rate of 12 mm/h is 1 mm in the step, and an hourly gridded rate is its own depth.

    Class: NEW CAPABILITY -- one site of the depth arithmetic.
    What kills it: a step inferred from the index, a depth in the rate's name, or a product with no single rate column.
    """
    radar = adapt_radar_rainfall(_radar_frame().assign(rain_mean=12.0), IDENTITY)
    gridded = adapt_gridded_rainfall(
        pd.DataFrame({"rain_mean": [2.0, 3.0]}, index=pd.date_range(START, periods=2, freq="1h", name="time")), IDENTITY
    )

    radar_depth = rain_depth_per_step(radar)

    assert radar_depth.name == "mm"
    np.testing.assert_allclose(radar_depth.to_numpy(), 1.0)
    assert radar_depth.index.equals(radar.values.index)
    assert rain_depth_per_step(gridded).tolist() == [2.0, 3.0]
    level = DeliveredProduct(
        _declaration(step=pd.Timedelta(hours=1), units={"level": "ft"}),
        pd.DataFrame({"level": [1.0, 2.0]}, index=pd.date_range(START, periods=2, freq="1h")),
    )
    with pytest.raises(ValueError):
        rain_depth_per_step(level)
