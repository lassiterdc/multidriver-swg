"""The declared form in which an observed record reaches the assembly, and the adaptors that put the five legacy files into it.

Every later step of the observed-record assembly (the covered-day calendars, the changes of time step, the merge) reads one
type, `DeliveredProduct`: a table of readings together with a `ProductDeclaration` that states what the table is. The
declaration names the product (`ProductIdentity`), the time step of its rows, the unit of each measured column, the columns
that only state a property of a row, the time zone of its time stamps and how it represents a missing reading
(`GapRepresentation`). Nothing downstream infers any of these from the data: a table whose declaration is incomplete or
disagrees with the table is refused when it is built, by one of four named errors that share the root
`UndeclaredInputError`.

The vocabularies are closed. `UNITS` and `TIME_ZONES` hold exactly what the five legacy products use (`LEGACY_FORMS`
below states them); a product with another unit or zone is refused, and the change that adds an adaptor for such a product
extends the table in the same commit. Regenerate both tables with
`grep -ohE 'time_zone="[A-Za-z]+"|"(mm/h|in|ft)"' src/multidriver_swg/observed_record_assembly/source_inputs.py | sort -u`
and read the units and zones the declarations use.

The index rule decides what "an index that disagrees with its declared step" means for both gap representations. The index
is unique and increasing and every stamp's offset from the first is a whole multiple of the step. When a missing reading is a
row holding a missing value, every gap equals the step; when it is an absent row, every gap is a positive multiple of the
step. A duplicated stamp is a gap of zero and is refused under either.

The five adaptors are pure functions over the frame `pandas.read_csv` returns for the legacy file with the arguments
`LEGACY_READ_ARGUMENTS` records. Each computes the legacy step, the most common gap between stamps, only to compare it with
the step its declaration states; a difference is a `StepDisagreementError`, and no function here infers a step.
`read_legacy_product` reads a file at a path the caller resolved and computes the identity's version from the bytes it read.

`to_record_units` converts a delivered product to the units and the time zone the record is kept in: millimetres per hour
for rain, feet for water level, and a time-zone-naive UTC index. `rain_depth_per_step` gives the depth of rain in each step
of a radar or gridded product, the rate times the declared step in hours.

A marked hour of the gauge file, a row whose `HPCP` holds 999.99, is a missing reading. The legacy code replaced it by zero;
that replacement is kept as the `pre_refactor` side of the pair `observed-record-assembly.gauge-missing-hour`, and the gauge
adaptor takes the chosen side as `marker_handler`, whose default is the `current` side, so a run reaches the zero only when
its side selection names the legacy side.
"""

from __future__ import annotations

import enum
import hashlib
import io
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType

import pandas as pd

from multidriver_swg.pairs import pair_side
from multidriver_swg.run_configuration.path_resolver import PathKey

__all__ = [
    "LEGACY_FORMS",
    "LEGACY_READ_ARGUMENTS",
    "MARKED_HOUR_VALUE",
    "MM_PER_INCH",
    "RECORD_TIME_ZONE",
    "TIME_ZONES",
    "UNITS",
    "DeliveredProduct",
    "GapRepresentation",
    "LegacyForm",
    "LegacyProduct",
    "ProductDeclaration",
    "ProductIdentity",
    "StepDisagreementError",
    "UnnamedGapRepresentationError",
    "UnnamedTimeZoneError",
    "UnnamedUnitsError",
    "UndeclaredInputError",
    "adapt_gauge_rainfall",
    "adapt_gridded_rainfall",
    "adapt_radar_rainfall",
    "adapt_water_level_6min",
    "adapt_water_level_hourly",
    "marked_hour_as_missing",
    "marked_hour_as_zero",
    "rain_depth_per_step",
    "read_legacy_product",
    "to_record_units",
]

MM_PER_INCH = 25.4  # millimetres in one inch, the factor the legacy code converts gauge depths with
MARKED_HOUR_VALUE = 999.99  # what the legacy gauge file holds in `HPCP` for an hour it marks as missing
RECORD_TIME_ZONE = "UTC"  # the zone the record's index is kept in once a product has been through `to_record_units`
RAIN_RATE_UNIT = "mm/h"
WATER_LEVEL_UNIT = "ft"

UNITS = ("mm/h", "in", "ft")  # millimetres per hour, inches of depth per step, feet
TIME_ZONES = ("UTC", "EST")  # EST is the fixed five-hour offset the gauge file's local time stamps are in


class UndeclaredInputError(ValueError):
    """The root of every refusal of an input whose declaration is absent, incomplete or contradicted by its table."""


class StepDisagreementError(UndeclaredInputError):
    """A declared step that is not positive, or an index that disagrees with it under the index rule."""


class UnnamedUnitsError(UndeclaredInputError):
    """A value column with no unit, a unit outside `UNITS`, or a status column that carries one."""


class UnnamedTimeZoneError(UndeclaredInputError):
    """A time zone outside `TIME_ZONES`, or a delivered index that already carries a zone of its own."""


class UnnamedGapRepresentationError(UndeclaredInputError):
    """A gap representation that is not one of the two `GapRepresentation` members."""


class GapRepresentation(enum.Enum):
    """How a product represents a reading it does not have: an absent row, or a row holding a missing value."""

    ABSENT_ROW = "absent_row"
    MISSING_VALUE = "missing_value"


@dataclass(frozen=True)
class ProductIdentity:
    """The name and the version of a delivered product.

    `key` is a `PathKey` the caller supplies, so no logical key of any estate is written in this package. `version` is
    `sha256:{hex}` of the bytes an adaptor read, so the identity a later record names changes when the file does.
    """

    key: PathKey
    version: str

    def __post_init__(self) -> None:
        """Refuse a key that is not a `PathKey` and a version that is not `sha256:` and 64 lower-case hex digits."""
        if not isinstance(self.key, PathKey):
            raise TypeError(f"key must be a PathKey, not {type(self.key).__name__}")
        digits = self.version.removeprefix("sha256:")
        if not self.version.startswith("sha256:") or len(digits) != 64 or digits != digits.lower():
            raise ValueError(f"version {self.version!r} is not 'sha256:' followed by 64 lower-case hex digits")
        int(digits, 16)


@dataclass(frozen=True)
class ProductDeclaration:
    """What a delivered table is: its identity, step, units, status columns, time zone and gap representation.

    `units` maps each value column, a column that measures a quantity, to a unit of `UNITS`. `status_columns` names the
    columns that state a property of a row and measure nothing: they carry no unit, are delivered as read, and are read by
    no calendar and no operation. `step` is the time between the rows of the product and `time_zone` the name of the zone
    its time stamps are in.
    """

    identity: ProductIdentity
    step: pd.Timedelta
    units: Mapping[str, str]
    status_columns: tuple[str, ...]
    time_zone: str
    gap_representation: GapRepresentation

    def __post_init__(self) -> None:
        """Refuse an incomplete declaration by the named error of the part that is missing, and freeze the mapping."""
        if not isinstance(self.step, pd.Timedelta) or self.step <= pd.Timedelta(0):
            raise StepDisagreementError(f"the declared step {self.step!r} is not a positive pandas.Timedelta")
        if not isinstance(self.gap_representation, GapRepresentation):
            raise UnnamedGapRepresentationError(
                f"gap representation {self.gap_representation!r} is not one of {[m.name for m in GapRepresentation]}"
            )
        if self.time_zone not in TIME_ZONES:
            raise UnnamedTimeZoneError(f"time zone {self.time_zone!r} is not one of {list(TIME_ZONES)}")
        units = dict(self.units)
        if not units:
            raise UnnamedUnitsError("a product declares at least one value column with a unit")
        unknown = {column: unit for column, unit in units.items() if unit not in UNITS}
        if unknown:
            raise UnnamedUnitsError(f"units {unknown} are not among {list(UNITS)}")
        carrying = sorted(set(self.status_columns) & set(units))
        if carrying:
            raise UnnamedUnitsError(f"status columns {carrying} carry no unit and are not value columns")
        object.__setattr__(self, "units", MappingProxyType(units))
        object.__setattr__(self, "status_columns", tuple(self.status_columns))

    @property
    def value_columns(self) -> tuple[str, ...]:
        """The measured columns, in the order the declaration lists them."""
        return tuple(self.units)


@dataclass(frozen=True, eq=False)
class DeliveredProduct:
    """A declared table of readings, validated when it is built: the only type the rest of the assembly reads.

    The index holds time stamps without a zone, in the zone the declaration names, and the columns are exactly the
    declaration's value columns and status columns.
    """

    declaration: ProductDeclaration
    values: pd.DataFrame

    def __post_init__(self) -> None:
        """Refuse a table whose columns or index disagree with its declaration."""
        declaration, values = self.declaration, self.values
        expected = set(declaration.units) | set(declaration.status_columns)
        missing = sorted(set(declaration.units) - set(values.columns))
        if missing:
            raise UnnamedUnitsError(f"value columns {missing} are declared but the table does not hold them")
        undeclared = sorted(set(values.columns) - expected)
        if undeclared:
            raise UnnamedUnitsError(f"columns {undeclared} are in the table but declared as neither value nor status")
        absent_status = sorted(set(declaration.status_columns) - set(values.columns))
        if absent_status:
            raise UnnamedUnitsError(f"status columns {absent_status} are declared but the table does not hold them")
        _refuse_index_disagreeing_with(declaration, values.index)


def _refuse_index_disagreeing_with(declaration: ProductDeclaration, index: pd.Index) -> None:
    """Apply the index rule of the module docstring to `index` under `declaration`, raising the named refusal."""
    if not isinstance(index, pd.DatetimeIndex):
        raise StepDisagreementError(f"the index is a {type(index).__name__}, not a DatetimeIndex")
    if index.tz is not None:
        raise UnnamedTimeZoneError(
            f"the index carries the zone {index.tz}; a delivered index is naive and its zone is the declaration's"
        )
    if len(index) < 2:
        return
    step = declaration.step
    gaps = index[1:] - index[:-1]
    if (gaps <= pd.Timedelta(0)).any():
        raise StepDisagreementError("the index is not unique and increasing")
    if ((index - index[0]) % step != pd.Timedelta(0)).any():
        raise StepDisagreementError(f"a stamp's offset from the first is not a whole multiple of the step {step}")
    if declaration.gap_representation is GapRepresentation.MISSING_VALUE and (gaps != step).any():
        raise StepDisagreementError(f"a gap differs from the step {step} though gaps are rows holding a missing value")


@dataclass(frozen=True)
class LegacyForm:
    """The declared form of one legacy file: its step, units, status columns, time zone and gap representation."""

    step: pd.Timedelta
    units: Mapping[str, str]
    status_columns: tuple[str, ...]
    time_zone: str
    gap_representation: GapRepresentation


class LegacyProduct(enum.Enum):
    """The five legacy files, a closed set."""

    RADAR_RAINFALL = "radar_rainfall"
    GRIDDED_RAINFALL = "gridded_rainfall"
    GAUGE_RAINFALL = "gauge_rainfall"
    WATER_LEVEL_6MIN = "water_level_6min"
    WATER_LEVEL_HOURLY = "water_level_hourly"


_ABSENT = GapRepresentation.ABSENT_ROW

# The declared form of each legacy file, closed at five rows. The gauge file's representation is `MISSING_VALUE` for a
# delivery that holds a marked hour and `ABSENT_ROW` otherwise; the row states the second and `adapt_gauge_rainfall` decides.
LEGACY_FORMS: Mapping[LegacyProduct, LegacyForm] = MappingProxyType(
    {
        LegacyProduct.RADAR_RAINFALL: LegacyForm(
            step=pd.Timedelta(minutes=5),
            units={"rain_mean": "mm/h"},
            status_columns=("bias_corrected",),
            time_zone="UTC",
            gap_representation=_ABSENT,
        ),
        LegacyProduct.GRIDDED_RAINFALL: LegacyForm(
            step=pd.Timedelta(hours=1),
            units={"rain_mean": "mm/h"},
            status_columns=(),
            time_zone="UTC",
            gap_representation=_ABSENT,
        ),
        LegacyProduct.GAUGE_RAINFALL: LegacyForm(
            step=pd.Timedelta(hours=1),
            units={"HPCP": "in"},
            status_columns=(),
            time_zone="EST",
            gap_representation=_ABSENT,
        ),
        LegacyProduct.WATER_LEVEL_6MIN: LegacyForm(
            step=pd.Timedelta(minutes=6),
            units={"waterlevel_ft": "ft", "tide_ft": "ft", "surge_ft": "ft"},
            status_columns=(),
            time_zone="UTC",
            gap_representation=_ABSENT,
        ),
        LegacyProduct.WATER_LEVEL_HOURLY: LegacyForm(
            step=pd.Timedelta(hours=1),
            units={"waterlevel_ft": "ft", "tide_ft": "ft", "surge_ft": "ft"},
            status_columns=(),
            time_zone="UTC",
            gap_representation=_ABSENT,
        ),
    }
)

# The arguments each legacy file is read with: the frame an adaptor receives is the one `pandas.read_csv` returns for them.
LEGACY_READ_ARGUMENTS: Mapping[LegacyProduct, Mapping[str, object]] = MappingProxyType(
    {
        LegacyProduct.RADAR_RAINFALL: MappingProxyType({"parse_dates": True, "index_col": "time"}),
        LegacyProduct.GRIDDED_RAINFALL: MappingProxyType({"parse_dates": True, "index_col": "time"}),
        LegacyProduct.GAUGE_RAINFALL: MappingProxyType({"parse_dates": ["DATE"]}),
        LegacyProduct.WATER_LEVEL_6MIN: MappingProxyType({"parse_dates": True, "index_col": "date_time"}),
        LegacyProduct.WATER_LEVEL_HOURLY: MappingProxyType({"parse_dates": True, "index_col": "date_time"}),
    }
)

_WATER_LEVEL_COLUMNS = ["waterlevel_ft", "tide_ft", "surge_ft"]


def _declaration(
    product: LegacyProduct, identity: ProductIdentity, gap_representation: GapRepresentation | None = None
) -> ProductDeclaration:
    """The declaration of a legacy product from its `LEGACY_FORMS` row, with the gap representation overridden when given."""
    form = LEGACY_FORMS[product]
    return ProductDeclaration(
        identity=identity,
        step=form.step,
        units=form.units,
        status_columns=form.status_columns,
        time_zone=form.time_zone,
        gap_representation=gap_representation or form.gap_representation,
    )


def _refuse_if_legacy_step_differs(declaration: ProductDeclaration, index: pd.Index) -> None:
    """Compare the legacy most common gap between stamps with the declared step, and refuse a difference.

    This is the only place the legacy step is computed, and it is computed to be compared: nothing downstream reads it.
    A table of fewer than two rows has no gap, so it has nothing to compare.
    """
    if len(index) < 2:
        return
    legacy_step = pd.Series(index.diff()).mode().iloc[0]
    if legacy_step != declaration.step:
        raise StepDisagreementError(
            f"the most common gap between stamps is {legacy_step}, and the declared step is {declaration.step}"
        )


def _require_columns(frame: pd.DataFrame, columns: list[str], product: LegacyProduct) -> None:
    """Refuse a frame that lacks a column the legacy file holds."""
    absent = [column for column in columns if column not in frame.columns]
    if absent:
        raise UndeclaredInputError(f"the {product.value} frame lacks the column(s) {absent}")


def _deliver(
    product: LegacyProduct,
    identity: ProductIdentity,
    frame: pd.DataFrame,
    gap_representation: GapRepresentation | None = None,
) -> DeliveredProduct:
    """The delivered product of `frame` under the declaration of `product`, after the legacy step comparison."""
    declaration = _declaration(product, identity, gap_representation)
    _refuse_if_legacy_step_differs(declaration, frame.index)
    return DeliveredProduct(declaration, frame)


def adapt_radar_rainfall(frame: pd.DataFrame, identity: ProductIdentity) -> DeliveredProduct:
    """Deliver the radar rainfall file: `rain_mean` as a rate and `bias_corrected` as a status column.

    The index is named `date_time` as the legacy code names it. `bias_corrected` is delivered as read; no rate is computed
    from it.
    """
    _require_columns(frame, ["rain_mean", "bias_corrected"], LegacyProduct.RADAR_RAINFALL)
    table = frame.loc[:, ["bias_corrected", "rain_mean"]].copy()
    table.index.name = "date_time"
    return _deliver(LegacyProduct.RADAR_RAINFALL, identity, table)


def adapt_gridded_rainfall(frame: pd.DataFrame, identity: ProductIdentity) -> DeliveredProduct:
    """Deliver the gridded rainfall file: `rain_mean` as a rate, the index named `date_time`."""
    _require_columns(frame, ["rain_mean"], LegacyProduct.GRIDDED_RAINFALL)
    table = frame.loc[:, ["rain_mean"]].copy()
    table.index.name = "date_time"
    return _deliver(LegacyProduct.GRIDDED_RAINFALL, identity, table)


@pair_side(pair="observed-record-assembly.gauge-missing-hour", side="current")
def marked_hour_as_missing(values: pd.Series) -> pd.Series:
    """The gauge series with each marked hour, a value of 999.99, turned into a missing value; the index is unchanged."""
    return values.where(values != MARKED_HOUR_VALUE)


@pair_side(pair="observed-record-assembly.gauge-missing-hour", side="pre_refactor")
def marked_hour_as_zero(values: pd.Series) -> pd.Series:
    """The gauge series with each marked hour, a value of 999.99, replaced by zero as the legacy code does."""
    values = values.copy()
    values[values == MARKED_HOUR_VALUE] = 0
    return values


def adapt_gauge_rainfall(
    frame: pd.DataFrame,
    identity: ProductIdentity,
    marker_handler: Callable[[pd.Series], pd.Series] = marked_hour_as_missing,
) -> DeliveredProduct:
    """Deliver the airport hourly precipitation file: `HPCP` in inches of depth per hour, in local standard time.

    Exact duplicate `DATE`, `HPCP` rows are dropped before anything is validated, and a stamp still duplicated after that
    is refused. `marker_handler` turns the series' marked hours into the delivered readings: by default each becomes a
    missing value. A delivery that holds a marked hour declares its gaps as rows holding a missing value, and any other
    delivery declares absent rows.
    """
    _require_columns(frame, ["DATE", "HPCP"], LegacyProduct.GAUGE_RAINFALL)
    series = frame.loc[:, ["DATE", "HPCP"]].drop_duplicates().set_index("DATE")["HPCP"]
    holds_marked_hour = bool((series == MARKED_HOUR_VALUE).any())
    handled = marker_handler(series)
    table = pd.DataFrame({"HPCP": handled})
    representation = GapRepresentation.MISSING_VALUE if holds_marked_hour else GapRepresentation.ABSENT_ROW
    return _deliver(LegacyProduct.GAUGE_RAINFALL, identity, table, representation)


def adapt_water_level_6min(frame: pd.DataFrame, identity: ProductIdentity) -> DeliveredProduct:
    """Deliver the 6-minute water-level file: level, tide and surge in feet, indexed by `date_time`."""
    _require_columns(frame, _WATER_LEVEL_COLUMNS, LegacyProduct.WATER_LEVEL_6MIN)
    table = frame.loc[:, _WATER_LEVEL_COLUMNS].copy()
    return _deliver(LegacyProduct.WATER_LEVEL_6MIN, identity, table)


def adapt_water_level_hourly(frame: pd.DataFrame, identity: ProductIdentity) -> DeliveredProduct:
    """Deliver the hourly water-level file, renaming `waterlevel_ft_hrly` and `surge_ft_hrly` and keeping `tide_ft` as read."""
    renamed = frame.rename(columns={"waterlevel_ft_hrly": "waterlevel_ft", "surge_ft_hrly": "surge_ft"})
    _require_columns(renamed, _WATER_LEVEL_COLUMNS, LegacyProduct.WATER_LEVEL_HOURLY)
    table = renamed.loc[:, _WATER_LEVEL_COLUMNS].copy()
    return _deliver(LegacyProduct.WATER_LEVEL_HOURLY, identity, table)


_ADAPTORS: Mapping[LegacyProduct, Callable[..., DeliveredProduct]] = MappingProxyType(
    {
        LegacyProduct.RADAR_RAINFALL: adapt_radar_rainfall,
        LegacyProduct.GRIDDED_RAINFALL: adapt_gridded_rainfall,
        LegacyProduct.GAUGE_RAINFALL: adapt_gauge_rainfall,
        LegacyProduct.WATER_LEVEL_6MIN: adapt_water_level_6min,
        LegacyProduct.WATER_LEVEL_HOURLY: adapt_water_level_hourly,
    }
)


def read_legacy_product(product: LegacyProduct, path: Path, key: PathKey, **adaptor_arguments) -> DeliveredProduct:
    """Read the legacy file of `product` at `path` and deliver it under the identity `key` and the sha256 of its bytes.

    `path` is a path the caller resolved; `key` is the `PathKey` the caller resolved it from. `adaptor_arguments` go to
    the adaptor, which is how a caller passes the gauge adaptor's `marker_handler`.
    """
    content = Path(path).read_bytes()
    identity = ProductIdentity(key=key, version=f"sha256:{hashlib.sha256(content).hexdigest()}")
    frame = pd.read_csv(io.BytesIO(content), **LEGACY_READ_ARGUMENTS[product])
    return _ADAPTORS[product](frame, identity, **adaptor_arguments)


def to_record_units(product: DeliveredProduct) -> DeliveredProduct:
    """The product in the units and the zone the record is kept in.

    A depth per step in inches becomes millimetres per hour (`x * 25.4 / step in hours`); a rate in millimetres per hour
    and a level in feet are unchanged. The index is localized to the declared zone, converted to UTC and made naive.
    Status columns are unchanged. Both conversions commute with a resampling to a regular step because the zones of
    `TIME_ZONES` are fixed whole-hour offsets.
    """
    declaration = product.declaration
    step_hours = declaration.step / pd.Timedelta(hours=1)
    values = product.values.copy()
    units: dict[str, str] = {}
    for column, unit in declaration.units.items():
        if unit == "in":
            values[column] = values[column] * MM_PER_INCH / step_hours
            units[column] = RAIN_RATE_UNIT
        else:
            units[column] = unit
    values.index = values.index.tz_localize(declaration.time_zone).tz_convert(RECORD_TIME_ZONE).tz_localize(None)
    converted = ProductDeclaration(
        identity=declaration.identity,
        step=declaration.step,
        units=units,
        status_columns=declaration.status_columns,
        time_zone=RECORD_TIME_ZONE,
        gap_representation=declaration.gap_representation,
    )
    return DeliveredProduct(converted, values)


def rain_depth_per_step(product: DeliveredProduct) -> pd.Series:
    """The depth of rain that fell in each step of a radar or gridded rainfall product, in millimetres, named `mm`.

    `product` holds one rate column in millimetres per hour; the depth of a step is that rate times the declared step in
    hours, which is what the legacy event-analysis script computes for its radar series. This is the one place the
    arithmetic is written, so a figure and a registered unit that need the depth both take it from here.
    """
    declaration = product.declaration
    rate_columns = [column for column, unit in declaration.units.items() if unit == RAIN_RATE_UNIT]
    if len(rate_columns) != 1:
        raise ValueError(f"a rainfall product holds one {RAIN_RATE_UNIT} column, not {rate_columns}")
    step_hours = declaration.step / pd.Timedelta(hours=1)
    return (product.values[rate_columns[0]] * step_hours).rename("mm")
