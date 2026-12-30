"""The observed-record assembly: how rainfall and water-level records reach the rest of the generator.

Today the subpackage holds the declared input form and the adaptors of the five legacy files (`source_inputs`), the
covered-day calendars of the products and of the record (`calendar`), the declared operations that change a product's
time step (`alignment`), the observed predicted-tide record (`observed_tide`) and the figures drawn from them
(`figures`, the one module that imports a plotting library). Its public names are the ones `__all__` lists. The
distributions its modules import from outside the toolkit and the standard library are declared in
`THIRD_PARTY_PACKAGES`, which is what a rule's persisted identity resolves its package versions from and which a test
holds against these modules' own import statements.
"""

from multidriver_swg.observed_record_assembly.alignment import (
    OPERATIONS,
    DeclaredOperation,
    Method,
    ResamplingStep,
    bounded_water_level_fill,
    extend_to_last_source_step,
    nearest_at_any_distance,
    nearest_within_half_step,
    pad_with_one_zero_step,
    unbounded_water_level_fill,
)
from multidriver_swg.observed_record_assembly.calendar import (
    RejectedPeriod,
    joint_calendar,
    joint_calendar_by_rainfall_union,
    product_calendar,
    product_calendar_by_index_presence,
    rejected_period_coverage,
)
from multidriver_swg.observed_record_assembly.figures import (
    RainQuantity,
    radar_rainfall_figure,
    rejected_period_figure,
    rejected_periods_all_figure,
)
from multidriver_swg.observed_record_assembly.observed_tide import (
    OBSERVED_TIDE_SCHEMA,
    ObservedTideError,
    read_observed_tide,
    write_observed_tide,
)
from multidriver_swg.observed_record_assembly.source_inputs import (
    DeliveredProduct,
    GapRepresentation,
    LegacyProduct,
    ProductDeclaration,
    ProductIdentity,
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
    rain_depth_per_step,
    read_legacy_product,
    to_record_units,
)

# The distributions this system's modules import from outside the toolkit and the standard library, under the names
# their installed metadata carries: `pandas`, which every module holding a frame imports, `numpy`, which the array
# computations use, `scipy`, which the pooling licence's tests compute with, and `matplotlib`, which only `figures`
# imports. A rule that persists its identity resolves this tuple into that identity's package versions, and a
# test holds it against the import statements above, so a module importing a library this tuple omits is refused rather
# than recorded as a version set of some other environment.
THIRD_PARTY_PACKAGES: tuple[str, ...] = ("matplotlib", "numpy", "pandas", "scipy")

__all__ = [
    "OPERATIONS",
    "THIRD_PARTY_PACKAGES",
    "DeclaredOperation",
    "DeliveredProduct",
    "GapRepresentation",
    "LegacyProduct",
    "Method",
    "OBSERVED_TIDE_SCHEMA",
    "ObservedTideError",
    "ProductDeclaration",
    "ProductIdentity",
    "RainQuantity",
    "RejectedPeriod",
    "ResamplingStep",
    "StepDisagreementError",
    "UndeclaredInputError",
    "UnnamedGapRepresentationError",
    "UnnamedTimeZoneError",
    "UnnamedUnitsError",
    "adapt_gauge_rainfall",
    "adapt_gridded_rainfall",
    "adapt_radar_rainfall",
    "adapt_water_level_6min",
    "adapt_water_level_hourly",
    "bounded_water_level_fill",
    "extend_to_last_source_step",
    "joint_calendar",
    "joint_calendar_by_rainfall_union",
    "marked_hour_as_missing",
    "marked_hour_as_zero",
    "nearest_at_any_distance",
    "nearest_within_half_step",
    "pad_with_one_zero_step",
    "product_calendar",
    "product_calendar_by_index_presence",
    "radar_rainfall_figure",
    "rain_depth_per_step",
    "read_legacy_product",
    "read_observed_tide",
    "rejected_period_coverage",
    "rejected_period_figure",
    "rejected_periods_all_figure",
    "to_record_units",
    "unbounded_water_level_fill",
    "write_observed_tide",
]
