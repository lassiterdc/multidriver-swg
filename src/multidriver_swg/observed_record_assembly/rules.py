"""The rule functions of the observed-record assembly: the pre-selection rule's reading, composition and documents.

`read_prepared_products` reads each product of the run's `[observed_record_assembly]` table from the run-start
record's copy of it. The pre-run step wrote a `resolved_path` and a `sha256` beside every product, so this module
opens that path, takes the digest of the bytes the adaptor read, and refuses a file whose digest differs from the
recorded one. It reads neither the main configuration nor the binding document.

`compose_pre_selection` runs the declared operations of `alignment` and the calendars of `calendar` over the
delivered products and returns the pre-selection document, its radar status document and the observed predicted tide.
The first is the `PreSelectionDocument` of `combined_event_identification/source_documents.py`: each rainfall
product's rate and each water-level product's surge on the record's step (the radar step), and the joint, rainfall and
water-level covered-day calendars. The second is the status document, `PreSelectionStatus`: per radar product, one
series on the radar grid holding 1 where the `bias_corrected` status is present, whatever its value, and null where the
row is absent or the status is missing. The third is the one predicted-tide series on the record's step, taken at each
step from the water-level product of highest priority that states one, with a step neither product states missing.

Which operation aligns which product is fixed by the product's legacy kind: radar rainfall is already on the record's
step and takes none, gridded rainfall takes A-3, gauge rainfall A-4, hourly water level A-1 and 6-minute water level
A-2. A product's calendar is read from the product in the record's units, before any change of time step. The joint
calendar covers a day when one rainfall calendar and a water-level calendar cover it; several water-level products
cover a day when any of them does. A record with no rainfall product or no water-level product has no joint calendar
and is refused.

The function each pair of this module takes (gauge-missing-hour, water-level-fill, gauge-end-pad, product-calendar,
joint-calendar and priority-merge) is passed in by the caller, which resolves it from the run's side selection through
the dispatch layer: this subpackage names the pair identifiers it uses and imports no dispatch, so a run that selects
a legacy side reaches it here only as the callable it was handed.

`write_pre_selection` and `write_pre_selection_status` write plain JSON with schema 1, two-space indents, no NaN or
infinity and one trailing newline. Nothing here draws a random number.

`compose_observed_record` and `compose_assembly_manifest` are the merge rule's composition. The gate `require_pooling_rulings`
reads each statistic the licence rejects against the selection document's `pooling` table: an absent ruling raises
`UnruledPoolingError`, and a ruling whose decision is not exactly `pool` raises `PoolingRefusedError`, so the rule
refuses the same way the licence checkpoint stops. Each variable's products are merged by the priority-merge pair side
the run selects, from rank 1 down, over the events of `per_source_event_sets.json` and the series of
`pre_selection.json`. The record's series holds, at each step, the value of the highest-priority product that states
one. A candidates-phase variable's merged events are its assembled candidates; a selected-phase variable's merged events
are its `selected_events` payload, and the combined events whose member events were all kept travel as `merged_events`.

Not established: that a product's file holds the legacy product its table names; the adaptor refuses a form it does
not recognise.
"""

from __future__ import annotations

import hashlib
import io
import itertools
import json
import math
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, replace
from pathlib import Path
from typing import cast

import numpy as np
import pandas as pd

from multidriver_swg.combined_event_identification.configuration import RAIN, SURGE
from multidriver_swg.combined_event_identification.criterion import write_criterion
from multidriver_swg.combined_event_identification.source_documents import (
    OBSERVED_RECORD_SCHEMA_NAME,
    OBSERVED_RECORD_SCHEMA_VERSION,
    CandidateEntry,
    CombinedEventEntry,
    EventEntry,
    PerSourceEventSets,
    PreSelectionDocument,
    SelectedEntry,
    SeriesDocument,
)
from multidriver_swg.combined_event_identification.statistics import StatisticKey
from multidriver_swg.generator_validation.shared_tests import REJECT, TWO_SAMPLE_FAIL_TO_REJECT
from multidriver_swg.observed_record_assembly.alignment import OPERATIONS, DeclaredOperation, apply
from multidriver_swg.observed_record_assembly.manifest import compose_manifest
from multidriver_swg.observed_record_assembly.pooling_licence import (
    POOL,
    UNAVAILABLE,
    AnnualCountComparison,
    StatisticComparison,
    annual_count_comparison,
    compare_two_samples,
    compose_licence,
)
from multidriver_swg.observed_record_assembly.priority_merge import (
    EVENT_ID_COLUMN,
    EVENT_START_COLUMN,
    SOURCE_COLUMN,
    TIME_COLUMN,
    MergedEvents,
    PrioritySource,
)
from multidriver_swg.observed_record_assembly.source_inputs import (
    LEGACY_FORMS,
    LEGACY_READ_ARGUMENTS,
    DeliveredProduct,
    LegacyProduct,
    ProductDeclaration,
    ProductIdentity,
    UndeclaredInputError,
    adapt_gauge_rainfall,
    adapt_gridded_rainfall,
    adapt_radar_rainfall,
    adapt_water_level_6min,
    adapt_water_level_hourly,
    to_record_units,
)
from multidriver_swg.run_configuration.main_configuration import ObservedRecordAssemblyConfiguration
from multidriver_swg.run_configuration.path_resolver import PathKey
from multidriver_swg.run_configuration.seed_contract import SeedGenerator
from multidriver_swg.run_configuration.selection_artifact import PoolingRuling, SelectionArtifact

__all__ = [
    "LICENCE_PAIRS_SCHEMA",
    "PRE_SELECTION_STATUS_SCHEMA",
    "RECORD_STEP",
    "LicenceRuleError",
    "MergeRuleError",
    "PoolingRefusedError",
    "PreSelectionError",
    "PreSelectionStatus",
    "compose_licence_evidence",
    "compose_licence_pairs",
    "compose_pre_selection",
    "read_pre_selection_status",
    "read_prepared_products",
    "write_licence_pairs",
    "write_pre_selection",
    "write_pre_selection_status",
    "UnruledPoolingError",
    "compose_assembly_manifest",
    "compose_observed_record",
    "require_pooling_rulings",
    "write_observed_record",
]

PRE_SELECTION_STATUS_SCHEMA = 1
"""The schema version of `pre_selection_status.json`."""

LICENCE_PAIRS_SCHEMA = 1
"""The schema version of `licence_pairs.json`."""

RECORD_STEP = LEGACY_FORMS[LegacyProduct.RADAR_RAINFALL].step
"""The step every series of the pre-selection document is on: the radar step, the one the operations A-1 to A-4 produce."""

STATUS_UNIT = "status"
"""The unit the status series states: a presence flag measures no quantity."""

_RADAR_STATUS_COLUMN = "bias_corrected"
_SURGE_COLUMN = "surge_ft"
_TIDE_COLUMN = "tide_ft"

GAUGE_MISSING_HOUR = "observed-record-assembly.gauge-missing-hour"
WATER_LEVEL_FILL = "observed-record-assembly.water-level-fill"
GAUGE_END_PAD = "observed-record-assembly.gauge-end-pad"
PRODUCT_CALENDAR = "observed-record-assembly.product-calendar"
JOINT_CALENDAR = "observed-record-assembly.joint-calendar"

# The operation that puts each product on the record's step; the radar product is on it already.
_RAIN_OPERATIONS: Mapping[LegacyProduct, str | None] = {
    LegacyProduct.RADAR_RAINFALL: None,
    LegacyProduct.GRIDDED_RAINFALL: "A-3",
    LegacyProduct.GAUGE_RAINFALL: "A-4",
}
_WATER_LEVEL_OPERATIONS: Mapping[LegacyProduct, str] = {
    LegacyProduct.WATER_LEVEL_HOURLY: "A-1",
    LegacyProduct.WATER_LEVEL_6MIN: "A-2",
}


# The adaptor of each legacy file. The rule applies them itself, to the one read of each file whose digest it has
# just compared, so no file is read twice and no parser runs on bytes the record does not name.
_ADAPTORS: Mapping[LegacyProduct, Callable[..., DeliveredProduct]] = {
    LegacyProduct.RADAR_RAINFALL: adapt_radar_rainfall,
    LegacyProduct.GRIDDED_RAINFALL: adapt_gridded_rainfall,
    LegacyProduct.GAUGE_RAINFALL: adapt_gauge_rainfall,
    LegacyProduct.WATER_LEVEL_6MIN: adapt_water_level_6min,
    LegacyProduct.WATER_LEVEL_HOURLY: adapt_water_level_hourly,
}


class PreSelectionError(ValueError):
    """A product the pre-selection rule cannot read, check or compose, naming the product and the field at fault."""


@dataclass(frozen=True)
class PreSelectionStatus:
    """The frozen `pre_selection_status.json` document: one status series per radar product, on the radar grid."""

    radar: Mapping[str, SeriesDocument]
    schema: int = PRE_SELECTION_STATUS_SCHEMA


def read_prepared_products(
    table: ObservedRecordAssemblyConfiguration, marker_handler: Callable[..., object]
) -> dict[str, DeliveredProduct]:
    """Read every product of `table` at its prepared path and refuse a file whose bytes are not the recorded ones.

    `table` is the run-start record's copy of the table, so every product carries `resolved_path` and `sha256`; a
    product that carries neither was not prepared and is refused naming the field. The digest compared is the one the
    adaptor's identity holds, which is taken of the bytes the adaptor parsed, so the file read is the file checked.
    """
    products: dict[str, DeliveredProduct] = {}
    for key, entry in table.products.items():
        where = f"observed_record_assembly.products.{key}"
        if entry.resolved_path is None or entry.sha256 is None:
            raise PreSelectionError(
                f"field '{where}.resolved_path' or '{where}.sha256' is absent from the run-start record: the pre-run "
                "step writes both, and this rule reads only the record"
            )
        kind = _legacy_product(entry.legacy_product, where)
        arguments: dict[str, object] = {}
        if kind is LegacyProduct.GAUGE_RAINFALL:
            arguments["marker_handler"] = marker_handler
        try:
            content = Path(entry.resolved_path).read_bytes()
            held = hashlib.sha256(content).hexdigest()
            if held != entry.sha256:
                raise PreSelectionError(
                    f"product {key!r} at {entry.resolved_path!r} holds the bytes sha256:{held}, and the run-start "
                    f"record's field '{where}.sha256' is {entry.sha256!r}: the file changed after the run was prepared"
                )
            identity = ProductIdentity(key=PathKey.parse(entry.path_key), version=f"sha256:{held}")
            frame = pd.read_csv(io.BytesIO(content), **LEGACY_READ_ARGUMENTS[kind])
            product = _ADAPTORS[kind](frame, identity, **arguments)
        except OSError as error:
            raise PreSelectionError(
                f"product {key!r} at {entry.resolved_path!r} in field '{where}.resolved_path' cannot be read: {error}"
            ) from error
        except UndeclaredInputError as error:
            raise PreSelectionError(f"product {key!r} at {entry.resolved_path!r} is refused: {error}") from error
        products[key] = product
    return products


def compose_pre_selection(
    products: Mapping[str, DeliveredProduct],
    table: ObservedRecordAssemblyConfiguration,
    *,
    fill: Callable[..., object],
    end_handler: Callable[..., object],
    product_calendar: Callable[..., pd.Series],
    joint_calendar: Callable[..., pd.Series],
) -> tuple[PreSelectionDocument, PreSelectionStatus, SeriesDocument]:
    """Return the pre-selection document, the radar status document and the observed tide of the delivered `products`.

    `products` maps each product key of `table` to its delivered product, and `table` states which legacy product each
    key is. A key `table` names and `products` omits, or the reverse, is refused. Every series is on `RECORD_STEP`. The
    tide is the priority merge of the aligned water-level products' predicted-tide series: each step holds the tide of
    the highest-priority product that states one, and a step none states is missing.
    """
    if set(products) != set(table.products):
        raise PreSelectionError(
            f"products {sorted(products)} do not match the table's products {sorted(table.products)}: each product of "
            "the table is delivered once"
        )

    rain: dict[str, SeriesDocument] = {}
    surge: dict[str, SeriesDocument] = {}
    tide: dict[str, SeriesDocument] = {}
    status: dict[str, SeriesDocument] = {}
    rain_calendars: dict[str, pd.Series] = {}
    water_level_calendars: list[pd.Series] = []
    for key, entry in table.products.items():
        kind = _legacy_product(entry.legacy_product, f"observed_record_assembly.products.{key}")
        product = to_record_units(products[key])
        calendar = product_calendar(product.values, product.declaration.value_columns)
        if kind in _RAIN_OPERATIONS:
            rain[key] = _rain_series(key, kind, product, end_handler)
            rain_calendars[key] = calendar
            if kind is LegacyProduct.RADAR_RAINFALL:
                status[key] = _status_series(key, product)
        elif kind in _WATER_LEVEL_OPERATIONS:
            surge[key], tide[key] = _water_level_series(key, kind, product, fill)
            water_level_calendars.append(calendar)
        else:
            raise PreSelectionError(
                f"product {key!r} is the legacy product {kind.value!r}, which the pre-selection rule does not place"
            )
    if not rain_calendars or not water_level_calendars:
        raise PreSelectionError(
            "the products table holds no rainfall product or no water-level product: the joint covered-day calendar "
            "needs at least one of each"
        )
    water_level_calendar = _any_covered(water_level_calendars)
    joint = joint_calendar(rain_calendars, water_level_calendar)
    covered = tuple(day.date() for day in joint.index[joint.to_numpy(dtype=bool)])
    rainfall_calendar = _any_covered(list(rain_calendars.values()))
    rainfall_days = tuple(day.date() for day in rainfall_calendar.index[rainfall_calendar.to_numpy(dtype=bool)])
    water_level_days = tuple(
        day.date() for day in water_level_calendar.index[water_level_calendar.to_numpy(dtype=bool)]
    )
    tide_order = sorted(tide, key=lambda key: table.products[key].priority)
    return (
        PreSelectionDocument(
            rain=rain,
            surge=surge,
            covered_day_calendar=covered,
            rainfall_day_calendar=rainfall_days,
            water_level_day_calendar=water_level_days,
        ),
        PreSelectionStatus(radar=status),
        _merged_series("tide", tide_order, tide),
    )


def write_pre_selection(path: str | Path, document: PreSelectionDocument) -> None:
    """Write `document` as `pre_selection.json` at `path`."""
    payload = {
        "schema": document.schema,
        "rain": {key: _series_payload(series) for key, series in document.rain.items()},
        "surge": {key: _series_payload(series) for key, series in document.surge.items()},
        "covered_day_calendar": [day.isoformat() for day in document.covered_day_calendar],
        "rainfall_day_calendar": [day.isoformat() for day in document.rainfall_day_calendar],
        "water_level_day_calendar": [day.isoformat() for day in document.water_level_day_calendar],
    }
    _write_json(path, payload)


def write_pre_selection_status(path: str | Path, document: PreSelectionStatus) -> None:
    """Write `document` as `pre_selection_status.json` at `path`."""
    payload = {
        "schema": document.schema,
        "radar": {key: _series_payload(series) for key, series in document.radar.items()},
    }
    _write_json(path, payload)


def read_pre_selection_status(path: str | Path) -> PreSelectionStatus:
    """Read `pre_selection_status.json` at `path`, refusing a file that is not the form `write_pre_selection_status` writes."""
    try:
        document = json.loads(Path(path).read_text(encoding="utf-8"))
        if document["schema"] != PRE_SELECTION_STATUS_SCHEMA:
            raise ValueError(f"schema {document['schema']!r} is not {PRE_SELECTION_STATUS_SCHEMA}")
        radar = {
            key: SeriesDocument(
                start=pd.Timestamp(entry["start"]),
                step=pd.Timedelta(entry["step"]),
                unit=entry["unit"],
                values=tuple(entry["values"]),
            )
            for key, entry in document["radar"].items()
        }
    except (OSError, ValueError, KeyError, TypeError, AttributeError) as error:
        raise PreSelectionError(f"the status document {str(path)!r} cannot be read: {error}") from error
    return PreSelectionStatus(radar=radar)


class LicenceRuleError(ValueError):
    """A products table or event document the licence rule cannot compose evidence from, naming the field at fault."""


def compose_licence_evidence(
    per_source: PerSourceEventSets, table: ObservedRecordAssemblyConfiguration, *, rng: SeedGenerator
) -> dict[str, object]:
    """The licence document of the per-source event sets: every statistic two or more products of one variable carry.

    A product carries a statistic when at least one of its events states a value for it. For each such statistic the
    product pairs are every unordered pair of its carriers, in the table's product order, and each pair is compared by
    `compare_two_samples` at the table's draw counts and level. The annual-count t-test is run for every unordered pair
    of a variable's products. A variable with one product has no pair, so it contributes no row and no required entry.
    Every resample draws from `rng`, the run's generator.
    """
    comparisons: list[StatisticComparison] = []
    annual_counts: list[AnnualCountComparison] = []
    for variable, entries in ((RAIN, per_source.rain), (SURGE, per_source.surge)):
        products = [key for key in table.products if key in entries]
        samples = {product: _statistic_samples(entries[product].events) for product in products}
        texts = dict.fromkeys(text for product in products for text in samples[product])
        for text in texts:
            key = StatisticKey.parse(text)
            carriers = [product for product in products if text in samples[product]]
            for first, second in itertools.combinations(carriers, 2):
                comparison = compare_two_samples(
                    samples[first][text],
                    samples[second][text],
                    n_bootstrap=table.n_bootstrap,
                    n_per_sample=table.n_per_sample,
                    alpha=table.alpha,
                    rng=rng,
                )
                comparisons.append(StatisticComparison(variable, key, (first, second), comparison))
        for first, second in itertools.combinations(products, 2):
            starts = (_event_starts(entries[first].events), _event_starts(entries[second].events))
            annual_counts.append(annual_count_comparison(variable, (first, second), starts, table.alpha))
    return compose_licence(comparisons, annual_counts)


def compose_licence_pairs(
    pre_selection: PreSelectionDocument,
    status: PreSelectionStatus,
    per_source: PerSourceEventSets,
    table: ObservedRecordAssemblyConfiguration,
) -> dict[str, object]:
    """The radar-against-gridded rain scatter of `_b2_event_selection.py:325-347`, as the `licence_pairs.json` payload.

    Four steps, in the legacy order. (1) At the radar step, join the radar and gridded rain rates and the radar event id,
    keeping the steps where all three are present. (2) Mean each event's rates to 1 h (operation A-6). (3) Keep the hours
    whose radar status is present. (4) Sum each event's retained hourly pairs to the event point. The payload holds the
    `hourly` and `event` tables of (event, radar rate, gridded rate). A table with no radar or no gridded rain product
    has no second rate to join, and both tables are empty.
    """
    paired = all(
        any(entry.legacy_product == kind.value for entry in table.products.values())
        for kind in (LegacyProduct.RADAR_RAINFALL, LegacyProduct.GRIDDED_RAINFALL)
    )
    radar = _single_product(table, LegacyProduct.RADAR_RAINFALL) if paired else None
    gridded = _single_product(table, LegacyProduct.GRIDDED_RAINFALL) if paired else None
    hourly = pd.DataFrame(
        {"radar": [], "gridded": []}, index=pd.MultiIndex.from_arrays([[], []], names=["event", "date_time"])
    )
    if radar is not None and gridded is not None:
        radar_rate = pre_selection.rain[radar].to_series().rename("radar")
        gridded_rate = pre_selection.rain[gridded].to_series().rename("gridded")
        joined = pd.concat(
            [radar_rate, gridded_rate, _event_ids(radar_rate.index, per_source.rain[radar].events)], axis=1
        )
        joined = joined.dropna().rename_axis("date_time").reset_index().set_index(["event", "date_time"])
        if not joined.empty:
            means = cast("pd.DataFrame", apply(OPERATIONS["A-6"], joined))
            present = status.radar[radar].to_series().reindex(means.index.get_level_values("date_time")).notna()
            hourly = means[present.to_numpy()].dropna()
    events = hourly.groupby(level="event").sum()
    return {
        "schema": LICENCE_PAIRS_SCHEMA,
        "hourly": [
            {
                "event": event,
                "time": stamp.isoformat(),
                "radar_rate": float(row.radar),
                "gridded_rate": float(row.gridded),
            }
            for (event, stamp), row in hourly.iterrows()
        ],
        "event": [
            {"event": event, "radar_rate": float(row.radar), "gridded_rate": float(row.gridded)}
            for event, row in events.iterrows()
        ],
    }


def write_licence_pairs(path: str | Path, payload: Mapping[str, object]) -> None:
    """Write `payload`, the result of `compose_licence_pairs`, as `licence_pairs.json` at `path`."""
    _write_json(path, payload)


def _statistic_samples(events: Sequence[EventEntry]) -> dict[str, np.ndarray]:
    """Each statistic text the `events` state a value for, mapped to those values in event order."""
    values: dict[str, list[float]] = {}
    for event in events:
        for text, value in event.statistics.items():
            if value is not None:
                values.setdefault(text, []).append(value)
    return {text: np.asarray(stated, dtype=float) for text, stated in values.items()}


def _event_starts(events: Sequence[EventEntry]) -> pd.Series:
    """The start instants of `events` as a datetime series."""
    return pd.Series(pd.DatetimeIndex([event.start for event in events]))


def _single_product(table: ObservedRecordAssemblyConfiguration, kind: LegacyProduct) -> str | None:
    """The one product key of `table` that is the legacy product `kind`, `None` when it holds none, refusing two."""
    keys = [key for key, entry in table.products.items() if entry.legacy_product == kind.value]
    if len(keys) > 1:
        raise LicenceRuleError(
            f"field 'observed_record_assembly.products' holds {len(keys)} products of the legacy product {kind.value!r} "
            f"({keys}): the rain scatter pairs one radar product with one gridded product"
        )
    return keys[0] if keys else None


def _event_ids(index: pd.DatetimeIndex, events: Sequence[EventEntry]) -> pd.Series:
    """The id of the event each step of `index` falls in, from its start to its end inclusive, and null in no event."""
    identifiers = pd.Series(None, index=index, dtype=object, name="event")
    for event in events:
        first = int(index.searchsorted(event.start, side="left"))
        last = int(index.searchsorted(event.end, side="right"))
        identifiers.iloc[first:last] = event.event_id
    return identifiers


def _legacy_product(value: str, where: str) -> LegacyProduct:
    """The legacy product `value` names, refusing a name outside the closed set under `where`."""
    try:
        return LegacyProduct(value)
    except ValueError as error:
        raise PreSelectionError(
            f"field '{where}.legacy_product' is {value!r}: it is one of {[kind.value for kind in LegacyProduct]}"
        ) from error


def _rain_series(
    key: str, kind: LegacyProduct, product: DeliveredProduct, end_handler: Callable[..., object]
) -> SeriesDocument:
    """The rate of a rainfall product on the record's step, in the unit the adaptor declared."""
    (column,) = product.declaration.value_columns
    values = product.values[column]
    operation = _RAIN_OPERATIONS[kind]
    if operation is None:
        aligned = _on_grid(values, RECORD_STEP)
    else:
        aligned = cast("pd.Series", apply(OPERATIONS[operation], values, end_handler=end_handler))
    return _series_document(key, aligned, product.declaration.units[column])


def _water_level_series(
    key: str, kind: LegacyProduct, product: DeliveredProduct, fill: Callable[..., object]
) -> tuple[SeriesDocument, SeriesDocument]:
    """The surge and predicted tide of a water-level product on the record's step, from one alignment."""
    aligned = cast("pd.DataFrame", apply(OPERATIONS[_WATER_LEVEL_OPERATIONS[kind]], product.values, fill=fill))
    units = product.declaration.units
    return (
        _series_document(key, aligned[_SURGE_COLUMN], units[_SURGE_COLUMN]),
        _series_document(key, aligned[_TIDE_COLUMN], units[_TIDE_COLUMN]),
    )


def _status_series(key: str, product: DeliveredProduct) -> SeriesDocument:
    """1 on each radar step whose `bias_corrected` status is present, True or False alike, and null on every other."""
    present = product.values[_RADAR_STATUS_COLUMN].notna()
    flags = pd.Series(1.0, index=present.index).where(present)
    return _series_document(key, _on_grid(flags, RECORD_STEP), STATUS_UNIT)


def _on_grid(values: pd.Series, step: pd.Timedelta) -> pd.Series:
    """`values` on the regular grid from its first to its last stamp, a step it holds no row for being missing."""
    if values.empty:
        raise PreSelectionError("a product with no rows has no series")
    return values.reindex(pd.date_range(values.index.min(), values.index.max(), freq=step))


def _series_document(key: str, values: pd.Series, unit: str) -> SeriesDocument:
    """`values` as a series document, refusing an empty series and an index that is not one step apart throughout."""
    if values.empty:
        raise PreSelectionError(f"product {key!r} has no row on the record's step")
    gaps = values.index.to_series().diff().dropna()
    if not (gaps == RECORD_STEP).all():
        raise PreSelectionError(f"product {key!r} is not on a regular grid of the record's step {RECORD_STEP}")
    return SeriesDocument(
        start=values.index[0],
        step=RECORD_STEP,
        unit=unit,
        values=tuple(None if pd.isna(value) else float(value) for value in values.to_numpy()),
    )


def _any_covered(calendars: list[pd.Series]) -> pd.Series:
    """The days on which at least one of `calendars` is covered, dense over the union of their spans."""
    span = pd.date_range(min(c.index.min() for c in calendars), max(c.index.max() for c in calendars), freq="D")
    covered = pd.concat([c.reindex(span, fill_value=False).astype(bool) for c in calendars], axis=1).any(axis=1)
    return covered.rename("covered")


def _step_text(step: pd.Timedelta) -> str:
    """The pandas offset text of a whole-minute or whole-hour `step`."""
    seconds = int(step.total_seconds())
    if seconds % 3600 == 0:
        return f"{seconds // 3600}h"
    if seconds % 60 == 0:
        return f"{seconds // 60}min"
    return f"{seconds}s"


def _series_payload(series: SeriesDocument) -> dict[str, object]:
    """One series in the `{start, step, unit, values}` form of `source_documents.py`."""
    for value in series.values:
        if value is not None and not math.isfinite(value):
            raise PreSelectionError(f"a series value is {value!r}: a value is a finite number or null")
    return {
        "start": series.start.isoformat(),
        "step": _step_text(series.step),
        "unit": series.unit,
        "values": list(series.values),
    }


def _write_json(path: str | Path, payload: Mapping[str, object]) -> None:
    """Write `payload` as two-space-indented JSON with one trailing newline, creating the parent directory."""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(payload, indent=2, allow_nan=False) + "\n", encoding="utf-8")


class MergeRuleError(ValueError):
    """Per-source documents, series or products the merge rule cannot compose a record from, naming the field at fault."""


class UnruledPoolingError(ValueError):
    """The licence rejects a statistic and the selection document holds no pooling ruling for its pooling key."""


class PoolingRefusedError(ValueError):
    """The selection document's ruling for a statistic the licence rejects is not exactly `pool`."""


PRIORITY_MERGE = "observed-record-assembly.priority-merge"
_MERGE_VALUE = "value"
_SOURCE_EVENT = "source_event_id"


@dataclass(frozen=True)
class _MergedVariable:
    """One variable after the priority merge: the kept events with their products, the record series and the phase facts."""

    events: tuple[tuple[str, EventEntry], ...]
    series: SeriesDocument
    floor: float | None
    criterion: dict[str, object] | None
    combined: tuple[CombinedEventEntry, ...]


def require_pooling_rulings(
    licence: Mapping[str, object], selection: SelectionArtifact | None
) -> dict[str, PoolingRuling]:
    """The `pool` ruling of each entry `licence` requires, by pooling key, refusing an absent ruling or one that is not `pool`.

    An entry is `"{variable}.{pooling key}"` and the ruling is looked up by the text after its first dot, as the licence
    checkpoint reader does. `selection` of `None` holds no ruling. Raises `UnruledPoolingError` for the first entry with no
    ruling and `PoolingRefusedError` for the first whose decision is not exactly `pool`, each naming the pooling key and
    the decision read.
    """
    rulings: dict[str, PoolingRuling] = {}
    for entry in cast("list[str]", licence["required_entries"]):
        key = entry.partition(".")[2]
        ruling = None if selection is None else selection.pooling_ruling(key)
        if ruling is None:
            raise UnruledPoolingError(
                f"the licence rejects {entry!r} and the selection document's pooling table holds no ruling under "
                f"the pooling key {key!r}: the merge pools a rejected statistic only on a recorded {POOL!r} ruling"
            )
        if ruling.decision != POOL:
            raise PoolingRefusedError(
                f"the selection document rules {ruling.decision!r} for the pooling key {key!r} of {entry!r}: the "
                f"merge pools a rejected statistic only on {POOL!r}"
            )
        rulings[key] = ruling
    return rulings


def compose_observed_record(
    pre_selection: PreSelectionDocument,
    per_source: PerSourceEventSets,
    table: ObservedRecordAssemblyConfiguration,
    *,
    merge: Callable[..., MergedEvents],
) -> dict[str, object]:
    """The `observed_record.json` payload: each variable's products merged by priority, in the form its readers read.

    Rain and surge are merged separately, each by the priority-merge function `merge`. The payload holds the
    schema, the two merged series, `assembled_candidates` (each variable's kept events and the floor its method applied,
    or null), the joint, rainfall and water-level covered-day calendars, `selected_events` (each selected-phase
    variable's criterion and kept events) and, when both variables are selected-phase, `merged_events`: the combined
    events whose rain and surge members were all kept.
    """
    merged = {
        RAIN: _merge_variable(RAIN, per_source.rain, pre_selection.rain, table, merge),
        SURGE: _merge_variable(SURGE, per_source.surge, pre_selection.surge, table, merge),
    }
    record: dict[str, object] = {
        "schema": {"name": OBSERVED_RECORD_SCHEMA_NAME, "version": OBSERVED_RECORD_SCHEMA_VERSION},
        "rain_series": _series_payload(merged[RAIN].series),
        "surge_series": _series_payload(merged[SURGE].series),
        "assembled_candidates": {
            variable: {
                "floor": result.floor,
                "events": [_event_payload(event, drop_missing=True) for _, event in result.events],
            }
            for variable, result in merged.items()
        },
        "covered_day_calendar": [day.isoformat() for day in pre_selection.covered_day_calendar],
        "rainfall_day_calendar": [day.isoformat() for day in pre_selection.rainfall_day_calendar],
        "water_level_day_calendar": [day.isoformat() for day in pre_selection.water_level_day_calendar],
    }
    selected = {variable: result for variable, result in merged.items() if result.criterion is not None}
    record["selected_events"] = {
        variable: {"criterion": result.criterion, "events": [_event_payload(event) for _, event in result.events]}
        for variable, result in selected.items()
    }
    if len(selected) == len(merged):
        kept = {variable: {event.event_id for _, event in result.events} for variable, result in merged.items()}
        combined: dict[str, CombinedEventEntry] = {}
        for result in merged.values():
            for entry in result.combined:
                if set(entry.rain_events) <= kept[RAIN] and set(entry.surge_events) <= kept[SURGE]:
                    combined.setdefault(entry.event_id, entry)
        record["merged_events"] = [_combined_payload(entry) for entry in combined.values()]
    return record


def compose_assembly_manifest(
    products: Mapping[str, DeliveredProduct],
    table: ObservedRecordAssemblyConfiguration,
    pre_selection: PreSelectionDocument,
    licence: Mapping[str, object],
    rulings: Mapping[str, PoolingRuling],
) -> dict[str, object]:
    """The `assembly_manifest.json` payload of the delivered `products`, in the table's priority order.

    The declared operations are the ones the pre-selection rule applies to each product's legacy kind in the table's order, the calendar is
    the pre-selection's joint covered-day calendar, `licence` maps each statistic the licence covers, by pooling key, to
    its verdict (`reject` when the licence requires a ruling for it), and `rulings` are the `pool` rulings applied.
    """
    if set(products) != set(table.products):
        raise MergeRuleError(
            f"products {sorted(products)} do not match the table's products {sorted(table.products)}: each product of "
            "the table is delivered once"
        )
    order = sorted(table.products, key=lambda key: table.products[key].priority)
    operations: list[DeclaredOperation] = []
    for key, entry in table.products.items():
        kind = _legacy_product(entry.legacy_product, f"observed_record_assembly.products.{key}")
        operation = _RAIN_OPERATIONS[kind] if kind in _RAIN_OPERATIONS else _WATER_LEVEL_OPERATIONS[kind]
        if operation is not None:
            operations.append(OPERATIONS[operation])
    required = set(cast("list[str]", licence["required_entries"]))
    verdicts: dict[str, str] = {}
    for row in cast("list[Mapping[str, str]]", licence["tests"]):
        key = row["pooling_key"]
        if f"{row['variable']}.{key}" in required:
            verdicts[key] = REJECT
        elif row["verdict"] == TWO_SAMPLE_FAIL_TO_REJECT:
            verdicts[key] = TWO_SAMPLE_FAIL_TO_REJECT
        else:
            verdicts.setdefault(key, UNAVAILABLE)
    declarations: list[ProductDeclaration] = [products[key].declaration for key in order]
    calendar = pd.Series(
        True, index=pd.DatetimeIndex([pd.Timestamp(day) for day in pre_selection.covered_day_calendar]), dtype=bool
    )
    return compose_manifest(
        products=declarations, operations=operations, calendar=calendar, licence=verdicts, rulings=rulings
    )


def write_observed_record(path: str | Path, payload: Mapping[str, object]) -> None:
    """Write `payload`, the result of `compose_observed_record`, as `observed_record.json` at `path`."""
    _write_json(path, payload)


def _merge_variable(
    variable: str,
    entries: Mapping[str, CandidateEntry | SelectedEntry],
    series: Mapping[str, SeriesDocument],
    table: ObservedRecordAssemblyConfiguration,
    merge: Callable[..., MergedEvents],
) -> _MergedVariable:
    """Merge `variable`'s products by priority and gather the series, floor, criterion and combined events of the result."""
    if not entries:
        raise MergeRuleError(f"field 'per_source_event_sets.{variable}' holds no product: a record merges at least one")
    unknown = sorted(set(entries) - set(table.products))
    if unknown or set(series) != set(entries):
        raise MergeRuleError(
            f"the {variable} products of per_source_event_sets.json are {sorted(entries)}, those of pre_selection.json "
            f"are {sorted(series)} and the table's products are {sorted(table.products)}: each product is in all three"
        )
    order = sorted(entries, key=lambda key: table.products[key].priority)
    first = entries[order[0]]
    if any(type(entries[key]) is not type(first) for key in order):
        raise MergeRuleError(
            f"the {variable} products {order} state events in different phases: one variable has one selection method"
        )
    sources: list[PrioritySource] = []
    by_product: dict[str, dict[str, EventEntry]] = {}
    for product in order:
        values = series[product].to_series()
        blocks: list[pd.DataFrame] = []
        summaries: list[dict[str, object]] = []
        by_product[product] = {}
        for event in entries[product].events:
            span = values.loc[event.start : event.end]
            if span.empty:
                raise MergeRuleError(
                    f"event {event.event_id!r} of the {variable} product {product!r} spans {event.start} to {event.end}, "
                    "where the product's series holds no step"
                )
            by_product[product][event.event_id] = event
            blocks.append(
                pd.DataFrame(
                    {
                        EVENT_ID_COLUMN: event.event_id,
                        TIME_COLUMN: span.index,
                        _MERGE_VALUE: span.to_numpy(),
                        SOURCE_COLUMN: product,
                    }
                )
            )
            summaries.append(
                {
                    EVENT_ID_COLUMN: event.event_id,
                    EVENT_START_COLUMN: event.start,
                    SOURCE_COLUMN: product,
                    _SOURCE_EVENT: event.event_id,
                }
            )
        sources.append(
            PrioritySource(
                product,
                pd.DataFrame(summaries, columns=[EVENT_ID_COLUMN, EVENT_START_COLUMN, SOURCE_COLUMN, _SOURCE_EVENT]),
                pd.concat(blocks, ignore_index=True)
                if blocks
                else pd.DataFrame(columns=[EVENT_ID_COLUMN, TIME_COLUMN, _MERGE_VALUE, SOURCE_COLUMN]),
            )
        )
    merged = merge(sources, value_column=_MERGE_VALUE)
    kept = [
        (str(row[SOURCE_COLUMN]), by_product[str(row[SOURCE_COLUMN])][str(row[_SOURCE_EVENT])])
        for _, row in merged.events.iterrows()
    ]
    kept.sort(key=lambda held: (held[1].start, held[1].event_id))

    floor: float | None = None
    criterion: dict[str, object] | None = None
    if isinstance(first, CandidateEntry):
        floors = {cast("CandidateEntry", entries[key]).floor for key in order}
        if len(floors) != 1:
            raise MergeRuleError(
                f"the {variable} products state the candidate floors {sorted(floors)}: one variable has one floor"
            )
        floor = floors.pop()
    else:
        criteria = {
            json.dumps(write_criterion(cast("SelectedEntry", entries[key]).criterion), sort_keys=True) for key in order
        }
        if len(criteria) != 1:
            raise MergeRuleError(
                f"the {variable} products state {len(criteria)} different criteria: one variable has one"
            )
        criterion = write_criterion(cast("SelectedEntry", first).criterion)
    combined = tuple(
        replace(entry, product=product) if entry.product is None else entry
        for product in order
        for entry in (entries[product].combined_events if isinstance(entries[product], SelectedEntry) else ())
    )
    return _MergedVariable(
        events=tuple(kept),
        series=_merged_series(variable, order, series),
        floor=floor,
        criterion=criterion,
        combined=combined,
    )


def _merged_series(variable: str, order: Sequence[str], series: Mapping[str, SeriesDocument]) -> SeriesDocument:
    """The record's series of `variable`: at each step, the value of the highest-priority product that states one."""
    units = {series[key].unit for key in order}
    if len(units) != 1:
        raise MergeRuleError(f"the {variable} products state the units {sorted(units)}: one variable has one unit")
    frames = [series[key].to_series() for key in order]
    grid = pd.date_range(min(f.index[0] for f in frames), max(f.index[-1] for f in frames), freq=RECORD_STEP)
    merged = frames[0].reindex(grid)
    for frame in frames[1:]:
        merged = merged.combine_first(frame.reindex(grid))
    return _series_document(f"{variable} record", merged, units.pop())


def _event_payload(event: EventEntry, *, drop_missing: bool = False) -> dict[str, object]:
    """One event in the `{event, start, end, statistics}` form; `drop_missing` leaves out the statistics it states none of."""
    return {
        "event": event.event_id,
        "start": event.start.isoformat(),
        "end": event.end.isoformat(),
        "statistics": {text: value for text, value in event.statistics.items() if not (drop_missing and value is None)},
    }


def _combined_payload(event: CombinedEventEntry) -> dict[str, object]:
    """One combined event in the document's JSON form, with the product it came from."""
    return {
        "event": event.event_id,
        "type": event.event_type,
        "start": event.start.isoformat(),
        "end": event.end.isoformat(),
        "rain_events": list(event.rain_events),
        "surge_events": list(event.surge_events),
        "rain_statistics": dict(event.rain_statistics),
        "surge_statistics": dict(event.surge_statistics),
        "product": event.product,
    }
