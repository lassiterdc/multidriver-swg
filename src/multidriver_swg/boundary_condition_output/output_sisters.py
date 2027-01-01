"""The pre-refactor methods side of the two legacy cells that read back and join the simulated events' outputs.

The legacy script `_b7_generate_time_series_from_event_stats.py` closes with two cells. The read-back cell (lines
891-914) reads each event type's simulated statistics table and series and gathers them, one entry per event type. The
join cell (lines 915-969) joins the gathered tables and series, converts every surge, tide and water-level value from
feet to metres, and writes them. This module is what those two cells compute, as functions of in-memory tables and
series: the files they read and write are not part of the method, and nothing here writes a legacy structure.

Two checks of the legacy cells are deliberately not reproduced on this side or on any route, and are recorded in
`divergence_ledger.toml` as legacy defects the new code corrects: the integer comparison of the simulated yearly counts
with the length of each table and series (line 909), and the reconciliation of each event's rain depth and peak surge
in the series with the table, which prints a message and continues (lines 957 and 969). The conversion is the
`pre_refactor` side of the `boundary_condition_output.feet_to_metres` pair, so a legacy-route publication and this
side convert alike.

Not established: that the join of tables and series a caller hands in is the legacy layout; this module returns what
the legacy cells' operations return for the tables and series they are given, and the callers (the equivalence
registration under `tests/`) are what reshape fixtures into that layout.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import pandas as pd
import xarray as xr

from multidriver_swg.boundary_condition_output.units import feet_to_metres_pre_refactor
from multidriver_swg.combined_event_identification.pairing import EventType

if TYPE_CHECKING:
    from collections.abc import Mapping

# The join cell forces its event-type order on tables that carry the legacy event-type names; the combined event's
# legacy name is the one the fixtures and the legacy join cell hold (DQ-1).
LEGACY_EVENT_TYPE = {EventType.COMBINED.value: "compound"}
EVENT_TYPE_ORDER = [LEGACY_EVENT_TYPE.get(member.value, member.value) for member in EventType]
# The legacy suffix of a source-unit column or variable, and the suffix it is renamed to once converted.
FEET_SUFFIX = "_ft"
METRES_SUFFIX = "_m"
# The series variables the join cell renames and converts.
SERIES_VARIABLES = ("waterlevel_ft", "surge_ft", "tide_ft")


def read_back_in_order(
    summaries: Mapping[str, pd.DataFrame], series: Mapping[str, xr.Dataset]
) -> tuple[list[pd.DataFrame], list[xr.Dataset]]:
    """The read-back cell's two lists: each event type's statistics table and series, in the order `summaries` gives.

    The legacy cell appended one table and one series per event type to two lists, after its count check, which is not
    reproduced. `series` must hold the same event types as `summaries`.
    """
    return [summaries[key] for key in summaries], [series[key] for key in summaries]


def gather_summaries(lst_summaries: list[pd.DataFrame]) -> pd.DataFrame:
    """The statistics tables of every event type joined into one frame, as the read-back cell's list is joined."""
    return pd.concat(lst_summaries)


def gather_series(lst_ds_tseries: list[xr.Dataset]) -> xr.Dataset:
    """The series of every event type joined along the `event_type` dimension."""
    return xr.concat(lst_ds_tseries, dim="event_type")


def combine_summaries(lst_summaries: list[pd.DataFrame]) -> pd.DataFrame:
    """The join cell's combined statistics table: sorted, in the event-type order, every `_ft` column renamed `_m` and converted."""
    combined = pd.concat(lst_summaries).sort_index().loc[pd.IndexSlice[EVENT_TYPE_ORDER, :, :], :]
    for column in [column for column in combined.columns if FEET_SUFFIX in column]:
        renamed = column.replace(FEET_SUFFIX, METRES_SUFFIX)
        combined = combined.rename(columns={column: renamed})
        combined[renamed] = feet_to_metres_pre_refactor(combined[renamed])
    return combined


def combine_series(lst_ds_tseries: list[xr.Dataset]) -> xr.Dataset:
    """The join cell's combined series: joined along `event_type`, water level, surge and tide renamed `_m` and converted."""
    combined = xr.concat(lst_ds_tseries, dim="event_type")
    combined = combined.rename({name: name.replace(FEET_SUFFIX, METRES_SUFFIX) for name in SERIES_VARIABLES})
    for name in SERIES_VARIABLES:
        metres = name.replace(FEET_SUFFIX, METRES_SUFFIX)
        combined[metres] = feet_to_metres_pre_refactor(combined[metres])
    return combined
