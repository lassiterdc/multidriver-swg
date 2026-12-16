"""The new side of the legacy units that boundary-condition-output registers, called by the equivalence tests.

Each function below is the registered callable of one unit: `callable(part, inputs)`, where `inputs` holds the fixtures
the unit's lift reads. The units are the two cells that close `_b7_generate_time_series_from_event_stats.py`: the
read-back cell, whose parts are the gathered statistics tables and the gathered series, and the join cell, whose parts
are the combined table and the combined series written in metres. Each callable returns the value the part names, from
the pre-refactor methods of `multidriver_swg.boundary_condition_output.output_sisters`, fed the fixtures reshaped by the
test-side adapter under `tests/correspondence/adapters/`.
"""

from __future__ import annotations

from multidriver_swg.boundary_condition_output.output_sisters import (
    combine_series,
    combine_summaries,
    gather_series,
    gather_summaries,
    read_back_in_order,
)
from tests.correspondence.adapters.boundary_condition_output import series_by_event_type, tables_by_event_type
from tests.correspondence.binding import registers

LST_SUMMARIES = "lst_summaries"
LST_DS_TSERIES = "lst_ds_tseries"
WRITTEN_SUMMARIES = "written_summaries"
WRITTEN_TIME_SERIES = "written_time_series"


@registers(unit="_b7_generate_time_series_from_event_stats.py:891-914")
def read_back_cell(part, inputs):
    """The read-back cell's gathered statistics tables (`lst_summaries`) or gathered series (`lst_ds_tseries`)."""
    lst_summaries, lst_ds_tseries = read_back_in_order(tables_by_event_type(inputs), series_by_event_type(inputs))
    if part == LST_SUMMARIES:
        return gather_summaries(lst_summaries)
    if part == LST_DS_TSERIES:
        return gather_series(lst_ds_tseries)
    raise ValueError(f"the read-back cell has no part {part!r}")


@registers(unit="_b7_generate_time_series_from_event_stats.py:915-969")
def join_cell(part, inputs):
    """The join cell's combined table (`written_summaries`) or combined series (`written_time_series`), in metres."""
    if part == WRITTEN_SUMMARIES:
        return combine_summaries(list(tables_by_event_type(inputs).values()))
    if part == WRITTEN_TIME_SERIES:
        return combine_series(list(series_by_event_type(inputs).values()))
    raise ValueError(f"the join cell has no part {part!r}")
