"""The test-side adapter of boundary-condition-output: it reshapes the lifts' fixtures into the layout the sisters take.

The equivalence lifts of the read-back and join cells hand the registered callable the fixtures they read, one statistics
table and one series per event type, each in the layout the legacy cells wrote (a table indexed by `event_type`, `year`
and `event_id`, a series over the same dimensions). The pre-refactor sisters of `src/` take them keyed by event type, so
the reshape from the fixtures to that form lives here and never in `src/`: no output path of the package writes or
reads a legacy structure.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from multidriver_swg.boundary_condition_output.output_sisters import LEGACY_EVENT_TYPE
from multidriver_swg.combined_event_identification.pairing import EventType

if TYPE_CHECKING:
    from collections.abc import Mapping

    import pandas as pd
    import xarray as xr

# The fixtures are named by the current event word, in the order the lifts list them; the tables they hold carry the
# legacy event-type labels the legacy cells read (DQ-1).
EVENT_TYPES = tuple(member.value for member in EventType)


def tables_by_event_type(inputs: Mapping[str, object]) -> dict[str, pd.DataFrame]:
    """Each event type's statistics table, copied from the fixtures, keyed by the legacy event-type name the cell reads."""
    return {LEGACY_EVENT_TYPE.get(key, key): inputs[f"summaries_{key}"].copy() for key in EVENT_TYPES}


def series_by_event_type(inputs: Mapping[str, object]) -> dict[str, xr.Dataset]:
    """Each event type's series, copied from the fixtures, keyed by the legacy event-type name the cell reads."""
    return {LEGACY_EVENT_TYPE.get(key, key): inputs[f"series_{key}"].copy() for key in EVENT_TYPES}
