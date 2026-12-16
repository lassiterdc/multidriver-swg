"""The test-side adapter of boundary-condition-output: it reshapes the lifts' fixtures into the layout the sisters take.

The equivalence lifts of the read-back and join cells hand the registered callable the fixtures they read, one statistics
table and one series per event type, each in the layout the legacy cells wrote (a table indexed by `event_type`, `year`
and `event_id`, a series over the same dimensions). The pre-refactor sisters of `src/` take them keyed by event type, so
the reshape from the fixtures to that form lives here and never in `src/`: no output path of the package writes or
reads a legacy structure.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Mapping

    import pandas as pd
    import xarray as xr

EVENT_TYPES = ("rain", "surge", "compound")  # the event types the fixtures hold, in the order the lifts list them


def tables_by_event_type(inputs: Mapping[str, object]) -> dict[str, pd.DataFrame]:
    """Each event type's statistics table, copied from the fixtures, keyed by event type."""
    return {key: inputs[f"summaries_{key}"].copy() for key in EVENT_TYPES}


def series_by_event_type(inputs: Mapping[str, object]) -> dict[str, xr.Dataset]:
    """Each event type's series, copied from the fixtures, keyed by event type."""
    return {key: inputs[f"series_{key}"].copy() for key in EVENT_TYPES}
