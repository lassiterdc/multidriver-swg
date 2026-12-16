"""The event statistics of the timeseries-synthesis system: the two numbers a published event series is reconciled against.

`boundary-condition-output` compares the statistics table of a publication with a recomputation from the event series
it stores, and these are the recomputation functions it calls. Each is the definition the legacy statistics cell
computes the table's own column with, so a series and its table row agree when the series is the one the row describes.

- `event_rain_depth` is the `precip_depth_mm` column. The legacy cell (`_old_code_to_refactor/_utils.py:1862-1868`,
  ported at `combined_event_identification/pairing.py` where `tot_precip` is computed) multiplies the event's intensity
  series by its step in hours and sums it; the sum skips missing steps, and an event holding no step at all has no depth.
- `event_peak_surge` is the `surge_peak_ft` column. The same cell (`_old_code_to_refactor/_utils.py:1879-1881`) takes the
  maximum of the event's surge series, which skips missing steps, and an event holding no step has no peak.

Not established: that the series is one event's series, that its step is uniform, or that its units are the table's; the
caller passes the step it recomputes under and compares in one unit.
"""

from __future__ import annotations

import math

import pandas as pd

__all__ = ["event_peak_surge", "event_rain_depth"]


def event_rain_depth(series: pd.Series, step_hours: float) -> float:
    """The depth of one event: the sum of its intensity times the step in hours, over the steps that are not missing.

    Returns NaN for a series with no steps, as the legacy cell leaves the event's depth when its rain subset is empty.
    """
    if len(series) == 0:
        return math.nan
    return float((series * step_hours).sum())


def event_peak_surge(series: pd.Series) -> float:
    """The peak surge of one event: the maximum of its surge series over the steps that are not missing.

    Returns NaN for a series with no steps or only missing steps, as the legacy cell's `Series.max()` does.
    """
    if len(series) == 0:
        return math.nan
    return float(series.max())
