"""Check the synthesized-series statistics and the series-acceptance routes on known inputs.

The statistics are computed from a statistics table whose replay tokens name donors and a forcing dataset whose
series are small enough to read each expected value off by hand. Every expected number below is derived from those
inputs and never from the code under test.
"""

from __future__ import annotations

import dataclasses
import json
import math
from collections import Counter
from collections.abc import Mapping

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from multidriver_swg.generator_validation import series as series_module
from multidriver_swg.generator_validation.inputs import ValidationInputs, read_inputs
from multidriver_swg.generator_validation.record import record_document, validate_record
from multidriver_swg.generator_validation.replication import DESCRIPTIVE
from multidriver_swg.generator_validation.routes import (
    DEFAULT_ROUTES,
    SERIES_ACCEPTANCE_DECISION,
    ResolvedRoute,
    Route,
    RouteSelectionError,
    ValidationRoutes,
    registered_route_names,
    resolve_routes,
)
from multidriver_swg.generator_validation.series import (
    DR6_REASON,
    NO_DONOR_REASON,
    NO_EVENTS_REASON,
    NO_OBSERVED_SERIES_REASON,
    NO_TIDE_OFFSET_REASON,
    SERIES_STATISTICS,
    SeriesError,
    SeriesStatistic,
    SeriesValue,
    align_event_series,
    align_series,
    outside_band_share,
    outside_band_shares,
    rows_for_series,
    series_events,
)
from multidriver_swg.run_configuration.routes import RouteEntry
from tests.generator_validation.fixtures import write_complete_run

HOUR = pd.Timedelta(hours=1)
KEEP_ROUTES = resolve_routes({"tau_statistic": "kendall_tau_b"})


def _hours(count: int, start: int = 0) -> list[pd.Timedelta]:
    return [HOUR * (start + step) for step in range(count)]


def forcing_dataset(series: Mapping[str, Mapping[str, list[float]]]) -> xr.Dataset:
    """Build `{key}__{variable}` series on `time__{key}` dimensions at hourly steps from zero, as the publisher does."""
    data_vars: dict[str, xr.Variable] = {}
    coords: dict[str, pd.TimedeltaIndex] = {}
    for key, variables in series.items():
        dimension = f"time__{key}"
        length = max(len(values) for values in variables.values())
        coords[dimension] = pd.TimedeltaIndex(_hours(length), name=dimension)
        for variable, values in variables.items():
            data_vars[f"{key}__{variable}"] = xr.Variable((dimension,), np.asarray(values, dtype=float))
    return xr.Dataset(data_vars, coords=coords)


def token(
    *,
    unit: Mapping[str, object] | str | None = None,
    offset: float | None = None,
    searches: Mapping[str, object] | None = None,
    accepted: Mapping[str, object] | None = None,
) -> str:
    """Return a replay token's canonical JSON with the donor and tide-offset fields a producer records."""
    body: dict[str, object] = {}
    if unit is not None:
        body["unit"] = unit
    if accepted is not None:
        body["accepted"] = accepted
    if offset is not None:
        body["outcomes"] = {"tide": {"start_offset": offset}}
    document = {
        "token_schema": 1,
        "terminal_kind": "composition",
        "searches": dict(searches or {}),
        "n": 1,
        "E": {},
        "last_composition": None,
        "body": body,
    }
    return json.dumps(document, sort_keys=True, separators=(",", ":"))


# The six assigned rain events and what each token records. Donor A is used by three events, B by one and C by two,
# and `rain_2_2` records no donor at all. One event names two donors, another reads its donors from its searches.
RAIN_TOKENS: dict[str, str] = {
    "rain_0_1": token(unit={"rain": "A", "ntr": "A"}, offset=0.0),
    "rain_0_2": token(unit={"rain": "A", "ntr": "B"}, offset=10.0),
    "rain_1_1": token(unit={"rain": "A", "ntr": "A"}),
    "rain_2_1": token(unit={"rain": "C", "ntr": "C"}, offset=4.0),
    "rain_2_2": token(),
    "rain_3_1": token(searches={"rain": {"donor": "C"}, "ntr": {"donor": "C"}}, offset=6.0),
}

# Rainfall at hourly steps from zero. Each event's aligned series starts at its first positive step.
RAIN_SERIES: dict[str, dict[str, list[float]]] = {
    "rain_0_1": {"rainfall": [0.0, 2.0, 4.0, 0.0]},
    "rain_0_2": {"rainfall": [0.0, 0.0, 6.0, 0.0]},
    "rain_1_1": {"rainfall": [1.0, 1.0, 0.0, 0.0]},
}


@pytest.fixture(scope="module")
def base(tmp_path_factory: pytest.TempPathFactory) -> ValidationInputs:
    return read_inputs(write_complete_run(tmp_path_factory.mktemp("series") / "run"))


def with_synthesis(
    inputs: ValidationInputs,
    tokens: Mapping[str, str] | None = None,
    series: Mapping[str, Mapping[str, list[float]]] | None = None,
) -> ValidationInputs:
    """Return `inputs` with the replay token of each keyed assigned event and the forcing series replaced."""
    frame = inputs.synthesis_statistics.copy()
    frame["replay_token"] = frame["replay_token"].astype(object)
    for position, row in frame.iterrows():
        key = row["emission_identity"]
        if isinstance(key, str) and tokens is not None and key in tokens:
            frame.at[position, "replay_token"] = tokens[key]
    return dataclasses.replace(
        inputs,
        synthesis_statistics=frame,
        synthetic_forcing=inputs.synthetic_forcing if series is None else forcing_dataset(series),
    )


@pytest.fixture(scope="module")
def known(base: ValidationInputs) -> ValidationInputs:
    return with_synthesis(base, RAIN_TOKENS, RAIN_SERIES)


def rows_of(rows: list[dict[str, object]], statistic: str, event_class: str | None = None) -> list[dict[str, object]]:
    return [
        row
        for row in rows
        if row["statistic"] == statistic and (event_class is None or row["event_class"] == event_class)
    ]


def by_cell(rows: list[dict[str, object]]) -> dict[str, dict[str, object]]:
    return {str(row["cell_id"]): row for row in rows}


def bound_routes(settings: Mapping[str, object]) -> ValidationRoutes:
    return resolve_routes(
        {
            "tau_statistic": "kendall_tau_b",
            "series_acceptance": {"route": "configured_bounds", "settings": dict(settings)},
        }
    )


# ---- alignment (`_b7.1_qaqc_simulated_events.py:317-353`) ----


@pytest.mark.equivalence(unit="_b7.1_qaqc_simulated_events.py:317-353", system="generator-validation")
def test_rainfall_is_aligned_from_its_first_to_its_last_rain_and_surge_tide_and_level_at_the_surge_peak() -> None:
    """Rainfall starts at its first positive step; surge, tide and level lie on the event's own surge peak.

    Killed by: aligning the tide on its own maximum, keeping the dry steps around the rain, leaving a missing
    step inside the rain as missing, or letting the raw-surge name shadow the separated one.
    """
    forcing = forcing_dataset(
        {
            "k1": {"rainfall": [0.0, 0.0, 2.0, math.nan, 3.0, 0.0, 0.0]},
            # The tide's own maximum is at step 0; the surge peak is at step 2 and fixes the alignment of both.
            "k2": {
                "separated_ntr": [0.1, 0.5, 0.9, 0.4, 0.2],
                "raw_ntr": [9.0, 0.0, 0.0, 0.0, 0.0],
                "predicted_tide": [5.0, 1.0, 2.0, 3.0, 4.0],
                "storm_tide": [1.0, 2.0, 3.0, 4.0, 5.0],
            },
            # No surge published: the tide keeps its own first step as zero.
            "k3": {"tide": [7.0, 8.0, 9.0]},
        }
    )
    rain = align_event_series(forcing, "k1", "rainfall")
    assert rain is not None
    assert list(rain.index) == _hours(3)
    assert rain.tolist() == [2.0, 0.0, 3.0]

    peak_aligned = [HOUR * step for step in (-2, -1, 0, 1, 2)]
    surge = align_event_series(forcing, "k2", "surge")
    assert surge is not None
    assert list(surge.index) == peak_aligned
    assert surge.tolist() == [0.1, 0.5, 0.9, 0.4, 0.2]
    tide = align_event_series(forcing, "k2", "tide")
    assert tide is not None
    assert list(tide.index) == peak_aligned
    assert tide.tolist() == [5.0, 1.0, 2.0, 3.0, 4.0]
    level = align_event_series(forcing, "k2", "waterlevel")
    assert level is not None
    assert level.loc[pd.Timedelta(0)] == 3.0

    fallback = align_event_series(forcing, "k3", "tide")
    assert fallback is not None
    assert list(fallback.index) == _hours(3)
    assert align_event_series(forcing, "k3", "surge") is None
    assert align_event_series(forcing, "absent", "rainfall") is None


def test_the_aligned_table_holds_one_column_per_published_event_on_the_union_of_their_steps() -> None:
    """A key that publishes no such series has no column, and the index is the sorted union of the aligned steps."""
    forcing = forcing_dataset(RAIN_SERIES | {"surge_only": {"separated_ntr": [0.0, 1.0]}})
    table = align_series(forcing, ["rain_0_1", "rain_0_2", "surge_only", "rain_1_1"], "rainfall")
    assert list(table.columns) == ["rain_0_1", "rain_0_2", "rain_1_1"]
    assert list(table.index) == _hours(2)
    assert math.isnan(table.loc[HOUR, "rain_0_2"])  # rain_0_2 has one wet step only
    assert align_series(forcing, ["surge_only"], "rainfall").empty
    with pytest.raises(SeriesError, match="series 'sea'"):
        align_series(forcing, ["rain_0_1"], "sea")


# ---- events and donors read from the replay token ----


def test_assigned_events_carry_their_donors_and_tide_offset_from_every_token_shape(known: ValidationInputs) -> None:
    """Donors and offset come from the unit, the accepted donors or the searches, and only assigned rows count.

    Killed by: counting a donor named under both drivers twice, ignoring the searches of a split token, or taking
    the offset from anything but the recorded tide outcome.
    """
    events = {event.slot_key: event for event in series_events(known)}
    assert events["rain_0_1"].donors == ("A",)
    assert events["rain_0_1"].tide_offset == 0.0
    assert events["rain_0_2"].donors == ("A", "B")
    assert events["rain_1_1"].tide_offset is None
    assert events["rain_2_2"].donors == ()
    assert events["rain_3_1"].donors == ("C",)
    assert events["rain_3_1"].tide_offset == 6.0
    assert {event.event_class for event in events.values()} == {"rain", "surge", "compound"}
    assert len(events) == len(known.simulated_labels)


def test_the_accepted_donor_of_an_archive_token_is_read_and_a_rejected_row_names_no_donor(
    base: ValidationInputs,
) -> None:
    """An archive token names its donors under `accepted`; a rejected candidate's token adds no donor to any event."""
    archived = token(accepted={"rain": {"donor": 11, "index": 1}, "ntr": {"donor": 12, "index": 2}})
    frame = base.synthesis_statistics.copy()
    frame["replay_token"] = frame["replay_token"].astype(object)
    rejected = frame["candidate_outcome"] != "assigned"
    assert rejected.any()
    frame.loc[rejected, "replay_token"] = token(unit={"rain": "Z", "ntr": "Z"})
    first = frame.index[frame["emission_identity"] == "rain_0_1"][0]
    frame.at[first, "replay_token"] = archived
    events = {event.slot_key: event for event in series_events(dataclasses.replace(base, synthesis_statistics=frame))}
    assert events["rain_0_1"].donors == ("11", "12")
    assert all("Z" not in event.donors for event in events.values())


def test_a_malformed_table_label_or_token_is_refused_naming_the_event(base: ValidationInputs) -> None:
    """A repeated assigned key, a missing class label and a token that is not a JSON object each refuse the run."""
    frame = base.synthesis_statistics.copy()
    frame["replay_token"] = frame["replay_token"].astype(object)
    assigned = frame.index[frame["candidate_outcome"] == "assigned"]
    repeated = frame.copy()
    repeated.at[assigned[1], "emission_identity"] = repeated.at[assigned[0], "emission_identity"]
    with pytest.raises(SeriesError, match="repeats assigned emission_identity"):
        series_events(dataclasses.replace(base, synthesis_statistics=repeated))
    labels = {key: value for key, value in base.simulated_labels.items() if key != "rain_0_1"}
    with pytest.raises(SeriesError, match="rain_0_1"):
        series_events(dataclasses.replace(base, simulated_labels=labels))
    for text in ("{not json", "[1, 2]", 5):
        garbled = frame.copy()
        garbled["replay_token"] = garbled["replay_token"].astype(object)
        garbled.at[assigned[0], "replay_token"] = text
        with pytest.raises(SeriesError, match="replay token"):
            series_events(dataclasses.replace(base, synthesis_statistics=garbled))
    with pytest.raises(SeriesError, match="column"):
        series_events(dataclasses.replace(base, synthesis_statistics=frame.drop(columns=["emission_identity"])))


# ---- donor reuse ----


def test_donor_reuse_counts_distinct_donors_and_the_largest_share_per_event_class(known: ValidationInputs) -> None:
    """On six rain events with donors A (3), B (1) and C (2): counts 3/1/2, three distinct donors, share 3/6.

    Killed by: counting an event once per driver, a distinct count that ignores a donor named only under the NTR
    driver, a share over events with a donor instead of all assigned events, or a non-descriptive row.
    """
    cells = by_cell(rows_for_series(known))
    reuse = {donor: cells[f"synthesized_series:rain:donor_reuse_count:donor={donor}"] for donor in "ABC"}
    assert {donor: row["value"] for donor, row in reuse.items()} == {"A": 3.0, "B": 1.0, "C": 2.0}
    assert reuse["A"]["counts"] == {"assigned_events": 6, "donor_events": 3}
    assert reuse["A"]["unit"] == "events"
    distinct = cells["synthesized_series:rain:distinct_donor_count"]
    assert distinct["value"] == 3.0
    observed_rain = sum(1 for event in known.observed_events if event.event_class == "rain")
    assert distinct["counts"] == {"assigned_events": 6, "observed_events_with_rain_or_surge": observed_rain}
    assert distinct["unit"] == "donors"
    share = cells["synthesized_series:rain:largest_donor_share"]
    assert share["value"] == pytest.approx(3 / 6)
    assert share["counts"] == {"assigned_events": 6, "largest_donor_count": 3}
    for row in (*reuse.values(), distinct, share):
        assert row["status"] == "computed"
        assert row["reuse_qualification"] == DESCRIPTIVE
        assert row["comparison_kind"] == "synthesized_series"
        assert row["method_identity"] == {"side": "current", "divergences": []}


def test_a_class_with_no_donor_is_not_computed_with_a_reason_and_no_value(known: ValidationInputs) -> None:
    """Surge and compound events in the fixture record no donor: each statistic is a null row with a stated reason."""
    rows = rows_for_series(known)
    for event_class in ("surge", "compound"):
        for name in ("donor_reuse_count", "distinct_donor_count", "largest_donor_share"):
            (row,) = rows_of(rows, name, event_class)
            assert row["status"] == "not computed"
            assert row["value"] is None
            assert row["reason"] == NO_DONOR_REASON


def test_a_class_with_no_assigned_event_is_not_computed_with_the_no_event_reason(base: ValidationInputs) -> None:
    """With every surge event unassigned, its distinct-donor and share rows say there is no assigned event."""
    frame = base.synthesis_statistics.copy()
    surge = frame["emission_identity"].astype(str).str.startswith("surge_")
    frame.loc[surge, "candidate_outcome"] = "rejected"
    stripped = dataclasses.replace(
        base,
        synthesis_statistics=frame,
        simulated_labels={key: value for key, value in base.simulated_labels.items() if value != "surge"},
    )
    rows = rows_for_series(stripped)
    for name in ("distinct_donor_count", "largest_donor_share"):
        (row,) = rows_of(rows, name, "surge")
        assert row["status"] == "not computed"
        assert row["reason"] == NO_EVENTS_REASON
        assert row["counts"]["assigned_events"] == 0


# ---- the applied rescaling quantiles and the tide time shift ----


def test_rescaling_factor_and_ntr_offset_quantiles_are_not_computed_with_the_stated_reason(
    known: ValidationInputs,
) -> None:
    """Both rows are null with the design's reason for every class and donor and each of the three quantiles."""
    assert DR6_REASON == "timeseries-synthesis does not publish the applied value"
    rows = rows_for_series(known)
    events = series_events(known)
    donors = {
        event_class: {donor for event in events if event.event_class == event_class for donor in event.donors}
        for event_class in known.classes
    }
    assert donors["rain"] == {"A", "B", "C"}
    for name in ("rain_rescaling_factor_quantile", "ntr_offset_quantile"):
        produced = rows_of(rows, name)
        # Three quantile rows per donor, or per class when it has no donor.
        assert len(produced) == sum(max(len(found), 1) * 3 for found in donors.values())
        for row in produced:
            assert row["status"] == "not computed"
            assert row["value"] is None
            assert row["reason"] == DR6_REASON
            assert row["reuse_qualification"] == DESCRIPTIVE
        assert {str(row["cell_id"]).rsplit("quantile=", 1)[-1] for row in produced} == {"0.05", "0.50", "0.95"}


def test_tide_time_shift_quantiles_are_read_from_the_replay_token_per_donor(known: ValidationInputs) -> None:
    """Donor A has offsets 0 and 10 h (one event records none), B has 10, C has 4 and 6, linear quantiles.

    Killed by: a quantile over events with no offset, an offset taken from the wrong event, a unit other than hours,
    or a donor with no recorded offset publishing a number.
    """
    cells = by_cell(rows_for_series(known))
    prefix = "synthesized_series:rain:tide_time_shift_quantile:donor="
    expected = {"A": [0.5, 5.0, 9.5], "B": [10.0, 10.0, 10.0], "C": [4.1, 5.0, 5.9]}
    for donor, values in expected.items():
        for level, value in zip(("0.05", "0.50", "0.95"), values, strict=True):
            row = cells[f"{prefix}{donor}:quantile={level}"]
            assert row["status"] == "computed"
            assert row["value"] == pytest.approx(value)
            assert row["unit"] == "h"
    assert cells[f"{prefix}A:quantile=0.50"]["counts"] == {"assigned_events": 3, "offsets": 2}
    # No offset recorded for any event of donor B: not computed, never zero.
    unrecorded = with_synthesis(known, {"rain_0_2": token(unit={"rain": "B", "ntr": "B"})})
    row = by_cell(rows_for_series(unrecorded))[f"{prefix}B:quantile=0.50"]
    assert row["status"] == "not computed"
    assert row["value"] is None
    assert row["reason"] == NO_TIDE_OFFSET_REASON
    assert row["counts"]["offsets"] == 0


# ---- envelopes ----


def test_envelope_quantiles_are_taken_across_the_donor_s_aligned_events_at_each_step(known: ValidationInputs) -> None:
    """Donor A's aligned rain columns are [2, 4], [6] and [1, 1]: missing steps count as zero.

    Killed by: dropping instead of zero-filling a missing step, quantiles over steps instead of events, a donor's
    envelope that includes another donor's events, or a wrong step stamp in the cell identifier.
    """
    cells = by_cell(rows_for_series(known))
    prefix = "synthesized_series:rain:envelope_quantile:donor=A:series=rainfall:"
    # Step 0 holds [2, 6, 1] and step 1 holds [4, 0, 1] (the single-step event is zero there).
    expected = {
        ("0.05", "0h"): np.quantile([2.0, 6.0, 1.0], 0.05),
        ("0.50", "0h"): 2.0,
        ("0.95", "0h"): np.quantile([2.0, 6.0, 1.0], 0.95),
        ("0.05", "1h"): np.quantile([4.0, 0.0, 1.0], 0.05),
        ("0.50", "1h"): 1.0,
        ("0.95", "1h"): np.quantile([4.0, 0.0, 1.0], 0.95),
    }
    for (level, step), value in expected.items():
        row = cells[f"{prefix}quantile={level}:step={step}"]
        assert row["status"] == "computed"
        assert row["value"] == pytest.approx(float(value))
        assert row["unit"] == "mm/h"
        assert row["counts"] == {"donor_events": 3, "time_steps": 2}
    single = cells["synthesized_series:rain:envelope_quantile:donor=B:series=rainfall:quantile=0.95:step=0h"]
    assert single["value"] == pytest.approx(6.0)
    assert single["counts"] == {"donor_events": 1, "time_steps": 1}
    envelope_rows = rows_of(list(cells.values()), "envelope_quantile", "rain")
    assert Counter(str(row["status"]) for row in envelope_rows) == {"computed": len(envelope_rows)}


def test_outside_band_share_counts_compared_steps_outside_the_outer_band() -> None:
    """Three events at 1, 2 and 3 give the band [1, 3] at the extreme levels: 0.5 and 3.5 lie outside.

    Killed by: a closed band treated as open, a step the observed series does not hold counted as compared, a
    missing observed value counted as outside, and a share over all envelope steps.
    """
    index = pd.TimedeltaIndex(_hours(3), name="elapsed")
    envelope = pd.DataFrame({"a": [1.0, 1.0, 1.0], "b": [2.0, 2.0, 2.0], "c": [3.0, 3.0, 3.0]}, index=index)
    observed = pd.Series([0.5, 2.0, 3.5], index=index)
    assert outside_band_share(observed, envelope, lower_level=0.0, upper_level=1.0) == pytest.approx(2 / 3)
    edges = pd.Series([1.0, 3.0, 3.0], index=index)
    assert outside_band_share(edges, envelope, lower_level=0.0, upper_level=1.0) == 0.0
    missing = pd.Series([0.5, math.nan, 3.5], index=index)
    assert outside_band_share(missing, envelope, lower_level=0.0, upper_level=1.0) == 1.0
    short = pd.Series([0.5, 2.0], index=index[:2])
    assert outside_band_share(short, envelope, lower_level=0.0, upper_level=1.0) == pytest.approx(1 / 2)
    elsewhere = pd.Series([1.0], index=pd.TimedeltaIndex([HOUR * 7], name="elapsed"))
    assert outside_band_share(elsewhere, envelope) is None
    # The default band is the 5th to 95th percentile across events: 1.1 to 2.9 here.
    assert outside_band_share(pd.Series([1.05, 2.95, 2.0], index=index), envelope) == pytest.approx(2 / 3)
    with pytest.raises(SeriesError):
        outside_band_share(observed, envelope, lower_level=0.9, upper_level=0.1)


def test_the_contributor_publishes_the_outside_band_share_not_computed_until_an_observed_series_is_given(
    known: ValidationInputs,
) -> None:
    """The rule reads no observed event series, so the row says so; a supplied series computes the same row."""
    rows = rows_of(rows_for_series(known), "outside_band_share", "rain")
    assert rows
    assert all(row["status"] == "not computed" and row["reason"] == NO_OBSERVED_SERIES_REASON for row in rows)
    assert all(row["unit"] == "share" for row in rows)
    index = pd.TimedeltaIndex(_hours(2), name="elapsed")
    observed = {("rain", "A", "rainfall"): pd.Series([100.0, 1.0], index=index)}
    values = outside_band_shares(known, observed)
    (donor_a,) = [value for value in values if value.donor == "A" and value.series == "rainfall"]
    assert donor_a.status == "computed"
    # Step 0 holds [2, 6, 1] with outer band 1.1 to 5.6 and 100 is outside; step 1 holds [4, 0, 1], 1.0 is inside.
    assert donor_a.value == pytest.approx(1 / 2)
    assert dict(donor_a.counts) == {"donor_events": 3, "time_steps": 2}
    others = [value for value in values if value.donor == "B" and value.series == "rainfall"]
    assert [value.status for value in others] == ["not computed"]


# ---- the series-acceptance registry and its routes ----


def test_the_series_acceptance_registry_lists_no_bound_first_and_resolves_it_by_default() -> None:
    """`no_bound` is the named default and `configured_bounds` needs a setting, so the default alone resolves."""
    assert registered_route_names("series_acceptance") == ("no_bound", "configured_bounds")
    assert resolve_routes({"tau_statistic": "kendall_tau_b"}).series_acceptance.name == "no_bound"
    assert DEFAULT_ROUTES.series_acceptance.name == "no_bound"
    assert DEFAULT_ROUTES.series_acceptance.route.decision == SERIES_ACCEPTANCE_DECISION
    with pytest.raises(RouteSelectionError, match="series-acceptance"):
        resolve_routes({"tau_statistic": "kendall_tau_b", "series_acceptance": "configured_bounds"})


def test_no_bound_adds_no_field_and_configured_bounds_adds_bound_fields_to_computed_bounded_rows_only(
    known: ValidationInputs,
) -> None:
    """Bounds on donor reuse and the tide shift: computed bounded rows gain two fields, no other row changes.

    Killed by: a bound applied to a not-computed row, to an unbounded statistic, an exclusive bound edge, or any
    field added under `no_bound`.
    """
    default_rows = rows_for_series(known, KEEP_ROUTES)
    assert default_rows == rows_for_series(known)
    assert all("bound" not in row and "outside_bound" not in row for row in default_rows)
    routes = bound_routes(
        {
            "donor_reuse_count": {"lower": 1, "upper": 2},
            "rain_rescaling_factor_quantile": [0.5, 1.5],
            "tide_time_shift_quantile": [0.0, 5.0],
        }
    )
    bounded = rows_for_series(known, routes)
    assert len(bounded) == len(default_rows)
    cells = by_cell(bounded)
    reuse = {donor: cells[f"synthesized_series:rain:donor_reuse_count:donor={donor}"] for donor in "ABC"}
    assert {donor: row["outside_bound"] for donor, row in reuse.items()} == {"A": True, "B": False, "C": False}
    assert reuse["A"]["bound"] == [1.0, 2.0]
    tide = cells["synthesized_series:rain:tide_time_shift_quantile:donor=A:quantile=0.95"]
    assert tide["value"] == pytest.approx(9.5)
    assert tide["outside_bound"] is True
    inside = cells["synthesized_series:rain:tide_time_shift_quantile:donor=A:quantile=0.50"]
    assert inside["value"] == 5.0
    assert inside["outside_bound"] is False  # the bound's own edge is inside
    for original, row in zip(default_rows, bounded, strict=True):
        gains_bound = row["status"] == "computed" and row["statistic"] in (
            "donor_reuse_count",
            "tide_time_shift_quantile",
        )
        if gains_bound:
            assert set(row) - set(original) == {"bound", "outside_bound"}
        else:
            assert row == original


@pytest.mark.parametrize(
    "settings",
    [
        {},
        {"not_a_statistic": [0, 1]},
        {"donor_reuse_count": [2, 1]},
        {"donor_reuse_count": [0]},
        {"donor_reuse_count": {"lower": 0}},
        {"donor_reuse_count": {"lower": 0, "upper": 1, "middle": 0}},
        {"donor_reuse_count": [True, 1]},
        {"donor_reuse_count": [0, math.inf]},
        {"donor_reuse_count": [math.nan, 1]},
        {"donor_reuse_count": "0,1"},
    ],
)
def test_configured_bounds_refuses_an_incomplete_unregistered_or_unordered_bound(settings: dict[str, object]) -> None:
    """Each malformed setting is refused by the one resolver, naming the decision, before any row is built."""
    with pytest.raises(RouteSelectionError, match="series-acceptance"):
        bound_routes(settings)


def test_no_bound_declares_no_setting() -> None:
    with pytest.raises(RouteSelectionError, match="series-acceptance"):
        resolve_routes(
            {"tau_statistic": "kendall_tau_b", "series_acceptance": {"route": "no_bound", "settings": {"x": 1}}}
        )


def test_a_further_route_and_a_further_statistic_register_without_changing_existing_rows(
    known: ValidationInputs, monkeypatch: pytest.MonkeyPatch
) -> None:
    """one more acceptance route and one more series statistic are entries, and existing rows are unchanged.

    Killed by: a statistic seam that rewrites another statistic's rows, a route that can overwrite a row field,
    or a route whose output is not a mapping being accepted.
    """
    baseline = rows_for_series(known)

    def flag_all(row: Mapping[str, object], settings: Mapping[str, object]) -> dict[str, object]:
        return {"flagged": row["status"] == "computed"}

    entry = RouteEntry(SERIES_ACCEPTANCE_DECISION, "flag_all", flag_all)
    routes = dataclasses.replace(DEFAULT_ROUTES, series_acceptance=ResolvedRoute(Route(entry, interface=flag_all)))
    flagged = rows_for_series(known, routes)
    assert [{k: v for k, v in row.items() if k != "flagged"} for row in flagged] == baseline
    assert all(isinstance(row["flagged"], bool) for row in flagged)

    def overwrite(row: Mapping[str, object], settings: Mapping[str, object]) -> dict[str, object]:
        return {"value": 1.0}

    def not_a_mapping(row: Mapping[str, object], settings: Mapping[str, object]) -> object:
        return [("flagged", True)]

    for bad in (overwrite, not_a_mapping):
        broken = ResolvedRoute(Route(RouteEntry(SERIES_ACCEPTANCE_DECISION, "bad", bad), interface=bad))
        with pytest.raises(SeriesError, match="series-acceptance route"):
            rows_for_series(known, dataclasses.replace(DEFAULT_ROUTES, series_acceptance=broken))

    def event_total(inputs: ValidationInputs) -> list[SeriesValue]:
        return [SeriesValue("rain", None, "computed", float(len(series_events(inputs))), {"assigned_events": 1})]

    extra = SeriesStatistic("assigned_total", "events", event_total, "every assigned simulated event")
    monkeypatch.setattr(series_module, "SERIES_STATISTICS", {**SERIES_STATISTICS, "assigned_total": extra})
    extended = rows_for_series(known)
    assert [row for row in extended if row["statistic"] != "assigned_total"] == baseline
    (added,) = rows_of(extended, "assigned_total")
    assert added["value"] == float(len(series_events(known)))
    assert added["cell_id"] == "synthesized_series:rain:assigned_total"
    # The new name is boundable by configuration the moment it is registered.
    bounded = rows_for_series(known, bound_routes({"assigned_total": [0, 1]}))
    (added_bounded,) = rows_of(bounded, "assigned_total")
    assert added_bounded["outside_bound"] is True


def test_a_routes_record_without_a_series_selection_and_a_non_inputs_value_are_refused(
    known: ValidationInputs,
) -> None:
    with pytest.raises(SeriesError, match="series_acceptance"):
        rows_for_series(known, object())
    with pytest.raises(SeriesError, match="ValidationInputs"):
        rows_for_series("not inputs")  # type: ignore[arg-type]


# ---- the record ----


def test_every_registered_statistic_has_a_row_for_every_published_class_on_the_complete_run(
    base: ValidationInputs,
) -> None:
    """The series cells: the statistics and published classes determine the cells, whatever the donors."""
    rows = rows_for_series(base)
    assert base.classes
    for name in SERIES_STATISTICS:
        produced = {str(row["event_class"]) for row in rows_of(rows, name)}
        assert produced == set(base.classes), name
    assert {row["unit"] for row in rows_of(rows, "tide_time_shift_quantile")} == {"h"}
    assert rows == rows_for_series(base)


def test_default_series_rows_write_through_the_record_schema(known: ValidationInputs) -> None:
    """The record validates with the descriptive series rows beside no test row."""
    validate_record(record_document(rows_for_series(known)))


def test_configured_bounds_rows_also_validate_against_the_record_schema(known: ValidationInputs) -> None:
    """A selected bound adds `bound` and `outside_bound`, and the one writer must admit the rows it adds.

    Killed by: a record schema that refuses the two fields a registered route is documented to add, which would
    make the supported `configured_bounds` route unusable as soon as the series contributor is registered.
    """
    rows = rows_for_series(known, bound_routes({"donor_reuse_count": [0, 2]}))
    assert any("bound" in row for row in rows)
    validate_record(record_document(rows))


def test_a_routes_record_built_without_a_series_selection_carries_the_named_default() -> None:
    routes = ValidationRoutes(
        tau_statistic=DEFAULT_ROUTES.tau_statistic,
        tau_report=DEFAULT_ROUTES.tau_report,
        two_sample_battery=DEFAULT_ROUTES.two_sample_battery,
    )
    assert routes.series_acceptance.name == "no_bound"
    assert routes.series_acceptance.route is DEFAULT_ROUTES.series_acceptance.route
