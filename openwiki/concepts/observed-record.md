---
type: concept
title: Observed inputs, coverage, and time alignment
description: How delivered rainfall and water-level inputs are normalized, aligned and counted for coverage, and how frequency fitting and event selection read the observed record.
tags: [observed-record, rainfall, water-level, time-series]
verified:
  - by: openwiki/0.9.0
    at: 2026-12-20T05:24:00.409Z
sources:
  - id: openwiki-source-58d270f56db6b6279ab1d325
    resource: repo://_old_code_to_refactor/README.md
  - id: openwiki-source-ba103bf904a0e603a637b642
    resource: repo://src/multidriver_swg/combined_event_identification/rules.py
  - id: openwiki-source-4e0ad7a0e05bd81040e6de15
    resource: repo://src/multidriver_swg/combined_event_identification/source_documents.py
  - id: openwiki-source-ea9543ad3f08971dd655a07b
    resource: repo://src/multidriver_swg/divergence_ledger.toml
  - id: openwiki-source-fe24b01cf79121f927abed14
    resource: repo://src/multidriver_swg/event_frequency_assessment/artifact.py
  - id: openwiki-source-7683214778233e593b6aa362
    resource: repo://src/multidriver_swg/event_occurrence_modelling/observed_occurrence.py
  - id: openwiki-source-499e980284684fb25ff57c00
    resource: repo://src/multidriver_swg/event_occurrence_modelling/record_years.py
  - id: openwiki-source-716e36ef03e0abebc8737525
    resource: repo://src/multidriver_swg/observed_record_assembly/alignment.py
  - id: openwiki-source-64ae2b8fdc243b8420246269
    resource: repo://src/multidriver_swg/observed_record_assembly/calendar.py
  - id: openwiki-source-9998bef4023a0716e957f2a0
    resource: repo://src/multidriver_swg/observed_record_assembly/figures.py
  - id: openwiki-source-0291526ace84cbe2617c129d
    resource: repo://src/multidriver_swg/observed_record_assembly/source_inputs.py
  - id: openwiki-source-b27a2f93c215033e37aa355a
    resource: repo://src/multidriver_swg/workflow/graph.py
  - id: openwiki-source-7e6fcbe79be386d124a4a73d
    resource: repo://src/multidriver_swg/workflow/rule_bodies.py
generated: { by: "omp", at: "2026-12-20T05:24:00.409Z" }
---

# Observed inputs, coverage, and time alignment

`observed_record_assembly` starts with delivered products. Acquisition and upstream processing belong to `hydro-fetch`; the library does not download observations. The installed workflow declares pre-selection, per-source selection, the licence checkpoint, and final assembly in that order. Pre-selection and final assembly still use ordinary stubs; the licence checkpoint writes a placeholder checkpoint document. Per-source selection has a registered body, but it consumes a prepared document rather than invoking the delivered-product normalization APIs below.

## Declare and normalize the delivered table

The caller resolves a logical `PathKey` to a local path. `read_legacy_product` hashes the file bytes it reads and uses product-specific CSV arguments and an adapter to produce a `DeliveredProduct`. The identity is the supplied key plus `sha256:<digest>` of the original bytes, not a digest of the normalized frame.

| Delivered product | Declared step | Values and source clock |
| --- | --- | --- |
| Radar rainfall | 5 min | `rain_mean` in mm/h, UTC; `bias_corrected` is a status column |
| Gridded rainfall | 1 h | `rain_mean` in mm/h, UTC |
| Gauge rainfall | 1 h | `HPCP` in inches of depth per step, fixed EST |
| Water level | 6 min or 1 h | Water level, tide, and surge in feet, UTC |

The declaration separates measured columns from status columns and specifies the step, time zone, and gap representation. A delivered table must have the declared columns and a naive datetime index on the declared grid. With at least two rows the timestamps must be unique and increasing; off-grid rows are refused. An absent-row product permits whole-step gaps, whereas a missing-value product requires consecutive stamps. Legacy adapters also refuse a difference between the most common timestamp gap and the declared step; they do not substitute an inferred step for the declaration.

The gauge adapter drops exact duplicate date/value rows, then handles the `999.99` missing-hour marker with a supplied callable. The current default preserves missingness; the legacy callable substitutes zero. The presence of a marker in the input selects the missing-value declaration regardless of the handler. `to_record_units` interprets the naive timestamps in the declared zone, converts to UTC and removes the zone marker. It converts gauge depth to mm/h with `inches × 25.4 / step_hours`, retaining the source identity; water levels stay in feet. `rain_depth_per_step` performs the reverse rate-to-depth calculation in millimetres for a single mm/h column.

## Coverage describes readings, not aligned bins

`product_calendar` returns dense daily booleans over the first through last day with a row. A day is covered when at least one row has nonmissing readings for **all** requested value columns; status flags are not readings. The legacy calendar instead counts any day with a row. `joint_calendar` builds the union of the input spans, filling dates outside each product's span as uncovered. A day is jointly covered if at least one rainfall product and the water-level product both cover it. Current and legacy joint-calendar forms agree on that rule.

Build calendars from delivered readings, not rows introduced by alignment. A product calendar can supply the covered years used by [event selection](event-selection.md). `rejected_period_coverage` extracts per-day coverage for annual-count periods at or above a missing-day threshold (default 10); figure helpers summarize their covered days by month. The radar figure separately supports rain rate and depth per step.

## Hand daily coverage to occurrence modelling

Observed-record assembly defines whether a day has readings; it does not decide whether a year is eligible for occurrence modelling. Pass occurrence modelling a daily frame with `covered` (joint coverage), `rainfall` (any selected rainfall product), and `water_level` on the same day index. `joint_calendar` supplies the joint series, not the three-column frame.

`record_years` groups days into years bounded by the configured `MM-DD` start. It counts absent dates, including dates outside the calendar span in the first and last year, as uncovered. It keeps a year only when its jointly uncovered days are **strictly fewer** than `missing_day_limit`; it also reports rainfall and water-level missing-day counts separately.

`observed_record` combines those eligible years with the classified event set. It counts an event by `event_start` only when that day is jointly covered and belongs to an eligible year. Eligible years remain in the record even when they have no events. See [Event occurrence](event-occurrence.md) for how those counts are used.

## Align normalized values explicitly

`alignment.OPERATIONS` describes the source and target steps and the ordered transforms. `alignment.apply` takes a normalized series or frame and returns aligned values, not a new product identity or a merged record.

| Operation | Output grid and current behavior |
| --- | --- |
| `A-1`, `A-2` | Hourly or six-minute water level to five minutes: average onto one-minute steps, carry no farther than the reading's own source step, then average to target bins. Bins with no supported readings stay missing. |
| `A-3`, `A-4` | Hourly gridded or gauge rain to five minutes by bounded carry within the source step. Gauge first extends the last reading through the remainder of its last source step and can drop caller-named years after resampling. |
| `A-5` | Five-minute surge from the six-minute product's aligned values to hourly by nearest row within half a target step; without an eligible reading the bin is missing. |
| `A-6` | Five-minute radar rain to hourly means; event-indexed inputs are resampled separately per event. |

For correspondence comparisons, pass the registered legacy callable where the API accepts a gauge marker handler, water-level fill, gauge end handler, or nearest matcher. These are explicit choices: the defaults do not silently fall back to zero markers, unbounded carry, an extra zero at the end, or unlimited-distance matches. The two product-calendar sides are also independently callable.

## Source and assembled document interfaces

`per_source_event_selection` reads `pre_selection.json`, which carries rain and surge series by product key plus a joint covered-day calendar. It writes `per_source_event_sets.json`, with a candidate or selected entry per product. Those are the interfaces around the selection rule, not evidence that the pre-selection or assembly stub produces records from delivered observations.

### Frequency-fit reader

The graph routes `observed_record.json` from `observed_record_assembly` into the registered `event_frequency_fit` checkpoint. When fitting is configured, the reader expects `covered_day_calendar`, a nonempty list of unique joint-coverage dates in `YYYY-MM-DD` form, and `assembled_candidates`, with a group for each requested variable. Each group carries its selection floor (or `null`) and candidate events with identifiers, start/end times and statistic vectors. An absent group is an error, not a declaration of zero candidates.

The assembly stub does not create that scientific record. An invocation without the frequency-assessment table can write a no-fit artifact by hashing the input bytes without reading these fields; that does not validate the input as an assembled record. See [Event frequency assessment](event-frequency-assessment.md) for fitting and checkpoint decisions.

### Combined-event reader

Combined event identification reads a different projection of the same `observed_record.json`: the schema name and version, merged `rain_series` and `surge_series`, and `selected_events` mapping variables to `{criterion, events}`. When both variables were selected per source, `merged_events` is required and its entries carry their source product. This reader does not consume the fit reader's coverage and candidate fields. The assembled event rule checks that the fits name the identity of this record before it uses the merged payload for selection. See [Event selection](event-selection.md) for the reuse and pairing branches.

See [Legacy correspondence](legacy-correspondence.md), [System boundaries](../architecture/system-boundaries.md), and the [Worked example](../workflows/worked-example.md).
