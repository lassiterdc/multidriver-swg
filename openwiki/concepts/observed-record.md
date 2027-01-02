---
type: concept
title: Observed record assembly and pooling
description: How delivered rainfall and water-level records are verified, normalized and aligned, then pass a pooling decision and priority merge before frequency fitting and event selection.
tags: [observed-record, rainfall, water-level, time-series]
verified:
  - by: openwiki/0.9.0
    at: 2027-01-02T06:14:06.660Z
sources:
  - id: openwiki-source-1df0e69fba6ae1edbac5cb55
    resource: repo://src/multidriver_swg/combined_event_identification/event_set.py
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
  - id: openwiki-source-9c583f5470c963dedefc5888
    resource: repo://src/multidriver_swg/interactive_decision_support/adapters/pooling.py
  - id: openwiki-source-716e36ef03e0abebc8737525
    resource: repo://src/multidriver_swg/observed_record_assembly/alignment.py
  - id: openwiki-source-64ae2b8fdc243b8420246269
    resource: repo://src/multidriver_swg/observed_record_assembly/calendar.py
  - id: openwiki-source-9998bef4023a0716e957f2a0
    resource: repo://src/multidriver_swg/observed_record_assembly/figures.py
  - id: openwiki-source-16466bee73c696279b8fc62b
    resource: repo://src/multidriver_swg/observed_record_assembly/manifest.py
  - id: openwiki-source-fc6372b3c2905a5d03013e30
    resource: repo://src/multidriver_swg/observed_record_assembly/pooling_licence.py
  - id: openwiki-source-70736f8b570239c53a5c7735
    resource: repo://src/multidriver_swg/observed_record_assembly/priority_merge.py
  - id: openwiki-source-ea5a4dfd97624b9d4aee409b
    resource: repo://src/multidriver_swg/observed_record_assembly/rules.py
  - id: openwiki-source-0291526ace84cbe2617c129d
    resource: repo://src/multidriver_swg/observed_record_assembly/source_inputs.py
  - id: openwiki-source-b93bfbe8f5bd85057f81f17a
    resource: repo://src/multidriver_swg/timeseries_synthesis/run_inputs.py
  - id: openwiki-source-eb68fdddbdee5c63e59e0862
    resource: repo://src/multidriver_swg/workflow/bodies/event_occurrence.py
  - id: openwiki-source-b27a2f93c215033e37aa355a
    resource: repo://src/multidriver_swg/workflow/graph.py
  - id: openwiki-source-f0ef694cda92c207cdb31d2a
    resource: repo://src/multidriver_swg/workflow/pre_run.py
  - id: openwiki-source-7e6fcbe79be386d124a4a73d
    resource: repo://src/multidriver_swg/workflow/rule_bodies.py
  - id: openwiki-source-1d27f6195bd3e6ecb6f6a9b5
    resource: repo://src/multidriver_swg/workflow/Snakefile
generated: { by: "omp", at: "2027-01-02T06:14:06.660Z" }
---

# Observed record assembly and pooling

`observed_record_assembly` starts with delivered products; acquisition and upstream processing are outside this workflow. The installed workflow runs pre-selection, per-source event selection, the licence checkpoint, and final assembly in that order. Per-source selection consumes the prepared document rather than opening or normalizing delivered files itself.

## Declare and normalize the delivered table

The caller resolves a logical `PathKey` to a local path. `read_legacy_product` hashes the file bytes it reads and uses product-specific CSV arguments and an adapter to produce a `DeliveredProduct`. The identity is the supplied key plus `sha256:<digest>` of the original bytes, not a digest of the normalized frame.

In the workflow, run preparation resolves each configured product key through the estate bindings, hashes the original file bytes, and saves the resolved path and digest in the run-start record. Pre-selection uses those frozen paths and digests, not live bindings or the main configuration: it refuses an unprepared product or a digest mismatch and parses the same bytes it checked.

| Delivered product | Declared step | Values and source clock |
| --- | --- | --- |
| Radar rainfall | 2 min | `rain_mean` in mm/h, UTC; `bias_corrected` is a status column |
| Gridded rainfall | 1 h | `rain_mean` in mm/h, UTC |
| Gauge rainfall | 1 h | `HPCP` in inches of depth per step, fixed EST |
| Water level | 6 min or 1 h | Water level, tide, and surge in feet, UTC |

The observed record uses the radar product's declared step: two minutes. The aligned rain, surge and predicted-tide series use that grid.

The declaration separates measured columns from status columns and specifies the step, time zone, and gap representation. A delivered table must have the declared columns and a naive datetime index on the declared grid. With at least two rows the timestamps must be unique and increasing; off-grid rows are refused. An absent-row product permits whole-step gaps, whereas a missing-value product requires consecutive stamps. Legacy adapters also refuse a difference between the most common timestamp gap and the declared step; they do not substitute an inferred step for the declaration.

The gauge adapter drops exact duplicate date/value rows, then handles the `999.99` missing-hour marker with a supplied callable. The current default preserves missingness; the legacy callable substitutes zero. The presence of a marker in the input selects the missing-value declaration regardless of the handler. `to_record_units` interprets the naive timestamps in the declared zone, converts to UTC and removes the zone marker. It converts gauge depth to mm/h with `inches × 25.4 / step_hours`, retaining the source identity; water levels stay in feet. `rain_depth_per_step` performs the reverse rate-to-depth calculation in millimetres for a single mm/h column.

## Coverage describes readings, not aligned bins

`product_calendar` returns dense daily booleans over the first through last day with a row. A day is covered when at least one row has nonmissing readings for **all** requested value columns; status flags are not readings. The legacy calendar instead counts any day with a row. `joint_calendar` builds the union of the input spans, filling dates outside each product's span as uncovered. A day is jointly covered if at least one rainfall product and the water-level product both cover it. Current and legacy joint-calendar forms agree on that rule.

Build calendars from delivered readings, not rows introduced by alignment. A product calendar can supply the covered years used by [event selection](event-selection.md). `rejected_period_coverage` extracts per-day coverage for annual-count periods at or above a missing-day threshold (default 10); figure helpers summarize their covered days by month. The radar figure separately supports rain rate and depth per step.

## Hand daily coverage to occurrence modelling

Observed-record assembly defines whether a day has readings; it does not decide whether a year is eligible for occurrence modelling. Pass occurrence modelling a daily frame with `covered` (joint coverage), `rainfall` (any selected rainfall product), and `water_level` on the same day index. `joint_calendar` supplies the joint series, not the three-column frame.

The installed occurrence row reads `covered_day_calendar`, `rainfall_day_calendar`, and `water_level_day_calendar` from `observed_record.json`. Its daily frame uses the union of those dates and sets each column from membership in its own list, so a day covered by only one driver is not jointly covered.

`record_years` groups days into years bounded by the configured `MM-DD` start. It counts absent dates, including dates outside the calendar span in the first and last year, as uncovered. It keeps a year only when its jointly uncovered days are **strictly fewer** than `missing_day_limit`; it also reports rainfall and water-level missing-day counts separately.

`observed_record` combines those eligible years with the classified event set. It counts an event by `event_start` only when that day is jointly covered and belongs to an eligible year. Eligible years remain in the record even when they have no events. See [Event occurrence](event-occurrence.md) for how those counts are used.

The occurrence record names the event population (default `all_events`) and the registered annual conversion model (default `poisson_annual`). An unregistered model is refused before counting. These declarations travel with the exposure and counts, rather than being inferred from them.

## Align normalized values explicitly

`alignment.OPERATIONS` describes the source and target steps and the ordered transforms. `alignment.apply` takes a normalized series or frame and returns aligned values, not a new product identity or a merged record.

| Operation | Output grid and current behavior |
| --- | --- |
| `A-1`, `A-2` | Hourly or six-minute water level to the radar grid: average onto one-minute steps, carry no farther than the reading's own source step, then average to target bins. Bins with no supported readings stay missing. |
| `A-3`, `A-4` | Hourly gridded or gauge rain to the radar grid by bounded carry within the source step. Gauge first extends the last reading through the remainder of its last source step and can drop caller-named years after resampling. |
| `A-5` | Surge on the radar grid from the six-minute product to hourly by nearest row within half a target step; without an eligible reading the bin is missing. |
| `A-6` | Radar rain to hourly means; event-indexed inputs are resampled separately per event. |

For correspondence comparisons, pass the registered legacy callable where the API accepts a gauge marker handler, water-level fill, gauge end handler, or nearest matcher. These are explicit choices: the defaults do not silently fall back to zero markers, unbounded carry, an extra zero at the end, or unlimited-distance matches. The two product-calendar sides are also independently callable.

## Pre-selection and the pooling checkpoint

Pre-selection computes product calendars on normalized readings before aligning them. It writes rain and surge series by product and the joint, rainfall and water-level covered dates to `pre_selection.json`, and radar status separately to `pre_selection_status.json`. `per_source_event_selection` reads the first document and writes `per_source_event_sets.json` with a candidate or selected entry per product. Surge selection uses the joint calendar when its method calls for one.

Pre-selection also writes `observed_tide.json`: one predicted-tide series in feet, choosing the highest-priority water-level product with a reading at each step and leaving unsupported steps null. [Timeseries synthesis](timeseries-synthesis.md) reads this as donor tide, separately from the storm residual read from `observed_record.json`.

The parallel threshold sweep also reads `pre_selection.json`, not the licence or assembled record. It uses the run's event definitions to write `threshold_sweep.json` for the thresholds view, so this evidence is available even when the licence blocks the merge.

For each statistic with values in two or more products of the same variable, the checkpoint compares every unordered pair of products that carries it. Any of the seven full-sample tests can reject a statistic; resample p-values and annual-count tests are evidence, not gate verdicts. `licence.json` records the tests, draws, annual counts and entries requiring a decision. The separate `licence_pairs.json` holds the radar–gridded rain comparison when both products exist, with hourly means by event filtered on radar status and then summed by event.

The licence row supplies one generator derived from the run seed and the rule name. For each comparison it draws the full array of sample A's row indices first, then sample B's array, both with replacement from that same generator. It does not spawn child streams for the samples. The resampled tests keep their p-values in draw order even when they disagree with the full-sample verdict.

For each rejected statistic, the [pooling view](../workflows/decision-views.md) presents `pool` and `do-not-pool` with the statistic's two-sample results. It offers the source scatter for rainfall when paired rates exist; otherwise it gives a reason no figure is available.

The checkpoint stops downstream targets for every rejected statistic whose ruling is missing or is not exactly `pool` in the recorded selection's pooling table. The assembly body enforces the same requirement when called outside the workflow and checks it before loading the pre-selection and event-set inputs. A rejection calls for an explicit decision; it is not a scientific conclusion that pooling is impossible.

## Priority merge and outputs

Assembly merges rain and surge separately in ascending configured priority rank. The current merge keeps events whole: a lower-priority event can replace overlapping retained events only if it contains a valid reading and none of those retained events does. A lower-priority event with no overlap is admitted. The output **series** follows a separate rule: each step uses the highest-priority product with a reading at that step.

`observed_record.json` carries the merged series, upstream joint, rainfall and water-level coverage dates, each variable's kept events and floor (or `null`) for fitting, and selected events and criteria where available. When both variables were selected upstream, it also carries their paired events whose members all survived the merge. `assembly_manifest.json` records product identities in priority order, declared alignment operations, the covered-date range, count and digest, licence verdicts, and applied `pool` rulings with writer and justification.

### Frequency-fit reader

The graph routes `observed_record.json` from `observed_record_assembly` into the registered `event_frequency_fit` checkpoint. When fitting is configured, the reader expects `covered_day_calendar`, a nonempty list of unique joint-coverage dates in `YYYY-MM-DD` form, and `assembled_candidates`, with a group for each requested variable. Each group carries its selection floor (or `null`) and candidate events with identifiers, start/end times and statistic vectors. An absent group is an error, not a declaration of zero candidates.

An invocation without the frequency-assessment table writes a no-fit artifact by hashing the assembly output without reading these fields; that branch does not validate the input as an assembled record. See [Event frequency assessment](event-frequency-assessment.md) for fitting and checkpoint decisions.

### Combined-event reader

Combined event identification reads a different projection of the same `observed_record.json`: the schema name and version, merged `rain_series` and `surge_series`, and `selected_events` mapping variables to `{criterion, events}`. When both variables were selected per source, `merged_events` is required and its entries carry their source product. This reader does not consume the fit reader's coverage and candidate fields. The assembled event rule checks that the fits name the identity of this record before it uses the merged payload for selection. See [Event selection](event-selection.md) for the reuse and pairing branches.

After writing `event_set.json`, the same rule publishes `observed_donor_index.json`. The index uses the event set's `record` as its observed dataset identifier and hashes the event-set file bytes. Each row names an event and its trace roles: the class for rain-only or surge-only events, and the rain/surge statistic prefixes for combined events.

See [Legacy correspondence](legacy-correspondence.md), [System boundaries](../architecture/system-boundaries.md), and the [Worked example](../workflows/worked-example.md).
