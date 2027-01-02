---
type: workflow
title: Design-storm composition, catalog publication, and replay
description: Follow return-level vectors through storm-list or observed-donor synthesis, catalog publication, and replay of recorded outcomes.
tags: [design-storms, rainfall, storm-tide, preflight, replay]
verified:
  - by: openwiki/0.9.0
    at: 2027-01-02T06:14:06.660Z
sources:
  - id: openwiki-source-a8cb4e7d8305f878b0a1a8f4
    resource: repo://src/multidriver_swg/boundary_condition_output/artifact_table.toml
  - id: openwiki-source-6c4154aa2df032b30d5f9a2f
    resource: repo://src/multidriver_swg/boundary_condition_output/catalog.py
  - id: openwiki-source-6360d56876b4b5e5230474e3
    resource: repo://src/multidriver_swg/boundary_condition_output/checks.toml
  - id: openwiki-source-de15f3645f5c73c71e307a58
    resource: repo://src/multidriver_swg/monte_carlo_design_storms/catalog_set.py
  - id: openwiki-source-cbcf88ccd16d13117580636e
    resource: repo://src/multidriver_swg/monte_carlo_design_storms/design_source.py
  - id: openwiki-source-daf4751ab732654a5a7adc3d
    resource: repo://src/multidriver_swg/monte_carlo_design_storms/row.py
  - id: openwiki-source-57635c94b7662644faa5b8e2
    resource: repo://src/multidriver_swg/timeseries_synthesis/admission.py
  - id: openwiki-source-4dc20ed7a6f2a2905d3d3aad
    resource: repo://src/multidriver_swg/timeseries_synthesis/attempt.py
  - id: openwiki-source-f4b87324661f668631334718
    resource: repo://src/multidriver_swg/timeseries_synthesis/design_inputs.py
  - id: openwiki-source-4b040c2e645c6c04fe8e5b57
    resource: repo://src/multidriver_swg/timeseries_synthesis/design_run_inputs.py
  - id: openwiki-source-6aa56301a05baa87e38a7e49
    resource: repo://src/multidriver_swg/timeseries_synthesis/design_storms.py
  - id: openwiki-source-62fcd54400593fae524757b0
    resource: repo://src/multidriver_swg/timeseries_synthesis/orchestrator.py
  - id: openwiki-source-fe5a67bab82c8dd4de0e53a3
    resource: repo://src/multidriver_swg/timeseries_synthesis/patterns.py
  - id: openwiki-source-a6056021dbfde44d7025a772
    resource: repo://src/multidriver_swg/timeseries_synthesis/replay_driver.py
  - id: openwiki-source-55aaf3a62e93b2869707d9b5
    resource: repo://src/multidriver_swg/timeseries_synthesis/replay.py
  - id: openwiki-source-89aced4de5f8b49205b0af8b
    resource: repo://src/multidriver_swg/workflow/bodies/design_storms.py
  - id: openwiki-source-c7dd7424a5e091be0ce95938
    resource: repo://src/multidriver_swg/workflow/design_graph.py
  - id: openwiki-source-f0ef694cda92c207cdb31d2a
    resource: repo://src/multidriver_swg/workflow/pre_run.py
  - id: openwiki-source-bf0baac1e6499a4b9ba451d5
    resource: repo://src/multidriver_swg/workflow/run_graph.py
generated: { by: "omp", at: "2027-01-02T06:14:06.660Z" }
---

# Design-storm composition, catalog publication, and replay

The workflow has three design rows. `monte_carlo_design_storms` reads the union of the configured targets' fitted inputs, checks that union against the engine inputs, and writes `design_storm_targets.json`, `design_storm_attempts.json`, and `design_storm_modal_vectors.json`. Without a design, it writes structured files with no target or ledger rows. This branch uses fitted levels, not the stochastic generator's outputs.

`timeseries_synthesis_design` binds handed-on vectors to a storm-list template or observed donor units, then writes design series and candidate statistics. `boundary_condition_output_design` joins those outputs to the sampler ledgers and publishes `design_storm_catalog.nc`. The JSON storm list named by `[monte_carlo_design_storms].composition_catalog` is an input, not that NetCDF catalog. Python callers can still use `read_design_storm_catalog` and `attempt` directly.

## Declare the storm list

The JSON catalog requires `entries` and `patterns`; optional top-level `surge_event_set` and `supplied_ntr_shape` blocks each name a `path` and a `basis`. Relative paths are interpreted against the catalog directory. The reader records the SHA-256 of the catalog bytes and refuses duplicate design-event IDs. A schema refusal is a `DesignStormError` with `entry`, `field`, and `detail`.

Each entry declares a `design_event_id`, `target_family`, `coastal_method`, `arm`, and `step_hours`. Component sums also require a `month` from 1 to 12. Rain-bearing entries state `duration_hours` and nonempty `placements`; coastal-only entries instead state `event_length_hours` and publish no rainfall. A combined target alone declares `configured_lag_hours` (NTR peak time minus rain peak time). Constant entries state `value`, `static_datum`, `elevation_meaning`, and `value_source`; a scenario-relative entry also needs a declared above-MSL base, scenario, and reference time.

| Rain pattern source | Catalog input |
|---|---|
| `supplied` | CSV `path`, `form` (`cumulative` or `incremental`), `axis` (`hours` or `normalized`), `source`, and `licence`. Use columns `hours` or `fraction` according to the axis, and `value`. |
| `shipped` | `manifest_name` for one of the NRCS 24-hour Type I, IA, II, or III distributions. The loader checks the CSV against the packaged digest. |
| `huff_derived` | `event_set` CSV and a run selection for `huff_derivation`. Qualifying events contribute cumulative depth fractions on a normalized time axis; the derivation takes the configured upper-tail quantile. |
| `chicago` | IDF coefficients `a`, `b`, `c`, peak fraction `r`, `duration_hours`, `step_hours`, `idf_time_unit`, and `source`. |

Each placement names a pattern, an exact positive decimal `weight`, and an `offset_hours`. The weights must sum exactly to one. A normalized pattern needs a placement duration; an hours-axis pattern keeps its own duration and refuses a placement override. The event duration, offsets, and pattern lengths must align to whole steps. Ending exactly at the event boundary is allowed; extending beyond it is not. Resampling interpolates cumulative depth at step boundaries and differences it; superposition adds the resulting step fractions at their weighted offsets.

For the installed workflow, a non-rescaling target names its template with `synthesis.entry`; each storm-list entry must be named by a target and must support its drivers. Preparation aggregates composition refusals before launching the graph. It rejects sampled-tide and scenario-relative templates because their separated series are not supplied. A rescaling target must have rain and surge coordinates and must not name a template; its runtime binding needs the observed record, predicted tide, donor index and event set, and currently requires the `legacy_recent_years` tide route. These restrictions apply to the workflow binding, not the direct library composer described below.

The synthesis fingerprint includes the storm list and digests of the files it names. Changing only a pattern file invalidates synthesis and its downstream publisher, not the sampler; the sampler fingerprints resolved design settings and fitted inputs instead.

## Admit the inputs before composing

Supply the catalog through `PreflightInputs.design_storm_catalog` with the relevant form, arm, and vectors. Registered checks resolve reached `[timeseries_synthesis]` decisions and collect refusals, rather than composing an event. The catalog check adds route-level and entry-level refusals, including donor time stretch for conventional rainfall, unusable pattern geometry, and a rain peak plus configured lag outside the event. No typed catalog means this contribution does not judge anything.

A combined target needs `surge_source`: `derived_ntr_pattern` uses the catalog's event set plus `surge_shape_derivation`; `supplied_ntr_pattern` reads `hours,value` and normalizes about the first positive maximum. The catalog check refuses missing, unused, or nonexistent source declarations; the separate NTR-basis check requires the form's separated basis when that arm reads an NTR pattern. Preflight is not a full parse of the surge inputs and does not establish that a shape, constant, or event set represents a real storm.

## Bind and compose one entry

Pass the entry, `GateInput`, and `CompositionSelections` to `attempt`. Bind the run's window selection where reached and its acceptance policy. For rain-bearing entries, bind the rainfall selection, rain roles, statistic role, and vector target. The attempt superposes the placements, converts step fractions to intensity, then applies `single_multiplier` once without changing their timing. For component sums also bind the tide route, scenario, and study reference time; the combined arm additionally needs the surge selections, vector NTR peak target, and lag sequence.

| Catalog family and coastal method | Result |
|---|---|
| `rainfall_target` + `component_sum` | Rainfall and the selected month's predicted tide, separated NTR set to zero, the mean-sea-level term, and storm tide. No lag. This is the only arm that computes a requested tide extent from the window rule before tide resolution. Rainfall is placed on that grid, with zero outside the original rain extent. |
| `combined_target` + `component_sum` | The same component variables, but the separated NTR shape is interpolated about the first rain peak plus the resolved lag and multiplied by the finite positive peak target. The target peak time must still fall inside the event. |
| `rainfall_target` + `constant_boundary` | Scaled rainfall beside a constant coastal level. |
| `coastal_only` + `constant_boundary` | Constant coastal level over `event_length_hours`; no rainfall. |

For both constant families, `absolute` publishes the given level. `scenario_relative` checks the bound scenario's datum against `static_datum`, forms the mean-sea-level term once at the entry reference time, and publishes the base, the term, and their sum. Neither path resolves a tide window. A combined target under a constant boundary has no form: preflight refuses it and direct composition raises `DesignStormError`.

The attempt checks output columns against the form and arm, applies the window rule, resets the final grid to elapsed time zero, and runs the acceptance gate on the windowed series. `AttemptResult` separates the composition from the gate verdict. A tide resolution with no window retains its typed outcome and failure reason, but produces no forcing or gate verdict. A gate failure, by contrast, retains its composed forcing for inspection, but is not a pass.

## Run catalog entries through synthesis

Use `design_storm_candidate` to wrap a catalog entry as a one-unit return-level candidate with its provenance binding. `synthesize` runs preflight before evaluation and requires a preflight input for each candidate's form and arm. It evaluates return-level candidates by design-event ID, emits forcing only for admissible entries, and records a rejected candidate row otherwise. This candidate and statistics handling is separate from the direct attempt.

## Adapt a return-level vector in Python

`read_design_vectors` reads the sampler's attempts and optional modal file. It yields vectors only for rows handed on, retains refusals separately, and rejects duplicate design-event IDs across the files. Unlike a conventional catalog entry, the vector carries fitted coordinate targets. The caller can bind one to a catalog template with `vector_candidate`; putting a single-coordinate target in the combined family requires recorded consent for that target and coordinate.

`pattern_draw` replaces the template's placements with one catalog pattern at weight one and offset zero; passing the recorded pattern replays it without drawing. `observed_event_rescaling` instead takes units from the observed donor index and uses a caller-bound composition function, recording index identity and digest. A vector's carried delay can supply the lag directly; the catalog attempt can also apply the recorded carried lag on replay without drawing. Admission refuses return-level NTR targets that would take the `apply_unscaled` waiver.

In the workflow, the vector's `design_event_id`, not the storm-list template name, keys the candidate and any delivered forcing. The candidate's provenance identifies the attempts or modal record and its digest. The publisher refuses synthesis outcomes for IDs absent from the sampler and requires the delivered IDs in statistics to match the IDs in the series exactly.

## Hand off to publication

Neither a direct attempt nor `synthesize` commits a boundary-condition store. For a plain catalog, wrap the producer-owned dataset and tables with `catalog_publication` and pass it to `gate.publish`. The Monte Carlo publisher builds keyed tables from the ledger and synthesis outcomes and passes the design set through the same gate for reconciliation. The catalog uses the series contract, with identity and attribute checks; the Monte Carlo catalog has no synthetic-year count. The design checks cover keys, counts, parentage, donor provenance and policy; they skip plain catalogs without design tables and refuse design tables without a source set.

## Rebuild from outcomes

Keep `AttemptResult.composition.outcomes` with the entry and the original bindings for direct recomposition. The record carries the tide offset or failure, lag outcome, mean-sea-level term and surge-shape digest when present. `attempt.py` registers its rebuild handler by `(form, arm)` for the catalog arms. The handler requires recorded tide for component sums, term for a successful tide resolution or scenario-relative constant, and lag for a combined target. It refuses missing outcomes before calling `attempt`, so it does not replace them with new draws. A recorded tide failure does not require a term; a recorded surge digest must match the rebuilt shape.

For a recorded synthesis row, use `replay_driver.replay(row, inputs)`. A row without a token returns its admission reason without looking up a handler. Otherwise the driver looks up the form/arm pair, validates token counters and bound inputs, then dispatches by terminal kind. For a catalog composition terminal, it finds the entry in the bound catalog, checks the recorded catalog digest if present, injects the recorded outcomes and checks that the rebuilt reason matches the row. Contract violations return `ReplayRefusal`. This replays the recorded terminal action, not every prior attempt; the registration table only handles lookup.

## Related pages

- [Time-series synthesis](../concepts/timeseries-synthesis.md)
- [Monte Carlo design-storm sampling](../concepts/design-storm-sampling.md)
- [Worked example](worked-example.md)
- [Boundary-condition publication](boundary-condition-publication.md)
- [System boundaries](../architecture/system-boundaries.md)
- [Configuration and revision](../configuration/estate-and-revision.md)
- [Verification environments and available evidence](../testing/verification-map.md)
