---
type: workflow
title: Compose and replay a catalog design storm
description: Read and admit a design-storm catalog, bind rainfall and coastal inputs, compose forcing, and rebuild it from recorded outcomes without new draws.
tags: [design-storms, rainfall, storm-tide, preflight, replay]
verified:
  - by: openwiki/0.9.0
    at: 2026-12-28T14:47:42.981Z
sources:
  - id: openwiki-source-a8cb4e7d8305f878b0a1a8f4
    resource: repo://src/multidriver_swg/boundary_condition_output/artifact_table.toml
  - id: openwiki-source-6c4154aa2df032b30d5f9a2f
    resource: repo://src/multidriver_swg/boundary_condition_output/catalog.py
  - id: openwiki-source-6360d56876b4b5e5230474e3
    resource: repo://src/multidriver_swg/boundary_condition_output/checks.toml
  - id: openwiki-source-daf4751ab732654a5a7adc3d
    resource: repo://src/multidriver_swg/monte_carlo_design_storms/row.py
  - id: openwiki-source-57635c94b7662644faa5b8e2
    resource: repo://src/multidriver_swg/timeseries_synthesis/admission.py
  - id: openwiki-source-4dc20ed7a6f2a2905d3d3aad
    resource: repo://src/multidriver_swg/timeseries_synthesis/attempt.py
  - id: openwiki-source-f4b87324661f668631334718
    resource: repo://src/multidriver_swg/timeseries_synthesis/design_inputs.py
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
  - id: openwiki-source-c7dd7424a5e091be0ce95938
    resource: repo://src/multidriver_swg/workflow/design_graph.py
  - id: openwiki-source-b27a2f93c215033e37aa355a
    resource: repo://src/multidriver_swg/workflow/graph.py
  - id: openwiki-source-7e6fcbe79be386d124a4a73d
    resource: repo://src/multidriver_swg/workflow/rule_bodies.py
  - id: openwiki-source-de9274ba9e42deec3d3631b9
    resource: repo://src/multidriver_swg/workflow/stubs.py
generated: { by: "omp", at: "2026-12-28T14:47:42.981Z" }
---

# Compose and replay a catalog design storm

`read_design_storm_catalog` in `timeseries_synthesis.design_storms` and `attempt` in `timeseries_synthesis.attempt` are Python library entrypoints. The caller supplies the catalog, selects an entry, and binds the run's inputs; there is no executable design-storm CLI here. The workflow graph declares a three-row design branch: `monte_carlo_design_storms` (the sampler), `timeseries_synthesis_design` and `boundary_condition_output_design`. None of them runs the catalog composer or reads the catalog.

The registered sampler resolves the design from the run's `[monte_carlo_design_storms]` table and writes `design_storm_targets.json`, `design_storm_attempts.json` and `design_storm_modal_vectors.json`. Its graph inputs are the union of the resolved target reads, not generator outputs; the body refuses a mismatch between that union and the engine inputs. Without a design table it writes structured files with no target or ledger rows. The downstream synthesis and publisher rows are still stubs: their declared outputs are not composed forcing, replayable outcomes, or a published catalog. See [Monte Carlo design-storm sampling](../concepts/design-storm-sampling.md#installed-workflow-boundary) for the configured reads and current producer limits.

## Declare the catalog

The JSON catalog requires `entries` and `patterns`; optional top-level `surge_event_set` and `supplied_ntr_shape` blocks each name a `path` and a `basis`. Relative paths are interpreted against the catalog directory. The reader records the SHA-256 of the catalog bytes and refuses duplicate design-event IDs. A schema refusal is a `DesignStormError` with `entry`, `field`, and `detail`.

Each entry declares a `design_event_id`, `target_family`, `coastal_method`, `arm`, and `step_hours`. Component sums also require a `month` from 1 to 12. Rain-bearing entries state `duration_hours` and nonempty `placements`; coastal-only entries instead state `event_length_hours` and publish no rainfall. A combined target alone declares `configured_lag_hours` (NTR peak time minus rain peak time). Constant entries state `value`, `static_datum`, `elevation_meaning`, and `value_source`; a scenario-relative entry also needs a declared above-MSL base, scenario, and reference time.

| Rain pattern source | Catalog input |
|---|---|
| `supplied` | CSV `path`, `form` (`cumulative` or `incremental`), `axis` (`hours` or `normalized`), `source`, and `licence`. Use columns `hours` or `fraction` according to the axis, and `value`. |
| `shipped` | `manifest_name` for one of the NRCS 24-hour Type I, IA, II, or III distributions. The loader checks the CSV against the packaged digest. |
| `huff_derived` | `event_set` CSV and a run selection for `huff_derivation`. Qualifying events contribute cumulative depth fractions on a normalized time axis; the derivation takes the configured upper-tail quantile. |
| `chicago` | IDF coefficients `a`, `b`, `c`, peak fraction `r`, `duration_hours`, `step_hours`, `idf_time_unit`, and `source`. |

Each placement names a pattern, an exact positive decimal `weight`, and an `offset_hours`. The weights must sum exactly to one. A normalized pattern needs a placement duration; an hours-axis pattern keeps its own duration and refuses a placement override. The event duration, offsets, and pattern lengths must align to whole steps. Ending exactly at the event boundary is allowed; extending beyond it is not. Resampling interpolates cumulative depth at step boundaries and differences it; superposition adds the resulting step fractions at their weighted offsets.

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

## Hand off to publication

Neither a direct attempt nor synthesis commits a boundary-condition store. For a plain catalog, wrap the producer-owned dataset and tables with `catalog_publication` and pass it to `gate.publish`; the catalog uses the series contract, including year count, identity and attributes. The separate Monte Carlo publisher helper, `publish_design_storm_catalog`, builds the keyed tables from the ledger and synthesis outcomes and passes them through that gate with the source set for reconciliation. The design-specific checks pass through plain catalogs without design tables; design tables without that source set are refused.

## Rebuild from outcomes

Keep `AttemptResult.composition.outcomes` with the entry and the original bindings for direct recomposition. The record carries the tide offset or failure, lag outcome, mean-sea-level term and surge-shape digest when present. `attempt.py` registers its rebuild handler by `(form, arm)` for the catalog arms. The handler requires recorded tide for component sums, term for a successful tide resolution or scenario-relative constant, and lag for a combined target. It refuses missing outcomes before calling `attempt`, so it does not replace them with new draws. A recorded tide failure does not require a term; a recorded surge digest must match the rebuilt shape.

For a recorded synthesis row, use `replay_driver.replay(row, inputs)`. A row without a token returns its admission reason without looking up a handler. Otherwise the driver looks up the form/arm pair, validates token counters and bound inputs, then dispatches by terminal kind. For a catalog composition terminal, it finds the entry in the bound catalog, checks the recorded catalog digest if present, injects the recorded outcomes and checks that the rebuilt reason matches the row. Contract violations return `ReplayRefusal`. This replays the recorded terminal action, not every prior attempt; the registration table only handles lookup.

## Related pages

- [Time-series synthesis](../concepts/timeseries-synthesis.md)
- [Boundary-condition publication](boundary-condition-publication.md)
- [System boundaries](../architecture/system-boundaries.md)
- [Configuration and revision](../configuration/estate-and-revision.md)
- [Verification environments and available evidence](../testing/verification-map.md)
