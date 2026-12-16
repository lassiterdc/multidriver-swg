---
type: workflow
title: Compose and replay a catalog design storm
description: Read and admit a design-storm catalog, bind rainfall and coastal inputs, compose forcing, and rebuild it from recorded outcomes without new draws.
tags: [design-storms, rainfall, storm-tide, preflight, replay]
verified:
  - by: openwiki/0.9.0
    at: 2026-12-16T05:45:49.739Z
sources:
  - id: openwiki-source-a8cb4e7d8305f878b0a1a8f4
    resource: repo://src/multidriver_swg/boundary_condition_output/artifact_table.toml
  - id: openwiki-source-441890e193539e52f6103ae1
    resource: repo://src/multidriver_swg/boundary_condition_output/writer.py
  - id: openwiki-source-57635c94b7662644faa5b8e2
    resource: repo://src/multidriver_swg/timeseries_synthesis/admission.py
  - id: openwiki-source-6aa56301a05baa87e38a7e49
    resource: repo://src/multidriver_swg/timeseries_synthesis/design_storms.py
  - id: openwiki-source-fe5a67bab82c8dd4de0e53a3
    resource: repo://src/multidriver_swg/timeseries_synthesis/patterns.py
  - id: openwiki-source-55aaf3a62e93b2869707d9b5
    resource: repo://src/multidriver_swg/timeseries_synthesis/replay.py
  - id: openwiki-source-b27a2f93c215033e37aa355a
    resource: repo://src/multidriver_swg/workflow/graph.py
  - id: openwiki-source-7e6fcbe79be386d124a4a73d
    resource: repo://src/multidriver_swg/workflow/rule_bodies.py
generated: { by: "omp", at: "2026-12-16T05:45:49.739Z" }
---

# Compose and replay a catalog design storm

`read_design_storm_catalog` and `compose` in `timeseries_synthesis.design_storms` are Python library entrypoints. The caller supplies the catalog, selects an entry, and binds the run's inputs; it does not invoke an executable design-storm CLI. The workflow graph declares `monte_carlo_design_storms`, but that row has no registered compute body and does not run the catalog composer.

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

Pass the entry and `CompositionSelections` to `compose`. For rain-bearing entries, the caller binds the rainfall selection, rain roles, statistic role, and vector target. The composer superposes the placements, converts step fractions to intensity, then applies `single_multiplier` once without changing their timing. For component sums the caller also binds the tide route, scenario, and study reference time; the combined arm additionally needs the surge selections, vector NTR peak target, and lag sequence.

| Catalog family and coastal method | Result |
|---|---|
| `rainfall_target` + `component_sum` | Rainfall and the selected month's predicted tide, separated NTR set to zero, the mean-sea-level term, and storm tide. No lag. This is the only arm that accepts a caller-supplied `requested_extent`; if the tide grid differs, `extent_forcing` holds its four tide-side columns and the caller owns trimming. |
| `combined_target` + `component_sum` | The same component variables, but the separated NTR shape is interpolated about the first rain peak plus the resolved lag and multiplied by the finite positive peak target. The target peak time must still fall inside the event. |
| `rainfall_target` + `constant_boundary` | Scaled rainfall beside a constant coastal level. |
| `coastal_only` + `constant_boundary` | Constant coastal level over `event_length_hours`; no rainfall. |

For both constant families, `absolute` publishes the given level. `scenario_relative` checks the bound scenario's datum against `static_datum`, forms the mean-sea-level term once at the entry reference time, and publishes the base, the term, and their sum. Neither path resolves a tide window. A combined target under a constant boundary has no form: preflight refuses it and direct composition raises `DesignStormError`.

The result names its form and arm, records fields that are not applicable, and carries forcing on an elapsed-time grid. The composer checks the published columns against the form contract. A tide resolution with no window is a failed `DesignStormComposition`, not a catalog exception: `failure` and the typed tide outcome are retained, and neither forcing frame is populated.

## Hand off to publication

Composition returns an in-memory result, not a netCDF file. The boundary-condition artifact table assigns design-storm catalogs the series contract, but neither the composer nor the Monte Carlo graph stub assembles a `Publication` or calls `write_file`. A Python caller that needs a file must assemble the returned forcing into a publication and invoke the storage library separately; a failed composition has no forcing to hand off.

## Rebuild from outcomes

Keep `DesignStormComposition.outcomes` with the entry and the caller's bindings. The outcome record exposes the tide offset or failure, lag outcome, mean-sea-level term, and surge-shape digest when present. The design-storm module registers one rebuild function for each of its three forms; `rebuild_handler(form)` looks it up. The handler requires recorded tide for component sums, term for a successful tide resolution or scenario-relative constant, and lag for a combined target. Missing required outcomes are refused before the handler calls `compose`, so replay does not replace them with new draws. A recorded tide failure replays without a term. If a surge digest is present, composition compares it with the shape produced by the current source and refuses a mismatch.

This is form-level recomposition, not a complete token dispatcher or a substitute for checking that the caller has supplied the original inputs. The lookup table owns only registration and lookup; it does not validate donors or reconstruct a whole attempt.

## Related pages

- [Time-series synthesis](../concepts/timeseries-synthesis.md)
- [Boundary-condition publication](boundary-condition-publication.md)
- [System boundaries](../architecture/system-boundaries.md)
- [Configuration and revision](../configuration/estate-and-revision.md)
- [Verification environments and available evidence](../testing/verification-map.md)
