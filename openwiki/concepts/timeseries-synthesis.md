---
type: concept
title: Time-series synthesis, acceptance, and outputs
description: How the synthesis library admits candidates, composes and gates forcing, assigns slots, and returns series and statistics.
tags: [time-series, synthesis, rainfall, water-level]
verified:
  - by: openwiki/0.9.0
    at: 2027-01-02T06:14:06.660Z
sources:
  - id: openwiki-source-39ccdd774090cab494a239ef
    resource: repo://src/multidriver_swg/combined_event_identification/pairing.py
  - id: openwiki-source-01aaf7f7fd43de6706409663
    resource: repo://src/multidriver_swg/event_frequency_assessment/generated.py
  - id: openwiki-source-610a14e4e1f44c5e57959f11
    resource: repo://src/multidriver_swg/generator_validation/inputs.py
  - id: openwiki-source-57635c94b7662644faa5b8e2
    resource: repo://src/multidriver_swg/timeseries_synthesis/admission.py
  - id: openwiki-source-4dc20ed7a6f2a2905d3d3aad
    resource: repo://src/multidriver_swg/timeseries_synthesis/attempt.py
  - id: openwiki-source-f4b87324661f668631334718
    resource: repo://src/multidriver_swg/timeseries_synthesis/design_inputs.py
  - id: openwiki-source-7d9750255daf6297dc6ddd89
    resource: repo://src/multidriver_swg/timeseries_synthesis/donors.py
  - id: openwiki-source-4592172af6525e062d715f14
    resource: repo://src/multidriver_swg/timeseries_synthesis/event_buffer.py
  - id: openwiki-source-3fe2f859068fe76932872458
    resource: repo://src/multidriver_swg/timeseries_synthesis/forms.py
  - id: openwiki-source-3287272293985079158fe655
    resource: repo://src/multidriver_swg/timeseries_synthesis/gate.py
  - id: openwiki-source-a8091da1afc65481208a955f
    resource: repo://src/multidriver_swg/timeseries_synthesis/lag_supports.py
  - id: openwiki-source-4276f21b6d50629ecbdbedc4
    resource: repo://src/multidriver_swg/timeseries_synthesis/ntr.py
  - id: openwiki-source-62fcd54400593fae524757b0
    resource: repo://src/multidriver_swg/timeseries_synthesis/orchestrator.py
  - id: openwiki-source-538dfb3c36c7e23f47303ae6
    resource: repo://src/multidriver_swg/timeseries_synthesis/publisher.py
  - id: openwiki-source-92af499739139887f9f42129
    resource: repo://src/multidriver_swg/timeseries_synthesis/rain.py
  - id: openwiki-source-b93bfbe8f5bd85057f81f17a
    resource: repo://src/multidriver_swg/timeseries_synthesis/run_inputs.py
  - id: openwiki-source-bddea63abda01a8b5bd9d2c3
    resource: repo://src/multidriver_swg/timeseries_synthesis/scenario.py
  - id: openwiki-source-559ae925df82e3290ee0553b
    resource: repo://src/multidriver_swg/timeseries_synthesis/tide.py
  - id: openwiki-source-104db43f5abe7c4d0ddc8ce2
    resource: repo://src/multidriver_swg/timeseries_synthesis/timing.py
  - id: openwiki-source-34ac2fd9c1cf72934381bf96
    resource: repo://src/multidriver_swg/timeseries_synthesis/window.py
  - id: openwiki-source-b6d763f3ae7b3354d9b6d888
    resource: repo://src/multidriver_swg/workers.py
  - id: openwiki-source-89aced4de5f8b49205b0af8b
    resource: repo://src/multidriver_swg/workflow/bodies/design_storms.py
  - id: openwiki-source-8ffbded8b1ae5fcc3419901f
    resource: repo://src/multidriver_swg/workflow/bodies/generator_validation.py
  - id: openwiki-source-2083a4949749e43cc2acee7c
    resource: repo://src/multidriver_swg/workflow/bodies/timeseries_synthesis.py
  - id: openwiki-source-c7dd7424a5e091be0ce95938
    resource: repo://src/multidriver_swg/workflow/design_graph.py
  - id: openwiki-source-b27a2f93c215033e37aa355a
    resource: repo://src/multidriver_swg/workflow/graph.py
  - id: openwiki-source-7e6fcbe79be386d124a4a73d
    resource: repo://src/multidriver_swg/workflow/rule_bodies.py
  - id: openwiki-source-1d27f6195bd3e6ecb6f6a9b5
    resource: repo://src/multidriver_swg/workflow/Snakefile
generated: { by: "omp", at: "2027-01-02T06:14:06.660Z" }
---

# Time-series synthesis, acceptance, and outputs

The library transforms event statistics and observed donor series into forcing components. [Event occurrence](event-occurrence.md) supplies slots and candidate vectors. The registered `timeseries_synthesis` body takes the joint model, slots, candidate pools, observed record, observed tide, donor index and event set. It adds `lag_supports.json` only when the configured lag methods and truncation route reach a support entry; a `configured_lag`-only run does not need the file.

The ordinary row builds stochastic inputs from published artifacts and writes `synthetic_forcing.nc` and `synthesis_statistics.nc`. The installed input builder uses `legacy_components` with raw observed residuals; it refuses a tide route requiring separated residuals and mean sea level before drawing. The library's other forms do not imply that the ordinary row can construct them from the current observed record.

The configured return-level branch is separate: `timeseries_synthesis_design` reads the sampler's attempt and modal-vector artifacts and publishes `design_storm_forcing.nc` and `design_storm_synthesis_statistics.nc`. When resolved targets reach the donor index, the graph adds that index, the observed record, observed tide and event set. The registered body builds inputs from the resolved design and composition catalog; without a design or with a zero-byte input it writes empty placeholders.

## Choose the form and admit inputs before drawing

The form registry declares the event window, acceptance checks, observed-parent binding and expected non-tidal residual (NTR) basis. Each arm declares its published variables, reached inputs and not-applicable metadata. Consumers take their own slices of the same row.

| Form | Distinction |
| --- | --- |
| `sampled_components` | Publishes rainfall, predicted tide, separated NTR, the mean-sea-level term and storm tide. The three arms differ in what they read and how they construct NTR. |
| `legacy_components` | Raw NTR and tide, with no separate mean-sea-level term. |
| `rainfall_constant_boundary` | Rainfall and a constant boundary; the scenario-relative arm also publishes the base and the mean-sea-level term. |
| `coastal_only_constant` | Constant boundary without rainfall, tide or NTR; likewise has absolute and scenario-relative arms. |

The stochastic arm reaches modelled statistics and observed residuals for donor-based synthesis. The conventional rainfall-target arm reaches a rainfall pattern rather than those inputs; it publishes zero NTR and has no NTR target, NTR donor or lag. The conventional combined-target arm reaches rainfall and NTR patterns rather than an observed residual donor. Its surge source must supply a separated-basis shape, which the composer scales to the NTR peak target and places at the rain peak plus the selected lag. See [Design-storm composition](../workflows/design-storm-composition.md) for catalog entries, surge sources and replay.

A route is selected explicitly for each reached decision; lookup checks its registered name and the presence and types of all declared parameters, without running it. A caller registers rainfall routes using the role names from the modelled-statistic artifact. Synthesis `preflight` aggregates refusals from registered checks before computation or drawing. Checks cover the form and arm, route selection, reached NTR artifact basis and compatibility of tide and sea-level scenario selections. The legacy tide route cannot be combined with a scenario.

`admit` is the same per-vector check used in preflight and available before an individual attempt. For applicable forms, it refuses rain roles the selected route cannot realize and nonpositive NTR targets under `peak_ratio` with `nonpositive_target_handling = "refuse"`. Admission concerns the input and route, not whether a particular donor can be rescaled or a candidate will pass the final acceptance checks.

## Adapt sampler vectors for return-level synthesis

`read_design_vectors()` reads attempts and, optionally, modal vectors. Only `handed_on` rows become vectors; refused rows retain their identifiers and reasons, and a repeated design-event identifier across the inputs is an error.

`vector_candidate()` gives the catalog entry the vector's design-event identity and uses the vector's selected rain-role value and carried delay. Rain-only, NTR-only and joint targets naturally select rainfall, coastal and combined families respectively. Promoting a single-coordinate target to the combined family requires recorded consent matching its target and coordinate; other family mismatches are refused. The return-level candidate records the temporal structure and any applicable consent.

The orchestrator marks design candidates as return-level before admission. A nonpositive `peak_ratio` target that would take `apply_unscaled` is refused for these candidates, rather than emitting an unscaled residual as a return-level match.

For `pattern_draw`, a selected catalog pattern replaces the template placements with a single pattern at weight one and offset zero. Replay uses the recorded pattern name without drawing. A conventional combined entry likewise reapplies a recorded carried delay without drawing a lag.

## Select and transform donors

- `legacy_two_search` ranks rain and NTR donors separately. It tries donors in inverse-rank-weighted order without replacement and can pair passing donors from different positions in their orders. A donor marked inapplicable is skipped, not charged as an attempt. `one_event_both_drivers` instead uses the same observed event for both drivers, ordering by standardized distance over the carried statistics with pool order breaking ties.
- Rain's `multiplier_time_stretch` alternates intensity multiplication and time-axis changes to attain depth and moving-mean intensity within tolerances; `single_multiplier` targets one role without stretching time. `rescale_unit` reports nonconvergence without returning a series in that outcome.
- NTR's `additive_offset` shifts all samples by the peak difference; `peak_ratio` scales them by the ratio of target to donor peak. Neither converts between raw and separated NTR. A nonpositive donor peak is inapplicable to `peak_ratio`; `apply_unscaled` for a nonpositive target preserves the donor and marks the target as not attained, rather than recording a successful match.

## Shared legacy event buffer

The pre-refactor combined-statistics routine in [event selection](event-selection.md) calls `legacy_event_buffer`, owned by synthesis. It extends the event index around the surge peak and rainfall bounds (before the first rain and after the last significant rain block); reindexing adds missing rows, not observations, and can shift the extended index to a requested start. Current combined statistics read record windows instead; this helper is not a current synthesis route or a publication time axis.

## Place peaks and compose the water level

A carried delay goes straight to the shift calculation in the artifact's declared sign convention. Otherwise, the first applicable method in the configured lag sequence supplies the lag, measured as NTR peak time minus rain peak time. Later methods are not evaluated. For sampling and fitted lag methods, preflight checks the reached support declarations against the run; synthesis reads the supplied supports rather than measuring or fitting them. The timing routes separately select the peak definition and whether to truncate to observed support.

Tide routes use a recent-year donor date with a shift, match the month across all years, or read a donor-date window with both tide and separated NTR. A tide segment must cover every requested step with a reading; a pool with no complete segment yields `tide_pool_empty`. The decomposed route supplies its own residual window and refuses a second residual series at composition.

Current tide composition sums predicted tide, separated NTR and a finite mean-sea-level term. The legacy route sums tide and raw NTR and refuses a separate term. The scalar scenario term is the declared observed baseline, that baseline plus a configured rise, or a supplied projection at the event's reference time. An absolute projection is used directly; a relative projection is added once to the matching baseline. Replay recomputes from the recorded route, settings and reference time and rejects a changed input digest.

## Evaluate candidates and emit forcing

`synthesize()` preflights every supplied form and arm before evaluating any candidate. Per-candidate admission refusals have no executed attempt or replay token. An admitted candidate walks the supplied units until the first pass, exhaustion, or the configured attempt limit. Skips do not count as attempts. The split donor route counts compositions against that limit separately from driver rescalings and uses the gate's attribution to decide which search advances; the legacy policy does not use that attribution.

The ordinary row passes its granted CPU count to the orchestrator. Admission and seed registration happen in candidate order in the parent; for the split donor route, `donor_orders:<event_type>:<candidate_index>` keys each stochastic candidate's donor-order stream. Admitted attempt walks can run in forked workers. Collection restores original candidate order, including refusals, before assignment, so completion order and CPU count do not change the emitted slot sequence.

For catalog entries, `attempt()` composes the selected form, applies the window rule, then checks the final series. A composition failure returns no series and bypasses the gate. The configured rainfall window uses on-grid buffers and extends over positive rainfall and, where applicable, the NTR peak. The legacy per-type route uses legacy buffers and is refused for conventional design storms. The gate always checks series integrity and returns one primary failure; the legacy policy then checks only attainment, while the current policy also checks feasibility, duration, and any applicable enabled optional checks.

Stochastic mode evaluates the whole pool for each event type before assigning passing candidates to slots. The statistics table distinguishes rejected, assigned, and admissible-but-unassigned candidates; only assigned candidates emit series. Return-level mode emits each passing catalog entry under its design-event ID with no slot assignment. A candidate shortfall raises `SynthesisRunFailure` with the event type and candidate outcomes; a reached legacy snapshot guard raises the same exception with the guard identifier. Neither failure returns published outputs.

The publisher returns an in-memory xarray dataset, a candidate statistics frame with column attributes, and an optional attempt diagnostic frame. Each emitted event has its own `time__<key>` axis and `<key>__<variable>` names; non-applicable fields are metadata, not fabricated series. Event keys and form/arm must match the emitting statistics rows. This boundary does not write the downstream boundary-condition store.

The row wrapper writes the forcing dataset at the NetCDF root and the candidate table in `tables/statistics` in a separate NetCDF file. When the result carries an attempt diagnostic frame it writes `synthesis_diagnostic.nc` beside them, otherwise it removes an existing diagnostic file. The diagnostic is not a mandatory graph output.

## Handoff to frequency labelling

The [frequency labelling](../workflows/event-frequency-labelling.md) row declares both synthesis outputs as inputs, but opens neither when labelling is inactive (no frequency-assessment table or no fit). On an active run its generated-event reader takes only `assigned` rows from the `statistics` table and joins them to the forcing series by `emission_identity`. The identity must be a slot key (`{event_type}_{year}_{event_number}`), not a design-event ID. Duplicate assigned keys and keys present on only one side are errors. Rejected and admissible-but-unassigned draws are not realized events and supply no label inputs.

The reader treats a zero-byte input as empty for that side of the join, so the two empty synthesis stub outputs yield no generated events. That does not mean synthesis ran. If generated events are present, active labelling also requires the synthetic year count from `simulated_occurrence.json`.

## Handoff to generator validation

The [validation library](../workflows/generator-validation.md) requires both synthesis NetCDF-4 files and reads the `tables/statistics` group and the forcing root. Unlike the labelling reader, the validation library rejects either file when it is zero bytes. Its simulated-statistic input uses assigned rows' `__realized` columns and looks up each unique emission identity in the separately supplied `simulated_labels.json`; it does not infer the validation class from the candidate's event type.

The installed `generator_validation` body passes its graph inputs, including both synthesis files, to the validation library. It does not read the re-expressed boundary-condition publication. At the workflow boundary, a zero-byte upstream input produces an empty placeholder rather than invoking the validation readers.

See [System boundaries](../architecture/system-boundaries.md) for graph ownership and [Estate and revision](../configuration/estate-and-revision.md) for configuration and run preparation.
