---
type: workflow
title: Validate generated forcing against the observed record
description: Trace the workflow's published inputs and method sides through comparison cells to the schema-checked generator validation record.
tags: [generator-validation, diagnostics, observed-record, synthetic-forcing]
verified:
  - by: openwiki/0.9.0
    at: 2027-01-02T06:14:06.660Z
sources:
  - id: openwiki-source-d3d1000fc9a1ee02f232a7ee
    resource: repo://src/multidriver_swg/dependence_modelling/cvm.py
  - id: openwiki-source-5a81d5ad29578083a9f10737
    resource: repo://src/multidriver_swg/dependence_modelling/diagnostics.py
  - id: openwiki-source-549dc7d982de89500d60a2f7
    resource: repo://src/multidriver_swg/generator_validation/cells.py
  - id: openwiki-source-610a14e4e1f44c5e57959f11
    resource: repo://src/multidriver_swg/generator_validation/inputs.py
  - id: openwiki-source-742de569ca2207a53bbe0c58
    resource: repo://src/multidriver_swg/generator_validation/qualification.py
  - id: openwiki-source-5f121377ec661c6274c447dd
    resource: repo://src/multidriver_swg/generator_validation/record.py
  - id: openwiki-source-1b8eff5693fa356dda2d04f3
    resource: repo://src/multidriver_swg/generator_validation/replication.py
  - id: openwiki-source-a0d3486eacfaba78aeec3daf
    resource: repo://src/multidriver_swg/generator_validation/routes.py
  - id: openwiki-source-900b7bcace9a83f152c4a8db
    resource: repo://src/multidriver_swg/generator_validation/rule.py
  - id: openwiki-source-60d203e89fd4a0a2d268f221
    resource: repo://src/multidriver_swg/generator_validation/series_figures.py
  - id: openwiki-source-6d2d472a9b8b98ea13bedbcd
    resource: repo://src/multidriver_swg/generator_validation/series.py
  - id: openwiki-source-38f344696798e1bcc39198d5
    resource: repo://src/multidriver_swg/generator_validation/shared_tests.py
  - id: openwiki-source-3b4da204e66d735e318b1529
    resource: repo://src/multidriver_swg/generator_validation/validation_results.schema.json
  - id: openwiki-source-8ffbded8b1ae5fcc3419901f
    resource: repo://src/multidriver_swg/workflow/bodies/generator_validation.py
  - id: openwiki-source-61e0e937bbb1cca2a831c2be
    resource: repo://src/multidriver_swg/workflow/bodies/simulated_event_typing.py
  - id: openwiki-source-b27a2f93c215033e37aa355a
    resource: repo://src/multidriver_swg/workflow/graph.py
  - id: openwiki-source-7e6fcbe79be386d124a4a73d
    resource: repo://src/multidriver_swg/workflow/rule_bodies.py
  - id: openwiki-source-4502e3299f4e21e60492892a
    resource: repo://src/multidriver_swg/workflow/rule_runner.py
  - id: openwiki-source-de9274ba9e42deec3d3631b9
    resource: repo://src/multidriver_swg/workflow/stubs.py
generated: { by: "omp", at: "2027-01-02T06:14:06.660Z" }
---

# Validate generated forcing against the observed record

The computed Snakemake `generator_validation` row calls `generator_validation.rule.run_validation` with twelve published inputs, the run's routes and seed, and its two method-side selections. It reads the ordinary synthesis outputs directly, not the downstream `boundary_conditions.nc` container. Its only declared output is `validation_results.json`; an upstream zero-byte input takes the stub path, which writes an empty output and does not return a seed origin.

The executable [dependence diagnostics](../concepts/dependence-diagnostics.md) row uses `[generator_validation]` routes for its candidate margin screens and pairwise rank tests. It writes an empty class record without drawing if that table is absent or either upstream input is zero bytes. Its output is `dependence_diagnostics.json`, not a generator validation record.

## Bind the published inputs

Pass a filename-to-path mapping or a loaded `ValidationInputs`, an output path or mapping naming `validation_results.json`, the run's `SeedKeyring`, and resolved `ValidationRoutes` or a `[generator_validation]` table. The table requires `tau_statistic`; the default report, battery, reuse and series routes are `monte_carlo_p_value`, `legacy_seven`, `descriptive`, and `no_bound`. Unknown routes and invalid route settings are refused before drawing.

Snakemake resolves `generator-validation.pairwise-tau-test` and `generator-validation.two-sample-tests` independently. The current sides use configured routes; selecting `pre_refactor` passes the registered legacy function for that pair and records the legacy method identity on its results. The `legacy_seven` battery route name alone does not select the pre-refactor function.

| Input role | Required artifact names |
|---|---|
| Observed series and event statistics | `observed_record.json`, `event_set.json` |
| Record-year counts and simulation bookkeeping | `observed_occurrence.json`, `simulated_occurrence.json`, `event_slots.json`, `candidate_pools.json`, `rejected_draws.json` |
| Assignment and forcing | `synthesis_statistics.nc`, `synthetic_forcing.nc`, `simulated_labels.json` |
| Evidence and cell membership | `commensurability.json`, `modelled_statistics.json` |

The statistics input is the NetCDF-4 `tables/statistics` table and forcing is a NetCDF-4 dataset. The validation reader selects only assigned rows, joins each unique emission identity to its published class label, and uses `__realized` statistics rather than target values. Missing or duplicate assigned identities and missing labels are input errors.

Upstream, `simulated_event_typing` reconciles assigned rows with the slots and applies the observed rain and surge criteria to realized modelled statistics using its selected typing side. It writes `simulated_labels.json` and `commensurability.json`, retaining observed evidence from the event set. Assigned events labelled `none` are counted in the validation record but do not enter a class sample.

## Read the cell evidence

For each class in `modelled_statistics.json`, the rule builds one comparison cell per modelled statistic, per unordered statistic pair, and for yearly counts. Each cell receives two separately keyed streams, `cell:{id}:inputs` and `cell:{id}:test`, so resampling and battery-test randomness have separate identities. The battery compares individual statistic distributions and yearly counts; the rank comparison uses paired rows. The cell runs two pooled-simulation resamples at the observed sample length for its replication summary. See [dependence diagnostics](../concepts/dependence-diagnostics.md) for the shared tests.

The shared pairwise rank test sizes its reference tables to the observed pair's complete rows. A short reference is `not tested`; a size match alone is not enough for a calibrated decision. The observed pair must have no missing rows and the reference must declare both an observation contract and exchangeability. The ordered two-sample battery is also shared with dependence modelling and reports not-tested rows for empty samples or undefined statistics.

Eligibility statements distinguish reuse through model fitting, resampled occurrence years, and historical donors. The registered `descriptive` reuse route supplies no matched null, so a tested result is descriptive evidence, not a calibrated decision. A `not tested` row gives a reason instead. `attempted` counts all replicate outcomes, `tested` counts those the test could evaluate, and `eligible` counts tested replicates with a decision under the reuse qualification. With no eligible replicates the summary gives a reason, not a rejection count or rate. When eligible replicates exist, the rate uses that denominator and a Wilson interval is added only if the replicate design states conditional independence and a common rejection probability. The shipped cell designs claim neither.

## Inspect series and save the outputs

The series contributor aligns rain from its first positive step, trimming to the positive-rain extent and filling gaps with zero. Coastal series retain all steps and align on the surge peak when defined, otherwise the first step. It supplies series statistic rows and figures such as donor-group envelopes, donor-reuse counts, and examples from the most reused donor. `no_bound` adds no assessment fields; `configured_bounds` can flag computed statistic rows outside a named range. Neither produces a run verdict.

The rule composes comparison rows, comparison figures, then series rows and figures in fixed contributor order. The writer checks JSON values and the shipped schema before writing `validation_results.json`, including `carries_run_verdict: false`, the unlabelled-event counts, the comparison-kind eligibility statements, and the evidence rows. Report names must be unique and bare; a direct caller must provide `save(figure, name)` when figures exist. The callback runs only after the record has been written, so a callback failure does not roll back the JSON file. The workflow declares no figure outputs or report items and supplies a callback that discards the figures. On success the library returns the keyring's `SeedOrigin`, which the workflow runner persists with the row identity.

## Related pages

- [Time-series synthesis](../concepts/timeseries-synthesis.md)
- [Boundary-condition publication](boundary-condition-publication.md)
- [Verification environments and available evidence](../testing/verification-map.md)
