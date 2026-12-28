---
type: concept
title: Monte Carlo design-storm sampling
description: How configured return periods become attempt vectors or modal products, what the level intervals mean, and which artifacts the workflow can supply.
tags: [design-storms, return-periods, sampling, uncertainty]
verified:
  - by: openwiki/0.9.0
    at: 2026-12-28T14:47:42.981Z
sources:
  - id: openwiki-source-642add6b4a8bd8436dd0bc71
    resource: repo://docs/usage.md
  - id: openwiki-source-87c507ae95b8920b91b3c72f
    resource: repo://src/multidriver_swg/monte_carlo_design_storms/companions.py
  - id: openwiki-source-cbcf88ccd16d13117580636e
    resource: repo://src/multidriver_swg/monte_carlo_design_storms/design_source.py
  - id: openwiki-source-191644e667a822adf1877512
    resource: repo://src/multidriver_swg/monte_carlo_design_storms/ledger.py
  - id: openwiki-source-2c06dfbb4275e94d1794813d
    resource: repo://src/multidriver_swg/monte_carlo_design_storms/most_likely.py
  - id: openwiki-source-088fc698afd9f5684c2eca2f
    resource: repo://src/multidriver_swg/monte_carlo_design_storms/placement.py
  - id: openwiki-source-daf4751ab732654a5a7adc3d
    resource: repo://src/multidriver_swg/monte_carlo_design_storms/row.py
  - id: openwiki-source-8eb88a2e101c6c34d3796fc6
    resource: repo://src/multidriver_swg/monte_carlo_design_storms/sampling_config.py
  - id: openwiki-source-8c325eded4edfbc54b76de59
    resource: repo://src/multidriver_swg/monte_carlo_design_storms/target_level.py
  - id: openwiki-source-9fd8395f8476d3a6a9ae6a66
    resource: repo://src/multidriver_swg/monte_carlo_design_storms/timing_draw.py
  - id: openwiki-source-88af7f9962049e47542f191c
    resource: repo://src/multidriver_swg/monte_carlo_design_storms/uncertainty.py
  - id: openwiki-source-59e6be9112fc0c37a920b404
    resource: repo://src/multidriver_swg/monte_carlo_design_storms/vectors.py
  - id: openwiki-source-c7dd7424a5e091be0ce95938
    resource: repo://src/multidriver_swg/workflow/design_graph.py
  - id: openwiki-source-5e9410740dc9e2cc20ec239e
    resource: repo://src/multidriver_swg/workflow/fingerprint.py
  - id: openwiki-source-b27a2f93c215033e37aa355a
    resource: repo://src/multidriver_swg/workflow/graph.py
  - id: openwiki-source-7e6fcbe79be386d124a4a73d
    resource: repo://src/multidriver_swg/workflow/rule_bodies.py
  - id: openwiki-source-bf0baac1e6499a4b9ba451d5
    resource: repo://src/multidriver_swg/workflow/run_graph.py
generated: { by: "omp", at: "2026-12-28T14:47:42.981Z" }
---

# Monte Carlo design-storm sampling

The sampler constructs forcing **targets**, not time series. It starts from fitted levels at a configured return period, not from events drawn by the stochastic generator. The [composition library](../workflows/design-storm-composition.md) starts from a supplied vector or a conventional catalog entry with magnitudes already specified; it does not determine the target's return period or placement law.

## Configuration and dependency resolution

`[monte_carlo_design_storms]` selects a registered design source: `inline` reads `selections` and `targets` from the table; `file` reads them from JSON or TOML, resolving relative paths from the run configuration's directory. Both take `coordinates` from the configuration to identify statistic units, driver roles and, where needed, durations and quantities. Unknown source keys are refused.

Each target names its formulation. Other applicable choices resolve from the target or design settings, otherwise from the corresponding registry default. The target record distinguishes configured choices from defaults. An unregistered name is an error, not a request for the default. The resolved read set is the union of magnitude, companion and temporal inputs: only the selected routes introduce an occurrence record, copula, lag-related input or donor index. The configured graph declares the union across targets; the sampler checks its serialized read set against the engine inputs.

`magnitude_key` identifies the magnitude design; `target_id` also distinguishes temporal and synthesis choices. Placement and companion streams are keyed by run seed, magnitude key, stream name and attempt index. Timing instead uses the target ID. Changing only the temporal design can therefore preserve the paired magnitude draws without sharing the timing stream. Reordering targets or refusing one attempt does not shift later streams.

## From return period to placed magnitudes

- A fitted univariate target uses the named marginal fit's annual inverse at the configured period. A component-wise target evaluates each marginal inverse and labels the marginal periods separately; it does not claim a joint period.
- A fitted joint AND or OR target converts the configured period to a per-event probability using its occurrence model, conversion and scale. Placement solves for marginal probabilities on the curve where the copula's regular joint exceedance equals that probability. It does not sample unconstrained copula draws and keep near misses.
- The joint solver brackets the level along an anti-diagonal chart. The thin-band and density-times-arc-length laws assign different weights along that curve. A draw inverts the selected cumulative weight, refines the point to the solver tolerance, applies per-event marginal quantiles and records the residual and checked return period. An unresolved or singular level, non-finite evaluation or zero-mass table is refused rather than replaced with another law.

Companions use a separate conditional draw from the return-period copula given the placed coordinates. Timing, if requested, uses an auxiliary copula conditioned on the values it shares with the placed target and companions. The lag requires its own quantile function and is carried with its sign convention into synthesis; it is not a coordinate in the return-period calculation.

## Vectors, attempts and modal products

Before drawing for a target, `run_row` admits its inputs, binds its statistics to synthesis roles and prepares timing. Binding matches statistic identity, unit and duration; the audit scope can carry an otherwise unattainable coordinate without making it a forcing constraint. After placement and companion draws, vector completion records the timing result and checks attainability. For example, two maximum accumulations on the same driver and unit must obey the lower and upper bounds implied by their window durations. An admitted vector maps directly to `SynthesisInput`; a refused attempt is not redrawn.

The sampler publishes `design_storm_targets.json` (one row per target in design order), `design_storm_attempts.json` (one terminal row per `design_event_id`) and `design_storm_modal_vectors.json` (one modal row per requesting target). An attempt retains values it already obtained if a later step fails. Synthesis outcomes and interval data are not written into the attempt ledger by the sampler.

The modal product is separate from the Monte Carlo sample and its counts. For a joint target it maximizes physical-space joint density along the fitted level set, including the marginal densities. Companion modes require the full complement of copula statistics. The product undergoes the same vector binding and attainability checks but has no attempt index or timing draw. This is distinct from selecting the `most_likely_point` *placement law*, which can place the magnitude of every configured attempt at the same point.

## Uncertainty at a fixed period

The [frequency assessment](event-frequency-assessment.md) supplies the fitted levels; the uncertainty APIs put an interval on the **level**, not on the configured period. Attempts use point fits. Univariate intervals evaluate each stored replicate's own annual inverse at that period and count invalid fits or unsupported periods rather than substituting replicates.

A joint interval uses a versioned, seeded plan drawn from all observed record years, including zero-event years. Owner refits join by replicate ID and must use the plan's ordered year list. `fixed_rate` holds the occurrence rate at the point fit; `resampled_rate` refits it on the same years. Each replicate finds its crossing along the same physical-space ray through the point-fit placement. The interval is pointwise along that ray, not a confidence region. No bounds are published for no replicates, insufficient valid share or coincident bounds. These interval routines are library capabilities; the sampler row does not run them.

## Installed workflow boundary

- Without a design table, the registered sampler reads nothing and writes empty structured target and ledger files. The sampler and publisher fingerprints include the resolved design and coordinates when configured, even when a design edit does not change the edges.
- A companion-free univariate target can use a stored annual fit from `exceedance_fits.json`. The configured statistic must match the fit's own key, such as `window_mean@24h`; an existing identifier for a different statistic is refused.
- Joint level-set and companion routes need per-event marginals, which the stored annual fits do not supply. The sampler reads the named `<identifier>.json` copulas as individual artifacts. The final `dependence_modelling` row still writes placeholders for those files; the registered `dependence_diagnostics` row publishes candidate evidence, not fitted copula artifacts for the sampler. The timing route additionally lacks a producer for the lag quantile function. These library routes need inputs the installed graph does not provide.
- The design synthesis and publication rows remain stubs. The sampler's files are not a forcing time series or a published catalog; see [Boundary-condition publication](../workflows/boundary-condition-publication.md) for the separate publication contract.
