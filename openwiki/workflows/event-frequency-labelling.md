---
type: workflow
title: Event-frequency labels and target intervals
description: How the labelling rule assigns univariate and joint return periods to observed and generated events, computes uncertainty, and writes grouped labels and univariate target bands.
tags: [event-frequency, labelling, return-period, netcdf, correspondence]
verified:
  - by: openwiki/0.9.0
    at: 2027-01-02T06:14:06.660Z
sources:
  - id: openwiki-source-0ef749bd915931c053482f60
    resource: repo://src/multidriver_swg/boundary_condition_output/label_tables.toml
  - id: openwiki-source-01aaf7f7fd43de6706409663
    resource: repo://src/multidriver_swg/event_frequency_assessment/generated.py
  - id: openwiki-source-f00a533552ba08fa8ae6866e
    resource: repo://src/multidriver_swg/event_frequency_assessment/intervals.py
  - id: openwiki-source-6b7dc4bbc5ca586e6157c8e7
    resource: repo://src/multidriver_swg/event_frequency_assessment/labelling.py
  - id: openwiki-source-ccbcb97d64bb5caa2f97deff
    resource: repo://src/multidriver_swg/event_frequency_assessment/multivariate.py
  - id: openwiki-source-3cacb88653612514272fc6bb
    resource: repo://src/multidriver_swg/event_frequency_assessment/pre_refactor_multivariate.py
  - id: openwiki-source-833513205ca6ee57d95ef779
    resource: repo://src/multidriver_swg/event_frequency_assessment/pre_refactor.py
  - id: openwiki-source-32de9fd94d381bb9c1c2ddea
    resource: repo://src/multidriver_swg/monte_carlo_design_storms/catalog_contract.py
  - id: openwiki-source-b27a2f93c215033e37aa355a
    resource: repo://src/multidriver_swg/workflow/graph.py
  - id: openwiki-source-7e6fcbe79be386d124a4a73d
    resource: repo://src/multidriver_swg/workflow/rule_bodies.py
  - id: openwiki-source-4502e3299f4e21e60492892a
    resource: repo://src/multidriver_swg/workflow/rule_runner.py
generated: { by: "omp", at: "2027-01-02T06:14:06.660Z" }
---

# Event-frequency labels and target intervals

`event_frequency_labelling` is downstream of [frequency fitting](../concepts/event-frequency-assessment.md) and [time-series synthesis](../concepts/timeseries-synthesis.md). It reads the run-start record and `exceedance_fits.json` to decide whether to do any labelling.

## Activation and event inputs

- **Inactive:** If the run has no `[event_frequency_assessment]` table or the fit artifact has no fit, the rule does not open the selection, event or occurrence documents. It writes two typed zero-row label tables and an inactive `univariate_target_intervals.json` with a reason, no forms and a null pair.
- **Active:** The rule validates the configured targets and forms, then resolves the selection's frequency table against the fit artifact before reading events. Each fitted statistic and duration needs a frequency entry and a variable mapping in `[event_frequency_assessment]`; entries for unfitted statistics are ignored. A statistic with one fitted method uses that method, while a statistic with both annual-maxima and peaks-over-threshold fits needs an explicit choice.
- Observed statistics come from `event_set.json`. Generated events come from **assigned** rows of ordinary synthesis's `synthesis_statistics.nc`, joined by emission identity to event series in `synthetic_forcing.nc`; duplicate assigned IDs and missing or extra series keys are errors. If there are generated events, an empty `simulated_occurrence.json` is an error: the synthetic-year count must come from its `year_count`, not from the number of events or the largest slot year.

## Assignment and label files

In current univariate assignment, generated-event statistics are computed from the realized forcing series and observed statistics come from the event set. For each event and selected statistic/duration the rule requires a row or an explicit `unlabelled` reason, not both. A generated event with only one sample, a missing variable, or a series too short for the requested window can yield a reason; a fitted window that is not a whole number of event time steps is an error. Observed or generated values below the selected fit's supported level are also unlabelled rather than assigned a return period.

Both label files use grouped NetCDF-4 with column nullability from the [label-table contract](boundary-condition-publication.md). `univariate_labels.nc` holds `labels_univariate`, keyed by `(event, statistic, duration)`, with a JSON `unlabelled` root attribute. `multivariate_labels.nc` holds `labels_multivariate`, keyed by `(event, statistic_subset, kind)`. On active runs its root attributes carry `unlabelled`, `unresolved`, `joint_query_points`, and `joint_query_replicates`.

## Current multivariate labels

The current side works class by class from `joint_model.json`. An absent or zero-byte model file supplies no classes and therefore no current multivariate rows; a malformed nonempty model is an error. `members` determines which model statistics are eligible, and `size-range` enumerates subsets of sizes 2 through `multivariate_max_subset_size`, capped at the member count. The subset key is a JSON array in model statistic order.

The `accepted-marginal` route reads marginal transformations and out-of-domain mass from `accepted_marginals.json`; the `observed` rate route uses `observed_occurrence.json` and its record-year count. The query uses the class's observed statistics from the event set and generated statistics from assigned rows' `<statistic>__realized` values where present, otherwise deriving them from the realized forcing when possible. Generated rows also carry the synthetic-year count.

Before drawing, the rule checks a class-local budget: sum events × subsets × query work over classes. With `K = joint_query_replicates`, current assignment contributes `K × joint_query_points` per event/subset; the current interval side adds `K × multivariate_bootstrap_replicates × joint_query_replicate_points`. A legacy side adds no joint vectors to the plan. Exceeding `multivariate_draw_budget` refuses the run before any draw.

The joint query estimates AND and OR exceedance together on a stream keyed by class, subset, and event. It uses the `poisson_annual` conversion: a per-event probability `p` and the observed class rate give an annual return period `1 / (1 − exp(−rate × p))`. Missing statistics leave the subset unlabelled. Under the `report` policy, unresolved all-zero counts produce an `unlabelled` entry without a row; unresolved all-hit counts keep the point row and add an `unresolved` entry.

With the current interval side and observed fit events that can be placed in record years plus an available class fit setting, `record_year_bootstrap` resamples observed years with replacement. Each class replicate refits its marginals and vine and re-estimates its rate. The rule re-queries each label under the refits; the bounds are absent when the supported share of all drawn replicates is below `min_valid_replicate_share`.

## Legacy multivariate labels and target selection

The pre-refactor assignment produces empirical AND/OR labels for generated events, carrying the synthetic-year count but no fitted interval or observed rate. Its target-interval side bootstraps simulated years and returns quantiles and picked events. The current target-interval side instead picks the labelled event closest to each target for each subset and kind. The rule calls the selected multivariate target-interval side but does not serialize its returned target result: multivariate bounds are stored on label rows, and `univariate_target_intervals.json` contains only univariate results.

## Target forms and legacy comparison

For each selected fit and configured target, the current `target_return_level` form evaluates the level at that target under each fitted replicate. The `target_return_period` form feeds those replicate levels through the **point** fit's return-period function. Fits without a law and replicates outside the relevant domain are counted separately; insufficient support can withhold a band, and unbounded period bounds are encoded as null with explicit flags.

Univariate assignment, univariate target intervals, multivariate assignment, and multivariate target intervals resolve [current or pre-refactor implementations](../concepts/legacy-correspondence.md) independently. An active run selecting any legacy side must supply the plotting convention and the legacy duplicate-value, interval-alpha and bootstrap-sample settings. In `univariate_target_intervals.json`, `forms` still come from the selected fits; the separate `pair` entry is present even for level-only publication. On the legacy univariate interval side it holds the empirical result and a current period-form comparison.

The univariate empirical interval bootstrap keys each replicate by the pair ID and replicate index. The labelling rule returns a seed origin only when it used keyed extensions; the runner records that origin in the rule's implementation identity.

## Design-storm labels are a separate projection

The labelling rule does not consume the Monte Carlo design ledger. The [design-storm catalog](design-storm-composition.md#hand-off-to-publication) projects labels by joining delivered attempts to complete targets: it copies the configured return period, scale and formulation from the target. An incomplete target contributes no projected labels, even if some attempts were delivered. This is not a frequency estimate from realized forcing and does not write either of the labelling rule's NetCDF files.
