---
type: concept
title: Univariate event-frequency assessment
description: Record-year exposure, annual maxima and threshold exceedances, persisted fits, return levels, and the event-selection checkpoint.
tags: [frequency-analysis, return-levels, bootstrap, workflow]
verified:
  - by: openwiki/0.9.0
    at: 2026-12-22T05:37:45.681Z
sources:
  - id: openwiki-source-fe24b01cf79121f927abed14
    resource: repo://src/multidriver_swg/event_frequency_assessment/artifact.py
  - id: openwiki-source-537855d51c8182373b454e4d
    resource: repo://src/multidriver_swg/event_frequency_assessment/checkpoint.py
  - id: openwiki-source-1d1a67c887dbbd4b9eb92913
    resource: repo://src/multidriver_swg/event_frequency_assessment/fit.py
  - id: openwiki-source-7310326b0c21779ecd3dc869
    resource: repo://src/multidriver_swg/event_frequency_assessment/levels.py
  - id: openwiki-source-3ad775d3759cea5be782942b
    resource: repo://src/multidriver_swg/event_frequency_assessment/sample.py
  - id: openwiki-source-499e980284684fb25ff57c00
    resource: repo://src/multidriver_swg/event_occurrence_modelling/record_years.py
  - id: openwiki-source-7030645839129425893ea6ad
    resource: repo://src/multidriver_swg/run_configuration/main_configuration.py
  - id: openwiki-source-b27a2f93c215033e37aa355a
    resource: repo://src/multidriver_swg/workflow/graph.py
  - id: openwiki-source-7e6fcbe79be386d124a4a73d
    resource: repo://src/multidriver_swg/workflow/rule_bodies.py
  - id: openwiki-source-685829dfcc70e72379d29f44
    resource: repo://src/multidriver_swg/workflow/ruling_stop.py
  - id: openwiki-source-1d27f6195bd3e6ecb6f6a9b5
    resource: repo://src/multidriver_swg/workflow/Snakefile
generated: { by: "omp", at: "2026-12-22T05:37:45.681Z" }
---

# Univariate event-frequency assessment

`event_frequency_fit` is the second Snakemake checkpoint. It reads `observed_record.json`, writes `exceedance_fits.json`, and makes fitted return levels available to event selection. It does not estimate a joint model or label synthetic events.

## Configuration and exposure

`[event_frequency_assessment]` declares membership and the methods for each configured duration, along with the plotting convention, estimator, interval method, bootstrap count, and minimum valid replicate share. Each peaks-over-threshold duration needs a threshold. The row fits trailing-mean statistics for enabled rainfall or surge members. It refuses two variables fitted at the same duration because the persisted key is the statistic and duration, not the variable.

The fit reads the compute tables and seed captured in the run-start record, not the source TOML. The assembled input supplies covered days and per-variable candidates with their statistics and candidate floors. The row keeps record years whose uncovered-day count is strictly below `event_occurrence_modelling.missing_day_limit`, using the configured `year_start`. Candidates are assigned by start time; those outside kept years do not contribute. Both sample builders thin at the duration-specific fit separation using the event-identification library's independence rules.

| Method | Sample and exposure | Level scale |
| --- | --- | --- |
| `annual_maxima` | Highest retained candidate in each kept year, with empty years represented explicitly. An applied rainfall floor is divided by duration in hours; a surge floor is used as-is. Without a floor, the variable's inactive level supplies the censoring level. | Annual exceedance probability inverted to a period. |
| `peaks_over_threshold` | Positive excesses above the configured threshold; equality does not count. Empty years remain in the exposure denominator, so the rate is exceedances divided by kept years. | Average recurrence; the inverse rejects periods below the reciprocal of the exceedance rate. The law exposes a separate annual-scale inverse. |

## Fitting and uncertainty

The shipped families are GEV for annual maxima and generalized Pareto for peaks over threshold. The row fits exactly one family per statistic and method. For annual maxima, `censored` uses left-censored maximum likelihood for empty years and values below the censoring level. `mixture` fits the above-cutoff law with truncation and carries the censored-year share separately. `candidate_maxima` treats below-cutoff candidate maxima as exact and carries only empty years in that share; it estimates candidate maxima, not the same population as the censored route. The fit library exposes maximum likelihood and L-moments; L-moments do not handle censoring.

Intervals use either whole-record-year resampling or a parametric bootstrap of the configured estimand. A failed replicate is recorded with its reason, not replaced. A valid law can still be unable to give a level at a requested period. `level_maps` emits a point map and one map for each replicate index usable for **all** requested statistics. If the common valid share is too low, it emits only the point map and marks the band unavailable.

## Artifact, stream, and selection

The artifact stores the SHA-256 of the input file bytes and one record per statistic, duration, and method. It persists the point law, replicate laws or failure states, and counts needed to evaluate rates, not the raw sample or diagnostic scores. Its reader refuses unknown schemas, duplicate fits, and inconsistent laws or identifiers. The fit identifier hashes the record ID, statistic (including duration), method, family, estimator, interval method, and annual-maxima year rule when applicable. The row uses the run's seed and the fit identifier to obtain a per-fit bootstrap stream; it does not use a single stream consumed in fit order.

The checkpoint reader asks only about the fitted statistics that the configured event-selection methods read. A choice must match the fitted family and, when both methods fitted that statistic, must name the method. A non-empty answer excludes the checkpoint's downstream targets, not the fit output itself. A run resumed with usable choices can continue beyond that cut, subject to the remaining selection and workflow requirements.

A run without the assessment table writes a valid empty `fits` list and still hashes the input file. This is not a successful calibration. For configured members, the fit reads the covered-day calendar and variable-specific candidates and floors from `observed_record.json`, written by the registered priority-merge assembly row after the pooling licence checkpoint. It also needs the run-start event definitions for thinning and censoring.

The later [event-frequency labelling workflow](../workflows/event-frequency-labelling.md) consumes the fits alongside observed events and synthesis artifacts. Its registered body writes `univariate_labels.nc`, `multivariate_labels.nc` and `univariate_target_intervals.json`; it does not refit the checkpoint's laws. With no assessment table or no fits it writes empty label tables and an inactive interval document.

The later `marginal_distribution_fitting` rule fits candidate distributions to modelled statistics in `event_set.json`, not the assembled record's duration-specific exceedance candidates. `marginal_acceptance` then applies the recorded marginal choices and publishes accepted fits, copula input and lag supports. A usable frequency choice can clear the earlier checkpoint but does not choose or accept a marginal fit.

## Related pages

- [Event selection](event-selection.md)
- [Marginal distribution fitting](marginal-distribution-fitting.md)
- [Observed record](observed-record.md)
- [Event occurrence](event-occurrence.md)
- [Joint dependence modelling](dependence-modelling.md)
- [Model selection](../configuration/model-selection.md)
- [Run lifecycle](../workflows/run-lifecycle.md)
