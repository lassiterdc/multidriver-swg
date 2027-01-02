---
type: concept
title: Univariate event-frequency assessment
description: Record-year exposure, annual maxima and threshold exceedances, persisted fits, return levels, and the event-selection checkpoint.
tags: [frequency-analysis, return-levels, bootstrap, workflow]
verified:
  - by: openwiki/0.9.0
    at: 2027-01-02T06:14:06.660Z
sources:
  - id: openwiki-source-fe24b01cf79121f927abed14
    resource: repo://src/multidriver_swg/event_frequency_assessment/artifact.py
  - id: openwiki-source-537855d51c8182373b454e4d
    resource: repo://src/multidriver_swg/event_frequency_assessment/checkpoint.py
  - id: openwiki-source-57dcd60d8228c6aad811189b
    resource: repo://src/multidriver_swg/event_frequency_assessment/conversions.py
  - id: openwiki-source-1d1a67c887dbbd4b9eb92913
    resource: repo://src/multidriver_swg/event_frequency_assessment/fit.py
  - id: openwiki-source-7310326b0c21779ecd3dc869
    resource: repo://src/multidriver_swg/event_frequency_assessment/levels.py
  - id: openwiki-source-ccbcb97d64bb5caa2f97deff
    resource: repo://src/multidriver_swg/event_frequency_assessment/multivariate.py
  - id: openwiki-source-3ad775d3759cea5be782942b
    resource: repo://src/multidriver_swg/event_frequency_assessment/sample.py
  - id: openwiki-source-499e980284684fb25ff57c00
    resource: repo://src/multidriver_swg/event_occurrence_modelling/record_years.py
  - id: openwiki-source-25290b03ffd0ff9b1612d14f
    resource: repo://src/multidriver_swg/interactive_decision_support/adapters/frequency.py
  - id: openwiki-source-95a66f4e0ec9912a98cc899b
    resource: repo://src/multidriver_swg/monte_carlo_design_storms/design_inputs.py
  - id: openwiki-source-daf4751ab732654a5a7adc3d
    resource: repo://src/multidriver_swg/monte_carlo_design_storms/row.py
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
generated: { by: "omp", at: "2027-01-02T06:14:06.660Z" }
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

The version 2 artifact stores the SHA-256 of the input file bytes and one record per statistic, duration, and method. Each entry persists the point law, replicate laws or failure states, and the counts needed to evaluate rates. It also publishes the fitted sample, fit measures (nonfinite measures become `null`), and annual levels at supported periods from the fixed 2–500 year grid for comparison and plotting. Level calculation uses the laws, not those display fields. The reader refuses other schema versions, duplicate fits and inconsistent laws or identifiers. It recomputes the fit identifier from the record ID, statistic (including duration), method, family, estimator, interval method, and annual-maxima year rule when applicable. The run seed and fit identifier key a per-fit bootstrap stream, independent of fit order.

When `event_frequency_labelling` is among the run-start targets, the checkpoint reader checks every fitted statistic. Otherwise it checks only fitted statistics read by the configured event-selection methods. A choice must match the fitted family and must name the method when both methods fitted the statistic.

A missing or unusable choice cuts downstream targets, not the fit itself. A targeted `ids_frequency` report can remain after the cut: it needs no selection of its own and reads only `exceedance_fits.json`. The view compares fitted families or method–family pairs by statistic and duration using the published evidence. Resuming with usable choices can clear this cut, subject to the remaining selection and workflow requirements.

A run without the assessment table writes a valid empty `fits` list and still hashes the input file. A configured table with no enabled members likewise yields no fits. With enabled members, the fit requires run-start event definitions for thinning and censoring and reads the covered-day calendar and variable-specific candidates and floors from `observed_record.json`, written by the registered priority-merge assembly row after the pooling licence checkpoint.

The later [event-frequency labelling workflow](../workflows/event-frequency-labelling.md) consumes the fits alongside observed events and synthesis artifacts. Its registered body writes `univariate_labels.nc`, `multivariate_labels.nc` and `univariate_target_intervals.json`; it does not refit the checkpoint's laws. With no assessment table or no fits it writes empty label tables and an inactive interval document.

The later `marginal_distribution_fitting` rule fits candidate distributions to modelled statistics in `event_set.json`, not the assembled record's duration-specific exceedance candidates. `marginal_acceptance` then applies the recorded marginal choices and publishes accepted fits, copula input, lag supports and the modelled-statistic vocabulary. A usable frequency choice can clear the earlier checkpoint but does not choose or accept a marginal fit.

## Design-storm handoff and annual conversion

The [design-storm sampler](design-storm-sampling.md) looks up an `exceedance_fits.json` record by fit identifier and requires the configured coordinate to match the record's statistic key. It exposes that fit to the sampler only as an **annual inverse**, including for peaks over threshold. In contrast, event-selection `level_maps` uses the **average-recurrence** inverse for peaks over threshold. The stored law is not a per-event CDF or quantile for joint level-set placement or companion draws.

For a joint design with appropriate per-event inputs, `joint_exceedance_probability()` evaluates a vector of marginal non-exceedance probabilities using the regular dependence evaluator. It returns the per-event probability and gradient, and also an annual period if given both a conversion and its scale. The evaluator is separate from annualisation; a conversion barred for the target is refused before the copula is evaluated.

An annual period is the reciprocal of the probability of **at least one** exceedance in a year, not the mean time between exceedances. The shipped conversions for per-event exceedance probability $p$ are:

| Conversion | Scale | Annual period |
| --- | --- | --- |
| `poisson_annual` | Poisson event rate $\lambda$ per year | $1/(1-\exp(-\lambda p))$ |
| `fixed_annual_count` | Fixed whole count $n>0$ per year | $1/(1-(1-p)^n)$ |

`poisson_annual` refuses an `average_recurrence` target. A zero Poisson rate gives an infinite forward period and cannot be inverted. Both inverses require a finite period greater than one year and a resulting probability strictly inside $(0,1)$; neither snaps an unsupported target to an endpoint. Rates and counts must be finite and representable, and a fixed count must be a positive integer. Conversion errors name the offending input, including non-finite scales or integers too large to convert to a float.

## Related pages

- [Event selection](event-selection.md)
- [Monte Carlo design-storm sampling](design-storm-sampling.md)
- [Marginal distribution fitting](marginal-distribution-fitting.md)
- [Observed record](observed-record.md)
- [Event occurrence](event-occurrence.md)
- [Joint dependence modelling](dependence-modelling.md)
- [Model selection](../configuration/model-selection.md)
- [Run lifecycle](../workflows/run-lifecycle.md)
