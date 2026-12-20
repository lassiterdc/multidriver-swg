---
type: workflow
title: Event-frequency labels and target intervals
description: How the labelling rule joins selected frequency fits to observed and generated events, selects assignment and interval implementations independently, and writes grouped labels and target bands.
tags: [event-frequency, labelling, return-period, netcdf, correspondence]
verified:
  - by: openwiki/0.9.0
    at: 2026-12-20T05:24:00.409Z
sources:
  - id: openwiki-source-0ef749bd915931c053482f60
    resource: repo://src/multidriver_swg/boundary_condition_output/label_tables.toml
  - id: openwiki-source-01aaf7f7fd43de6706409663
    resource: repo://src/multidriver_swg/event_frequency_assessment/generated.py
  - id: openwiki-source-f00a533552ba08fa8ae6866e
    resource: repo://src/multidriver_swg/event_frequency_assessment/intervals.py
  - id: openwiki-source-6b7dc4bbc5ca586e6157c8e7
    resource: repo://src/multidriver_swg/event_frequency_assessment/labelling.py
  - id: openwiki-source-833513205ca6ee57d95ef779
    resource: repo://src/multidriver_swg/event_frequency_assessment/pre_refactor.py
  - id: openwiki-source-7e6fcbe79be386d124a4a73d
    resource: repo://src/multidriver_swg/workflow/rule_bodies.py
  - id: openwiki-source-4502e3299f4e21e60492892a
    resource: repo://src/multidriver_swg/workflow/rule_runner.py
generated: { by: "omp", at: "2026-12-20T05:24:00.409Z" }
---

# Event-frequency labels and target intervals

`event_frequency_labelling` is downstream of [frequency fitting](../concepts/event-frequency-assessment.md) and [time-series synthesis](../concepts/timeseries-synthesis.md). It reads the run-start record and `exceedance_fits.json` to decide whether to do any labelling.

## Activation and event inputs

- **Inactive:** If the run has no `[event_frequency_assessment]` table or the fit artifact has no fit, the rule does not open the selection, event or occurrence documents. It writes two typed zero-row label tables and an inactive `univariate_target_intervals.json` with a reason, no forms and a null pair.
- **Active:** The rule validates the configured targets and forms, then resolves the selection's frequency table against the fit artifact before reading events. The selection must name the fitted statistics; a statistic with one fitted method uses that method, while a statistic with both annual-maxima and peaks-over-threshold fits needs an explicit choice.
- Observed statistics come from `event_set.json`. Generated events come from **assigned** rows of `synthesis_statistics.json`, joined by emission identity to `synthetic_forcing.json`; missing or extra series keys are errors. If there are generated events, an empty `simulated_occurrence.json` is an error: the synthetic-year count must come from its `year_count`, not from the number of events or the largest slot year.

## Assignment and label files

In current assignment, generated-event statistics are computed from the realized forcing series and observed statistics come from the event set. For each event and selected statistic/duration the rule requires a row or an explicit `unlabelled` reason, not both. A missing generated variable or a series too short for the requested window can yield a reason; a fitted window that is not a whole number of event time steps is an error.

`univariate_labels.nc` holds the `labels_univariate` group keyed by `(event, statistic, duration)` and stores the JSON `unlabelled` list in a root attribute. The grouped NetCDF-4 writer gets column nullability from the [label-table contract](../workflows/boundary-condition-publication.md). `multivariate_labels.nc` also has a declared group and typed columns, but the labelling rule writes zero rows to it even when univariate labelling is active.

## Target forms and legacy comparison

For each selected fit and configured target, the current `target_return_level` form evaluates the level at that target under each fitted replicate. The `target_return_period` form feeds those replicate levels through the **point** fit's return-period function. Fits without a law and replicates outside the relevant domain are counted separately; insufficient support can withhold a band, and unbounded period bounds are encoded as null with explicit flags.

Assignment and the target-period interval pair resolve [current or pre-refactor implementations](../concepts/legacy-correspondence.md) independently. An active run selecting either legacy side must supply the plotting convention and the legacy duplicate-value, interval-alpha and bootstrap-sample settings. The JSON `forms` still come from the selected fits; the separate `pair` entry is present even for level-only publication. On the legacy interval side it holds the empirical result and a current period-form comparison.

The empirical interval bootstrap keys each replicate by the pair ID and replicate index. The labelling rule returns a seed origin only when it used keyed extensions; the runner records that origin in the rule's implementation identity.
