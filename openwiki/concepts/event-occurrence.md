---
type: concept
title: Event occurrence, slots, and candidate supply
description: How calendar coverage and classified events become annual counts, simulated event slots, and type-specific candidate pools for synthesis.
tags: [event-occurrence, coverage, simulation, sampling]
verified:
  - by: openwiki/0.9.0
    at: 2027-01-02T06:14:06.660Z
sources:
  - id: openwiki-source-b98a31da6c93ba1cdb628ccb
    resource: repo://docs/main-configuration.md
  - id: openwiki-source-6360d56876b4b5e5230474e3
    resource: repo://src/multidriver_swg/boundary_condition_output/checks.toml
  - id: openwiki-source-3f8b939c6c47fb055088ad65
    resource: repo://src/multidriver_swg/boundary_condition_output/counts.py
  - id: openwiki-source-1f0e6350284393662b2d8414
    resource: repo://src/multidriver_swg/boundary_condition_output/year_count.py
  - id: openwiki-source-776546cd08e327c5d67b2c65
    resource: repo://src/multidriver_swg/dependence_modelling/fit.py
  - id: openwiki-source-3c408f5f548517cb55b2580a
    resource: repo://src/multidriver_swg/event_occurrence_modelling/candidate_supply.py
  - id: openwiki-source-5ecb7f1965f3f4ae30c4ac49
    resource: repo://src/multidriver_swg/event_occurrence_modelling/count_routes.py
  - id: openwiki-source-8244f8941af7abd7e095720b
    resource: repo://src/multidriver_swg/event_occurrence_modelling/event_slots.py
  - id: openwiki-source-7683214778233e593b6aa362
    resource: repo://src/multidriver_swg/event_occurrence_modelling/observed_occurrence.py
  - id: openwiki-source-c279fbb1dac96a07edb2c9a4
    resource: repo://src/multidriver_swg/event_occurrence_modelling/occurrence_record.py
  - id: openwiki-source-499e980284684fb25ff57c00
    resource: repo://src/multidriver_swg/event_occurrence_modelling/record_years.py
  - id: openwiki-source-1d3f9918f6fcdf5f3f6e47a8
    resource: repo://src/multidriver_swg/marginal_distribution_fitting/candidate_fitting.py
  - id: openwiki-source-daf4751ab732654a5a7adc3d
    resource: repo://src/multidriver_swg/monte_carlo_design_storms/row.py
  - id: openwiki-source-88af7f9962049e47542f191c
    resource: repo://src/multidriver_swg/monte_carlo_design_storms/uncertainty.py
  - id: openwiki-source-62fcd54400593fae524757b0
    resource: repo://src/multidriver_swg/timeseries_synthesis/orchestrator.py
  - id: openwiki-source-eb68fdddbdee5c63e59e0862
    resource: repo://src/multidriver_swg/workflow/bodies/event_occurrence.py
  - id: openwiki-source-c7dd7424a5e091be0ce95938
    resource: repo://src/multidriver_swg/workflow/design_graph.py
  - id: openwiki-source-b27a2f93c215033e37aa355a
    resource: repo://src/multidriver_swg/workflow/graph.py
  - id: openwiki-source-f0ef694cda92c207cdb31d2a
    resource: repo://src/multidriver_swg/workflow/pre_run.py
  - id: openwiki-source-7e6fcbe79be386d124a4a73d
    resource: repo://src/multidriver_swg/workflow/rule_bodies.py
generated: { by: "omp", at: "2027-01-02T06:14:06.660Z" }
---

# Event occurrence, slots, and candidate supply

Occurrence modelling separates **how many events to synthesize** from **which statistics each event should match**. The first step counts classified events against joint observation coverage and simulates annual counts; the second supplies real-space vectors drawn from the fitted joint model for each event type.

## From coverage to observed counts

`record_years` tiles the calendar span with years starting on the configured `MM-DD`. Missing dates, including dates beyond the calendar at the ends of partial years, count as uncovered. It retains a year only when the number of jointly uncovered days is **strictly less than** `missing_day_limit`; the rainfall and water-level uncovered counts are also carried. `02-29` is not a valid year start.

`observed_record` counts rain, surge, and combined events by their start day, only if the day is jointly covered and the year was retained. A retained year without events still has a zero row. The record keeps the year settings and total jointly covered days across the input calendar. `write_occurrence_record` refuses an observed record with no years and can check a simulated record against the configured year count before writing JSON. `rate` divides each type's total by the record's year count; the separate legacy comparison divides by jointly covered days divided by 365.

An observed record also declares the eligible-event `population` and the registered annual occurrence conversion, defaulting to `poisson_annual`. The conversion name is checked before counting; it is distinct from the route used to simulate yearly counts.

The implemented `event_frequency_fit` checkpoint reuses `record_years` with the same `year_start` and `missing_day_limit`. It builds its calendar from the assembled record's covered-day list and uses the retained years as exposure for univariate fits. It does not read the observed occurrence JSON or wait for either occurrence row.

## Resampling for design-level uncertainty

The default registered `record_year_bootstrap` draws one label per retained year, uniformly with replacement from all retained years, including zero-event years. A label is the calendar year in which the record year starts. This is a refit input, not a simulated slot table.

Marginal and dependence refits concatenate event rows in drawn-year order, repeating the rows for every occurrence of a label. A zero-event year contributes no rows, but it adds one exposure year to a `rate_refit`; repeated labels count repeatedly in both the numerator and denominator. A joint design target's resample plan records the ordered year list and identifier for each replicate on a target-keyed stream, with a `fixed_rate` or `resampled_rate` scope.

## Simulated years and slot identity

On the current side, `simulate_counts` uses a caller-provided generator and returns exactly `synthetic_years` rows. The default `resample_record_years` samples observed annual rows uniformly with replacement, retaining each sampled year's three counts together and recording its zero-based row position as `source_year`. `independent_poisson` draws the types separately at their observed rates, sets `source_year` to null, and can produce count combinations never seen together in the observed record. Neither current route can draw from an empty observed record.

`slot_table` expands the simulated counts into `(event_type, year, event_number)` keys. `year` is the zero-based simulated row, not a calendar year; numbering starts at one within each type and year. `check_cardinality` requires one event per slot and reports missing or extra keys, duplicate event keys, and numbering gaps. This checks event identity, not just equal totals.

## Candidate pools and synthesis handoff

`supply_candidates` builds one pool per model type, sizing it from that type's slots and reserve. Each type uses its own `candidates:<type>` stream from the run keyring, so changing another type's reserve does not perturb its pool. `candidate_pool` draws batches from the vine and inverse-maps the vectors. The current keep rule rejects rows with any invalid coordinate and retains only vectors the classification predicate labels as the requested type. The pool aims for the ceiling of the slot count times `1 + reserve` (the product is rounded to nine decimal places before taking the ceiling). A type with zero slots draws nothing; exhausting the draw limit before reaching the target raises `CandidateShortfall`.

Pool order is draw order. `assign` uses a caller-supplied acceptance mask to give the k-th accepted candidate to the k-th slot of that type, ordered by year and event number. It raises `CandidateShortfall` if there are too few accepted candidates; it does not reuse a vector or silently reduce the slot count.

The callable stochastic `synthesize()` path supplies that mask from composition results, preserves the pool order, and emits forcing only for candidates assigned a slot. The candidate table distinguishes rejected, assigned, and admissible-but-unassigned candidates; an assignment shortfall raises `SynthesisRunFailure` before publication.

For a generated-series boundary-condition publication, the gate checks both the series and its statistics table against the declared slot keys. It separately checks `n_synthetic_years` against the occurrence record: matching event keys does not establish the number of simulated years, since a year can have no slots.

## Configuration and workflow status

`[event_occurrence_modelling]` records the year start, missing-day limit, synthetic year count, candidate reserve and draw limit, and optional count route. Omitting the route selects the default; run preparation rejects unregistered route names.

`event_occurrence_counts` reads the assembled record and classified event set, independently of accepted marginals and fitted dependence. It publishes observed and simulated occurrence JSON, `event_slots.json`, and an occurrence report. At complete selection, `event_occurrence_candidates` combines those slots with the joint models, accepted marginals, and event set. It refuses slots for an unfitted class and publishes `candidate_pools.json`, `rejected_draws.json`, and a separate report. Both rows have registered compute bodies; they emit placeholders only when a declared input is itself an empty placeholder. The registered synthesis row consumes the pools and slots.

The counts row resolves count simulation, numbering, and rate reporting separately. Legacy simulation uses the study's literal seed and draws `ceil(1.5 * synthetic_years)` years; the current row instead records its keyed seed origin and enforces the configured year count. Legacy numbering adds a running `event_id` across types and years, retaining the three slot keys.

The candidates row rebuilds marginal maps per model class and classifies real-space draws using the resolved rain and surge criteria in the event set. The selected typing side supplies the classification; the separately selected legacy keep side applies the study's Boolean filters rather than requiring the resulting label to equal the pool type.

The registered [frequency-labelling row](../workflows/event-frequency-labelling.md) declares both occurrence records as dependencies. For generated labels it reads `year_count` from `simulated_occurrence.json`, not from the number of slots or assigned events. A zero-byte occurrence placeholder supplies no year count; if there are generated events on the active labelling path, the row refuses that input.

For current multivariate labelling with available joint models, the observed occurrence record supplies the class event rate and record-year count. A zero-byte observed occurrence placeholder is refused on that path.

Separately, when a configured design target requires occurrence data, the [design-storm sampler](design-storm-sampling.md) declares `observed_occurrence.json` as an input and reads it as a structured occurrence record. This branch consumes the counts row's observed record, not the simulated slots or candidate pools.

## Related pages

- [Observed record](observed-record.md)
- [Event selection](event-selection.md)
- [Univariate event-frequency assessment](event-frequency-assessment.md)
- [Joint dependence modelling](dependence-modelling.md)
- [Time-series synthesis](timeseries-synthesis.md)
- [Boundary-condition publication](../workflows/boundary-condition-publication.md)
- [System boundaries and scientific workflow graph](../architecture/system-boundaries.md)
- [Configuration estate and revision](../configuration/estate-and-revision.md)
