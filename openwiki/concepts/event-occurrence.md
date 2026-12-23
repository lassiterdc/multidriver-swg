---
type: concept
title: Event occurrence, slots, and candidate supply
description: How calendar coverage and classified events become annual counts, simulated event slots, and type-specific candidate pools for synthesis.
tags: [event-occurrence, coverage, simulation, sampling]
verified:
  - by: openwiki/0.9.0
    at: 2026-12-22T05:37:45.681Z
sources:
  - id: openwiki-source-b98a31da6c93ba1cdb628ccb
    resource: repo://docs/main-configuration.md
  - id: openwiki-source-6360d56876b4b5e5230474e3
    resource: repo://src/multidriver_swg/boundary_condition_output/checks.toml
  - id: openwiki-source-3f8b939c6c47fb055088ad65
    resource: repo://src/multidriver_swg/boundary_condition_output/counts.py
  - id: openwiki-source-1f0e6350284393662b2d8414
    resource: repo://src/multidriver_swg/boundary_condition_output/year_count.py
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
  - id: openwiki-source-62fcd54400593fae524757b0
    resource: repo://src/multidriver_swg/timeseries_synthesis/orchestrator.py
  - id: openwiki-source-b27a2f93c215033e37aa355a
    resource: repo://src/multidriver_swg/workflow/graph.py
  - id: openwiki-source-7e6fcbe79be386d124a4a73d
    resource: repo://src/multidriver_swg/workflow/rule_bodies.py
  - id: openwiki-source-de9274ba9e42deec3d3631b9
    resource: repo://src/multidriver_swg/workflow/stubs.py
generated: { by: "omp", at: "2026-12-22T05:37:45.681Z" }
---

# Event occurrence, slots, and candidate supply

Occurrence modelling separates **how many events to synthesize** from **which statistics each event should match**. The first step counts classified events against joint observation coverage and simulates annual counts; the second supplies real-space vectors drawn from the fitted joint model for each event type.

## From coverage to observed counts

`record_years` tiles the calendar span with years starting on the configured `MM-DD`. Missing dates, including dates beyond the calendar at the ends of partial years, count as uncovered. It retains a year only when the number of jointly uncovered days is **strictly less than** `missing_day_limit`; the rainfall and water-level uncovered counts are also carried. `02-29` is not a valid year start.

`observed_record` counts rain, surge, and compound events by their start day, only if the day is jointly covered and the year was retained. A retained year without events still has a zero row. The record keeps the year settings and total jointly covered days across the input calendar. `write_occurrence_record` refuses an observed record with no years and can check a simulated record against the configured year count before writing JSON. `rate` divides each type's total by the record's year count; the separate legacy comparison divides by jointly covered days divided by 365.

The implemented `event_frequency_fit` checkpoint reuses `record_years` with the same `year_start` and `missing_day_limit`. It builds its calendar from the assembled record's covered-day list and uses the retained years as exposure for univariate fits. It does not read the observed occurrence JSON or wait for either occurrence row.

## Simulated years and slot identity

`simulate_counts` uses a caller-provided generator and returns exactly `synthetic_years` rows. The default `resample_record_years` samples observed annual rows uniformly with replacement, retaining each sampled year's three counts together and recording its zero-based row position as `source_year`. `independent_poisson` draws the types separately at their observed rates, sets `source_year` to null, and can produce count combinations never seen together in the observed record. Neither route can draw from an empty observed record.

`slot_table` expands the simulated counts into `(event_type, year, event_number)` keys. `year` is the zero-based simulated row, not a calendar year; numbering starts at one within each type and year. `check_cardinality` requires one event per slot and reports missing or extra keys, duplicate event keys, and numbering gaps. This checks event identity, not just equal totals.

## Candidate pools and synthesis handoff

`supply_candidates` builds one pool per model type, sizing it from that type's slots and reserve. Each type uses its own `candidates:<type>` stream from the run keyring, so changing another type's reserve does not perturb its pool. `candidate_pool` draws batches from the vine, inverse-maps the vectors, rejects rows with any invalid coordinate, and retains only vectors the classification predicate labels as the requested type. It aims for the ceiling of the slot count times `1 + reserve` (the product is rounded to nine decimal places before taking the ceiling). A type with zero slots draws nothing; exhausting the draw limit before reaching the target raises `CandidateShortfall`.

Pool order is draw order. `assign` uses a caller-supplied acceptance mask to give the k-th accepted candidate to the k-th slot of that type, ordered by year and event number. It raises `CandidateShortfall` if there are too few accepted candidates; it does not reuse a vector or silently reduce the slot count.

The callable stochastic `synthesize()` path supplies that mask from composition results, preserves the pool order, and emits forcing only for candidates assigned a slot. The candidate table distinguishes rejected, assigned, and admissible-but-unassigned candidates; an assignment shortfall raises `SynthesisRunFailure` before publication.

For a generated-series boundary-condition publication, the gate checks both the series and its statistics table against the declared slot keys. It separately checks `n_synthetic_years` against the occurrence record: matching event keys does not establish the number of simulated years, since a year can have no slots.

## Configuration and workflow status

`[event_occurrence_modelling]` records the year start, missing-day limit, synthetic year count, candidate reserve and draw limit, and optional count route. Omitting the route selects the default; run preparation rejects unregistered route names.

The graph declares `event_occurrence_counts` to produce observed and simulated occurrence records, slots, and a report figure. `event_occurrence_candidates` reads those slots with the joint model, accepted marginals, and event set, and declares candidate pools, rejected draws, and a second report figure. Both occurrence rows still write placeholders; their callable library APIs do not depend on the stubs. Synthesis declares the slots and pools as inputs but is itself a stub.

The registered [frequency-labelling row](../workflows/event-frequency-labelling.md) declares both occurrence records as dependencies. For generated labels it reads `year_count` from `simulated_occurrence.json`, not from the number of slots or assigned events. A zero-byte occurrence placeholder supplies no year count; if there are generated events on the active labelling path, the row refuses that input.

For current multivariate labelling with available joint models, the observed occurrence record supplies the class event rate and record-year count. A zero-byte observed occurrence placeholder is refused on that path.

## Related pages

- [Observed record](observed-record.md)
- [Event selection](event-selection.md)
- [Univariate event-frequency assessment](event-frequency-assessment.md)
- [Joint dependence modelling](dependence-modelling.md)
- [Time-series synthesis](timeseries-synthesis.md)
- [Boundary-condition publication](../workflows/boundary-condition-publication.md)
- [System boundaries and scientific workflow graph](../architecture/system-boundaries.md)
- [Configuration estate and revision](../configuration/estate-and-revision.md)
