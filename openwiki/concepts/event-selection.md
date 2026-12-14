---
type: concept
title: Event definitions, statistics, and selection
description: How the rain and surge APIs bound independent events, apply duration or peak criteria, and report missing-data exclusions.
tags: [event-selection, rainfall, storm-surge, statistics]
verified:
  - by: openwiki/0.9.0
    at: 2026-12-12T05:48:51.299Z
sources:
  - id: openwiki-source-15c072ac4c1007eadcf1cfad
    resource: repo://src/multidriver_swg/combined_event_identification/predicates.py
  - id: openwiki-source-9b81cc7255679ec1905ffd7e
    resource: repo://src/multidriver_swg/combined_event_identification/configuration.py
  - id: openwiki-source-fc5903de3bd215ffb8f65ca4
    resource: repo://src/multidriver_swg/combined_event_identification/criterion.py
  - id: openwiki-source-aa6ee90029ea96d75dc6d2bc
    resource: repo://src/multidriver_swg/combined_event_identification/independence.py
  - id: openwiki-source-afe2269d9e35f560da1161b1
    resource: repo://src/multidriver_swg/combined_event_identification/missing_data.py
  - id: openwiki-source-ffd0b59a59a7070e05cf75b0
    resource: repo://src/multidriver_swg/combined_event_identification/rain_selection.py
  - id: openwiki-source-28094a838cd966a4574a59bc
    resource: repo://src/multidriver_swg/combined_event_identification/statistics.py
  - id: openwiki-source-44992947d8bed6b047a4e249
    resource: repo://src/multidriver_swg/combined_event_identification/surge_selection.py
  - id: openwiki-source-c553034b6e73873176cb608d
    resource: repo://src/multidriver_swg/dependence_modelling/census.py
  - id: openwiki-source-f05ca03ae718fc87cb56259c
    resource: repo://src/multidriver_swg/dependence_modelling/fit_input.py
  - id: openwiki-source-3c408f5f548517cb55b2580a
    resource: repo://src/multidriver_swg/event_occurrence_modelling/candidate_supply.py
  - id: openwiki-source-7683214778233e593b6aa362
    resource: repo://src/multidriver_swg/event_occurrence_modelling/observed_occurrence.py
  - id: openwiki-source-b27a2f93c215033e37aa355a
    resource: repo://src/multidriver_swg/workflow/graph.py
  - id: openwiki-source-7e6fcbe79be386d124a4a73d
    resource: repo://src/multidriver_swg/workflow/rule_bodies.py
generated: { by: "omp", at: "2026-12-12T05:48:51.299Z" }
---

# Event definitions, statistics, and selection

`select_rain_events` and `select_surge_events` are library entry points. They take one delivered series with naive UTC timestamps, its product name, an `EventDefinitionConfiguration`, a `SideSelection`, and any inputs declared by the named method. Event-definition configuration supplies the rain and surge definitions, method parameter tables, and optional exclusions. It is not the run's [modelled-selection document](../configuration/model-selection.md). A caller supplies fitted levels to a return-period method; the selection API does not fit them.

## From readings to threshold evidence

`independent_events` owns the current event boundaries. An inactive gap at least as long as the configured separation splits runs of active steps; missing steps count toward that gap only when treated as inactive. Events normally use half-open bounds `[start, end)`. When configured to cut long events, the algorithm keeps the highest-ranked window of the requested length, breaking ties toward the earliest window. `fit_sample_separation` is a separate rule for duration fit samples: it returns the greater of event separation and statistic duration.

Both selection entry points check that the declared statistic durations are whole multiples of the series step before dispatch. `event_statistics` reads peaks and duration windows on the record grid. Rain can use window depth and mean; surge uses level means for duration statistics. A window statistic can be undefined if no usable window exists. `evaluate` returns a selection verdict **and** every unevaluated threshold pair: an absent or `None` statistic cannot satisfy its pair, but an `AnyOf` can still pass on another pair. Evaluation does not short-circuit away missing evidence.

## Selection routes

| Variable and method | What it tests |
| --- | --- |
| Rain `single_duration` | Current side compares a configured threshold with the window depth. Rain intensity is converted to per-step depth first. The pre-refactor side offers the legacy target-count route. |
| Surge `peak_threshold` | Compares the event's peak with a configured level. |
| Surge `annual_rate` | Uses covered years to resolve a target count into a peak level. The entry point rejects the other surge method's stop rule. |
| Either `multi_duration_return_period` | Gates candidates by a floor, then selects an event if any configured duration's trailing mean reaches its fitted level. It has no pre-refactor side. |

For the multi-duration route the floor is event depth in millimetres for rain and peak level in feet for surge. Rain trailing means remain rates, so the floor check converts a fitted rain rate to depth over its duration; surge thresholds and floor are already in feet. A level at or below the floor is refused. The caller supplies a covered-day calendar and one or more `LevelMap`s. The first refit supplies the selection criterion; the rate record reports that refit's realized rate, the across-refit rate band, the candidate rate, and per-statistic additions relative to the one-step statistic. Covered years are covered days divided by 365.25.

## Simulated-event typing and dependence input

The pair `combined-event-identification.simulated-type` types a table of simulated events from `(events, basis)`, where the `TypingBasis` carries what each side reads. Its pre-refactor side, `predicates.legacy_simulated_type`, is the legacy re-classification: `event_thresholds` derives two physical thresholds from the observed event tables in the basis (the minimum nonmissing `surge_peak_ft` among surge events and the minimum nonmissing `precip_depth_mm` among rain events; missing columns or a table with no stated value are refused), and `label_events` returns a copy with `rain_event`, `surge_event` and the legacy combined-event column. Equality reaches a threshold; the combined label requires both thresholds to be reached; missing numeric values do not reach a threshold.

Its current side, `predicates.simulated_type`, derives no threshold from any event. It reads the rain and surge resolved criteria the observed events were selected with, through `simulated_typing`, a function of two statistic vectors and the two criteria that returns each variable's verdict (with its unevaluated pairs) and the label `pairing.event_type` gives the two flags: combined before surge before rain, none when neither criterion selects the event. The basis maps each events-table column to the `StatisticKey` it holds. Because the observed labelling and the simulated labelling share `event_type`, an observed event and a simulated event with the same statistics receive the same label.

Selection and typing operate on different inputs. Rain and surge selection finds windows on the observed grid and measures their statistics. Typing adds flags to a table of measured statistics; it does not discover windows. The pre-refactor flags are three booleans, so a combined row has all three set; the current side adds an `event_type` column with a single label.

The occurrence reader expects an already classified event set with a single `event_type` and an `event_start` per row. It uses those starts and the coverage calendar to count observed events, rather than labelling them again. By contrast, simulated candidate rows have no observed windows to select: `keep_by_predicate` removes rows with undefined statistics and asks a caller-supplied predicate for one type label per remaining vector. It keeps only the requested type. The candidate API does not implicitly invoke either side of the simulated-type pair or derive the observed thresholds.

The joint-model fit consumes complete-event copula input, not the original selection result. Its missingness census reads the event set with event identifiers and observed statistics, checks that the complete events match the copula table's identifiers in order, and reports what the fit excludes. See [Joint dependence modelling](dependence-modelling.md).

In the declared workflow, `combined_event_identification` publishes `event_set.json` to marginal fitting and acceptance, dependence fitting, and both occurrence rows. Occurrence counts also read `observed_record.json`; occurrence candidates additionally need slots, accepted marginals, and the joint model. These are graph dependencies, not a call chain: the installed scientific bodies for those rows are stubs.

## Publication and extension

After method selection, the entry point measures each returned event on the source grid over `[start - separation, end + separation)`. Both absent timestamps and missing values count. IDs encode variable, source product, and ISO start time. An explicit ID must match a returned event; a percent-missing threshold excludes only events strictly above it. The returned `Selection` keeps the original method result, the surviving IDs, and a report of measures and exclusion reasons with undefined statistics. Read the surviving IDs for the final event set, not the original criterion result or its rate.

`register_method` declares a parameter type, the statistic keys derived from it, extra input names, and an optional legacy pair. Configuration reads parameter tables through the variable's registry. Duplicate method names are refused at registration, and the entry points reject undeclared caller inputs. Paired methods dispatch the whole result through `SideSelection`; an unpaired current method can resolve a `Pair`, `AnyOf`, or `AllOf` from candidates and vectors, but a pre-refactor request raises `NoPreRefactorSideError`.

See [Observed record](observed-record.md), [Event occurrence and candidate supply](event-occurrence.md), [Legacy correspondence](legacy-correspondence.md), and [System boundaries](../architecture/system-boundaries.md) for the library-to-workflow boundary.
