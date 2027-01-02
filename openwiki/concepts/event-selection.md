---
type: concept
title: Combined event selection, pairing, and typing
description: How independent rain and surge candidates become paired, measured and typed events, and how commensurability is checked.
tags: [event-selection, rainfall, storm-surge, statistics]
verified:
  - by: openwiki/0.9.0
    at: 2027-01-02T06:14:06.660Z
sources:
  - id: openwiki-source-e353ba71172ed7296a6cec0f
    resource: repo://src/multidriver_swg/combined_event_identification/commensurability.py
  - id: openwiki-source-9b81cc7255679ec1905ffd7e
    resource: repo://src/multidriver_swg/combined_event_identification/configuration.py
  - id: openwiki-source-fc5903de3bd215ffb8f65ca4
    resource: repo://src/multidriver_swg/combined_event_identification/criterion.py
  - id: openwiki-source-1df0e69fba6ae1edbac5cb55
    resource: repo://src/multidriver_swg/combined_event_identification/event_set.py
  - id: openwiki-source-aa6ee90029ea96d75dc6d2bc
    resource: repo://src/multidriver_swg/combined_event_identification/independence.py
  - id: openwiki-source-afe2269d9e35f560da1161b1
    resource: repo://src/multidriver_swg/combined_event_identification/missing_data.py
  - id: openwiki-source-39ccdd774090cab494a239ef
    resource: repo://src/multidriver_swg/combined_event_identification/pairing.py
  - id: openwiki-source-3cad5b5a455758e0582635bd
    resource: repo://src/multidriver_swg/combined_event_identification/predicates.py
  - id: openwiki-source-ffd0b59a59a7070e05cf75b0
    resource: repo://src/multidriver_swg/combined_event_identification/rain_selection.py
  - id: openwiki-source-ba103bf904a0e603a637b642
    resource: repo://src/multidriver_swg/combined_event_identification/rules.py
  - id: openwiki-source-28094a838cd966a4574a59bc
    resource: repo://src/multidriver_swg/combined_event_identification/statistics.py
  - id: openwiki-source-44992947d8bed6b047a4e249
    resource: repo://src/multidriver_swg/combined_event_identification/surge_selection.py
  - id: openwiki-source-4826c733e57fc8707d625ff9
    resource: repo://src/multidriver_swg/combined_event_identification/threshold_sweep.py
  - id: openwiki-source-c553034b6e73873176cb608d
    resource: repo://src/multidriver_swg/dependence_modelling/census.py
  - id: openwiki-source-f05ca03ae718fc87cb56259c
    resource: repo://src/multidriver_swg/dependence_modelling/fit_input.py
  - id: openwiki-source-3c408f5f548517cb55b2580a
    resource: repo://src/multidriver_swg/event_occurrence_modelling/candidate_supply.py
  - id: openwiki-source-7683214778233e593b6aa362
    resource: repo://src/multidriver_swg/event_occurrence_modelling/observed_occurrence.py
  - id: openwiki-source-8b776fe3b5f0e43128b53341
    resource: repo://src/multidriver_swg/interactive_decision_support/apply.py
  - id: openwiki-source-61e0e937bbb1cca2a831c2be
    resource: repo://src/multidriver_swg/workflow/bodies/simulated_event_typing.py
  - id: openwiki-source-c7dd7424a5e091be0ce95938
    resource: repo://src/multidriver_swg/workflow/design_graph.py
  - id: openwiki-source-b27a2f93c215033e37aa355a
    resource: repo://src/multidriver_swg/workflow/graph.py
  - id: openwiki-source-7e6fcbe79be386d124a4a73d
    resource: repo://src/multidriver_swg/workflow/rule_bodies.py
generated: { by: "omp", at: "2027-01-02T06:14:06.660Z" }
---

# Combined event selection, pairing, and typing

`select_rain_events` and `select_surge_events` are library entry points. They take one delivered series with naive UTC timestamps, its product name, an `EventDefinitionConfiguration`, a `SideSelection`, and any inputs declared by the named method. Event-definition configuration supplies the rain and surge definitions, method parameter tables, and optional exclusions. It is not the run's [modelled-selection document](../configuration/model-selection.md). A caller supplies fitted levels to a return-period method; the selection API does not fit them.

Configuration also requires a registered combination rule and registered commensurability routes, with a confidence level strictly between zero and one. A configured selection method cannot request a statistic outside the variable's modelled set; validation does not require running the fit.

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

## Threshold sweep: evidence before selection

`threshold_sweep` reads `pre_selection.json` independently of `per_source_event_selection`. It publishes `threshold_sweep.json` for the [threshold decision view](../workflows/decision-views.md); neither the licence nor combined identification uses the sweep to select events. Applying a threshold choice changes the event-definition configuration if the value differs, rather than treating a sweep row as a selected event set.

For a method with a threshold stop rule, the sweep tries the sorted union of the configured threshold and `threshold_sweep.rain` or `threshold_sweep.surge` candidates (millimetres and feet, respectively). An omitted candidate list uses the five values from the legacy experiment. Count and return-period stops have no threshold to sweep. Each trial replaces only the stop threshold after clearing both configured event-ID and percent-missing exclusions. It counts the method's returned events on each source separately, dividing by that source's covered days over 365.25 to produce `events_per_year`.

A surge level the series never reaches gets a zero count. That differs from a missing trial: the pre-refactor side omits legacy rain levels that could stall on an opening burst, and omits trials that hit the recognized rain missing-start or surge missing-boundary errors. Other selection errors propagate. The view compares per-source evidence; the final selection still runs with the chosen configuration and its actual exclusions.

## Workflow: source selection and assembled selection

`per_source_event_selection` reads `pre_selection.json` and the run-start event definitions and side selection. Each surge product is processed once and its selection is shared across rain products; each rain product reads only its own rain series. A method with a candidate phase writes floor-gated events and the floor to `per_source_event_sets.json`, without reading fitted levels. Otherwise it writes kept events and their resolved criterion. When both products are already selected, the rain product's entry also includes their paired and typed events.

`combined_event_identification` reads the merged `observed_record.json`, `exceedance_fits.json`, and `per_source_event_sets.json`. It rejects fits whose recorded identity differs from the observed record's identity before any selection or level lookup. For a candidate-phase variable it resolves levels from the fits and the run's frequency-method selection, then runs final selection on the assembled series. For a variable without a candidate phase it reuses the merged `selected_events` and their criterion without re-selecting, and reads that variable's missingness measures from the per-source document. When both sides were selected per source, it takes the already paired and typed `merged_events`; otherwise it pairs and types the two results here.

The written `event_set.json` carries event identifiers, spans, classes, measured statistics, record and fit references, criteria and diagnostic sections for missingness, omitted rain depth, rates, predicates, and commensurability. Its reader rejects duplicate event identifiers. The graph passes the event set to marginal fitting and acceptance, dependence fitting, and both occurrence rows. These rows and both selection rules run registered compute bodies, as do the upstream observed-record rows and frequency-fit checkpoint.

The same workflow row writes `observed_donor_index.json` beside the event set. The index binds donor event IDs to the observed dataset identity and the digest of the event-set file. An event classified as rain or surge supplies that role; a combined event supplies the roles indicated by its statistic-name prefixes. This index is a design-storm dependency for `observed_event_rescaling`, not a replacement for the event set or a store of donor traces.

`ids_statistic_evidence` ranks and correlates the event set's statistics under the registered conventions without drawing random numbers. The [statistics decision view](../workflows/decision-views.md) reads both that evidence and the event set, using the latter for the measured values plotted alongside the positions.

## Pairing and observed-event typing

The current `event-combination` pair dispatches a named rule on one rain product's result and the surge result. `time_step_overlap` connects spans that overlap or touch, including transitive joins, without looking at peak timing. `surge_peak_within` starts a join only if the surge peak step's right edge is after the rain start and at or before the rain end; an undefined peak cannot start a join. Joined spans cover their members and unjoined events remain available as single-driver events. The pre-refactor side instead consumes the legacy time-series and summary frames.

`combined_event_statistics` measures both records on the combined span without adding a buffer. If the span extends beyond one record, that driver's duration statistics are undefined, but its peak and rain depth can still use readings within the span; with no readings those summaries are undefined too. Membership establishes a driver flag; the resolved selection criterion can promote a single-driver event to combined if the other driver qualifies on that span. The pre-refactor side instead uses the `legacy_event_buffer` shared with time-series synthesis.

## Simulated-event typing and dependence input

The pair `combined-event-identification.simulated-type` types a table of simulated events from `(events, basis)`, where the `TypingBasis` carries what each side reads. Its pre-refactor side, `predicates.legacy_simulated_type`, is the legacy re-classification: `event_thresholds` derives two physical thresholds from the observed event tables in the basis (the minimum nonmissing `surge_peak_ft` among surge events and the minimum nonmissing `precip_depth_mm` among rain events; missing columns or a table with no stated value are refused), and `label_events` returns a copy with `rain_event`, `surge_event` and the legacy combined-event column. Equality reaches a threshold; the combined label requires both thresholds to be reached; missing numeric values do not reach a threshold.

Its current side, `predicates.simulated_type`, reads the two resolved criteria through `simulated_typing`. It evaluates the supplied rain and surge vectors and retains both verdicts, including unevaluated pairs. The table adapter maps columns to `StatisticKey`s and writes a single `event_type`: combined if both criteria pass, surge or rain if only one passes, and no type otherwise. The observed side uses the same two-flag mapping but can also set a flag by membership, so identical vectors alone do not guarantee identical observed and simulated labels.

Selection and typing operate on different inputs. Rain and surge selection finds windows on the observed grid and measures their statistics. Typing adds flags to a table of measured statistics; it does not discover windows. The pre-refactor flags are three booleans, so a combined row has all three set; the current side adds an `event_type` column with a single label.

The occurrence reader expects an already classified event set with a single `event_type` and an `event_start` per row. It uses those starts and the coverage calendar to count observed events, rather than labelling them again. By contrast, simulated candidate rows have no observed windows to select: `keep_by_predicate` removes rows with undefined statistics and asks a caller-supplied predicate for one type label per remaining vector. It keeps only the requested type. The candidate API does not implicitly invoke either side of the simulated-type pair or derive the observed thresholds.

After synthesis, `simulated_event_typing` reconciles assigned rows in `synthesis_statistics.nc` to `event_slots.json` by slot key. The requested slot class determines which accepted statistics to read, but the output label comes from the realized values and may differ from the requested class or be `none`. The row writes `simulated_labels.json` and `commensurability.json`; for the latter it reuses the observed agreement stored in the event set and computes the criterion-failure fraction from assigned simulated events.

The joint-model fit consumes complete-event copula input, not the original selection result. Its missingness census reads the event set with event identifiers and observed statistics, checks that the complete events match the copula table's identifiers in order, and reports what the fit excludes. See [Joint dependence modelling](dependence-modelling.md).

## Commensurability

`commensurability_test` retypes each observed event with the simulated predicate and tabulates the observed label against the resulting class or `none`. Fully evaluated observed vectors that reach neither criterion raise an invariant error unless the caller identifies them as eligible legacy below-threshold keeps; those are listed separately and excluded from the matrix. Unevaluated entries and qualifying unmodelled-duration events are counted separately. The configured interval route estimates each diagonal proportion, leaving empty observed classes without an interval. Actual simulated vectors contribute only the fraction typed as `none`, which is undefined for an empty simulated input.

## Publication and extension

After method selection, the entry point measures each returned event on the source grid over `[start - separation, end + separation)`. Both absent timestamps and missing values count. IDs encode variable, source product, and ISO start time. Each selection checks explicit IDs in its own variable/product scope and refuses any that match no returned event; per-source composition also refuses IDs in scopes no selection in the run will read. A percent-missing threshold excludes only events strictly above it. The returned `Selection` keeps the original method result, the surviving IDs, and a report of measures and exclusion reasons with undefined statistics. Read the surviving IDs for the final event set, not the original criterion result or its rate.

`register_method` declares a parameter type, the statistic keys derived from it, extra input names, and an optional legacy pair. Configuration reads parameter tables through the variable's registry. Duplicate method names are refused at registration, and the entry points reject undeclared caller inputs. Paired methods dispatch the whole result through `SideSelection`; an unpaired current method can resolve a `Pair`, `AnyOf`, or `AllOf` from candidates and vectors, but a pre-refactor request raises `NoPreRefactorSideError`.

See [Event frequency assessment](event-frequency-assessment.md), [Observed record](observed-record.md), [Event occurrence and candidate supply](event-occurrence.md), [Legacy correspondence](legacy-correspondence.md), and [System boundaries](../architecture/system-boundaries.md).
