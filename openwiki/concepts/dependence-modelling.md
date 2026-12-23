---
type: concept
title: Joint dependence modelling
description: Complete-event copula input, per-class vine fitting and persistence, sampling, marginal maps and joint exceedance estimates.
tags: [dependence, copula, modelling, sampling]
verified:
  - by: openwiki/0.9.0
    at: 2026-12-22T05:37:45.681Z
sources:
  - id: openwiki-source-eaa7c87e315eeef87b542a2e
    resource: repo://src/multidriver_swg/dependence_modelling/__init__.py
  - id: openwiki-source-425f6dbe266328f8352fd268
    resource: repo://src/multidriver_swg/dependence_modelling/adapter.py
  - id: openwiki-source-4a8470c526ee25c314b8d6f6
    resource: repo://src/multidriver_swg/dependence_modelling/artifact.py
  - id: openwiki-source-c553034b6e73873176cb608d
    resource: repo://src/multidriver_swg/dependence_modelling/census.py
  - id: openwiki-source-5a81d5ad29578083a9f10737
    resource: repo://src/multidriver_swg/dependence_modelling/diagnostics.py
  - id: openwiki-source-f05ca03ae718fc87cb56259c
    resource: repo://src/multidriver_swg/dependence_modelling/fit_input.py
  - id: openwiki-source-776546cd08e327c5d67b2c65
    resource: repo://src/multidriver_swg/dependence_modelling/fit.py
  - id: openwiki-source-f6e5bc9329ef9eed9b651cf6
    resource: repo://src/multidriver_swg/dependence_modelling/query.py
  - id: openwiki-source-faee293e2efa16283be28693
    resource: repo://src/multidriver_swg/dependence_modelling/sampling.py
  - id: openwiki-source-537855d51c8182373b454e4d
    resource: repo://src/multidriver_swg/event_frequency_assessment/checkpoint.py
  - id: openwiki-source-3c408f5f548517cb55b2580a
    resource: repo://src/multidriver_swg/event_occurrence_modelling/candidate_supply.py
  - id: openwiki-source-a88c847960ca511076de24d3
    resource: repo://src/multidriver_swg/marginal_distribution_fitting/acceptance.py
  - id: openwiki-source-fc75721153a195cf7f56ad2f
    resource: repo://src/multidriver_swg/marginal_distribution_fitting/copula_input.py
  - id: openwiki-source-b27a2f93c215033e37aa355a
    resource: repo://src/multidriver_swg/workflow/graph.py
  - id: openwiki-source-7e6fcbe79be386d124a4a73d
    resource: repo://src/multidriver_swg/workflow/rule_bodies.py
generated: { by: "omp", at: "2026-12-22T05:37:45.681Z" }
---

# Joint dependence modelling

The package implements a vine copula per event class. Its callable APIs are separate from the workflow bodies: the graph declares `dependence_diagnostics` before dependence selection and `dependence_modelling` after complete selection, but the scientific bodies are still stubs. The library interfaces below describe actual computation, not what a stub run produces.

## Fit input and missingness census

`fit_input.read_fit_input` joins `accepted_marginals.json`, `copula_input.json`, the ordered modelled-statistic vocabulary and the selection's dependence entries. It reads only selected classes. The copula input declares `route` (`rank` or `fitted-marginal`), `count`, `columns`, `events` and `rows`; accepted marginal entries identify the fitting method for each statistic. The reader retains producer row order, rearranges columns to vocabulary order and returns read-only numeric tables. It rejects inconsistent counts and statistic sets, duplicate event identifiers, invalid conditioning sets and missing or nonfinite cells before any library call. Extra unrelated producer keys do not break the reader.

The registered marginal acceptance body builds each copula table from events with every modelled statistic present, in event-set order. On the current side, `rank` uses per-column midranks divided by $n+1$; `fitted-marginal` uses the accepted fits' truncated CDFs and clips cells to $[0.5/n, 1-0.5/n]$. The pre-refactor side supports the fitted route without clipping, not the rank route.

Do not substitute `exceedance_fits.json` for either input. The upstream `event_frequency_fit` checkpoint fits univariate laws by statistic and method for return-level choices used in event selection. The dependence rows instead read the outputs of `marginal_acceptance`; the final fit also reads `event_set.json`. A successful frequency checkpoint does not produce an accepted marginal table, copula input, or joint model.

`census.build_census` checks the ordered row identifiers against the complete events in the event set. Per class it reports total and fitted event counts, their ratio (variance inflation factor), missingness counts per statistic and exact two-sample KS comparisons of observed values in the complete and incomplete groups where possible. These comparisons cannot establish ignorability of missing values. Neither the reader nor census imputes, reweights or deletes events from the published input.

The census uses the shared event-set reader: a statistic omitted from an event and a statistic recorded as null both count as missing. It refuses a class with no complete events or a copula table whose event IDs differ in membership or order.

## Fitting and saved models

`refit` is the common fitting path used for final fitting and diagnostic replicates. The `FitSetting` supplies selection criterion, parametric method, tree criterion, truncation-level selection and optional conditioning statistics. The latter are converted to one-based positions in the class order so the library places them last in sampling order. Other controls retain library defaults except the legacy threshold of 0.01 and one fit thread. The deterministic fit accepts the caller's generator but does not consume it. Invalid tables and insufficient complete events are refused rather than repaired.

`final_fit` builds the census, verifies counts and refits every class, then validates the artifact representation before publishing `fit_input_census.json` and `joint_model.json` (class-keyed). A class fit refusal occurs before either output is written. `read_joint_models` delegates each saved entry to the single-artifact reader and verifies the class key against its contents.

`JointModelArtifact` carries class, ordered statistics, fit settings and full controls, thread count, library version and embedded vine JSON. `artifact.write` refuses a model whose library round trip changes its embedded representation. The reader requires the known schema and version, exact field set, installed library version and one fit thread. Serialization uses compact sorted-key JSON with a trailing newline; consumers should load models through the reader instead of interpreting embedded library fields themselves.

## Draws and real-space conversion

`sample` and `sample_conditional` return `(n, d)` arrays in model statistic order and copula space. Each successful draw consumes one caller-generator seed for one single-thread library call; a refused draw restores the generator state. A draw of size n is not guaranteed to be a prefix of a larger draw using the same seed.

Conditional draws require an admissible conditioning set (the vine must place those statistics last in sampling order). An inadmissible set is refused with admissible alternatives. Returned conditioned coordinates must agree with the requested values within the normal-score tolerance, otherwise the entire draw is refused; successful draws replace those columns with the exact requested values.

`adapter.MarginalMap` explicitly supplies inverse map, forward map, real-space interval and monotonic direction. `to_real_space` is the sole inverse-map boundary: invalid coordinates, nonfinite inverses and values outside the interval become NaN and false mask entries, without removing rows. Threshold conversion uses the forward map and reverses the inequality for a decreasing (reflected) marginal.

### Handoff to candidate supply

`event_occurrence_modelling.supply_candidates` takes the models keyed by event type, caller-supplied marginal maps and a classification predicate, and the slot table. It counts the slots for each model's type and obtains that type's `candidates:<type>` stream from the run keyring. Changing the reserve for one type does not perturb the draws for another.

`candidate_pool` draws in batches with `sample`, maps each batch through `to_real_space`, then keeps only fully valid rows that the predicate labels as the requested type. It owns reserve sizing, invalid and other-type counts, and the draw limit; exhausting that limit before filling the pool raises `CandidateShortfall`. A type with no slots draws nothing. Neither the vine artifact nor the inverse-map adapter makes these decisions.

The graph declares the same handoff as an artifact dependency: `event_occurrence_candidates` reads `joint_model.json` alongside the slots, accepted marginals, and event set. Its declared `candidate_pools.json` feeds synthesis. These edges do not call the library APIs in the installed workflow.

## Joint exceedance

`query.exceedance` estimates AND, OR and each single-statistic exceedance from the same scrambled quasi-random sample per replicate. It uses at least eight independently seeded replicates, one seed per replicate and one library thread. Counting on shared vectors ensures AND is no greater than any single estimate and each is no greater than OR. No separate CDF evaluations are combined.

The result carries counts, mean probability, standard error across replicates and an approximate t interval. All-zero or all-full counts without support-based certainty yield `unresolved-precision`, withholding relative standard error and interval instead of reporting false precision. With real-space maps, the query returns the caller-supplied out-of-interval marginal mass `m_out` alongside the results. Argument validation precedes the first draw.

The registered [frequency labelling](../workflows/event-frequency-labelling.md) row is another consumer of saved joint models. For current multivariate assignment, it reads class models, gets marginal maps from accepted fits and rates from the observed occurrence record, and labels observed and generated events by class. A missing or zero-byte joint-model artifact contributes no model classes; this does not turn the dependence fit stub into a model producer.

## Related pages

- [Dependence diagnostics](dependence-diagnostics.md)
- [Marginal distribution fitting](marginal-distribution-fitting.md)
- [Event occurrence](event-occurrence.md)
- [Event-frequency assessment](event-frequency-assessment.md)
- [Provenance and randomness](provenance-and-randomness.md)
- [Model selection](../configuration/model-selection.md)
- [System boundaries](../architecture/system-boundaries.md)
