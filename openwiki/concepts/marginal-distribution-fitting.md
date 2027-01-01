---
type: concept
title: Marginal fitting, acceptance, and copula inputs
description: How event statistics become candidate fits, explicitly accepted marginals, complete-event copula inputs, and lag supports for synthesis.
tags: [marginals, model-selection, copula, bootstrap, lag-support]
verified:
  - by: openwiki/0.9.0
    at: 2026-12-30T05:40:27.715Z
sources:
  - id: openwiki-source-1df0e69fba6ae1edbac5cb55
    resource: repo://src/multidriver_swg/combined_event_identification/event_set.py
  - id: openwiki-source-ea9543ad3f08971dd655a07b
    resource: repo://src/multidriver_swg/divergence_ledger.toml
  - id: openwiki-source-7683214778233e593b6aa362
    resource: repo://src/multidriver_swg/event_occurrence_modelling/observed_occurrence.py
  - id: openwiki-source-fab51425b99da475ca44cd8a
    resource: repo://src/multidriver_swg/interactive_decision_support/adapters/fits.py
  - id: openwiki-source-8b776fe3b5f0e43128b53341
    resource: repo://src/multidriver_swg/interactive_decision_support/apply.py
  - id: openwiki-source-51e3b254f50a660675b87b26
    resource: repo://src/multidriver_swg/interactive_decision_support/figures/marginal.py
  - id: openwiki-source-a88c847960ca511076de24d3
    resource: repo://src/multidriver_swg/marginal_distribution_fitting/acceptance.py
  - id: openwiki-source-1d3f9918f6fcdf5f3f6e47a8
    resource: repo://src/multidriver_swg/marginal_distribution_fitting/candidate_fitting.py
  - id: openwiki-source-62154a2ba3ebe2a0e0084cb7
    resource: repo://src/multidriver_swg/marginal_distribution_fitting/chain_maps.py
  - id: openwiki-source-fc75721153a195cf7f56ad2f
    resource: repo://src/multidriver_swg/marginal_distribution_fitting/copula_input.py
  - id: openwiki-source-f6458b5010665293e88d2a5b
    resource: repo://src/multidriver_swg/marginal_distribution_fitting/gof_calibration.py
  - id: openwiki-source-128eade23171d522362ff9db
    resource: repo://src/multidriver_swg/marginal_distribution_fitting/lag_supports.py
  - id: openwiki-source-b27a2f93c215033e37aa355a
    resource: repo://src/multidriver_swg/workflow/graph.py
  - id: openwiki-source-7e6fcbe79be386d124a4a73d
    resource: repo://src/multidriver_swg/workflow/rule_bodies.py
generated: { by: "omp", at: "2026-12-30T05:40:27.715Z" }
---

# Marginal fitting, acceptance, and copula inputs

## Workflow boundary

The `marginal_distribution_fitting` row reads the structured `event_set.json` written by [combined identification](event-selection.md) and writes `candidate_marginals.json`. It uses the fitting configuration and implementation side saved at run start, but does not read the model-selection artifact. `marginal_acceptance` reads the candidates, the same event set, and the recorded [selection](../configuration/model-selection.md), then deterministically builds `accepted_marginals.json`, `copula_input.json`, and `lag_supports.json`. Both rows have registered compute bodies. The shared event-set reader accepts an empty `events` list, but refuses a zero-byte or malformed file.

The accepted marginals and copula input feed the registered [dependence diagnostics](dependence-diagnostics.md) row, which compares settings for classes with more than one selected statistic before a joint setting is chosen. The separate [joint-fitting](dependence-modelling.md) row also declares the original event set as an input, but still runs a stub. The synthesis row declares a reached read of `lag_supports.json`, rather than an unconditional input.

## Fit the grid, then calibrate candidates

Candidate fitting uses the defined observations of each class and statistic, not just the complete cases later used for the copula. It crosses the registered family vocabulary with the available transformation chains. A fit identifier encodes the class, statistic, family spelling, and chain steps. On the current bounds side, a shift or reflection needs the corresponding event-set guarantee; an absent or violated bound is recorded as a refused chain before those candidates are fitted. The pre-refactor bounds side uses the sample minimum for a lower bound (for a combined event's surge peak and rain window depth, the smallest value among the surge events and the rain events), and supplies an upper bound only for a rain event's surge peak and a surge event's rain window depth: the smallest value of that statistic among the other driver's events. The record distinguishes refused chains, failed fits, and fitted candidates.

Current fit metrics use real-space log-likelihood with the chain's log-Jacobian and count fitted chain constants in the information-criterion penalty. Calibration can cover all fitted candidates or only the configured finalists ranked by real-space BIC, with undefined BIC last. Neither ranking nor calibration selects the marginal.

For `parametric-bootstrap`, each calibrated fit gets its own stream keyed by its fit identifier under the run and rule seed. The Cramér–von Mises bootstrap samples the truncated fit, applies the declared measurement quantizer if one exists, and refits the entire chain and family for each replicate. A failed refit counts as an exceedance; the p-value is `(1 + exceedances) / (B + 1)`. The record carries the seed, replicate and failure counts, Monte Carlo standard error, and measurement resolution information. `legacy-screen` records the old screen p-values separately; it does not provide the calibrated `p_value` acceptance requires.

The candidate rule returns a seed origin only when calibration instantiated a random stream. An empty event set or a legacy-screen-only run records no seed origin for this row; acceptance draws no random numbers.

### Refit an observed-year replicate

The same deterministic `refit_function(family, chain)` can refit an observed sample using `years` and `event_years` together. `EventYears` maps each input value to a retained year and lists all retained years, even those with no values. The refit concatenates each listed year's values in draw order, including repeated years; a year with no values contributes none. It refits the family and chain on that concatenated sample. Invalid year metadata raises `ResamplingError`; a valid sample that cannot be fitted returns `None`. This is distinct from the candidate calibration above, which draws values from the fitted law rather than resampling the observed record by year.

## Compare candidate fits

The [marginals and lag-supports views](../workflows/decision-views.md) both read `candidate_marginals.json` and `event_set.json`. They group published candidates by `(event class, statistic)` and identify each by its fit identifier. The lag-supports view offers only statistics named in the event set's `lag_declarations`. Each candidate has its own figure, drawn from the observed values and the published fit, with table columns for fit metrics, calibration p-values, `m_out`, and sample size.

Applying a choice records the fit identifier under the marginal selection or lag-support entry as appropriate. An offered or recorded candidate is not necessarily acceptable; the acceptance row enforces the fit and lag-support requirements below.

## Accept the recorded choice

For each class named by the selected fits, every statistic in that class's candidate record must have exactly one selected fit by exact class and statistic components. Unknown names, unavailable candidates, uncovered statistics, and multiply covered statistics are refusals, not instructions to fall back. An absent selection models no classes; it does not select the highest-ranked fit.

Missing coverage still has refusal kind `uncovered`; `UNSELECTED` is the Python constant for that value, not a new refusal kind. Multiple selected fits for the same class and statistic still produce `doubly-covered`.

Acceptance rebuilds the chain map from the candidate's parameters and checks that its recomputed `m_out` agrees with the record. `m_out` is the family's probability mass outside the chain's domain; current forward and inverse maps condition on the allowed interval and preserve real-value order even under reflection. For a modelled marginal, acceptance requires `m_out <= m_out_bound_per_n / n` with `n` the fit sample size, plus a calibrated p-value at least as high as the lower recorded threshold. Tail quantiles are written as evidence, not tested. The per-candidate bootstrap does not calibrate the act of choosing among candidates.

## Build the downstream artifacts

- **Copula input:** use only events complete for the class's modelled statistics, in event-set order; no complete events is a refusal. The explicit current `fitted-marginal` route clips the accepted CDF values to `[0.5/n, 1 - 0.5/n]`, where here `n` is the complete-event count. The `rank` route instead uses average ranks for ties and divides by `n + 1`. This changes the input values, not the earlier requirement to accept the marginals. The pre-refactor side only supports the unclipped fitted-CDF route and refuses `rank`.
- **Lag supports:** each requested key names a class and statistic. The event set must declare peak definition, sign convention, NTR basis, units, and peak-presence rule. The sample uses each defined value in event-set order and hashes the class, statistic, and ordered `(event ID, value)` pairs. A request can publish that sample alone or name a fit. If the same statistic has a selected marginal, the lag request must name that fit; otherwise the lag-only fit is judged separately. The fit's sample count must match, and the writer refuses chains that cannot be expressed as a real-space family with matching support and CDF at the check points. For example, it can undo standardization and can turn a zero-exponent Box–Cox normal into a lognormal, but does not accept arbitrary Box–Cox inverses.

Acceptance collects class and lag refusals before raising; it builds copula inputs only if those checks pass. An acceptance refusal prevents all three writes. Successful documents are written sequentially, not as one atomic filesystem transaction.
