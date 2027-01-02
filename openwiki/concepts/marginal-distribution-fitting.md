---
type: concept
title: Marginal fitting, acceptance, and copula inputs
description: How event statistics become candidate fits, explicitly accepted marginals, complete-event copula inputs, and lag supports for synthesis.
tags: [marginals, model-selection, copula, bootstrap, lag-support]
verified:
  - by: openwiki/0.9.0
    at: 2027-01-02T06:14:06.660Z
sources:
  - id: openwiki-source-1df0e69fba6ae1edbac5cb55
    resource: repo://src/multidriver_swg/combined_event_identification/event_set.py
  - id: openwiki-source-ea9543ad3f08971dd655a07b
    resource: repo://src/multidriver_swg/divergence_ledger.toml
  - id: openwiki-source-7683214778233e593b6aa362
    resource: repo://src/multidriver_swg/event_occurrence_modelling/observed_occurrence.py
  - id: openwiki-source-610a14e4e1f44c5e57959f11
    resource: repo://src/multidriver_swg/generator_validation/inputs.py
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
  - id: openwiki-source-c2b180370f1c48167acc90b9
    resource: repo://src/multidriver_swg/marginal_distribution_fitting/fit_metrics.py
  - id: openwiki-source-f6458b5010665293e88d2a5b
    resource: repo://src/multidriver_swg/marginal_distribution_fitting/gof_calibration.py
  - id: openwiki-source-128eade23171d522362ff9db
    resource: repo://src/multidriver_swg/marginal_distribution_fitting/lag_supports.py
  - id: openwiki-source-b6d763f3ae7b3354d9b6d888
    resource: repo://src/multidriver_swg/workers.py
  - id: openwiki-source-2083a4949749e43cc2acee7c
    resource: repo://src/multidriver_swg/workflow/bodies/timeseries_synthesis.py
  - id: openwiki-source-b27a2f93c215033e37aa355a
    resource: repo://src/multidriver_swg/workflow/graph.py
  - id: openwiki-source-7e6fcbe79be386d124a4a73d
    resource: repo://src/multidriver_swg/workflow/rule_bodies.py
generated: { by: "omp", at: "2027-01-02T06:14:06.660Z" }
---

# Marginal fitting, acceptance, and copula inputs

## Workflow boundary

The `marginal_distribution_fitting` row reads the structured `event_set.json` written by [combined identification](event-selection.md) and writes `candidate_marginals.json`. It uses the fitting configuration and implementation sides saved at run start, but does not read the model-selection artifact. `marginal_acceptance` reads the candidates, the same event set, and the recorded [selection](../configuration/model-selection.md). It deterministically builds `accepted_marginals.json`, `copula_input.json`, `lag_supports.json`, and `modelled_statistics.json`. Both rows have registered compute bodies. The shared event-set reader accepts an empty `events` list, but refuses a zero-byte or malformed file.

The accepted marginals and copula input feed [dependence diagnostics](dependence-diagnostics.md), which compares settings for classes with more than one selected statistic before a joint setting is chosen. The registered [joint-fitting](dependence-modelling.md) row also reads the original event set. Synthesis reads `lag_supports.json` only when the configured timing route reaches it.

## Fit the grid, then calibrate candidates

Candidate fitting uses the defined observations of each class and statistic, not just the complete cases later used for the copula. It crosses the registered family vocabulary with the available transformation chains. A fit identifier encodes class, statistic, family and chain steps. On the current bounds side, a shift or reflection needs a corresponding event-set guarantee; an absent or violated bound is recorded as a refused chain, separately from a distribution that fails to fit. The pre-refactor side takes the class sample minimum for most lower bounds. For combined surge peak and rain window depth it instead uses the corresponding single-driver class minimum. It uses those single-driver minima as upper bounds only for the opposite driver's event class, and refuses a requested bound if the defining sample is absent.

Current fit metrics use real-space log-likelihood with the chain's log-Jacobian and count fitted chain constants in the information-criterion penalty. Calibration can cover all fitted candidates or only the configured finalists ranked by real-space BIC, with undefined BIC last. Neither ranking nor calibration selects the marginal.

Fitting and calibration are separate worker batches. The first fits one class–statistic–family–chain candidate per unit; after ranking, the second calibrates one finalist per unit. The parent creates the fit-keyed bootstrap generators before dispatch and joins results in input order, not completion order. Uncalibrated candidates remain in the record with no calibration block.

For `parametric-bootstrap`, each calibrated fit gets its own stream keyed by its fit identifier under the run and rule seed. The Cramér–von Mises bootstrap samples the truncated fit, applies the declared measurement quantizer if one exists, and refits the entire chain and family for each replicate. A failed refit counts as an exceedance; the p-value is `(1 + exceedances) / (B + 1)`. The record carries the seed, replicate and failure counts, Monte Carlo standard error, and measurement resolution information. `legacy-screen` records the old screen p-values separately; it does not provide the calibrated `p_value` acceptance requires.

The candidate rule returns a seed origin only when calibration instantiated a random stream. An empty event set or a legacy-screen-only run records no seed origin for this row; acceptance draws no random numbers.

### Refit an observed-year replicate

The same deterministic `refit_function(family, chain)` can refit an observed sample using `years` and `event_years` together. `EventYears` maps each input value to a retained year and lists all retained years, even those with no values. The refit concatenates each listed year's values in draw order, including repeated years; a year with no values contributes none. It refits the family and chain on that concatenated sample. Invalid year metadata raises `ResamplingError`; a valid sample that cannot be fitted returns `None`. This is distinct from the candidate calibration above, which draws values from the fitted law rather than resampling the observed record by year.

## Compare candidate fits

The [marginals and lag-supports views](../workflows/decision-views.md) both read `candidate_marginals.json` and `event_set.json`. They group published candidates by `(event class, statistic)` and identify each by its fit identifier. The lag-supports view offers only statistics named in the event set's `lag_declarations`. Each candidate has its own figure, drawn from the observed values and the published fit, with table columns for fit metrics, calibration p-values, `m_out`, and sample size.

Applying a choice records the fit identifier under the marginal selection or lag-support entry as appropriate. An offered or recorded candidate is not necessarily acceptable; the acceptance row enforces the fit and lag-support requirements below.

## Accept the recorded choice

For each class named by the selected fits, acceptance requires exactly one fit per modelled statistic, matched by exact class and statistic components. An explicit statistic list narrows the coverage set; without one, coverage includes every statistic in that class's candidate record. Unknown names, fits outside the declared set, unavailable candidates, uncovered statistics, and multiply covered statistics are refusals, not instructions to fall back. An absent selection models no classes; it does not select the highest-ranked fit.

Missing coverage still has refusal kind `uncovered`; `UNSELECTED` is the Python constant for that value, not a new refusal kind. Multiple selected fits for the same class and statistic still produce `doubly-covered`.

Acceptance rebuilds the chain map from the candidate's parameters and checks that its recomputed `m_out` agrees with the record. `m_out` is the family's probability mass outside the chain's domain; current forward and inverse maps condition on the allowed interval and preserve real-value order even under reflection. For a modelled marginal, acceptance requires `m_out <= m_out_bound_per_n / n` with `n` the fit sample size, plus a calibrated p-value at least as high as the lower recorded threshold. Tail quantiles are written as evidence, not tested. The per-candidate bootstrap does not calibrate the act of choosing among candidates.

## Build the downstream artifacts

- **Copula input:** use only events complete for the class's modelled statistics, in event-set order; no complete events is a refusal. The explicit current `fitted-marginal` route clips the accepted CDF values to `[0.5/n, 1 - 0.5/n]`, where here `n` is the complete-event count. The `rank` route instead uses average ranks for ties and divides by `n + 1`. This changes the input values, not the earlier requirement to accept the marginals. The pre-refactor side only supports the unclipped fitted-CDF route and refuses `rank`.
- **Lag supports:** each requested key names a class and statistic. The event set must declare peak definition, sign convention, NTR basis, units, and peak-presence rule. The sample uses each defined value in event-set order and hashes the class, statistic, and ordered `(event ID, value)` pairs. A request can publish that sample alone or name a fit. If the same statistic has a selected marginal, the lag request must name that fit; otherwise the lag-only fit is judged separately. The fit's sample count must match, and the writer refuses chains that cannot be expressed as a real-space family with matching support and CDF at the check points. For example, it can undo standardization and can turn a zero-exponent Box–Cox normal into a lognormal, but does not accept arbitrary Box–Cox inverses.

- **Modelled statistics:** `modelled_statistics.json` exposes the accepted statistic names per class in candidate-record order. Generator validation reads that vocabulary instead of inferring the intended statistics from generated forcing.

Acceptance collects class and lag refusals before raising; it builds copula inputs only if those checks pass. An acceptance refusal prevents all four workflow writes. Successful documents are written sequentially, not as one atomic filesystem transaction.
