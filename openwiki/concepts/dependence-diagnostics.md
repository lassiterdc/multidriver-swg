---
type: concept
title: Dependence diagnostics and generator validation
description: Candidate-grid diagnostics, bootstrap calibration, model selection, legacy comparison and shared validation tests.
tags: [dependence, diagnostics, validation, statistics]
verified:
  - by: openwiki/0.9.0
    at: 2026-12-20T05:24:00.409Z
sources:
  - id: openwiki-source-d3d1000fc9a1ee02f232a7ee
    resource: repo://src/multidriver_swg/dependence_modelling/cvm.py
  - id: openwiki-source-5a81d5ad29578083a9f10737
    resource: repo://src/multidriver_swg/dependence_modelling/diagnostics.py
  - id: openwiki-source-feb27ee9f523cd178ff6f60d
    resource: repo://src/multidriver_swg/dependence_modelling/manuscript_cvm_rule.py
  - id: openwiki-source-311eb5e8577b5019287e5d89
    resource: repo://src/multidriver_swg/dependence_modelling/selection_procedure.py
  - id: openwiki-source-3264fcba1961a35051258a98
    resource: repo://src/multidriver_swg/dependence_modelling/source_comparison.py
  - id: openwiki-source-a1639dcb27b826450899f7a9
    resource: repo://src/multidriver_swg/event_frequency_assessment/empirical.py
  - id: openwiki-source-edd589681d83870ac46d6e48
    resource: repo://src/multidriver_swg/generator_validation/__init__.py
  - id: openwiki-source-837763a1bbeb4790003ee4ee
    resource: repo://src/multidriver_swg/generator_validation/figures.py
  - id: openwiki-source-38f344696798e1bcc39198d5
    resource: repo://src/multidriver_swg/generator_validation/shared_tests.py
  - id: openwiki-source-cbe72cc984be72be9238163e
    resource: repo://src/multidriver_swg/interactive_decision_support/views.py
  - id: openwiki-source-b27a2f93c215033e37aa355a
    resource: repo://src/multidriver_swg/workflow/graph.py
  - id: openwiki-source-f0ef694cda92c207cdb31d2a
    resource: repo://src/multidriver_swg/workflow/pre_run.py
  - id: openwiki-source-7e6fcbe79be386d124a4a73d
    resource: repo://src/multidriver_swg/workflow/rule_bodies.py
  - id: openwiki-source-1d27f6195bd3e6ecb6f6a9b5
    resource: repo://src/multidriver_swg/workflow/Snakefile
  - id: openwiki-source-de9274ba9e42deec3d3631b9
    resource: repo://src/multidriver_swg/workflow/stubs.py
generated: { by: "omp", at: "2026-12-20T05:24:00.409Z" }
---

# Dependence diagnostics and generator validation

## Candidate diagnostics before selection

`dependence_modelling.diagnostics.pre_selection` reads `accepted_marginals.json` and `copula_input.json` with the same fit-input reader as the final fit. It takes a class vocabulary, ordered grid of `FitSetting` values and a generator per class. It rejects an empty or duplicate-setting grid and refits each setting once per class using the common fit implementation. The output is a class-keyed collection in grid order, optionally written to `dependence_diagnostics.json` only after all classes finish.

Each candidate records log likelihood, AIC, BIC, CvM calibration, marginal screen, pairwise tau results and the other settings producing identical model text. The CvM record includes the generator's seed sequence and state at the start of the test; prior candidates consume the same class stream. The graph declares a pre-selection diagnostics row, but its workflow body remains a stub.

The registered `marginal_acceptance` body is the graph producer of both diagnostics inputs. The diagnostics row has no selection stage of its own: the target planner can reach it with a marginal selection, because its producer needs `marginals`; without that selection the fixed dependency keeps it out of the target list. That does not make the row a calculator: use the callable `pre_selection` to build a diagnostic record rather than treating the stub's output as candidate evidence.

## Joint goodness of fit

`cvm.empirical_joint_cdf` counts rows no greater than each evaluation row in every column, dividing by $n+1$. The CvM statistic sums squared gaps from the fitted joint CDF, evaluated with 10,000 integration points.

That joint count is distinct from reranking the simulated sample. The rank-route bootstrap draws $n$ rows per replicate and calls the vendored `event_frequency_assessment.empirical.empirical_cdf` separately for each column with `(alpha, beta) = (0, 0)` and `ties="average"`. This gives midranks divided by $n+1$ in the original row order; it does not replace the values with joint counts. The replicate refits with the same settings and scores its reranked table against that refit. The upper-tail p-value is $(1+\#\{T_b\ge T_{obs}\})/(B+1)$, with Monte Carlo standard error $\sqrt{p(1-p)/B}$. A result rejects at $p<\alpha$.

Any failed or nonfinite replicate suppresses the p-value, standard error and verdict (`failed-calibration`), rather than silently dropping replicates. The fitted-marginal route cannot presently calibrate: the required replicate marginal fitting function is unavailable, and the code refuses to substitute ranks. Even successful calibration is approximate for one setting, not for selection among settings; the diagnostic explicitly notes low power in the joint upper tail.

The separate marginal screen is not applicable to rank pseudo-observations (uniform margins by construction). Otherwise it compares observed bootstrap rejection rates for each test and margin to null rejection rates generated under the fitted vine, using an upper-tail Monte Carlo probability. Rejection rate alone is not a verdict.

## Choosing a model

`selection_procedure.lowest_bic_calibrated` ranks finite-BIC candidates per class, breaking ties by grid order. It refits and recomputes CvM with the calibration replicate count, taking the first candidate reaching the calibration threshold. It refuses if a selected class has no candidate records, no finite BIC, or no setting that calibrates. It preserves the marginal choices, adds dependence entries, and stamps the diagnostic path and digest, procedure identity, and seed origin. The alternative `interactive` route uses the person's document without calling an automatic procedure.

Preparation invokes a named procedure only for a marginal-only selection with an existing diagnostic record. A complete selection bypasses the procedure, no marginal selection is refused, and an absent diagnostic record leaves the run at the diagnostic stage. If the file is present, preparation requires a nonempty class-keyed JSON object and passes the accepted marginals and copula input from the same run directory to the procedure. The workflow stub's empty file fails JSON parsing; it cannot complete the selection.

Preparation records the dependence outcome as `interactive`, `elected-not-called`, or `called`. The `ids_dependence` report row declares the diagnostic record as evidence and receives the prepared selection as an extra input only on `called`. That row still runs a stub: the [decision-view engine](../workflows/decision-views.md) is separate from both the diagnostic calculation and the selection procedure.

## Legacy and manuscript comparisons

The legacy fit tests retain the legacy computation and seeding as paired pre-refactor sides; the two unconditional stops in the old fitting script are passed so its later calculations execute. Current pair sides delegate to the shared CvM implementation. The manuscript's E-14 comparison is separately reproduced in `manuscript_cvm_rule.lower_tail_cvm_rule`: null tables are scored against the original vine without refitting and the p-value is the empirical lower-tail probability, rejecting an unusually small distance. This is distinct from the current upper-tail refitting bootstrap. The seeded manuscript implementation reuses the supplied seeds for every null draw, so identical seeds reproduce the same table rather than a spread of draws.

## Shared generator validation

`generator_validation.shared_tests` owns the pairwise Kendall tau-b test and seven-test two-sample battery. The tau test drops missing rows for each observed pair, independently draws tables of the matching row count through the caller's draw function and generator, and reports the percentile rank of the nearest simulated tau with a two-tail verdict. The battery runs CvM, KS, Mann–Whitney U, Wilcoxon rank-sum, equal-variance Student t, Welch t and Anderson–Darling tests; each rejects if its p-value is below alpha.

`source_comparison.compare_sources` uses the battery for each non-tag statistic of each copula source, bootstrapping both samples with replacement at the observed sample size, and also testing the full samples. It returns result tables and unsaved figures. `generator_validation.figures.pairwise_realspace_comparison` instead calls the shared tau test with a bootstrap of the simulated table, saves a figure for each pair into the source folder, and returns the test results. Both use the caller's generator.

The `generator_validation` graph row declares the observed record, event set and boundary conditions as inputs and `validation_results.json` as its output. It needs a complete selection but has no registered scientific body; the library tests and figures above are callable separately, not produced by that row.

## Related pages

- [Dependence modelling](dependence-modelling.md)
- [Marginal distribution fitting](marginal-distribution-fitting.md)
- [Event-frequency assessment](event-frequency-assessment.md)
- [Legacy correspondence](legacy-correspondence.md)
- [Model selection](../configuration/model-selection.md)
- [Publication conformance](../testing/publication-conformance.md)
