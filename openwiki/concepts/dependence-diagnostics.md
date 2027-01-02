---
type: concept
title: Dependence diagnostics and generator validation
description: Candidate-grid diagnostics, bootstrap calibration, model selection, legacy comparison and shared validation tests.
tags: [dependence, diagnostics, validation, statistics]
verified:
  - by: openwiki/0.9.0
    at: 2027-01-02T06:14:06.660Z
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
  - id: openwiki-source-837763a1bbeb4790003ee4ee
    resource: repo://src/multidriver_swg/generator_validation/figures.py
  - id: openwiki-source-38f344696798e1bcc39198d5
    resource: repo://src/multidriver_swg/generator_validation/shared_tests.py
  - id: openwiki-source-37754ecf3cd0be506382ef8b
    resource: repo://src/multidriver_swg/interactive_decision_support/adapters/dependence.py
  - id: openwiki-source-8ffbded8b1ae5fcc3419901f
    resource: repo://src/multidriver_swg/workflow/bodies/generator_validation.py
  - id: openwiki-source-b27a2f93c215033e37aa355a
    resource: repo://src/multidriver_swg/workflow/graph.py
  - id: openwiki-source-f0ef694cda92c207cdb31d2a
    resource: repo://src/multidriver_swg/workflow/pre_run.py
  - id: openwiki-source-7e6fcbe79be386d124a4a73d
    resource: repo://src/multidriver_swg/workflow/rule_bodies.py
  - id: openwiki-source-1d27f6195bd3e6ecb6f6a9b5
    resource: repo://src/multidriver_swg/workflow/Snakefile
generated: { by: "omp", at: "2027-01-02T06:14:06.660Z" }
---

# Dependence diagnostics and generator validation

## Candidate diagnostics before selection

`dependence_modelling.diagnostics.pre_selection` reads `accepted_marginals.json` and `copula_input.json` with the same fit-input reader as the final fit. It takes a class vocabulary, ordered grid of `FitSetting` values and a generator per class. It rejects an empty or duplicate-setting grid and refits each setting once per class using the common fit implementation. The output is a class-keyed collection in grid order, optionally written to `dependence_diagnostics.json` only after all classes finish.

Each candidate records log likelihood, AIC, BIC, CvM calibration, marginal screen, pairwise tau results and the other settings producing identical model text. The CvM record includes the generator's seed sequence and state at the start of the test; prior candidates consume the same class stream. Shared tests take resolved validation routes, and a randomized two-sample battery needs a separate test generator. After testing the grid, diagnostics add a seeded simulated sample for each candidate and the observed pseudo-observations for its class so the view can plot both.

The registered workflow body reads the candidate grid from `[dependence_modelling]`, test routes from `[generator_validation]`, and class vocabularies from the recorded marginal choices. It skips classes with fewer than two modelled statistics and writes `{}` without drawing when the validation table is absent or either input is zero-byte. Each included class draws from its own seeded stream, separate from the two-sample test stream. This row compares candidates; it neither chooses a setting nor publishes the final joint model.

The registered `marginal_acceptance` body produces both diagnostics inputs. For a run not completed by delegation, preparation walks the configured graph in producer order: the diagnostics row has no selection stage of its own, but it enters the target list only once its producer's `marginals` stage is met.

## Joint goodness of fit

`cvm.empirical_joint_cdf` counts rows no greater than each evaluation row in every column, dividing by $n+1$. The CvM statistic sums squared gaps from the fitted joint CDF, evaluated with 10,000 integration points.

That joint count is distinct from reranking the simulated sample. The rank-route bootstrap draws $n$ rows per replicate and calls the vendored `event_frequency_assessment.empirical.empirical_cdf` separately for each column with `(alpha, beta) = (0, 0)` and `ties="average"`. This gives midranks divided by $n+1$ in the original row order; it does not replace the values with joint counts. The replicate refits with the same settings and scores its reranked table against that refit. The upper-tail p-value is $(1+\#\{T_b\ge T_{obs}\})/(B+1)$, with Monte Carlo standard error $\sqrt{p(1-p)/B}$. A result rejects at $p<\alpha$.

The fitted-marginal route instead maps each simulated column back to real space through its accepted marginal, refits the same family and transformation chain, and sends the sample through the new fit's CDF. It repeats the observed table's clipping policy before refitting the vine. Both the grid screen and automatic selection pass the accepted maps into this calibration. Missing accepted marginals cause failure, not substitution of ranks.

Any failed or nonfinite replicate suppresses the p-value, standard error and verdict (`failed-calibration`), rather than silently dropping replicates. Even successful calibration is approximate for one setting, not for selection among settings; the diagnostic explicitly notes low power in the joint upper tail.

The separate marginal screen is not applicable to rank pseudo-observations (uniform margins by construction). Otherwise it compares observed bootstrap rejection rates for each test and margin to null rejection rates generated under the fitted vine, using an upper-tail Monte Carlo probability. Rejection rate alone is not a verdict.

## Choosing a model

`selection_procedure.lowest_bic_calibrated` ranks finite-BIC candidates per class, breaking ties by grid order. It refits and recomputes CvM with the calibration replicate count, taking the first candidate reaching the calibration threshold. It refuses if a selected class has no candidate records, no finite BIC, or no setting that calibrates. It preserves the marginal choices, adds dependence entries, and stamps the diagnostic path and digest, procedure identity, and seed origin. The alternative `interactive` route uses the person's document without calling an automatic procedure.

Preparation invokes a named procedure only for a marginal-only selection with an existing diagnostic record. A complete selection bypasses the procedure, no marginal selection is refused, and an absent diagnostic record leaves the run at the diagnostic stage. If the file is present, preparation requires a nonempty class-keyed JSON object and passes the accepted marginals and copula input from the same run directory to the procedure. An empty mapping produces no candidates for the view and cannot complete delegated selection.

Preparation records the dependence outcome as `interactive`, `elected-not-called`, or `called`. The `ids_dependence` report row runs the [decision-view engine](../workflows/decision-views.md) with the diagnostic record as evidence. Its adapter exposes one candidate and one goodness-of-fit figure per grid setting and class, and the renderer draws from the diagnostic samples. The prepared selection is an extra display input only on `called`.

## Legacy and manuscript comparisons

The legacy fit tests retain the legacy computation and seeding as paired pre-refactor sides; the two unconditional stops in the old fitting script are passed so its later calculations execute. Current pair sides delegate to the shared CvM implementation. The manuscript's E-14 comparison is separately reproduced in `manuscript_cvm_rule.lower_tail_cvm_rule`: null tables are scored against the original vine without refitting and the p-value is the empirical lower-tail probability, rejecting an unusually small distance. This is distinct from the current upper-tail refitting bootstrap. The seeded manuscript implementation reuses the supplied seeds for every null draw, so identical seeds reproduce the same table rather than a spread of draws.

## Shared generator validation

`generator_validation.shared_tests` owns pairwise Kendall tests and the route-selected two-sample battery. The pairwise test drops missing rows for each observed pair and calls the caller's draw function for a matching reference size. Too few complete reference rows produce `not tested`, not a verdict. The battery rejects tested rows below alpha; empty or undefined results are `not tested`.

`source_comparison.compare_sources` uses the battery for each non-tag statistic of each copula source, bootstrapping both samples with replacement at the observed sample size, and also testing the full samples. It returns result tables and unsaved figures. `generator_validation.figures.pairwise_realspace_comparison` instead calls the shared pairwise test with a bootstrap of the simulated table, sends each named contour figure to a caller-provided save callback, and returns the test results. The callback owns the destination.

The registered `generator_validation` row needs complete selection and writes `validation_results.json`. Rather than rescreening the fit grid, it compares observed evidence with generated occurrence, candidates, synthesis series and statistics, and simulated event labels. It reads the synthesis files directly, not the published boundary conditions. See [Generator validation](../workflows/generator-validation.md) for orchestration and the validation record contract.

## Related pages

- [Dependence modelling](dependence-modelling.md)
- [Marginal distribution fitting](marginal-distribution-fitting.md)
- [Event-frequency assessment](event-frequency-assessment.md)
- [Legacy correspondence](legacy-correspondence.md)
- [Model selection](../configuration/model-selection.md)
- [Publication conformance](../testing/publication-conformance.md)
