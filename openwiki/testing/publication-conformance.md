---
type: concept
title: Publication-math status and divergence diagnosis
description: The independent conformance vocabulary, authored nine-class diagnosis, status invariants, and blocking predicates.
tags: [conformance, mathematics, diagnosis, testing]
verified:
  - by: openwiki/0.9.0
    at: 2026-12-30T05:40:27.715Z
sources:
  - id: openwiki-source-05ccef8d4cf1698187f20464
    resource: repo://pyproject.toml
  - id: openwiki-source-6c4154aa2df032b30d5f9a2f
    resource: repo://src/multidriver_swg/boundary_condition_output/catalog.py
  - id: openwiki-source-6360d56876b4b5e5230474e3
    resource: repo://src/multidriver_swg/boundary_condition_output/checks.toml
  - id: openwiki-source-17ab622b7c689af5a5c73d28
    resource: repo://src/multidriver_swg/boundary_condition_output/gate.py
  - id: openwiki-source-441890e193539e52f6103ae1
    resource: repo://src/multidriver_swg/boundary_condition_output/writer.py
  - id: openwiki-source-777dd677da0d7e04e1d4042a
    resource: repo://src/multidriver_swg/conformance/status.py
  - id: openwiki-source-fc587e523cfacf97fdfbe1ab
    resource: repo://src/multidriver_swg/conformance/taxonomy.py
  - id: openwiki-source-d3d1000fc9a1ee02f232a7ee
    resource: repo://src/multidriver_swg/dependence_modelling/cvm.py
  - id: openwiki-source-feb27ee9f523cd178ff6f60d
    resource: repo://src/multidriver_swg/dependence_modelling/manuscript_cvm_rule.py
  - id: openwiki-source-a1639dcb27b826450899f7a9
    resource: repo://src/multidriver_swg/event_frequency_assessment/empirical.py
  - id: openwiki-source-5f121377ec661c6274c447dd
    resource: repo://src/multidriver_swg/generator_validation/record.py
  - id: openwiki-source-3a10c8a620aceddcc9ceacf7
    resource: repo://src/multidriver_swg/method_attribution/resolution.py
  - id: openwiki-source-b68308bd6c2a1cf8f56e1fff
    resource: repo://src/multidriver_swg/method_attribution/status_table.py
  - id: openwiki-source-1d27f6195bd3e6ecb6f6a9b5
    resource: repo://src/multidriver_swg/workflow/Snakefile
generated: { by: "omp", at: "2026-12-30T05:40:27.715Z" }
---

# Publication-math status and divergence diagnosis

## What this interface decides

The `multidriver_swg.conformance` package publishes a vocabulary for manuscript/code conformance, not a numeric comparison engine. `ConformanceFailure` carries an equation identifier, observed and expected objects, recorded binding, reachability, and the caller's `diverged` boolean. Observed and expected may be arrays; `classify` never compares them.

A `Diagnosis` records a selected divergence class, evidence, equation identifier, and optional ruling party. `classify(failure, diagnosis)` validates that authored record and returns its class. It cannot decide which scientific authority is right. This is separate from legacy equivalence or a deliberately registered legacy departure: preserving an old result is not proof that a manuscript equation is correct.

## Nine classes and repair destinations

| Class | Meaning | Repair destination described by the taxonomy |
|---|---|---|
| D1 | Manuscript transcription error | Manuscript |
| D2 | Faithfully described but flawed methodology | Methodology |
| D3 | Correct paper, defective code | Code |
| D4 | Substantive code method absent from paper | Manuscript |
| D5 | Paper method absent from code | Code |
| D6 | Parameter-value drift | Value's single home |
| D7 | Different estimator substituted | Estimator on one side |
| D8 | Cross-repository implementation | Binding |
| D9 | Unreachable implementation | Reachability |

`AUTHOR_JUDGED` contains D1 and D2: each requires a nonblank `ruled_by`, rather than an automated distinction between mistaken text and mistaken method. `DERIVED_IN_STATUS` contains D8 and D9, represented by binding/verdict rather than duplicated in published defect lists.

## Diagnosis refusal order

The classifier first rejects a failure reporting agreement (`NotAFailure`), then equation mismatch (`DiagnosisMismatch`), then derived-fact contradictions (`ClassConflict`), then missing D1/D2 author attestation (`AuthorJudgementMissing`), and finally blank/non-string evidence (`UnevidencedDiagnosis`).

D8 requires `CROSS_REPO`, and `CROSS_REPO` requires D8. D9 requires an unreachable implementation, and an unreachable implementation requires D9. A single diagnosis cannot encode both cross-repository and unreachable: those facts demand two different classes, so that combination is refused rather than arbitrarily prioritized. Evidence is required as a nonblank string; this function does not verify its scientific sufficiency.

## Published status and blocking

`Status` is a frozen per-equation record with three distinct dimensions:

- Verdict: `CONFORMING`, `DIVERGENT`, or `UNREACHABLE`.
- Binding: `BOUND`, `CROSS-REPO`, or `NO-MANUSCRIPT-TEXT`.
- Defect tuple: zero or more actual `DivergenceClass` enum members, not raw strings.

Construction materializes the defect iterable once, preventing an exhausted generator from bypassing checks. It rejects D8/D9 in the defect list, a conforming verdict with defects, and a divergent verdict without defects. An unreachable verdict may have an empty list. A diagnosis selects one class; a status may carry multiple non-derived defects. These are different granularities, not conflicting encodings.

`is_blocking` reads declared sets: divergent or unreachable verdicts block, as does cross-repository binding regardless of verdict. Thus a conforming cross-repository entry still blocks. `NO-MANUSCRIPT-TEXT` alone is not in the blocking binding set.

`manuscript_binding` derives `NO-MANUSCRIPT-TEXT` only from the exact empty string. Any nonempty span returns `None`, not `BOUND`: text presence does not establish repository ownership. Callers must obtain the missing binding evidence elsewhere; whitespace is not normalized by this helper.

## How method attribution uses status

The attribution rule reads `equation_status.json` beside the installed conformance package, not from the run's working directory. The JSON object maps equation identifiers to `verdict`, `binding` and `defect_list`; the reader builds each value through the published `Status` vocabulary. An absent file returns `None`. A present document with invalid encoding, JSON, shape or status values raises `AttributionError`; invalid rows are not silently skipped.

For each named method, an absent table or missing equation row contributes `status not readable`. A blocking row contributes a ground naming the equation, verdict and binding. Only nonblocking rows increment the conforming count. A method with any ground is `EXERCISED-BUT-BLOCKED`, not `CITED`; the run can still write its citation record and HTML section. This is a citation disposition, not a workflow checkpoint stop.

## Coverage boundary

The project registers a `conformance(unit, system, part)` pytest marker. The marker and the vocabulary types do not establish executed equation coverage. Reading a status table also does not establish its completeness, numerical correctness or freshness against the running code.

The files under `tests/conformance/` are absent from this working tree, but the committed tree contains the intended comparison suite. Its equation register (`register/register.json`) records manuscript spans; `bindings.toml` assigns each equation one of `TEST`, `CROSS-REPO`, `UNREACHABLE`, or `NO-MANUSCRIPT-TEXT`. The binding-coverage test checks that each `TEST` row resolves to its named, marked test. That is a check of the recorded obligations, not of whether those obligations are scientifically correct. The separate register-drift tests check spans against a readable manuscript and skip when they cannot resolve one.

The committed `equation_check.py` takes the equation ID from the calling test’s marker and compares the observed value with a test-supplied expectation under an exact or tolerance rule. Tests can obtain the observed value by running a stored legacy extraction through the lift harness rather than importing the legacy tree. An assertion mismatch produces a `ConformanceFailure` carrying the binding and reachability; it does not assign a divergence class. Known divergences can be recorded as strict expected failures that accept only `ConformanceDivergence`, so unexpected agreement or a different failure is not silently accepted.

These committed checks describe intended coverage, not an observed test result or a refresh of the package-relative attribution status table.

The boundary-condition publication gate checks artifact contracts, not manuscript equations. Generated series check counts, year count, reconciliation, identity and attributes; label tables check keys, identity and attributes. Design-storm catalogs check keys, counts and completeness, parentage, donor provenance and policy before year count, identity and attributes. Those design checks reconcile catalog rows against the carried design and synthesis evidence, not against a manuscript equation or the attribution status table.

The gate runs the checks before writing to a private path and committing the result. The writer itself projects and stores the root dataset and grouped tables through the selected container without deriving equation status. Passing the artifact gate is not evidence of numerical equation coverage or of a nonblocking citation disposition.

Generator validation answers a separate question: its contributors publish comparison evidence as test and statistic rows in `validation_results.json`. The writer validates the record against the shipped JSON Schema before writing it. The record has no run-level pass/fail verdict and does not determine publication-math status, citation blocking, or whether a boundary-condition artifact meets its storage contract.

## Dependence: manuscript rule versus current calibration

The dependence package provides an explicit pre-refactor/current pair for the manuscript's E-13/E-14 Cramér-von Mises rule. Both sides use squared empirical-versus-fitted joint CDF distances, but the manuscript side scores simulated tables against the same fit without refitting, computes the lower-tail empirical probability, and rejects below the critical value. Its optional fixed seeds are reused across draws, so a seeded null is not a set of independent draws.

The current `cvm_test` instead refits the vine for each rank-route bootstrap replicate, computing the upper-tail probability `(1 + count(null >= observed)) / (B + 1)`. It returns failed calibration without a probability or verdict if any replicate fails; fitted-marginal replicates are currently refused because the necessary single-sample marginal fitting interface is unavailable. A numerical comparison between these rules is not a test of their equivalence.

Before each rank-route refit, the bootstrap draw is reranked column by column with `empirical_cdf(column, 0.0, 0.0, "average")`: rank divided by `n + 1`, with tied values sharing the midrank position. This marginal reranking is distinct from the joint empirical CDF used to score the replicate.

- Implementation: [manuscript rule](../../src/multidriver_swg/dependence_modelling/manuscript_cvm_rule.py), [current calibration](../../src/multidriver_swg/dependence_modelling/cvm.py).

## Related pages

- [System boundaries](../architecture/system-boundaries.md)
- [Legacy correspondence](../concepts/legacy-correspondence.md)
- [Method attribution](../concepts/method-attribution.md)
- [Verification map](verification-map.md)
- [Boundary-condition publication](../workflows/boundary-condition-publication.md)
