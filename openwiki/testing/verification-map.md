---
type: testing
title: Verification environments and available evidence
description: Configured CI checks, pinned test environments, generated documentation, and the missing test implementation boundary in this checkout.
tags: [testing, ci, environments, evidence]
verified:
  - by: openwiki/0.9.0
    at: 2027-01-02T06:14:06.660Z
sources:
  - id: openwiki-source-4cd1f7cdaad0608a7dcfb6b8
    resource: repo://.github/workflows/anonymization-guard.yml
  - id: openwiki-source-7b2091a91c9038dd8c234fcc
    resource: repo://.github/workflows/docs-corpus.yml
  - id: openwiki-source-4b463a05e77f74e7ad649366
    resource: repo://.github/workflows/install-check.yml
  - id: openwiki-source-191a678c740b0d4e6eb5b163
    resource: repo://.github/workflows/state-check.yml
  - id: openwiki-source-a55b1eaa43892421d129f18d
    resource: repo://.github/workflows/whole-suite.yml
  - id: openwiki-source-62954a60cb15e7e7e2d4111e
    resource: repo://.github/workflows/worked-example.yml
  - id: openwiki-source-4d1645cb6317345817452838
    resource: repo://.pre-commit-config.yaml
  - id: openwiki-source-5fd879e8b1a9ca380f062f2d
    resource: repo://conftest.py
  - id: openwiki-source-23cd1cf8023e48f0924158e7
    resource: repo://docs/generated_surfaces.toml
  - id: openwiki-source-b98a31da6c93ba1cdb628ccb
    resource: repo://docs/main-configuration.md
  - id: openwiki-source-761a518861295b5cd766aab7
    resource: repo://docs/tutorial.md
  - id: openwiki-source-790678b0228405d401f13444
    resource: repo://environment.yaml
  - id: openwiki-source-84782f2e98883fb9e0290de3
    resource: repo://examples/worked_example/check_complete.py
  - id: openwiki-source-06d6c722b8b86cdeb7a0d39c
    resource: repo://legacy_corpus_record.toml
  - id: openwiki-source-2ad8d46f963d4ae256e63884
    resource: repo://mkdocs_hooks.py
  - id: openwiki-source-757f2a5291d89612677f740d
    resource: repo://mkdocs.yml
  - id: openwiki-source-05ccef8d4cf1698187f20464
    resource: repo://pyproject.toml
  - id: openwiki-source-7e5fb20040f8993f9cc07e0c
    resource: repo://scripts/check_release_tag.py
  - id: openwiki-source-6c4154aa2df032b30d5f9a2f
    resource: repo://src/multidriver_swg/boundary_condition_output/catalog.py
  - id: openwiki-source-6360d56876b4b5e5230474e3
    resource: repo://src/multidriver_swg/boundary_condition_output/checks.toml
  - id: openwiki-source-24b0845566d5fdd0475e171a
    resource: repo://src/multidriver_swg/boundary_condition_output/zarr_store.py
  - id: openwiki-source-537855d51c8182373b454e4d
    resource: repo://src/multidriver_swg/event_frequency_assessment/checkpoint.py
  - id: openwiki-source-610a14e4e1f44c5e57959f11
    resource: repo://src/multidriver_swg/generator_validation/inputs.py
  - id: openwiki-source-5f121377ec661c6274c447dd
    resource: repo://src/multidriver_swg/generator_validation/record.py
  - id: openwiki-source-900b7bcace9a83f152c4a8db
    resource: repo://src/multidriver_swg/generator_validation/rule.py
  - id: openwiki-source-1d3f9918f6fcdf5f3f6e47a8
    resource: repo://src/multidriver_swg/marginal_distribution_fitting/candidate_fitting.py
  - id: openwiki-source-daf4751ab732654a5a7adc3d
    resource: repo://src/multidriver_swg/monte_carlo_design_storms/row.py
  - id: openwiki-source-4dc20ed7a6f2a2905d3d3aad
    resource: repo://src/multidriver_swg/timeseries_synthesis/attempt.py
  - id: openwiki-source-f4b87324661f668631334718
    resource: repo://src/multidriver_swg/timeseries_synthesis/design_inputs.py
  - id: openwiki-source-6aa56301a05baa87e38a7e49
    resource: repo://src/multidriver_swg/timeseries_synthesis/design_storms.py
  - id: openwiki-source-62fcd54400593fae524757b0
    resource: repo://src/multidriver_swg/timeseries_synthesis/orchestrator.py
  - id: openwiki-source-fe5a67bab82c8dd4de0e53a3
    resource: repo://src/multidriver_swg/timeseries_synthesis/patterns.py
  - id: openwiki-source-55aaf3a62e93b2869707d9b5
    resource: repo://src/multidriver_swg/timeseries_synthesis/replay.py
  - id: openwiki-source-c7dd7424a5e091be0ce95938
    resource: repo://src/multidriver_swg/workflow/design_graph.py
  - id: openwiki-source-5e9410740dc9e2cc20ec239e
    resource: repo://src/multidriver_swg/workflow/fingerprint.py
  - id: openwiki-source-b27a2f93c215033e37aa355a
    resource: repo://src/multidriver_swg/workflow/graph.py
  - id: openwiki-source-f0ef694cda92c207cdb31d2a
    resource: repo://src/multidriver_swg/workflow/pre_run.py
  - id: openwiki-source-f7fecc3c318b95b47e7a0c53
    resource: repo://src/multidriver_swg/workflow/row_work.py
  - id: openwiki-source-7e6fcbe79be386d124a4a73d
    resource: repo://src/multidriver_swg/workflow/rule_bodies.py
  - id: openwiki-source-685829dfcc70e72379d29f44
    resource: repo://src/multidriver_swg/workflow/ruling_stop.py
  - id: openwiki-source-bf0baac1e6499a4b9ba451d5
    resource: repo://src/multidriver_swg/workflow/run_graph.py
generated: { by: "omp", at: "2027-01-02T06:14:06.660Z" }
---

# Verification environments and available evidence

## Available evidence versus intended checks

The tracked `tests/` files are deleted in this working tree. Inspect committed tests with `git show HEAD:<path>` to choose checks for a checkout that contains them. No suite was run for this wiki, and no current passing results or live-cluster verification are asserted.

For example, the committed candidate-supply tests show where to look for the exact-budget completion case, and the committed synthesis preflight tests show where to look for ordered aggregation of refusals. These are examples of test intent, not observed results. The current calibration and legacy comparison implementations likewise provide source evidence, not passing test evidence.

## Design-storm verification routes

The following files under `tests/timeseries_synthesis/` are readable from `HEAD`, not present as runnable files in this checkout. Use them to choose focused checks in a checkout that contains the tests.

| Concern | Committed test intent |
|---|---|
| Catalog and preflight | `test_design_storm_catalog.py` separates JSON and entry validation from admission against the selected routes. It covers exact placement weights, off-grid offsets, the exact-end placement boundary, absent or wrong-basis surge sources, and refusals for multiple entries. |
| Pattern units and derivations | `test_patterns.py` checks depth conservation, placement, Chicago curves, and the shipped NRCS tables against checkpoints and manifest digests. `test_pattern_derivations.py` checks Huff quartile and quantile selection, peak-aligned surge shapes, and provenance digests. |
| Composition | `test_design_storm_composition.py` checks the rain-only, combined-target, rainfall-with-constant-boundary, and coastal-only paths. The cases distinguish zero NTR from a lagged NTR peak and distinguish a fixed boundary from a scenario-relative one. |
| Replay | `test_design_storm_composition.py` checks rebuilds against recorded outcomes, including missing outcomes, a changed surge shape, and a recorded tide failure. `test_replay.py` checks that duplicate registrations and unregistered lookups are refused. |

Current source provides independent evidence for these boundaries: the catalog contribution accumulates route and entry refusals before composition; the installed NRCS loader verifies file bytes against the packaged manifest; and the design-storm rebuild in `attempt.py` rejects missing required outcomes rather than replacing them with new draws. The replay table maps `(form, arm)` pairs to handlers, so a conventional and a stochastic unit may share a form without sharing a handler. Whole-token parsing and dispatch live outside that table.

### Configured Monte Carlo branch

These paths are evidence of test intent in Git history, not runnable files in this working tree. The library checks and the graph checks answer different questions:

| Concern | Test path in Git | What to verify |
|---|---|---|
| Configured sampler | `tests/run_configuration/test_monte_carlo_design_storms_table.py`, `tests/monte_carlo_design_storms/test_row.py` | The named fit belongs to the requested statistic; a graph/read-set mismatch refuses before writing; no design writes empty target and ledger documents. |
| Workflow dependencies and invalidation | `tests/workflow/test_graph.py`, `tests/run_configuration/test_monte_carlo_design_storms_table.py` | The sampler and publisher consume the resolved union; observed rescaling also wires the donor index into synthesis. Changing the selected file's resolved design changes the sampler and publisher fingerprints even when the table is unchanged. |
| Return-level synthesis | `tests/timeseries_synthesis/test_design_inputs.py`, `tests/timeseries_synthesis/test_return_level_routes.py` | Exercise vector admission and route behavior directly. Check carried delay and reuse of a recorded pattern rather than inferring synthesis correctness from completion of the sampler row. |
| Catalog reconciliation and publication | `tests/monte_carlo_design_storms/test_catalog_contract.py`, `tests/boundary_condition_output/test_design_storm_catalog.py` | Check ledger counts and completeness, modal forcing links, bad parentage, donor provenance and policy through the contract and publication gate. A gate check does not show that the Snakefile publisher ran. |

For the upstream handoff see [Monte Carlo design-storm sampling](../concepts/design-storm-sampling.md); for the staged distribution and release evidence see [release verification](../operations/release-verification.md).

The whole-suite workflow names `tests/correspondence/record.py` as the recorder for `--result-record`. Both that recorder and the committed `tests/conftest.py` that calls its option registration are absent here. The top-level `conftest.py` only bootstraps imports; it does not register the option. The pre-commit divergence hook likewise names a test-tree module (`tests.correspondence.divergence`) absent from this checkout.

## Fit, pairing, and publication verification routes

These are focused checks to select in a checkout containing the committed suite, not results from this working tree.

| Concern | Committed test intent |
|---|---|
| Univariate fit and checkpoint | Start with `tests/event_frequency_assessment/test_fit.py` and `test_checkpoint.py`. The checkpoint rejects choices that do not match the fitted family and method. Runs that target labelling need a choice for every fitted statistic; otherwise only fits read by configured selection methods can hold the checkpoint. |
| Checkpoint retention | `tests/workflow/test_ruling_stop.py` distinguishes decision pages that survive from consumers that lose an input. A retained row must publish a report item, need no selection stage, and have no transitive producer in the cut. |
| Fit row invalidation | Use `tests/workflow/test_row_fingerprint.py` to distinguish changed own-table or declared upstream settings from unrelated settings, which should not invalidate the row. |
| Pairing and typing | Use `tests/combined_event_identification/test_pairing.py` for touching spans and routes that disagree when the surge peak lies outside the rain span. Use `test_predicates.py` for incomplete statistic vectors, criterion-based promotion and parity between observed and simulated labels given the same flags. |
| Boundary-condition publication | Use `tests/boundary_condition_output/test_container.py` for root and group layout, replacement, and two-engine readback. Use `test_drift_gate.py` separately for downstream schema and census drift at a committed upstream revision, not for netCDF round trips. |
| Event rules | `tests/combined_event_identification/test_rules.py` distinguishes candidate-only multi-duration sources from selected events and checks refusal of fits from another observed record. |
| Event-frequency labelling | `tests/event_frequency_assessment/test_labelling.py` covers realised statistics, missing labels and interval behaviour; `tests/workflow/test_labelling_row.py` checks inactive output, active input refusal and reconciliation of label coverage. |
| Interactive decision views | `tests/interactive_decision_support/test_view_rows.py` checks the judgement-to-rule and input boundary; `test_controller.py` drives the JavaScript under Node and parses emitted TOML fragments; `test_offline_report.py` drives the zipped report with an offline Chromium context. |
| Candidate diagnostics and report evidence | `tests/dependence_modelling/test_diagnostics.py` checks grid order, refit criteria and reproducible calibration streams. `tests/interactive_decision_support/test_dependence_view.py` checks that a procedure marks a setting only when its evidence digest matches; `test_thresholds_view.py` checks per-source curves and the candidate threshold marker. |
| Observed-record pooling and merge | In `tests/observed_record_assembly/`, start with `test_pooling_licence.py` for draw order and explicit `pool` rulings, and `test_priority_merge.py` for the boundary between overlap, replacement of empty higher-priority spans, and non-overlap. |
| Generator validation | In `tests/generator_validation/`, use `test_record.py` for schema refusals and JSON pointers, and `test_rule.py` for seed reproducibility, missing-input refusal, and delivery of figures to the caller. These checks target publication of evidence, not a generator pass/fail verdict. |
| Publication conformance | Use `tests/conformance/register/test_register.py` for equation-register shape and `tests/conformance/test_binding_coverage.py` for the relationship between equation bindings and tests. That is distinct from checking stored boundary-condition artifacts. |

The test group pins `h5netcdf` as the second netCDF reader for publication readback checks.

See [event-frequency assessment](../concepts/event-frequency-assessment.md), [event selection](../concepts/event-selection.md), and [boundary-condition publication](../workflows/boundary-condition-publication.md) for the contracts those checks target.

### Current source contracts to check

| Area | Success and refusal boundaries |
|---|---|
| Run entry | Load the project-matched `run-entry:1` and compare it with an entry whose run definition or machine binding points at a different project. Composition refuses the mismatch before the revision declaration is read; the revision gate reads the declaration only from the bound project. |
| Marginal fitting | `candidate_fitting_body` writes `candidate_marginals.json` without reading selection. `marginal_acceptance_body` uses the recorded selection and writes accepted marginals, copula input, lag supports and modelled statistics; a missing or ambiguous passing fit or an unwritable selected lag support refuses before any output is written. |
| Synthesis acceptance | The linear candidate walk records skips without charging them against the attempt budget. It stops at the first passing composition or the budget limit, so a pass on the last allowed attempt differs from exhaustion. |
| Zarr publication | Region commit marks staging as finalizing, then waits for admitted writers. It requires a completion record for every region before checking the assembled artifact, consolidating metadata and committing without clobbering. A writer timeout leaves staging intact for retry; a missing completion record after writers finish refuses and removes staging. |
| Validation evidence | The validation row reads observed and simulated occurrence, synthesized series and statistics, simulated labels, commensurability, and observed evidence; it does not read the published boundary-condition file. The rule refuses missing inputs before composing seeded per-cell evidence, validates the record before writing, and delivers figures to the caller without issuing a run verdict. |

## Environment declaration

Python support starts at 3.12. Runtime dependencies include `lmoments3` for univariate fitting, `xarray`/`netCDF4` for netCDF-4 publication, and `zarr>=3.1.5,<4` for Zarr publication. The optional HPC extra pins the SLURM executor plugin. The separate `test` group pins the scientific stack (including scikit-learn 1.9.1 and Zarr 3.4.2), the runner, build and documentation tools. Neither Zarr requirement has a separate Python marker. These pins describe a reproduction environment, not verification results.

The whole-suite job installs hashed `requirements.txt`, installs the project editable without dependency resolution, then installs the test group. State check installs editable source with the test group directly. They share declarations but not identical installation procedures. Lock generation and release-byte checks are described in [release verification](../operations/release-verification.md).

State check, whole suite, documentation corpus, and both install-check jobs select Python 3.12. The documentation corpus uses the same pip installation command as whole suite, then runs only `docs_corpus` tests.

Whole suite also provisions Node 24 and installs Chromium with its system dependencies via the test group's Playwright `1.65.3`. The documentation corpus shares the Python pip command, not those browser setup steps. `environment.yaml` is a separate Python 3.12 Conda development environment whose pip subsection pins `pytest-admission==0.7.0`; the CI `test` dependency group does not declare that plugin.

## Source import bootstrap

`conftest.py` resolves whether `multidriver_swg` already comes from this checkout's `src/`. If source exists, imports do not resolve here, and `PYTHONPATH` does not explicitly name another package copy, it prepends this `src/` to `sys.path` and child-process `PYTHONPATH`. An explicit alternate copy is intentionally not overridden. This supports isolated runners without silently changing a caller's explicit subject selection; it is not itself the missing subject-check or recorder plugin.

## CI responsibility map

| Workflow | Configured invocation or check | Evidence boundary |
|---|---|---|
| `state-check.yml` | `python -m pytest -m "state_check and not refactor_reminder" -p no:cacheprovider -ra` on branch pushes and PRs to main/develop | A selected state subset; equivalence-marked tests are not excluded if they also satisfy this expression. |
| `whole-suite.yml` | `python -m pytest -p no:cacheprovider -ra --result-record "$RUNNER_TEMP/result-record.json"` on branches, non-release tags, and reusable release calls | No marker/path filtering; artifact upload runs even on failure and only warns if missing. Recorder unavailable in this checkout. |
| `docs-corpus.yml` | `python -m pytest -p no:cacheprovider -ra -m docs_corpus` on branch and tag pushes, using the whole-suite install sequence | Configured selection for documentation checks; the test-tree collection hook and checks are absent here. |
| `install-check.yml` | Build sdist/wheel; `check_install.py --dist dist` and `--resolution lowest-direct`; highest-resolution job also runs `check_public_api.py` on wheel | Distribution installation/import/declaration checks, not scientific-method verification. |
| `anonymization-guard.yml` | Public control-file and machine-path checks, synthetic count-only self-test, private identity scan, secret count reporting | Working-tree/tracked-content policy, not Git history remediation. Missing carrier fails rather than skipping. |
| `worked-example.yml` | Prepare the synthetic estate, run the local workflow, then call `check_complete.py` | Requires an identity for every graph row, no stub implementations, and a nonempty design catalog with at least one delivered event per target. A second start must leave the row identity-file timestamps unchanged; this is a no-rebuild check, not a cluster test. |

Workflow comments describe branch protection policy, but local YAML does not verify remote ruleset settings. The release workflow explicitly depends on its own whole-suite call and admission gate regardless of those comments.

State-check and whole-suite CI explicitly fetch `legacy-corpus-1`; the docs-corpus job does not. For corpus availability and extraction integrity, start with the committed `tests/correspondence/test_corpus_record.py` and `test_extraction_check.py`. The corpus record reports 1,128 passing tests and zero failures at the preserved commit, plus clean corpus-record and extraction checks; that is recorded historical evidence, not a measurement of this tree.

## Documentation checks and generated surfaces

The worked-example tutorial marks commands with `corpus-run` and associates quoted numbers with `corpus-number` and matching `corpus-value` expressions. The docs CI job is configured to select the checks that exercise these markers. The annotations and workflow are specifications, not evidence that the commands or assertions ran in this checkout.

`docs/generated_surfaces.toml` identifies four generated documentation surfaces and their source of truth: the API from the package root, main configuration from its Python schema, method register from its TOML register, and installation from the project manifest. MkDocs runs in strict mode with `src` on the Python documentation handler's path. Its hook renders the method register and substitutes version tokens from the manifest; author-written narrative is separate from those generated regions.

## Markers and result-record contract

`pyproject.toml` declares `docs_corpus` for documentation checks, `state_check` for pre-refactor state checks and `conformance(unit, system, part)` for publication-math tests. The committed test-tree conftest registers `equivalence` and `refactor_reminder`. The marker declarations and `strict_markers = true` are configuration, not proof of collected tests or runtime marker enforcement.

The release tag checker requires the result record to report `pass`, `complete`, no exclusions, and a null collection scope. A passing subset cannot meet that policy. The checker reads these fields but does not compare an embedded record commit against `--commit`; the release workflow separately checks enumeration identity against gate outputs. Never infer whole-suite success from an uploaded artifact name alone.

## Choosing a verification route

For distribution usability, use the install checks against built artifacts. For a scientific, workflow or docs change, first establish that the corresponding executable checks and fixtures exist. For release admission, use the unfiltered whole-suite protocol only once its recorder and suite are available.

For worker changes use the committed `tests/workflow/test_split_rows.py` (one vs four CPUs for marginal fitting and generated synthesis) and `tests/timeseries_synthesis/test_review_parallel.py` (ordered outcomes and failures). Marginal fitting maps independent fit units; generated synthesis maps admitted candidates and restores their order. Test equality of outputs or failure records, not simply that workers launched.

For cluster attempt changes start with the committed `tests/workflow/test_attempt.py`: it stages concurrent starts, interruption between claim and launch, restart after a killed engine, and unanswered submission resolution on the owning host. Its scheduler shim tests the attempt protocol; for real scheduler evidence, use the committed `tests/workflow/real_cluster/` probe and acceptance tooling with estate-side logs and accounting. The presence of these harnesses establishes neither a live-cluster pass nor a performance result.

## Related pages

- [Legacy correspondence](../concepts/legacy-correspondence.md)
- [Execution and recovery](../operations/execution-and-recovery.md)
- [Release verification](../operations/release-verification.md)
- [Publication conformance](publication-conformance.md)
- [Event occurrence modelling](../concepts/event-occurrence.md)
- [Time-series synthesis](../concepts/timeseries-synthesis.md)
- [Design-storm composition](../workflows/design-storm-composition.md)
- [Worked example](../workflows/worked-example.md)
- [Event-frequency labelling](../workflows/event-frequency-labelling.md)
- [Interactive decision views](../workflows/decision-views.md)
