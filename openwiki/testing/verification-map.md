---
type: testing
title: Verification environments and available evidence
description: Configured CI checks, pinned test environments, generated documentation, and the missing test implementation boundary in this checkout.
tags: [testing, ci, environments, evidence]
verified:
  - by: openwiki/0.9.0
    at: 2026-12-16T05:45:49.739Z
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
  - id: openwiki-source-4d1645cb6317345817452838
    resource: repo://.pre-commit-config.yaml
  - id: openwiki-source-5fd879e8b1a9ca380f062f2d
    resource: repo://conftest.py
  - id: openwiki-source-23cd1cf8023e48f0924158e7
    resource: repo://docs/generated_surfaces.toml
  - id: openwiki-source-761a518861295b5cd766aab7
    resource: repo://docs/tutorial.md
  - id: openwiki-source-2ad8d46f963d4ae256e63884
    resource: repo://mkdocs_hooks.py
  - id: openwiki-source-757f2a5291d89612677f740d
    resource: repo://mkdocs.yml
  - id: openwiki-source-05ccef8d4cf1698187f20464
    resource: repo://pyproject.toml
  - id: openwiki-source-7e5fb20040f8993f9cc07e0c
    resource: repo://scripts/check_release_tag.py
  - id: openwiki-source-6aa56301a05baa87e38a7e49
    resource: repo://src/multidriver_swg/timeseries_synthesis/design_storms.py
  - id: openwiki-source-fe5a67bab82c8dd4de0e53a3
    resource: repo://src/multidriver_swg/timeseries_synthesis/patterns.py
  - id: openwiki-source-55aaf3a62e93b2869707d9b5
    resource: repo://src/multidriver_swg/timeseries_synthesis/replay.py
generated: { by: "omp", at: "2026-12-16T05:45:49.739Z" }
---

# Verification environments and available evidence

## Available evidence versus intended checks

The tracked `tests/` files are deleted in this working tree. Directory names are not coverage, and the committed suite can orient readers but does not provide executable checks here. No suite was run for this wiki, and no passing results or live-cluster verification are asserted.

For example, the committed candidate-supply tests show where to look for the exact-budget completion case, and the committed synthesis preflight tests show where to look for ordered aggregation of refusals. These are examples of test intent, not observed results. The current calibration and legacy comparison implementations likewise provide source evidence, not passing test evidence.

## Design-storm verification routes

The following files under `tests/timeseries_synthesis/` are readable from `HEAD`, not present as runnable files in this checkout. Use them to choose focused checks in a checkout that contains the tests.

| Concern | Committed test intent |
|---|---|
| Catalog and preflight | `test_design_storm_catalog.py` separates JSON and entry validation from admission against the selected routes. It covers exact placement weights, off-grid offsets, the exact-end placement boundary, absent or wrong-basis surge sources, and refusals for multiple entries. |
| Pattern units and derivations | `test_patterns.py` checks depth conservation, placement, Chicago curves, and the shipped NRCS tables against checkpoints and manifest digests. `test_pattern_derivations.py` checks Huff quartile and quantile selection, peak-aligned surge shapes, and provenance digests. |
| Composition | `test_design_storm_composition.py` checks the rain-only, combined-target, rainfall-with-constant-boundary, and coastal-only paths. The cases distinguish zero NTR from a lagged NTR peak and distinguish a fixed boundary from a scenario-relative one. |
| Replay | `test_design_storm_composition.py` checks rebuilds against recorded outcomes, including missing outcomes, a changed surge shape, and a recorded tide failure. `test_replay.py` checks that duplicate registrations and unregistered lookups are refused. |

Current source provides independent evidence for these boundaries: the catalog contribution accumulates route and entry refusals before composition; the installed NRCS loader verifies file bytes against the packaged manifest; and the design-storm rebuild rejects missing required outcomes rather than replacing them with new draws. The replay table only maps forms to handlers—it does not dispatch or reconstruct whole attempt tokens.

The whole-suite workflow names `tests/correspondence/record.py` as the recorder for `--result-record`. Both that recorder and the committed `tests/conftest.py` that calls its option registration are absent here. The top-level `conftest.py` only bootstraps imports; it does not register the option. The pre-commit divergence hook likewise names a test-tree module (`tests.correspondence.divergence`) absent from this checkout.

## Fit, pairing, and publication verification routes

These are focused checks to select in a checkout containing the committed suite, not results from this working tree.

| Concern | Committed test intent |
|---|---|
| Univariate fit and checkpoint | Start with `tests/event_frequency_assessment/test_fit.py` and `test_checkpoint.py`. The checkpoint cases distinguish a wrong family from a wrong estimator and require a method when both estimators fit a statistic; fitted statistics unused by configured readers do not hold the checkpoint. |
| Fit row invalidation | Use `tests/workflow/test_row_fingerprint.py` to distinguish changed own-table or declared upstream settings from unrelated settings, which should not invalidate the row. |
| Pairing and typing | Use `tests/combined_event_identification/test_pairing.py` for touching spans and routes that disagree when the surge peak lies outside the rain span. Use `test_predicates.py` for incomplete statistic vectors, criterion-based promotion and parity between observed and simulated labels given the same flags. |
| Boundary-condition publication | Use `tests/boundary_condition_output/test_container.py` for root and group layout, replacement, and two-engine readback. Use `test_drift_gate.py` separately for downstream schema and census drift at a committed upstream revision, not for netCDF round trips. |

The test group pins `h5netcdf` as the second netCDF reader for publication readback checks.

See [event-frequency assessment](../concepts/event-frequency-assessment.md), [event selection](../concepts/event-selection.md), and [boundary-condition publication](../workflows/boundary-condition-publication.md) for the contracts those checks target.

## Environment declaration

Python support starts at 3.11. Runtime dependencies include `lmoments3` for univariate fitting and `xarray`/`netCDF4` for boundary-condition output alongside the scientific, plotting and workflow stack. The optional HPC extra pins the SLURM executor plugin. The separate `test` group pins the scientific stack (including scikit-learn 1.9.1), the runner, build and documentation tools. These pins describe a reproduction environment, not verification results.

The whole-suite job installs hashed `requirements.txt`, installs the project editable without dependency resolution, then installs the test group. State check installs editable source with the test group directly. They share declarations but not identical installation procedures. Lock generation and release-byte checks are described in [release verification](../operations/release-verification.md).

State check and whole suite now select Python 3.12; the documentation corpus uses Python 3.11 despite sharing the whole-suite installation command.

## Source import bootstrap

`conftest.py` resolves whether `multidriver_swg` already comes from this checkout's `src/`. If source exists, imports do not resolve here, and `PYTHONPATH` does not explicitly name another package copy, it prepends this `src/` to `sys.path` and child-process `PYTHONPATH`. An explicit alternate copy is intentionally not overridden. This supports isolated runners without silently changing a caller's explicit subject selection; it is not itself the missing subject-check or recorder plugin.

## CI responsibility map

| Workflow | Configured invocation or check | Evidence boundary |
|---|---|---|
| `state-check.yml` | `python -m pytest -m "state_check and not equivalence and not refactor_reminder" -p no:cacheprovider -ra` on branch pushes and PRs to main/develop | A selected state subset, not whole-suite release evidence. |
| `whole-suite.yml` | `python -m pytest -p no:cacheprovider -ra --result-record "$RUNNER_TEMP/result-record.json"` on branches, non-release tags, and reusable release calls | No marker/path filtering; artifact upload runs even on failure and only warns if missing. Recorder unavailable in this checkout. |
| `docs-corpus.yml` | `python -m pytest -p no:cacheprovider -ra -m docs_corpus` on branch and tag pushes, using the whole-suite install sequence | Configured selection for documentation checks; the test-tree collection hook and checks are absent here. |
| `install-check.yml` | Build sdist/wheel; `check_install.py --dist dist` and `--resolution lowest-direct`; highest-resolution job also runs `check_public_api.py` on wheel | Distribution installation/import/declaration checks, not scientific-method verification. |
| `anonymization-guard.yml` | Public control-file and machine-path checks, synthetic count-only self-test, private identity scan, secret count reporting | Working-tree/tracked-content policy, not Git history remediation. Missing carrier fails rather than skipping. |

Workflow comments describe branch protection policy, but local YAML does not verify remote ruleset settings. The release workflow explicitly depends on its own whole-suite call and admission gate regardless of those comments.

## Documentation checks and generated surfaces

The worked-example tutorial marks commands with `corpus-run` and associates quoted numbers with `corpus-number` and matching `corpus-value` expressions. The docs CI job is configured to select the checks that exercise these markers. The annotations and workflow are specifications, not evidence that the commands or assertions ran in this checkout.

`docs/generated_surfaces.toml` identifies four generated documentation surfaces and their source of truth: the API from the package root, main configuration from its Python schema, method register from its TOML register, and installation from the project manifest. MkDocs runs in strict mode with `src` on the Python documentation handler's path. Its hook renders the method register and substitutes version tokens from the manifest; author-written narrative is separate from those generated regions.

## Markers and result-record contract

`pyproject.toml` declares `docs_corpus` for documentation checks, `state_check` for pre-refactor state checks and `conformance(unit, system, part)` for publication-math tests. It does not declare the `equivalence` or `refactor_reminder` names used in the state workflow's exclusion expression; the committed test-tree conftest registers those names. The marker declarations and `strict_markers = true` are configuration, not proof of collected tests or runtime marker enforcement.

The release tag checker requires the result record to report `pass`, `complete`, no exclusions, and a null collection scope. A passing subset cannot meet that policy. The checker reads these fields but does not compare an embedded record commit against `--commit`; the release workflow separately checks enumeration identity against gate outputs. Never infer whole-suite success from an uploaded artifact name alone.

## Choosing a verification route

For distribution usability, use the install checks against built artifacts. For a scientific, workflow or docs change, first establish that the corresponding executable checks and fixtures exist. For release admission, use the unfiltered whole-suite protocol only once its recorder and suite are available.

## Related pages

- [Legacy correspondence](../concepts/legacy-correspondence.md)
- [Execution and recovery](../operations/execution-and-recovery.md)
- [Release verification](../operations/release-verification.md)
- [Publication conformance](publication-conformance.md)
- [Event occurrence modelling](../concepts/event-occurrence.md)
- [Time-series synthesis](../concepts/timeseries-synthesis.md)
- [Design-storm composition](../workflows/design-storm-composition.md)
- [Worked example](../workflows/worked-example.md)
