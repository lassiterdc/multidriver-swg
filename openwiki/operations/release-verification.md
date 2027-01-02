---
type: operations
title: Release gates, distribution bytes, licensing, and identifiers
description: Ordered tag and artifact gates, reproducible lock checks, release-state ownership, and delayed DOI and archive records.
tags: [release, packaging, licensing, provenance]
verified:
  - by: openwiki/0.9.0
    at: 2027-01-02T06:14:06.660Z
sources:
  - id: openwiki-source-3c099d9af7cba6b30d6eaf07
    resource: repo://.gitattributes
  - id: openwiki-source-7b2091a91c9038dd8c234fcc
    resource: repo://.github/workflows/docs-corpus.yml
  - id: openwiki-source-4b463a05e77f74e7ad649366
    resource: repo://.github/workflows/install-check.yml
  - id: openwiki-source-f2608d0d515da097485b6ec5
    resource: repo://.github/workflows/publish.yml
  - id: openwiki-source-dea36368944d31a97e0bd9c9
    resource: repo://.github/workflows/record-identifiers.yml
  - id: openwiki-source-a55b1eaa43892421d129f18d
    resource: repo://.github/workflows/whole-suite.yml
  - id: openwiki-source-41eef8d630cb1b1e04ca943a
    resource: repo://.github/workflows/worked-example-deposit.yml
  - id: openwiki-source-d6a9eb56960e984a3cd0cce3
    resource: repo://CITATION.cff
  - id: openwiki-source-f317ee207e1653d2033c81a4
    resource: repo://CONTRIBUTING.md
  - id: openwiki-source-14586213345f63fc2ffbcb43
    resource: repo://docs/installation.md
  - id: openwiki-source-790678b0228405d401f13444
    resource: repo://environment.yaml
  - id: openwiki-source-b4c7d61b6f51857cafec6c56
    resource: repo://examples/worked_example/deposit.toml
  - id: openwiki-source-c3ce713cfe96ca8849b49b7f
    resource: repo://examples/worked_example/fetch_deposit.py
  - id: openwiki-source-06d6c722b8b86cdeb7a0d39c
    resource: repo://legacy_corpus_record.toml
  - id: openwiki-source-140abf15242885583cc66fba
    resource: repo://MANIFEST.in
  - id: openwiki-source-97955db31fe91fe905aca1ce
    resource: repo://pylock.toml
  - id: openwiki-source-05ccef8d4cf1698187f20464
    resource: repo://pyproject.toml
  - id: openwiki-source-23775c3de52f3ab95a13cb8b
    resource: repo://README.md
  - id: openwiki-source-18bae7dbf60d58f4ae444d70
    resource: repo://release_state.toml
  - id: openwiki-source-373640cd8a0886cee69db282
    resource: repo://requirements.txt
  - id: openwiki-source-1cc5b1f698249f37f99bb631
    resource: repo://scripts/check_install.py
  - id: openwiki-source-2e2bcdb6311fb5327581a802
    resource: repo://scripts/check_licences.py
  - id: openwiki-source-19e3683870b174e0a31cfeac
    resource: repo://scripts/check_public_api.py
  - id: openwiki-source-7e5fb20040f8993f9cc07e0c
    resource: repo://scripts/check_release_tag.py
  - id: openwiki-source-97fe59b532a6e13e48839292
    resource: repo://scripts/compare_release_state.py
  - id: openwiki-source-40ce2dc233ee4f0625f46ba4
    resource: repo://scripts/record_identifiers.py
  - id: openwiki-source-d52826cef5388d209134146c
    resource: repo://scripts/render_lock.py
  - id: openwiki-source-6360d56876b4b5e5230474e3
    resource: repo://src/multidriver_swg/boundary_condition_output/checks.toml
  - id: openwiki-source-0d2cddab5b6db90c9948de8c
    resource: repo://src/multidriver_swg/boundary_condition_output/container.py
  - id: openwiki-source-0ef749bd915931c053482f60
    resource: repo://src/multidriver_swg/boundary_condition_output/label_tables.toml
  - id: openwiki-source-5c3e43fed260b644fb71dec6
    resource: repo://src/multidriver_swg/boundary_condition_output/reconciliation.toml
  - id: openwiki-source-5f121377ec661c6274c447dd
    resource: repo://src/multidriver_swg/generator_validation/record.py
  - id: openwiki-source-2098a825fc812226a4ddfc20
    resource: repo://src/multidriver_swg/interactive_decision_support/vendor/tabulator/manifest.json
  - id: openwiki-source-cbe72cc984be72be9238163e
    resource: repo://src/multidriver_swg/interactive_decision_support/views.py
  - id: openwiki-source-fe5a67bab82c8dd4de0e53a3
    resource: repo://src/multidriver_swg/timeseries_synthesis/patterns.py
  - id: openwiki-source-791e0e46b9654521e0ed0c20
    resource: repo://src/multidriver_swg/timeseries_synthesis/patterns/manifest.json
  - id: openwiki-source-b27a2f93c215033e37aa355a
    resource: repo://src/multidriver_swg/workflow/graph.py
  - id: openwiki-source-7e6fcbe79be386d124a4a73d
    resource: repo://src/multidriver_swg/workflow/rule_bodies.py
generated: { by: "omp", at: "2027-01-02T06:14:06.660Z" }
---

# Release gates, distribution bytes, licensing, and identifiers

## Tag admission before building

A pushed `v*` tag starts `publish.yml`. Its reusable whole-suite job runs first; the release gate then runs unless cancelled, even when the suite fails. Download failure for the result record is tolerated only so the gate can issue an explicit refusal.

`check_release_tag.py` requires:

- Tag exactly `v` plus the version read at the tagged commit.
- Exactly one top-level citation version matching the project version.
- Tagged commit an ancestor of `origin/main`.
- No tracked files beneath either `_old_code_to_refactor/` or `_old_code_to_refactor_flood_frequency/` at that commit.
- A result record with `verdict = pass`, `completeness = complete`, empty exclusions, and null collection scope.

The record checker validates those fields; despite its docstring it does not compare a commit identity inside that result record. Workflow provenance supplies additional context, not an extra check hidden in the script. Archive exclusion of legacy files is insufficient for tag admission: the gate checks the Git tree itself.

## Artifact gates before publication

After admission, build creates wheel and sdist. `post-build-check` checks out the tagged source before downloading artifacts and performs, in order:

1. Fresh-environment install/import checks via `check_install.py`.
2. Re-render comparison of committed locks using pinned `uv==0.11.31`.
3. Inspection that the sdist actually contains root `pylock.toml` and `requirements.txt`.
4. Enumeration of sdist, wheel and `git archive` source bytes with member digests and whole-suite run identity.
5. Comparison of enumeration run ID, attempt, and commit against gate outputs, and its source commit against `GITHUB_SHA`.
6. Released-byte content scanning, release-state classification, and licence agreement checks.
7. Retention of the successful enumeration as an artifact.

Each ordinary failed step stops later steps. Only then does TestPyPI upload run, followed by PyPI upload and creation of a GitHub Release. Release notes state the attached enumeration's SHA-256, so the later identifier job can verify the same byte record. This describes configured policy, not evidence that this checkout has passed a release.

On ordinary branch and tag pushes, `install-check.yml` separately builds both distributions and runs clean-environment imports at the highest and lowest direct dependency resolutions. The install check compares each artifact's `Requires-Dist` with imports in the installed files: it skips project-extra markers but keeps mandatory requirements such as `snakemake[reports]`. The highest-resolution job also runs `check_public_api.py`, which inspects the built wheel without importing it and checks literal `__all__` entries against shipped modules and bindings. Neither check exercises callers' runtime behavior.

## Byte ownership and differing distributions

`release_state.toml` declares classes owned by a named system, with path patterns and one of `released`, `excluded`, or `estate-resident`. Released rows carry a licence; overlaps and shipped excluded or estate-resident entries are refusal conditions. Unclassified entries are reported but do not fail the release; class coverage is not established by a pass.

The `documentation-and-examples` system declares `examples/**` released under `AGPL-3.0-or-later` and `openwiki/**` excluded. The release class is a policy for classifying enumerated bytes, not an instruction to put every matched file in every artifact.

| Distribution | Inclusion boundary |
| --- | --- |
| Git source archive | Committed `.gitattributes` controls `git archive`. It keeps the worked example and excludes `openwiki/`, tests, CI, the corpus record, and refactor tools. The legacy source directories are absent from the default branch, not filtered out by an archive rule. |
| sdist | Built from a checkout; `.gitattributes` does not govern it. `MANIFEST.in` includes `pylock.toml` and `requirements.txt` and prunes `tests/`. Check enumeration for actual contents, rather than assuming every source-archive exclusion applies. |
| Wheel | `pyproject.toml` declares the divergence ledger, method register, Snakefile, generator-validation results schema, `timeseries_synthesis/patterns/*`, `boundary_condition_output/*.toml`, the decision-view controller JavaScript and `interactive_decision_support/vendor/tabulator/*` as runtime package data. The worked-example installation instructions use a checkout, not the installed wheel. |

The pattern glob covers the four NRCS 24-hour CSVs (Types I, IA, II, and III) and their `manifest.json`. At runtime the pattern loader reads these as package resources and checks a selected CSV's SHA-256 against the manifest before parsing it. The boundary-condition glob covers the attribute registry, artifact table, drift register and drift pin, plus the publication checks, reconciliation and label-table declarations. The check table includes `design_storm_catalog`, whose workflow publisher now has a registered body. Shipping the table is not evidence that the workflow ran. Consult the post-build enumeration for what a particular wheel actually contains.

## Documentation and worked-example checks

The rendered documentation and worked example have checks separate from the generated OpenWiki. Contributors build the site with `python -m mkdocs build --strict`; the checked-in `Documentation corpus` workflow runs `pytest -m docs_corpus` on branch and tag pushes. Neither describes the byte contents of a built wheel.

The `Worked example deposit` workflow runs on pushes to `main` and manual dispatch. The checked-in manifest has no `[deposit]`, so the fetch command reports `No deposit is recorded` and exits zero without a download or example run. When a deposit is specified, its file digests are checked before the example runs on the fetched inputs; the shipped synthetic fixture does not stand in for a verified deposit.

## Resolution and licensing

The declared resolution cutoff is `2026-11-16T00:00:00Z`. The renderer resolves universally for Python 3.12 and newer, constrains against test-group pins, generates hashes, and produces PEP 751 `pylock.toml` plus `requirements.txt` into fresh temporary targets. `--check` compares bytes rather than rewriting committed locks. Moving the cutoff requires intentional regeneration.

The runtime declaration pins `pyvinecopulib==1.0.1` and `scipy==1.17.1` for dependence modelling and `scikit-learn==1.9.1` for synthesis donor selection. It also requires `lmoments3` for L-moment fitting and `xarray` and `netCDF4` for netCDF-4 publication. The test group pins all six and adds the test-only `h5netcdf` read-back engine. Python 3.12 is the package minimum; neither the runtime Zarr range (`zarr>=3.1.5,<4`) nor the test pin (`zarr==3.4.2`) has a separate Python marker.

Both committed runtime locks contain the three exact runtime pins, `lmoments3==1.0.8`, `xarray==2026.9.0`, `netCDF4==1.7.5.1.post1`, and an unconditional `zarr==3.4.2` within the Python 3.12+ resolution. Whole-suite CI explicitly fetches `legacy-corpus-1` for correspondence tests. It runs on Python 3.12 and installs hashed `requirements.txt`, installs the editable package without dependencies, then installs the test group separately. A whole-suite result is therefore not proof that the runtime locks match a fresh resolution; the release performs a separate lock comparison.

Generator validation uses `jsonschema` to validate its results record against the packaged schema. The decision-view `apply` command uses `tomlkit` to preserve configuration comments and layout. Both are direct runtime dependencies, and both committed locks resolve them to `jsonschema==4.26.0` and `tomlkit==0.15.2`. The separate Conda development environment declares both and uses Python 3.12; it is not the hashed installation used by whole-suite CI.

The runtime requires `snakemake[reports]==9.15.0` for the engine and reports; the executor plugin is in the `hpc` extra and the site tools are in the `docs` extra. The runtime also declares `joblib` and `threadpoolctl` for split row workers and numerical thread limits.

A library installation can use the released distribution, but workflow execution requires an editable install from the declared clean checkout.

Project metadata and citation declare `AGPL-3.0-or-later`. README scopes the MIT legacy corpora separately: `_old_code_to_refactor/` and `_old_code_to_refactor_flood_frequency/` remain at `legacy-corpus-1`, and copied test extractions retain their separate notice in `tests/correspondence/extractions/LICENSE`. The release licence gate compares artifact `License-Expression`, covering licences, README distribution statements, and citation terms against declared release classes. Source-tree licensing and admissible release contents are distinct questions.

The decision-view renderer copies its controller alongside the vendored Tabulator JavaScript, CSS and MIT `LICENSE`. The vendor manifest records version `6.7.1`, upstream and the three file digests. The release-state `tabulator` class matches `*vendor/tabulator/*` under the different archive and wheel prefixes; it is released as MIT with `*vendor/tabulator/LICENSE` as its covering file, not under the project root licence.

For each enumerated byte set that carries this class, the licence gate requires exactly one matching licence member in that set. It reads the covering text in built distributions and compares the source archive's covering digest with a built copy. The declaration and licence check do not prove every expected asset shipped or that the report works: member enumeration, fresh install/import, and the separate whole-suite job answer different questions. The suite installs Node 24 and Playwright Chromium on top of the Python test environment for the offline report test.

## Identifiers after deposit

`record-identifiers.yml` is manually dispatched after deposit and archival services have seen the release. It resolves the tag's commit, not the dispatch branch head. The script requests archival saving, looks up Software Heritage revision/directory locators and Zenodo version/concept DOIs, and retrieves the Release enumeration whose digest must appear in its notes. Missing remote prerequisites refuse before file writing.

The resulting citation identifiers and `releases/<tag>/release-enumeration.json` are committed to `develop`, never inserted into the already published tag. A subsequent deposit-licence check can fail after this commit; repair the external deposit and rerun rather than assuming a failed workflow rolled back its identifier record. The current citation contains version and licence but no DOI identifiers.

## Navigation

- [Legacy correspondence](../concepts/legacy-correspondence.md)
- [Verification map](../testing/verification-map.md)
- [Quickstart](../quickstart.md)
- [Design-storm composition](../workflows/design-storm-composition.md)
- [Boundary-condition publication](../workflows/boundary-condition-publication.md)
- [Worked example](../workflows/worked-example.md)
- [Interactive decision views](../workflows/decision-views.md)
