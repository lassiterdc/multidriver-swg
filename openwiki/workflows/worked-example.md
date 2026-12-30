---
type: workflow
title: Worked example and input deposit
description: Prepare the local synthetic fixture, identify why the generated configuration is refused, and distinguish it from the optional versioned data deposit.
tags: [workflow, example, fixtures, reproducibility]
verified:
  - by: openwiki/0.9.0
    at: 2026-12-30T05:40:27.715Z
sources:
  - id: openwiki-source-41eef8d630cb1b1e04ca943a
    resource: repo://.github/workflows/worked-example-deposit.yml
  - id: openwiki-source-b4c7d61b6f51857cafec6c56
    resource: repo://examples/worked_example/deposit.toml
  - id: openwiki-source-c3ce713cfe96ca8849b49b7f
    resource: repo://examples/worked_example/fetch_deposit.py
  - id: openwiki-source-b3847397a1777d0c4e80d990
    resource: repo://examples/worked_example/fixture/SHA256SUMS
  - id: openwiki-source-415975539ac8f3e3f99a56f2
    resource: repo://examples/worked_example/setup.py
  - id: openwiki-source-5ecb7f1965f3f4ae30c4ac49
    resource: repo://src/multidriver_swg/event_occurrence_modelling/count_routes.py
  - id: openwiki-source-4848d71ba0714fc9991173c8
    resource: repo://src/multidriver_swg/workflow/cli.py
  - id: openwiki-source-b27a2f93c215033e37aa355a
    resource: repo://src/multidriver_swg/workflow/graph.py
  - id: openwiki-source-f0ef694cda92c207cdb31d2a
    resource: repo://src/multidriver_swg/workflow/pre_run.py
  - id: openwiki-source-7e6fcbe79be386d124a4a73d
    resource: repo://src/multidriver_swg/workflow/rule_bodies.py
  - id: openwiki-source-bf0baac1e6499a4b9ba451d5
    resource: repo://src/multidriver_swg/workflow/run_graph.py
generated: { by: "omp", at: "2026-12-30T05:40:27.715Z" }
---

# Worked example and input deposit

## Prepare the local example

From a clean clone with the toolkit installed, use an unused destination outside the checkout:

```bash
python examples/worked_example/setup.py ../example
python -m multidriver_swg.workflow ../example/config/run.toml
```

The setup command checks the destination for shell/template placeholder characters (`$` and `{`), resolves it to reject the checkout or any descendant, then checks the bundled fixture against `SHA256SUMS`. These checks happen before it prepares the destination. The fixture contains three synthetic rainfall tables (gauge, gridded and radar) and two water-level tables (6-minute and hourly). A digest mismatch is a refusal, not an instruction to regenerate and silently accept new bytes.

| Prepared path | Role |
|---|---|
| `config/paths.toml` | Uses `path-bindings:1` to bind the project directory, run output and selection path for `example.tutorial`. |
| `projects/example/toolkit_revision.toml` | Declares the executing package's commit for the revision gate. |
| `config/run.toml` | Uses `main-configuration:1`, not a layered run entry. Selects local execution, one core and seed `1`, and names the generated bindings. |
| `projects/example/fixture/` | Copy of the bundled fixture. |
| `run/` | Existing output directory required by preparation and used as Snakemake's working directory. |

Setup binds `projects/example/selection.toml` but does not create it. Use a fresh destination: setup does not reset existing run artifacts or selections.

Setup also writes occurrence settings: a January 1 year start, at most 10 missing days, 1,000 synthetic years, a `0.5` candidate reserve, and a 1,000,000 draw limit. It leaves the count route unset, so preparation resolves `resample_record_years`, but does not reach the step that records it for this configuration. The generated marginal-fit settings are `real-space-likelihood`, `parametric-bootstrap`, and p-value thresholds `0.05` and `0.1`.

## Where the generated run stops

The generated configuration also omits `[monte_carlo_design_storms]`. Preparation uses the design-less graph, so the sampler, design synthesis and design catalog publisher are not in this run's graph.

On a fresh destination, assuming the engine, estate bindings and revision checks pass, preparation computes readiness `none`. Its short target list still includes `per_source_event_selection/per_source_event_sets.json`. The generated configuration omits `[combined_event_identification]`, which the per-source rule needs to read its event definitions. That missing table is the first refusal for the unmodified configuration once the earlier checks pass: exit code `2`, **before writing `run_start.json` or launching Snakemake**.

The configuration also omits `[observed_record_assembly]`, and the bindings do not name any fixture products. Preparation skips product resolution when the table is absent, but the first observed-record rule would refuse that absence at execution. Adding event definitions alone therefore would not turn the fixture into a runnable example. The missing `[event_frequency_assessment]` table is not the original refusal either: the fit rule's no-fit branch is not reached. The unmodified example produces neither a fit artifact nor closing provenance or a Snakemake report. See [run lifecycle](run-lifecycle.md) for the distinction between a preparation refusal and a successful checkpoint cut.

## Optional versioned deposit

`examples/worked_example/deposit.toml` declares `worked-example-deposit:1` but has no active `[deposit]` table. On `main` pushes and manual dispatch, the job sets up Python 3.12, installs hashed runtime requirements, the editable package without dependencies, and the test group, then invokes the fetch command. With the shipped manifest, that command prints `No deposit is recorded` and exits `0` before setup or retrieval. A green job in this state does not demonstrate a working URL, verified bytes, or a completed example run.

A populated manifest requires a DOI and at least one file entry with name, URL and lowercase SHA-256 digest. The command verifies cached files before reuse, fetches an absent or mismatched file, and removes a failed or digest-mismatched download. After all files verify, it runs the example setup, copies the deposit files to `projects/example/deposit/` beside the fixture, and invokes the same main configuration. Staging verified bytes does not add event definitions or assembly product bindings. The fetcher reports a refused run if that command exits nonzero. No live retrieval was performed for this page.

## Related pages

- [Quickstart](../quickstart.md)
- [Estate and revision](../configuration/estate-and-revision.md)
- [Run lifecycle](run-lifecycle.md)
- [Observed record](../concepts/observed-record.md)
- [Release verification](../operations/release-verification.md)
- [Univariate event-frequency assessment](../concepts/event-frequency-assessment.md)
- [Verification environments](../testing/verification-map.md)
