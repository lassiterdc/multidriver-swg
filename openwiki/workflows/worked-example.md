---
type: workflow
title: Worked example and input deposit
description: Prepare the local synthetic example, read its closing artifacts, and distinguish it from the optional versioned data deposit.
tags: [workflow, example, fixtures, reproducibility]
verified:
  - by: openwiki/0.9.0
    at: 2026-12-18T05:22:14.098Z
sources:
  - id: openwiki-source-41eef8d630cb1b1e04ca943a
    resource: repo://.github/workflows/worked-example-deposit.yml
  - id: openwiki-source-761a518861295b5cd766aab7
    resource: repo://docs/tutorial.md
  - id: openwiki-source-b4c7d61b6f51857cafec6c56
    resource: repo://examples/worked_example/deposit.toml
  - id: openwiki-source-c3ce713cfe96ca8849b49b7f
    resource: repo://examples/worked_example/fetch_deposit.py
  - id: openwiki-source-b3847397a1777d0c4e80d990
    resource: repo://examples/worked_example/fixture/SHA256SUMS
  - id: openwiki-source-415975539ac8f3e3f99a56f2
    resource: repo://examples/worked_example/setup.py
  - id: openwiki-source-fe24b01cf79121f927abed14
    resource: repo://src/multidriver_swg/event_frequency_assessment/artifact.py
  - id: openwiki-source-537855d51c8182373b454e4d
    resource: repo://src/multidriver_swg/event_frequency_assessment/checkpoint.py
  - id: openwiki-source-5ecb7f1965f3f4ae30c4ac49
    resource: repo://src/multidriver_swg/event_occurrence_modelling/count_routes.py
  - id: openwiki-source-b27a2f93c215033e37aa355a
    resource: repo://src/multidriver_swg/workflow/graph.py
  - id: openwiki-source-f0ef694cda92c207cdb31d2a
    resource: repo://src/multidriver_swg/workflow/pre_run.py
  - id: openwiki-source-7e6fcbe79be386d124a4a73d
    resource: repo://src/multidriver_swg/workflow/rule_bodies.py
  - id: openwiki-source-de9274ba9e42deec3d3631b9
    resource: repo://src/multidriver_swg/workflow/stubs.py
generated: { by: "omp", at: "2026-12-18T05:22:14.098Z" }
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

Setup binds `projects/example/selection.toml` but does not create it. With a fresh destination, the missing marginal selection shortens the target list; setup is not a reset of an existing run directory.

Setup also writes occurrence settings: a January 1 year start, at most 10 missing days, 1,000 synthetic years, a `0.5` candidate reserve, and a 1,000,000 draw limit. It leaves the count route unset, so preparation records the default `resample_record_years`. The generated marginal-fit settings are `real-space-likelihood`, `parametric-bootstrap`, and p-value thresholds `0.05` and `0.1`. These settings are present even when the corresponding work is not targeted.

The fresh example has readiness `none` (`judgement = "kept-absent"` in the run-start record). Its targets are `observed_record_pre_selection`, `per_source_event_selection`, `observed_record_licence`, `observed_record_assembly`, `event_frequency_fit`, method attribution, and `end_of_run/record`. Marginal choices extend the graph to counts and slots and through dependence diagnostics; candidate supply and time-series synthesis are only targeted by complete or successfully delegated selection. The fresh example runs neither occurrence nor synthesis work.

## Read the result

The workflow writes `run/run_start.json` during preparation. The generated configuration has no `[event_frequency_assessment]` table; the marginal-fit settings are a separate table. The registered `event_frequency_fit` body hashes the bytes of the upstream `observed_record.json` placeholder and writes `run/event_frequency_fit/exceedance_fits.json` with that record digest and `"fits": []`. It does not parse candidate data or fit a return period, and its checkpoint has no fitted statistic to request a frequency choice for.

On successful closure, read `run/end_of_run/record/provenance.json` for the producing systems and identities and the rules executed in this invocation. Snakemake generates `run/report.html` from the retained report items, including method attribution. The example exercises the run lifecycle and the no-fit artifact path, not numerical fitting or simulation: the upstream assembly and event-selection rows are stubs. The new candidate marginal fitting and marginal acceptance bodies are distinct from the frequency-fit checkpoint and are not targeted by this configuration. Neither are the downstream occurrence and synthesis rows. The tutorial's annotated commands and counts describe expected checks, not results verified by this wiki update.

## Optional versioned deposit

`examples/worked_example/deposit.toml` declares `worked-example-deposit:1` but has no active `[deposit]` table. The fetch command prints `No deposit is recorded` and exits `0` before setup or retrieval in this state. The job configured for `main` pushes and manual dispatch invokes that same command; a green job without a deposit does not demonstrate a working URL or verified bytes.

A populated manifest requires a DOI and at least one file entry with name, URL and lowercase SHA-256 digest. The command verifies cached files before reuse, fetches an absent or mismatched file, and removes a failed or digest-mismatched download. After all files verify, it runs the example setup, copies the deposit files to `projects/example/deposit/` beside the fixture, and invokes the same main configuration. This stages the citable bytes but does not rewire the shipped stub graph to consume them. No live retrieval was performed for this page.

## Related pages

- [Quickstart](../quickstart.md)
- [Estate and revision](../configuration/estate-and-revision.md)
- [Run lifecycle](run-lifecycle.md)
- [Observed record](../concepts/observed-record.md)
- [Univariate event-frequency assessment](../concepts/event-frequency-assessment.md)
- [Verification environments](../testing/verification-map.md)
