---
type: guide
title: Quickstart and task routing
description: Install from a clean checkout, run the bundled synthetic example or prepare a project estate, and distinguish completed targets, checkpoint stops and cluster submission.
tags: [quickstart, installation, workflow, navigation]
verified:
  - by: openwiki/0.9.0
    at: 2027-01-02T06:14:06.660Z
sources:
  - id: openwiki-source-62954a60cb15e7e7e2d4111e
    resource: repo://.github/workflows/worked-example.yml
  - id: openwiki-source-133836d39d09110782d86224
    resource: repo://docs/estate-bindings.md
  - id: openwiki-source-14586213345f63fc2ffbcb43
    resource: repo://docs/installation.md
  - id: openwiki-source-b98a31da6c93ba1cdb628ccb
    resource: repo://docs/main-configuration.md
  - id: openwiki-source-761a518861295b5cd766aab7
    resource: repo://docs/tutorial.md
  - id: openwiki-source-642add6b4a8bd8436dd0bc71
    resource: repo://docs/usage.md
  - id: openwiki-source-84782f2e98883fb9e0290de3
    resource: repo://examples/worked_example/check_complete.py
  - id: openwiki-source-b3847397a1777d0c4e80d990
    resource: repo://examples/worked_example/fixture/SHA256SUMS
  - id: openwiki-source-415975539ac8f3e3f99a56f2
    resource: repo://examples/worked_example/setup.py
  - id: openwiki-source-06d6c722b8b86cdeb7a0d39c
    resource: repo://legacy_corpus_record.toml
  - id: openwiki-source-05ccef8d4cf1698187f20464
    resource: repo://pyproject.toml
  - id: openwiki-source-23775c3de52f3ab95a13cb8b
    resource: repo://README.md
  - id: openwiki-source-0d2cddab5b6db90c9948de8c
    resource: repo://src/multidriver_swg/boundary_condition_output/container.py
  - id: openwiki-source-17ab622b7c689af5a5c73d28
    resource: repo://src/multidriver_swg/boundary_condition_output/gate.py
  - id: openwiki-source-441890e193539e52f6103ae1
    resource: repo://src/multidriver_swg/boundary_condition_output/writer.py
  - id: openwiki-source-24b0845566d5fdd0475e171a
    resource: repo://src/multidriver_swg/boundary_condition_output/zarr_store.py
  - id: openwiki-source-7115e31ca7cbbb17b17e68ad
    resource: repo://src/multidriver_swg/interactive_decision_support/judgements.py
  - id: openwiki-source-cbe72cc984be72be9238163e
    resource: repo://src/multidriver_swg/interactive_decision_support/views.py
  - id: openwiki-source-daf4751ab732654a5a7adc3d
    resource: repo://src/multidriver_swg/monte_carlo_design_storms/row.py
  - id: openwiki-source-8c325eded4edfbc54b76de59
    resource: repo://src/multidriver_swg/monte_carlo_design_storms/target_level.py
  - id: openwiki-source-7030645839129425893ea6ad
    resource: repo://src/multidriver_swg/run_configuration/main_configuration.py
  - id: openwiki-source-3c8444a85a2033a86bf58062
    resource: repo://src/multidriver_swg/run_configuration/revision_gate.py
  - id: openwiki-source-366d5c0f5370b0d8004e489b
    resource: repo://src/multidriver_swg/timeseries_synthesis/__init__.py
  - id: openwiki-source-57635c94b7662644faa5b8e2
    resource: repo://src/multidriver_swg/timeseries_synthesis/admission.py
  - id: openwiki-source-4dc20ed7a6f2a2905d3d3aad
    resource: repo://src/multidriver_swg/timeseries_synthesis/attempt.py
  - id: openwiki-source-722d10e1618f7e57844d8dad
    resource: repo://src/multidriver_swg/workflow/bodies/boundary_condition_output.py
  - id: openwiki-source-89aced4de5f8b49205b0af8b
    resource: repo://src/multidriver_swg/workflow/bodies/design_storms.py
  - id: openwiki-source-8ffbded8b1ae5fcc3419901f
    resource: repo://src/multidriver_swg/workflow/bodies/generator_validation.py
  - id: openwiki-source-2083a4949749e43cc2acee7c
    resource: repo://src/multidriver_swg/workflow/bodies/timeseries_synthesis.py
  - id: openwiki-source-4848d71ba0714fc9991173c8
    resource: repo://src/multidriver_swg/workflow/cli.py
  - id: openwiki-source-c7dd7424a5e091be0ce95938
    resource: repo://src/multidriver_swg/workflow/design_graph.py
  - id: openwiki-source-b27a2f93c215033e37aa355a
    resource: repo://src/multidriver_swg/workflow/graph.py
  - id: openwiki-source-f0ef694cda92c207cdb31d2a
    resource: repo://src/multidriver_swg/workflow/pre_run.py
  - id: openwiki-source-7e6fcbe79be386d124a4a73d
    resource: repo://src/multidriver_swg/workflow/rule_bodies.py
  - id: openwiki-source-4502e3299f4e21e60492892a
    resource: repo://src/multidriver_swg/workflow/rule_runner.py
  - id: openwiki-source-685829dfcc70e72379d29f44
    resource: repo://src/multidriver_swg/workflow/ruling_stop.py
  - id: openwiki-source-1d27f6195bd3e6ecb6f6a9b5
    resource: repo://src/multidriver_swg/workflow/Snakefile
  - id: openwiki-source-de9274ba9e42deec3d3631b9
    resource: repo://src/multidriver_swg/workflow/stubs.py
generated: { by: "omp", at: "2027-01-02T06:14:06.660Z" }
---

# Quickstart and task routing

## Start with the implementation boundary

The workflow can synthesize, publish and validate sampled weather events, and run a separate configured design-storm branch. Which rows actually run depends on the selection, checkpoint results and configured targets. In the explicit test stub graph, ordinary stub bodies write empty outputs and their runner identities name `stub` and the executing revision. See [system boundaries](architecture/system-boundaries.md).

Observed-record assembly now runs in the workflow. Pre-selection reads the products whose paths and digests preparation recorded and writes `pre_selection.json` for per-source event selection. The pooling licence checkpoint stops the run if a rejected statistic lacks a `pool` ruling; after release, the merge writes `observed_record.json` and `assembly_manifest.json`. The `event_frequency_fit` checkpoint fits configured assessment members using event definitions and the assembled candidates and covered days. The assembled event rule reads the merged fields and fits bound to that same record. Candidate marginal fitting and acceptance consume the resulting event set; acceptance uses the recorded marginal choices and writes accepted marginals, copula input, and lag supports. See [observed-record assembly](concepts/observed-record.md), [combined event selection](concepts/event-selection.md), and [marginal distribution fitting](concepts/marginal-distribution-fitting.md).

To add design storms, configure `[monte_carlo_design_storms]` inline or from a file. The graph derives the sampler's reads from the targets; a normal run without the table omits the design branch from its targets. The sampler writes target, attempt and modal-vector files; the next rows synthesize design forcing and publish `design_storm_catalog.nc`. Stored annual fits can supply companion-free univariate levels and `MCDS-AND` componentwise marginal levels (not a joint return period). The engine's annual-fit inputs do not supply per-event quantiles for routes that need them, or a lag quantile for timing-copula targets. See [Monte Carlo design-storm sampling](concepts/design-storm-sampling.md).

For an existing catalog, use the separate Python composition path: read it with `timeseries_synthesis.read_design_storm_catalog`, bind the inputs, and call `timeseries_synthesis.attempt.attempt` for one entry. See [compose and replay a catalog design storm](workflows/design-storm-composition.md).

The `boundary_condition_output` row lays out synthesis results by event and time step and uses the publication gate to write `boundary_conditions.nc`. The library gate can also check and commit prepared payloads as grouped netCDF-4 or Zarr without clobbering the destination. For parallel Zarr region writes, `commit_regions` waits for active writers up to its timeout, requires a completion record for every declared region, checks the assembled store and consolidates metadata before commit.

The registered [event-frequency labelling](workflows/event-frequency-labelling.md) row writes univariate labels and target intervals when active and can also write multivariate labels when the required joint-model and event inputs are available. An inactive row writes zero rows in both label tables.

The workflow renders eight [offline decision views](workflows/decision-views.md) when their evidence is available: thresholds, pooling, exclusions, statistics, marginals, lag supports, dependence and frequency. The threshold sweep supplies threshold evidence; `ids_statistic_evidence` ranks and correlates statistics from the event set for `ids_statistics`, which renders pair figures. A checkpoint cut can still leave views whose evidence is complete: the pooling view at a licence stop, or the frequency view at a fit stop.

The [generator validation](workflows/generator-validation.md) row reads observed data and generated synthesis artifacts and calls `generator_validation.rule.run_validation` to write `validation_results.json`. The same function is callable directly with the published inputs.

The README identifies the older PyPI release as `0.1.0` (MIT); installing it does not give you this source, which declares **`0.2.0.dev0`, AGPL-3.0-or-later**. The two separately MIT-licensed legacy corpora were removed from the default branch and remain at `legacy-corpus-1`. The first corpus also carries a third-party attribution notice.

## Install from the intended checkout

Use Python 3.12 or newer. To run the workflow from the intended Git checkout, install it in editable mode. From the repository root, in an activated environment:

```bash
pip install -e .
multidriver-swg --help
multidriver-swg --version
```

The base install includes the scientific and workflow dependencies, including `lmoments3` for L-moment fitting and `xarray`, `netCDF4`, and `zarr` for boundary-condition publication. The extras add tools: `pip install -e ".[docs]"` adds the documentation build tools, and `pip install -e ".[hpc]"` adds the pinned Slurm executor plugin. Neither extra is required to install the base package. See [release verification](operations/release-verification.md) for distribution and environment checks.

**Installation alone is not run admission.** The imported package must be the source directory of a Git checkout, that checkout must be at the full commit declared by the project, and its working tree must be clean. A copied wheel inside an unrelated clone does not satisfy the source-ownership check. Ignored files do not dirty the gate; tracked edits and non-ignored untracked files do. Reconcile changes without discarding user work. See [estate and revision](configuration/estate-and-revision.md).

## Run the synthetic worked example

From the installed checkout, use a fresh destination outside the clone. The example needs no private data or hand-written configuration; setup generates the synthetic fixture and provides the bindings, full configuration, committed selection and storm list. Use the NumPy version named in the fixture's `SHA256SUMS`; the example CI installs the hashed `requirements.txt`.

```bash
python examples/worked_example/setup.py ../example
python -m multidriver_swg.workflow ../example/config/run.toml
python examples/worked_example/check_complete.py ../example
```

The local example targets the complete graph, including design storms. Its checker verifies non-stub provenance, delivery for every listed design target and that a second start does not rewrite base-row identities. See [worked example and input deposit](workflows/worked-example.md) for the outputs and the separate optional input deposit.

## Prepare the external estate first

The toolkit does not supply machine-specific paths or create a default run configuration. Prepare these outside the toolkit checkout:

1. A main TOML configuration with `rule = "main-configuration:1"`, absolute `estate_root`, relative `bindings`, a two-segment `project`, launch `mode`, a required nonnegative integer `seed` (zero is valid), and the required `[marginal_distribution_fitting]` and `[event_occurrence_modelling]` tables. For a local run, supply positive `[local] cores`.
   Also supply a valid `[combined_event_identification]` table for the event rules. It is required during preparation whenever a per-source or assembled event set is targeted, including the short graph.
   For observed-record pre-selection, also supply `[observed_record_assembly]` and bind its product path keys in the same binding file.
2. The named binding TOML with `rule = "path-bindings:1"` and a flat `[paths]` table. Quote each entire dotted key and use actual absolute paths, not shell variables or brace placeholders.
3. Bind all three project keys: `<domain>.<project>.run_output`, `<domain>.<project>.project_directory`, and `<domain>.<project>.selection`. The angle-bracket spellings here are explanatory, not literal configuration values.
4. In the project directory, provide `toolkit_revision.toml` with `rule = "toolkit-revision:1"` and `commit` equal to the intended forty-character lowercase Git commit. An optional `tag` is descriptive, not revision authority.
5. Ensure the bound run-output directory already exists and is writable: preparation writes `run_start.json` there rather than creating the directory.

For a layered estate, pass a `run-entry:1` file in the project's `machines/` directory instead. Its relative `estate`, `machine`, and `run` pointers locate the estate root, a `machine:1` file with bindings and launch resources, and a `run-definition:1` file with the project's scientific settings. The loader checks that both the definition's project key and the machine binding's project directory agree with the entry's location before revision validation. See [estate and revision](configuration/estate-and-revision.md) for both forms.

The configuration loader allows `[timeseries_synthesis]` to be omitted, but requires `[reconciliation]` when it is supplied. Provide both for a run that synthesizes and publishes forcing: the synthesis row needs its settings when reached. The [synthesis API](concepts/timeseries-synthesis.md) also offers a separate preflight for explicit route choices.

The selection **binding** is required even when the file is absent. Preparation validates any existing document: rulings or frequency choices alone keep the shorter graph, marginal choices extend it through dependence diagnostics, and complete or successfully delegated selection enables full targets. A registered automatic-selection route can complete the joint choice from existing diagnostics after marginal choices have been supplied. With marginal choices but no diagnostic file, preparation keeps the marginal target set; an empty or unreadable diagnostic record cannot be used for delegation. The executable [diagnostics row](concepts/dependence-diagnostics.md) compares candidate joint settings, but writes no class records if `[generator_validation]` is absent or either the accepted-marginal or copula input is zero bytes. See [model selection](configuration/model-selection.md) and [run lifecycle](workflows/run-lifecycle.md).

## Launch and interpret the result

With the estate and scientific tables in place, the following starts the workflow. Checkpoints can still stop the run before downstream rows execute:

```bash
multidriver-swg /absolute/path/to/run_configuration.toml
# Equivalent module entrypoint:
python -m multidriver_swg.workflow /absolute/path/to/run_configuration.toml
```

The start command takes one configuration argument. `local`, `batch_job`, and `1_job_many_srun_tasks` select launch behavior, not different computation. Interpret its exit band and closing artifacts together:

| Band | What it means |
|---|---|
| **0** | The engine completed its surviving targets. A selection-limited run or judgement stop can finish with partial provenance and no downstream forcing; check the closing record for what actually ran. |
| **4** | The scheduler accepted the engine job; completion is not yet known. Use `multidriver-swg status CONFIG` with the same configuration. |
| **2** | Start was refused, including a rejected submission. |
| **3** | Execution failed, the command was interrupted, or submission went unanswered. |

Use [run lifecycle](workflows/run-lifecycle.md) for the handoff from preparation through graph parsing and closing artifacts. Use [execution and recovery](operations/execution-and-recovery.md) for exact mode behavior, thread guards, interruption, submission diagnostics, and explicit lock recovery rather than guessing from a partial output directory.

## Find the right contract

| Task | Read |
| --- | --- |
| Understand what exists and which subsystem owns a responsibility | [System boundaries](architecture/system-boundaries.md) |
| Run and verify the synthetic example, or inspect the optional input deposit contract | [Worked example and input deposit](workflows/worked-example.md) |
| Configure estate paths, launch resources, or repair a revision refusal | [Estate and revision](configuration/estate-and-revision.md) |
| Supply model choices or understand a selection-absent run | [Model selection](configuration/model-selection.md) |
| Understand covered days, source alignment, and observed-record inputs | [Observed record assembly](concepts/observed-record.md) |
| Trace rainfall/surge event selection and independence | [Combined event selection](concepts/event-selection.md) |
| Configure a univariate fit, read `exceedance_fits.json`, or choose a fitted return level | [Univariate event-frequency assessment](concepts/event-frequency-assessment.md) |
| Label observed and realized events, interpret grouped labels, or compare target interval forms | [Event-frequency labels and target intervals](workflows/event-frequency-labelling.md) |
| Fit or accept event-statistic marginals, or prepare copula input and lag supports | [Marginal distribution fitting](concepts/marginal-distribution-fitting.md) |
| Read fit inputs, fit or sample a vine, or estimate joint exceedance | [Joint dependence modelling](concepts/dependence-modelling.md) |
| Compare candidate settings, interpret calibration, or select a joint model | [Dependence diagnostics and generator validation](concepts/dependence-diagnostics.md) |
| Map a judgement to its evidence or render an offline decision view | [Decision evidence and offline report views](workflows/decision-views.md) |
| Build annual occurrence records, simulate counts, assign slots, or supply candidates | [Event occurrence, slots, and candidate supply](concepts/event-occurrence.md) |
| Configure Monte Carlo return-level targets, interpret attempt ledgers, or check the installed sampler's limits | [Monte Carlo design-storm sampling](concepts/design-storm-sampling.md) |
| Check synthesis inputs, choose donor and lag routes, or compose storm tide | [Time-series synthesis, donor routes, and composition](concepts/timeseries-synthesis.md) |
| Read a design-storm catalog, compose rainfall and coastal forcing, or replay an entry without new draws | [Compose and replay a catalog design storm](workflows/design-storm-composition.md) |
| Publish prepared forcing as grouped netCDF-4 or Zarr, or check compatibility with hhemt | [Boundary-condition publication](workflows/boundary-condition-publication.md) |
| Validate published generated forcing against the observed record | [Generator validation](workflows/generator-validation.md) |
| Trace preparation, target selection, graph gates, and completion | [Run lifecycle](workflows/run-lifecycle.md) |
| Run locally or under Slurm; recover from interrupts and locks | [Execution and recovery](operations/execution-and-recovery.md) |
| Understand implementation identities, closing provenance, and seed contracts | [Provenance and randomness](concepts/provenance-and-randomness.md) |
| Interpret method-use records, citation dispositions and the report section | [Method attribution](concepts/method-attribution.md) |
| Compare refactored functions with legacy behavior and deliberate divergence | [Legacy correspondence](concepts/legacy-correspondence.md) |
| Choose focused checks and understand suite boundaries | [Verification map](testing/verification-map.md) |
| Understand publication-math conformance and its reporting boundary | [Publication conformance](testing/publication-conformance.md) |
| Reproduce dependency locks, verify distributions, or prepare a release | [Release verification](operations/release-verification.md) |
