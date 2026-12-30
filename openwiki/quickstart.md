---
type: guide
title: Quickstart and task routing
description: Install the current source, prepare external estate inputs, and find the workflow, configuration, provenance, and verification contracts without mistaking stub outputs for simulated weather.
tags: [quickstart, installation, workflow, navigation]
verified:
  - by: openwiki/0.9.0
    at: 2026-12-30T05:40:27.715Z
sources:
  - id: openwiki-source-133836d39d09110782d86224
    resource: repo://docs/estate-bindings.md
  - id: openwiki-source-14586213345f63fc2ffbcb43
    resource: repo://docs/installation.md
  - id: openwiki-source-b98a31da6c93ba1cdb628ccb
    resource: repo://docs/main-configuration.md
  - id: openwiki-source-642add6b4a8bd8436dd0bc71
    resource: repo://docs/usage.md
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
  - id: openwiki-source-ba103bf904a0e603a637b642
    resource: repo://src/multidriver_swg/combined_event_identification/rules.py
  - id: openwiki-source-900b7bcace9a83f152c4a8db
    resource: repo://src/multidriver_swg/generator_validation/rule.py
  - id: openwiki-source-7115e31ca7cbbb17b17e68ad
    resource: repo://src/multidriver_swg/interactive_decision_support/judgements.py
  - id: openwiki-source-cbe72cc984be72be9238163e
    resource: repo://src/multidriver_swg/interactive_decision_support/views.py
  - id: openwiki-source-daf4751ab732654a5a7adc3d
    resource: repo://src/multidriver_swg/monte_carlo_design_storms/row.py
  - id: openwiki-source-fc6372b3c2905a5d03013e30
    resource: repo://src/multidriver_swg/observed_record_assembly/pooling_licence.py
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
  - id: openwiki-source-bf0baac1e6499a4b9ba451d5
    resource: repo://src/multidriver_swg/workflow/run_graph.py
  - id: openwiki-source-de9274ba9e42deec3d3631b9
    resource: repo://src/multidriver_swg/workflow/stubs.py
generated: { by: "omp", at: "2026-12-30T05:40:27.715Z" }
---

# Quickstart and task routing

## Start with the implementation boundary

**The current workflow can sample configured design levels, but does not generate or publish flood forcing end to end.** The conventional synthesis and publication rows still dispatch to stubs. Ordinary stubs write empty artifacts; the runner records `implementation = "stub"` and the executing revision. A successful workflow exit is not evidence of generated forcing. See [system boundaries](architecture/system-boundaries.md).

Observed-record assembly now runs in the workflow. Pre-selection reads the products whose paths and digests preparation recorded and writes `pre_selection.json` for per-source event selection. The pooling licence checkpoint stops the run if a rejected statistic lacks a `pool` ruling; after release, the merge writes `observed_record.json` and `assembly_manifest.json`. The `event_frequency_fit` checkpoint fits configured assessment members using event definitions and the assembled candidates and covered days. The assembled event rule reads the merged fields and fits bound to that same record. Candidate marginal fitting and acceptance consume the resulting event set; acceptance uses the recorded marginal choices and writes accepted marginals, copula input, and lag supports. See [observed-record assembly](concepts/observed-record.md), [combined event selection](concepts/event-selection.md), and [marginal distribution fitting](concepts/marginal-distribution-fitting.md).

To sample fitted return levels, configure `[monte_carlo_design_storms]` with an inline or file-backed design. The configured graph wires the sampler's reads from the targets. A companion-free univariate target can use a matching stored annual fit in `exceedance_fits.json`. Joint and companion targets need per-event margins that those fits do not supply; timing also needs a lag quantile function the workflow does not produce. The sampler writes target, attempt and modal-vector files. The design synthesis and catalog publisher rows still write placeholders, not forcing or a usable catalog. Without a design table, the graph retains the branch, but its sampler writes empty structured results when reached. See [Monte Carlo design-storm sampling](concepts/design-storm-sampling.md).

For an existing catalog, use the separate Python composition path: read it with `timeseries_synthesis.read_design_storm_catalog`, bind the inputs, and call `timeseries_synthesis.attempt.attempt` for one entry. See [compose and replay a catalog design storm](workflows/design-storm-composition.md).

For already assembled boundary-condition data, the Python library can publish grouped netCDF-4 or a Zarr store. Use `gate.publish` for a complete payload. When separate workers fill Zarr regions, `commit_regions` waits for active writers to finish (up to its timeout), requires a completion record for every declared region, checks the assembled store, and consolidates metadata before committing without overwriting the destination. The CLI's `boundary_condition_output` row still writes a `boundary_conditions.json` stub; it does not call that library.

The registered [event-frequency labelling](workflows/event-frequency-labelling.md) row writes univariate labels and target intervals when active and can also write multivariate labels when the required joint-model and event inputs are available. An inactive row writes zero rows in both label tables.

The workflow renders eight [offline decision views](workflows/decision-views.md) when their evidence is available: thresholds, pooling, exclusions, statistics, marginals, lag supports, dependence and frequency. The threshold sweep supplies threshold evidence; `ids_statistic_evidence` ranks and correlates statistics from the event set for `ids_statistics`, which renders pair figures. A checkpoint cut can still leave views whose evidence is complete: the pooling view at a licence stop, or the frequency view at a fit stop.

[Generator validation](workflows/generator-validation.md) is a standalone Python workflow over published inputs. `generator_validation.rule.run_validation` writes the validation record; the Snakemake row of the same name still writes a stub `validation_results.json`.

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

## Prepare the worked example fixture

Use the editable checkout to stage the synthetic fixture in an unused directory outside the clone. No private estate or selection is needed for setup. The generated configuration lacks `[combined_event_identification]`; even the selection-absent graph targets the per-source event rule, so preparation refuses before writing `run_start.json` or launching the engine. Adding event definitions alone is not enough: the fixture also omits `[observed_record_assembly]` and does not bind its products, so the first assembly rule cannot run as configured. [Worked example and input deposit](workflows/worked-example.md) explains the setup, the refusal, and the optional citable deposit.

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

`[timeseries_synthesis]` is optional in the main configuration, unlike the two required compute tables. If supplied, it also requires `[reconciliation]`. The [synthesis API](concepts/timeseries-synthesis.md) has its own preflight, which requires explicit route choices when exercising synthesis; the CLI does not run that preflight or synthesize forcing.

The selection **binding** is required even when the file is absent. Preparation validates any existing document: rulings or frequency choices alone keep the shorter graph, marginal choices extend it through dependence diagnostics, and complete or successfully delegated selection enables full targets. A registered automatic-selection route can complete the joint choice from existing diagnostics after marginal choices have been supplied. With marginal choices but no diagnostic file, preparation keeps the marginal target set; an empty or unreadable diagnostic record cannot be used for delegation. The executable [diagnostics row](concepts/dependence-diagnostics.md) compares candidate joint settings, but writes no class records if `[generator_validation]` is absent or either the accepted-marginal or copula input is zero bytes. See [model selection](configuration/model-selection.md) and [run lifecycle](workflows/run-lifecycle.md).

## Launch and interpret the result

With the estate and scientific tables in place, the following starts the workflow. Checkpoints can still stop the run before downstream rows execute:

```bash
multidriver-swg /absolute/path/to/run_configuration.toml
# Equivalent module entrypoint:
python -m multidriver_swg.workflow /absolute/path/to/run_configuration.toml
```

The configuration is the only run argument. `local`, `batch_job`, and `1_job_many_srun_tasks` select launch behavior, not different computation; scheduler settings belong in the configuration. The command uses exit band **0** for completion, **2** for refusal before execution or unaccepted submission, and **3** for execution failure, accepted-job failure, or interruption. Band 0 means the targeted workflow completed, not that it generated weather.

Use [run lifecycle](workflows/run-lifecycle.md) for the handoff from preparation through graph parsing and closing artifacts. Use [execution and recovery](operations/execution-and-recovery.md) for exact mode behavior, thread guards, interruption, submission diagnostics, and explicit lock recovery rather than guessing from a partial output directory.

## Find the right contract

| Task | Read |
| --- | --- |
| Understand what exists and which subsystem owns a responsibility | [System boundaries](architecture/system-boundaries.md) |
| Stage the synthetic fixture, diagnose the example's refusal, or inspect the optional deposit contract | [Worked example and input deposit](workflows/worked-example.md) |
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
