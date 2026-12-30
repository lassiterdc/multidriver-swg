---
type: operations
title: Local and SLURM execution, exits, and recovery
description: How local and SLURM launches bind resources, classify completion, recover interrupted or locked runs, and selectively rebuild across checkpoints.
tags: [execution, slurm, recovery]
verified:
  - by: openwiki/0.9.0
    at: 2026-12-30T05:40:27.715Z
sources:
  - id: openwiki-source-642add6b4a8bd8436dd0bc71
    resource: repo://docs/usage.md
  - id: openwiki-source-17ab622b7c689af5a5c73d28
    resource: repo://src/multidriver_swg/boundary_condition_output/gate.py
  - id: openwiki-source-24b0845566d5fdd0475e171a
    resource: repo://src/multidriver_swg/boundary_condition_output/zarr_store.py
  - id: openwiki-source-fe24b01cf79121f927abed14
    resource: repo://src/multidriver_swg/event_frequency_assessment/artifact.py
  - id: openwiki-source-537855d51c8182373b454e4d
    resource: repo://src/multidriver_swg/event_frequency_assessment/checkpoint.py
  - id: openwiki-source-5ecb7f1965f3f4ae30c4ac49
    resource: repo://src/multidriver_swg/event_occurrence_modelling/count_routes.py
  - id: openwiki-source-8b776fe3b5f0e43128b53341
    resource: repo://src/multidriver_swg/interactive_decision_support/apply.py
  - id: openwiki-source-fc6372b3c2905a5d03013e30
    resource: repo://src/multidriver_swg/observed_record_assembly/pooling_licence.py
  - id: openwiki-source-ea5a4dfd97624b9d4aee409b
    resource: repo://src/multidriver_swg/observed_record_assembly/rules.py
  - id: openwiki-source-7030645839129425893ea6ad
    resource: repo://src/multidriver_swg/run_configuration/main_configuration.py
  - id: openwiki-source-60c33f0ac03652c4787f3080
    resource: repo://src/multidriver_swg/run_configuration/routes.py
  - id: openwiki-source-57635c94b7662644faa5b8e2
    resource: repo://src/multidriver_swg/timeseries_synthesis/admission.py
  - id: openwiki-source-4dc20ed7a6f2a2905d3d3aad
    resource: repo://src/multidriver_swg/timeseries_synthesis/attempt.py
  - id: openwiki-source-62fcd54400593fae524757b0
    resource: repo://src/multidriver_swg/timeseries_synthesis/orchestrator.py
  - id: openwiki-source-4848d71ba0714fc9991173c8
    resource: repo://src/multidriver_swg/workflow/cli.py
  - id: openwiki-source-0a1a55ae1a1203be303d69b5
    resource: repo://src/multidriver_swg/workflow/end_of_run.py
  - id: openwiki-source-9239874f5ebb25aa0025708c
    resource: repo://src/multidriver_swg/workflow/exercised_set.py
  - id: openwiki-source-5e9410740dc9e2cc20ec239e
    resource: repo://src/multidriver_swg/workflow/fingerprint.py
  - id: openwiki-source-b27a2f93c215033e37aa355a
    resource: repo://src/multidriver_swg/workflow/graph.py
  - id: openwiki-source-dddaeeacffc9b17104ad6989
    resource: repo://src/multidriver_swg/workflow/modes.py
  - id: openwiki-source-f0ef694cda92c207cdb31d2a
    resource: repo://src/multidriver_swg/workflow/pre_run.py
  - id: openwiki-source-7e6fcbe79be386d124a4a73d
    resource: repo://src/multidriver_swg/workflow/rule_bodies.py
  - id: openwiki-source-685829dfcc70e72379d29f44
    resource: repo://src/multidriver_swg/workflow/ruling_stop.py
  - id: openwiki-source-bf0baac1e6499a4b9ba451d5
    resource: repo://src/multidriver_swg/workflow/run_graph.py
  - id: openwiki-source-0456890892b7dbb86ee83807
    resource: repo://src/multidriver_swg/workflow/selection_summary.py
  - id: openwiki-source-1d27f6195bd3e6ecb6f6a9b5
    resource: repo://src/multidriver_swg/workflow/Snakefile
generated: { by: "omp", at: "2026-12-30T05:40:27.715Z" }
---

# Local and SLURM execution, exits, and recovery

## Launch ownership

Run `multidriver-swg CONFIG` (or `python -m multidriver_swg.workflow CONFIG`). The CLI checks engine availability, loads configuration, resolves run output, builds a launch plan, and performs pre-run checks before launching. `launch_plan` owns the mode decision; the CLI executes either an engine plan or a submission plan.

`CONFIG` is either a flat `main-configuration:1` file or the project's `run-entry:1` file, not the `machine:1` or `run-definition:1` file it points to. For a layered run, configuration loading checks the project directory against the machine binding before the revision gate reads the declaration. A pointer, key-ownership, or project-binding refusal is a configuration error (band `2`); fix the named layer and rerun the same command. See [Estate forms and revision admission](../configuration/estate-and-revision.md).

| Mode | Execution and resources |
|---|---|
| `local` | Snakemake on this host with `[local] cores`. |
| `batch_job` | Snakemake on this host using the SLURM executor, configured job limit, partition, account, runtime, and 60-second latency wait. |
| `1_job_many_srun_tasks` | One `sbatch --wait --parsable` submission; the generated script uses one node, one task, configured CPUs and a local Snakemake executor within the allocation. The mode name does not mean this launcher emits an `srun` per rule. |

`engine_arguments()` covers the direct modes only. `launch_plan()` takes a separate submission branch for the allocation mode, and the CLI executes that plan.

## Environment and artifacts

Direct engine launches use this Python interpreter and the packaged Snakefile, with run output as working directory, `--rerun-incomplete`, and `report.html` requested after a successful run. Both profile channels are explicitly `none`. Child environments drop every `SNAKEMAKE_*` variable; BLAS guards (`OPENBLAS_NUM_THREADS`, `OMP_NUM_THREADS`, `MKL_NUM_THREADS`) default to `1` only when unset or empty. Explicit operator values survive this environment transformation.

Allocation scripts additionally export all three guards as `1`. The script is `engine_batch.sh` inside run output, not toolkit source. Each plan chooses a fresh `allocation-<uuid>.log`; shell-quoted paths and `tee` capture the allocation's output while retaining scheduler output. A missing log is treated as empty, never replaced by a search through earlier attempts.

## Exit bands and acceptance

| Band | Interpretation |
|---|---|
| `0` | Direct engine returned zero, or an allocation submission printed a job identifier and returned zero. |
| `2` | CLI refusal before execution, or allocation submission without a nonempty identifier on stdout. Configuration/pre-run failures and script write failures use this band. |
| `3` | Started engine returned nonzero, an accepted allocation returned nonzero (including `2`), or launch processing was interrupted after starting. |

Submission classification reads the last nonempty stdout candidate before an optional `;cluster` suffix. It does not query scheduler accounting or independently verify that the candidate is a valid numeric job ID. These are subprocess-output semantics, not a live scheduler status guarantee. OS process-launch failures are not caught by `_run_engine`; do not assume every exceptional failure is normalized into a band.

`multidriver-swg select apply FRAGMENT RUN_DIR` is a separate command, not an engine invocation. It returns `0` on success, `2` for a check or staging refusal, and `1` for a failed rename. For threshold or exclusion changes, a failed configuration rename can leave the selection note committed; the `Selections` report suppresses notes that do not match the choice in force. See [Model selection](../configuration/model-selection.md#apply-a-decision-and-see-the-choices-in-force).

### Selection-related preparation failures

The default interactive route preserves the selection document. If `judgement.automatic_selection` names an unregistered route, preparation refuses before launch. The supported `lowest-bic-calibrated` procedure requires marginal choices first. A marginal-only document without the diagnostic file is not a failure: the run targets diagnostics and can be invoked again. Once diagnostics exist, an unreadable or empty diagnostic record or failed calibration prevents launch; repair the named input or choose a joint setting interactively. A successful delegation writes the completed selection during preparation, before the rerun-reach check and engine launch; a later refusal does not undo that document update.

Preparation also refuses to launch if the initial target list includes `per_source_event_sets.json` or `event_set.json` but the configuration omits `[combined_event_identification]`. A later checkpoint cut cannot waive this preparation check.

Configured observed source products must resolve through the estate bindings and be readable during preparation. An unbound key or unreadable file is a refusal before launch. If a reached pre-selection job sees bytes that differ from the digest in `run_start.json`, it fails during execution instead. Restore the intended source or invoke the CLI again to prepare against the intended new bytes.

### Occurrence route refusals and warnings

An unregistered `[event_occurrence_modelling].count_route` is a preparation refusal (band `2`); omit it to use `resample_record_years`. Choosing the registered `independent_poisson` route instead warns that independent yearly draws lose dependence between event types. Preparation records the resolved route and its known issues in the run-start record, even for a route with no issues. The warning is not a refusal.

### Synthesis library failures

The CLI calls workflow preparation, not the time-series synthesis preflight. A successful exit does not certify forcing: the design sampler has a registered body, but generated synthesis, design synthesis, and design catalog publication still use stub bodies.

Direct library callers handle `PreflightError` before any draw. A catalog attempt may raise a composition error, return a failed composition (for example, no complete tide window), or return a rejection from the final-series gate. The run orchestrator raises `SynthesisRunFailure` on a candidate shortfall or a reached legacy snapshot guard, with a failure record and no returned publication. Diagnose the named candidate outcomes or guard rather than invoking Snakemake unlock. See [Time-series synthesis](../concepts/timeseries-synthesis.md) and [Design-storm composition](../workflows/design-storm-composition.md).

## Interrupts and locks

The launched process starts a new session. First interrupt forwards SIGINT to its process group and allows 30 seconds for shutdown. Timeout or a second interrupt escalates to SIGTERM, waits up to 10 seconds, then SIGKILL and a bounded pipe drain; the final fallback can wait another 10 seconds while reaping. These bounds constrain waiting, not proof that an escaped or unsignalable process has died. For allocation mode the local process is `sbatch`; there is no explicit `scancel` operation here.

A pre-launch interrupt is a refusal. An interrupt handled after launch returns band `3` and resume advice. `--rerun-incomplete` helps the next invocation handle partial outputs, but never clears locks automatically.

If output contains `LockException`, a failed direct engine prints unlock advice. Allocation failures inspect only the current attempt's log for that name. Check that no engine is still writing before running the exact shell-quoted command printed by the CLI:

```sh
python -m snakemake --snakefile <installed-Snakefile> --directory <run-output> \
  --profile none --workflow-profile none --unlock
```

Unlock is an explicit operator action; it is not cancellation or evidence that a writer has stopped.

## Publication locks and staging are separate

The [boundary-condition publication gate](../workflows/boundary-condition-publication.md) refuses an existing destination or its sibling `<destination>.lock`. Snakemake `--unlock` does not release this lock; verify the publisher has stopped before treating it as stale. The gate does not overwrite an existing publication.

For parallel Zarr, `QuiescenceRefusal` names the active writer files still present at the timeout. It leaves the private staging store and its finalizing marker in place: new writers are refused, but a paused admitted writer can still finish. Retry `commit_regions()` against the same staging store after the admitted writers finish. Once commit reaches quiescence, a missing completion record raises `IncompleteRegionRefusal` and removes staging, as does a later publication failure. Rebuild the staged publication in that case; Snakemake's `--rerun-incomplete` does not certify Zarr regions.

## Resume after a checkpoint

A checkpoint that reports missing rulings cuts its downstream targets without failing the invocation. A downstream report row can still run if it reads no selection and none of its transitive producers were cut. Attribution and the closing record describe the retained work. Supply the missing [pooling rulings or frequency choices](../configuration/model-selection.md), then invoke the same configuration again. Preparation rereads the selection and recomputes the initial targets; the engine reevaluates the checkpoint against the updated choices. Do not unlock for a ruling stop or force completed rows merely to supply a choice.

At the assembly licence checkpoint, `do-not-pool` keeps a rejected entry stopped; only a `pool` ruling releases it. Leave the run shortened if pooling is not justified rather than treating any recorded ruling as authorization to merge.

An unreadable checkpoint artifact is different. For example, when the fit checkpoint is reached, it parses `exceedance_fits.json` before looking for missing frequency choices. A missing or invalid artifact raises rather than returning a list that would let the workflow finish early. This is an engine failure (band `3` once started), not a shortened success. Diagnose the failed producer or its inputs before resuming.

## Selective rebuilds and mixed versions

A newly declared checkout revision does not itself invalidate existing rule outputs; a change only to Python called by a rule may leave the outputs untouched. Set `[version_stacking].rerun_rules` to the graph names to rebuild. Direct launches and the allocation script both pass these names as `--forcerun`; an empty list adds no option.

Changed settings can trigger reruns without `--forcerun`. Every rendered row exposes a fingerprint in Snakemake `params`, computed from the prepared run's seed and that row's declared compute settings. For `event_frequency_fit` this includes its own fit table, occurrence year settings and the optional combined-event table (including its absence). Candidate floors are already in the declared `observed_record.json` input and are tracked as file changes.

Declared display outcomes are non-file inputs too. For `ids_dependence`, the procedure outcome participates in `params`; the prepared selection is an additional file input only on the `called` route. Editing a complete interactive selection does not make it a procedure result.

For a configured design, preparation and the Snakefile resolve the run graph from `[monte_carlo_design_storms]`. The sampler and publisher fingerprints include the resolved targets and configured coordinates, so edits to the selected design file can invalidate those rows even when the configuration still names the same file.

The `selection_summary` report row is different: it tracks the file whenever run-start names a selection document. A note-only edit can therefore rerun the summary without switching the dependence display route.

Preparation refuses unknown names and checks rebuild reach over the **initial target set**. Snakemake replans after rebuilt checkpoints, so a producer rebuilt above a checkpoint may not trigger a targeted consumer below it. Preparation computes the stranded rows, including attribution when affected, and reports the exact additions in graph order. Add those names and reissue the command; the preflight does not add them silently or require rebuilding rows outside the target set.

Reused outputs keep their producer identities. Completion refuses mixed versions by default, including package-only differences between real producers of one system. When comparing a stub alongside a real body, the comparison uses the real body's implementation and packages but preserves the stub's code version; a same-version stub alone is not a mix. Rebuild the affected rules at one version, or explicitly set `allow_mixed_versions = true` to retain per-rule evidence and name the mixed systems. This switch does not expand the rebuild or waive checkpoint preflight.

The design sampler, design synthesis, and design publisher have one producer system, `monte-carlo-design-storms`. The sampler’s outputs feed synthesis and publication; all three contribute to the same system’s version check when reached.

## Related pages

- [Estate configuration and revision](../configuration/estate-and-revision.md)
- [Run lifecycle](../workflows/run-lifecycle.md)
- [Model selection and ruling gates](../configuration/model-selection.md)
- [Provenance and randomness](../concepts/provenance-and-randomness.md)
- [Verification map](../testing/verification-map.md)
- [Quickstart](../quickstart.md)
