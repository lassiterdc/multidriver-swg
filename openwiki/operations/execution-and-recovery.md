---
type: operations
title: Local and SLURM execution, exits, and recovery
description: How local and SLURM launches bind resources, classify completion, recover interrupted or locked runs, and selectively rebuild across checkpoints.
tags: [execution, slurm, recovery]
verified:
  - by: openwiki/0.9.0
    at: 2027-01-02T06:14:06.660Z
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
  - id: openwiki-source-62fcd54400593fae524757b0
    resource: repo://src/multidriver_swg/timeseries_synthesis/orchestrator.py
  - id: openwiki-source-641b427a161fe67856980999
    resource: repo://src/multidriver_swg/workflow/attempt.py
  - id: openwiki-source-4848d71ba0714fc9991173c8
    resource: repo://src/multidriver_swg/workflow/cli.py
  - id: openwiki-source-9c14673e4089974df22314f5
    resource: repo://src/multidriver_swg/workflow/condition.py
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
  - id: openwiki-source-cbac3372e9a703b54177f859
    resource: repo://src/multidriver_swg/workflow/requests.py
  - id: openwiki-source-f7fecc3c318b95b47e7a0c53
    resource: repo://src/multidriver_swg/workflow/row_work.py
  - id: openwiki-source-7e6fcbe79be386d124a4a73d
    resource: repo://src/multidriver_swg/workflow/rule_bodies.py
  - id: openwiki-source-4502e3299f4e21e60492892a
    resource: repo://src/multidriver_swg/workflow/rule_runner.py
  - id: openwiki-source-685829dfcc70e72379d29f44
    resource: repo://src/multidriver_swg/workflow/ruling_stop.py
  - id: openwiki-source-bf0baac1e6499a4b9ba451d5
    resource: repo://src/multidriver_swg/workflow/run_graph.py
  - id: openwiki-source-0456890892b7dbb86ee83807
    resource: repo://src/multidriver_swg/workflow/selection_summary.py
  - id: openwiki-source-1d27f6195bd3e6ecb6f6a9b5
    resource: repo://src/multidriver_swg/workflow/Snakefile
generated: { by: "omp", at: "2027-01-02T06:14:06.660Z" }
---

# Local and SLURM execution, exits, and recovery

## Launch ownership

Run `multidriver-swg CONFIG` (or `python -m multidriver_swg.workflow CONFIG`). The CLI checks engine availability, loads configuration, resolves run output, and selects engine placement. Local mode prepares and runs in the invoking process; both Slurm modes claim and prepare an attempt before submitting its engine job.

`CONFIG` is either a flat `main-configuration:1` file or the project's `run-entry:1` file, not the `machine:1` or `run-definition:1` file it points to. For a layered run, configuration loading checks the project directory against the machine binding before the revision gate reads the declaration. A pointer, key-ownership, or project-binding refusal is a configuration error (band `2`); fix the named layer and rerun the same command. See [Estate forms and revision admission](../configuration/estate-and-revision.md).

| Mode | Execution and resources |
|---|---|
| `local` | Snakemake on this host with `[local] cores`. |
| `batch_job` | A submitted engine job sized by `[slurm.engine]` runs Snakemake's Slurm executor, which submits row jobs with the attempt identity as a job-name prefix and observes the configured job limit. |
| `1_job_many_srun_tasks` | One submitted node and task sized by `[slurm.allocation]`. Snakemake runs locally inside it with the CPUs and memory left after reserving the engine's share. There is no `srun` per rule. |

`[slurm.default]` and `[slurm.rows]` supply requests for row CPUs, memory, and time. Preparation rejects unknown rows and one-allocation requests that cannot fit the residual CPU or memory budget or exceed the allocation time. The rule runner records actual grants in each row's `granted.json`. The rows that actually split work are marginal distribution fitting (one event type, statistic, and candidate distribution per unit) and generated time-series synthesis (one candidate event per unit); a request for several CPUs does not by itself imply a row splits work.

## Environment and artifacts

Engine launches use this Python interpreter and the packaged Snakefile, with run output as working directory, `--rerun-incomplete`, and `report.zip` requested after a successful run. Both profile channels are explicitly `none`. Child environments drop every `SNAKEMAKE_*` variable; BLAS guards (`OPENBLAS_NUM_THREADS`, `OMP_NUM_THREADS`, `MKL_NUM_THREADS`) default to `1` only when unset or empty.

Cluster scripts explicitly export all three guards as `1`. Each attempt has an identity-named directory under `attempts/`, containing its `engine_batch.sh`, private `run_start.json`, and `engine.log` (when the job starts).

## Exit bands and acceptance

| Band | Interpretation |
|---|---|
| `0` | The local engine returned zero; this can include a shortened run. |
| `2` | Start refused, including a closed submit fence or nonzero `sbatch` with no job identifier. |
| `3` | The local engine failed or was interrupted after launch, or submission produced no answer. An unanswered submission may still have created a job. |
| `4` | `sbatch --parsable` returned a job identifier; the CLI prints the attempt, job, log and status command and does not wait for completion. |

The submitter uses the first nonempty semicolon-delimited stdout field as the identifier; it does not independently validate it against scheduler accounting. Local OS process-launch failures are not caught by `_run_engine`.

`multidriver-swg select apply FRAGMENT RUN_DIR` is a separate command, not an engine invocation. It returns `0` on success, `2` for a check or staging refusal, and `1` for a failed rename. For threshold or exclusion changes, a failed configuration rename can leave the selection note committed; the `Selections` report suppresses notes that do not match the choice in force. See [Model selection](../configuration/model-selection.md#apply-a-decision-and-see-the-choices-in-force).

### Selection-related preparation failures

The default interactive route preserves the selection document. If `judgement.automatic_selection` names an unregistered route, preparation refuses before launch. The supported `lowest-bic-calibrated` procedure requires marginal choices first. A marginal-only document without the diagnostic file is not a failure: the run targets diagnostics and can be invoked again. Once diagnostics exist, an unreadable or empty diagnostic record or failed calibration prevents launch; repair the named input or choose a joint setting interactively. A successful delegation writes the completed selection during preparation, before the rerun-reach check and engine launch; a later refusal does not undo that document update.

Preparation also refuses to launch if the initial target list includes `per_source_event_sets.json` or `event_set.json` but the configuration omits `[combined_event_identification]`. A later checkpoint cut cannot waive this preparation check.

Configured observed source products must resolve through the estate bindings and be readable during preparation. An unbound key or unreadable file is a refusal before launch. If a reached pre-selection job sees bytes that differ from the digest in `run_start.json`, it fails during execution instead. Restore the intended source or invoke the CLI again to prepare against the intended new bytes.

### Occurrence route refusals and warnings

An unregistered `[event_occurrence_modelling].count_route` is a preparation refusal (band `2`); omit it to use `resample_record_years`. Choosing the registered `independent_poisson` route instead warns that independent yearly draws lose dependence between event types. Preparation records the resolved route and its known issues in the run-start record, even for a route with no issues. The warning is not a refusal.

### Synthesis library failures

The CLI calls workflow preparation, not the direct time-series synthesis preflight. Generated synthesis, design synthesis and design publication have registered bodies. Normal runs refuse missing computations before launch if unavoidable, or at target evaluation if retained after checkpoint cuts; a shortened success still does not certify forcing.

Direct library callers handle `PreflightError` before any draw. A catalog attempt may raise a composition error, return a failed composition (for example, no complete tide window), or return a rejection from the final-series gate. The run orchestrator raises `SynthesisRunFailure` on a candidate shortfall or a reached legacy snapshot guard, with a failure record and no returned publication. Diagnose the named candidate outcomes or guard rather than invoking Snakemake unlock. See [Time-series synthesis](../concepts/timeseries-synthesis.md) and [Design-storm composition](../workflows/design-storm-composition.md).

## Interrupts and locks

The local engine starts a new session. First interrupt forwards SIGINT to its process group and allows 30 seconds for shutdown. Timeout or a second interrupt escalates to SIGTERM, then SIGKILL with bounded waits. These bounds do not prove that an escaped or unsignalable process has died.

A local pre-launch interrupt is a refusal; a handled post-launch interrupt returns band `3`. An interrupted cluster submission can be unanswered: use the attempt controls below, not a blind restart.

If the local engine reports `LockException`, the CLI prints a shell-quoted command. Check that no engine is still writing before running it:

```sh
python -m snakemake --snakefile <installed-Snakefile> --directory <run-output> \
  --profile none --workflow-profile none --unlock
```

Unlock is an explicit operator action; it is not cancellation or evidence that a writer has stopped.

## Cluster status, stop, and restart

Numbered claims under `claims/` are exclusive: two starts that see the same previous attempt contend for one next number. The submit fence decides whether the starter may run `sbatch`; the run fence decides whether the engine job may publish shared `run_start.json` and rebuild state, clear stale engine locks, and launch. A stop can close either fence that is still unset; an engine arriving after its run fence is closed exits without taking over shared state.

Use `multidriver-swg status CONFIG`. It combines recorded attempt facts with `squeue` and `sacct`, matching recorded IDs, the engine identity, or its row-job prefix. It prints the condition and any live jobs. A query failure or unresolved submission is `unknown` (band `2`); a known condition, even `failed`, returns `0`.

Use `multidriver-swg stop CONFIG` to close unset fences, mark the stop, and cancel matched jobs, engine first. If submission is still unanswered, use **stop on the login host that started the attempt**. Resolution requires that the original starter has ended, the run fence is closed, and a fresh successful scheduler query finds no live jobs. Do not start again while the condition is unknown, waiting, or running. A new start is admitted after `completed`, `ended at a judgement`, `stopped`, or `failed`; it takes a new claim and keeps the existing run outputs for Snakemake to reuse or rebuild.

## Publication locks and staging are separate

The [boundary-condition publication gate](../workflows/boundary-condition-publication.md) refuses an existing destination or its sibling `<destination>.lock`. Snakemake `--unlock` does not release this lock; verify the publisher has stopped before treating it as stale. The gate does not overwrite an existing publication.

For parallel Zarr, `QuiescenceRefusal` names the active writer files still present at the timeout. It leaves the private staging store and its finalizing marker in place: new writers are refused, but a paused admitted writer can still finish. Retry `commit_regions()` against the same staging store after the admitted writers finish. Once commit reaches quiescence, a missing completion record raises `IncompleteRegionRefusal` and removes staging, as does a later publication failure. Rebuild the staged publication in that case; Snakemake's `--rerun-incomplete` does not certify Zarr regions.

## Resume after a checkpoint

A checkpoint that reports missing rulings cuts its downstream targets without failing the invocation. A downstream report row can still run if it reads no selection and none of its transitive producers were cut. Attribution and the closing record describe the retained work. Supply the missing [pooling rulings or frequency choices](../configuration/model-selection.md), then invoke the same configuration again. Preparation rereads the selection and recomputes the initial targets; the engine reevaluates the checkpoint against the updated choices. Do not unlock for a ruling stop or force completed rows merely to supply a choice.

At the assembly licence checkpoint, `do-not-pool` keeps a rejected entry stopped; only a `pool` ruling releases it. Leave the run shortened if pooling is not justified rather than treating any recorded ruling as authorization to merge.

An unreadable checkpoint artifact is different. For example, when the fit checkpoint is reached, it parses `exceedance_fits.json` before looking for missing frequency choices. A missing or invalid artifact raises rather than returning a list that would let the workflow finish early. This is an engine failure (band `3` once started), not a shortened success. Diagnose the failed producer or its inputs before resuming.

## Selective rebuilds and mixed versions

A newly declared checkout revision does not itself invalidate existing rule outputs; a change only to Python called by a rule may leave the outputs untouched. Set `[version_stacking].rerun_rules` to the graph names to rebuild. Local and cluster engine commands pass these names together with the pending rebuild list as `--forcerun`; if both lists are empty, they omit the option.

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
