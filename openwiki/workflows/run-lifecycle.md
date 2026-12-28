---
type: workflow
title: Run lifecycle and artifact handoffs
description: From command admission and the run-start snapshot through Snakemake checkpoints to attribution, provenance, and the report.
tags: [workflow, lifecycle, snakemake, provenance]
verified:
  - by: openwiki/0.9.0
    at: 2026-12-28T14:47:42.981Z
sources:
  - id: openwiki-source-642add6b4a8bd8436dd0bc71
    resource: repo://docs/usage.md
  - id: openwiki-source-ba103bf904a0e603a637b642
    resource: repo://src/multidriver_swg/combined_event_identification/rules.py
  - id: openwiki-source-537855d51c8182373b454e4d
    resource: repo://src/multidriver_swg/event_frequency_assessment/checkpoint.py
  - id: openwiki-source-cbcf88ccd16d13117580636e
    resource: repo://src/multidriver_swg/monte_carlo_design_storms/design_source.py
  - id: openwiki-source-daf4751ab732654a5a7adc3d
    resource: repo://src/multidriver_swg/monte_carlo_design_storms/row.py
  - id: openwiki-source-fc6372b3c2905a5d03013e30
    resource: repo://src/multidriver_swg/observed_record_assembly/pooling_licence.py
  - id: openwiki-source-ea5a4dfd97624b9d4aee409b
    resource: repo://src/multidriver_swg/observed_record_assembly/rules.py
  - id: openwiki-source-60c33f0ac03652c4787f3080
    resource: repo://src/multidriver_swg/run_configuration/routes.py
  - id: openwiki-source-104db43f5abe7c4d0ddc8ce2
    resource: repo://src/multidriver_swg/timeseries_synthesis/timing.py
  - id: openwiki-source-4848d71ba0714fc9991173c8
    resource: repo://src/multidriver_swg/workflow/cli.py
  - id: openwiki-source-c7dd7424a5e091be0ce95938
    resource: repo://src/multidriver_swg/workflow/design_graph.py
  - id: openwiki-source-0a1a55ae1a1203be303d69b5
    resource: repo://src/multidriver_swg/workflow/end_of_run.py
  - id: openwiki-source-9239874f5ebb25aa0025708c
    resource: repo://src/multidriver_swg/workflow/exercised_set.py
  - id: openwiki-source-5e9410740dc9e2cc20ec239e
    resource: repo://src/multidriver_swg/workflow/fingerprint.py
  - id: openwiki-source-432e9e79a89827275cf0b537
    resource: repo://src/multidriver_swg/workflow/graph_start.py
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
  - id: openwiki-source-e6732b5e2c894519d2f82693
    resource: repo://src/multidriver_swg/workflow/run_start.py
  - id: openwiki-source-0456890892b7dbb86ee83807
    resource: repo://src/multidriver_swg/workflow/selection_summary.py
  - id: openwiki-source-1d27f6195bd3e6ecb6f6a9b5
    resource: repo://src/multidriver_swg/workflow/Snakefile
  - id: openwiki-source-de9274ba9e42deec3d3631b9
    resource: repo://src/multidriver_swg/workflow/stubs.py
generated: { by: "omp", at: "2026-12-28T14:47:42.981Z" }
---

# Run lifecycle and artifact handoffs

## Run success is not weather-generation capability

The body registry runs observed-record pre-selection, pooling licence and merge; both event-selection rules and the threshold sweep; frequency fitting and labelling; candidate marginal fitting and acceptance; dependence diagnostics; statistics evidence and the decision views; selection summary; attribution; and the Monte Carlo design sampler. Ordinary unregistered rows still write empty artifacts. Occurrence counts and candidates, joint modelling, generator synthesis, boundary-condition output and validation, and the design branch's downstream synthesis and publisher rows remain stubs. The shared runner writes method entries and the implementation identity with any returned seed origin after the body returns. Engine success does not establish that rainfall, surge or tide were generated.

## 1. Command admission and preparation

The CLI checks Snakemake availability, loads the main configuration, resolves run output and validates the launch plan before calling `prepare_run`. Mode errors therefore occur before preparation writes a new record. Preparation then:

1. Resolves estate bindings for run output, project directory, and selection.
2. Checks whether the selection document exists, resolves the automatic-selection and occurrence count routes, validates configured multivariate route names, and validates any supplied combined-event-identification table with that system's reader.
3. Resolves the design graph from `[monte_carlo_design_storms]` if present, refusing source, design or graph errors. Validates configured rerun names and pair overrides, then requires the revision gate against the project's `toolkit_revision.toml`.
4. Validates the selection document if present, invokes any applicable automatic procedure, then refuses rank copula input on the pre-refactor side before computing targets from the resulting readiness. If the targets include either `per_source_event_sets.json` or `event_set.json`, preparation refuses a missing `[combined_event_identification]` table. The default short graph already includes the per-source row.
5. Refuses a rerun list that would leave targeted downstream artifacts stale across checkpoint replanning.
6. Builds the selected count route's known-issue report and writes `run_start.json` into the existing run-output directory.

Binding, revision, selection, or write failures become pre-run refusals. Preparation does not create the output directory. A failure does not imply all records from previous invocations were removed.

## 2. Full versus shortened targets

The graph declares ordered selection stages `none`, `marginals`, and `complete`. Unless the choice was delegated, a row is included only when its stage is at or below readiness and its fixed producers in the resolved graph have been included. Method attribution is retained and `end_of_run/record` is appended last.

- `none`: absent, rulings-only or frequency-only selection. The prepared graph targets observed-record pre-selection, per-source event selection, the threshold sweep, pooling licence, merge, and frequency fitting, plus the threshold, pooling and frequency views and the selection summary. An existing selection document remains named by path. The stage gate excludes combined event identification; producer closure then excludes the exclusion and statistics views and statistics evidence.
- `marginals`: accepted marginal choices without a joint setting. Adds combined event identification, candidate marginal fitting, occurrence counts and slots, marginal acceptance (`accepted_marginals.json`, `copula_input.json`, `lag_supports.json`), dependence diagnostics (`dependence_diagnostics.json`), statistics evidence, and the exclusion, statistics, marginal, lag-support and dependence views. Neither joint modelling nor occurrence candidate pools are targeted.
- `complete`: adds joint modelling, occurrence candidates, generator time-series synthesis, frequency labelling, generator boundary-condition output, and validation.

The three [design branch](../concepts/design-storm-sampling.md) rows have no stage gate of their own. Without a design table they are targeted even at `none`; the sampler has no inputs and writes structured files with no targets or ledger rows. With a design, their inclusion follows the actual fitted-input closure: for example, a target needing the observed occurrence record waits on combined events, and a copula read waits on dependence modelling. None of their edges requires the generator's synthetic-event products.

Automatic selection chooses only the joint fit setting. It refuses readiness `none`, leaves a complete document unchanged, and leaves a marginal-only document unchanged if diagnostics have not yet been produced. If the diagnostic file exists but is empty or invalid, preparation refuses. Otherwise it passes the diagnostics and their path and digest, the accepted marginal and copula input paths, and the run seed to the registered procedure, writes the completed selection, reloads it, and targets the full graph as delegated.

## 3. Persisted handoff

The closed `run-start:4` JSON object has nine required fields: `format`, absolute `main_configuration`, nonempty relative `targets`, absolute-or-null `selection`, `judgement`, `compute_system_tables`, `seed`, `side_selection`, and `allow_mixed_versions`. The last four capture preparation-time settings for jobs and closure rather than rereading them from an edited configuration. The command reads `rerun_rules` itself; it is not part of the handoff. Judgement accepts `present`, `marginals-selected`, `kept-absent`, and `delegated`.

During preparation, configured observed products are resolved through the estate binding document and stored in `compute_system_tables` with absolute paths and byte digests. Assembly rows fingerprint their prepared table, so a newly prepared path or digest changes the fingerprint. Pre-selection and merge's manifest step read the prepared paths; changed bytes are refused rather than silently replacing the prepared data.

Preparation also writes `procedure_outcome.dependence`: `interactive` if no procedure was elected, `elected-not-called` if it was elected but did not run, or `called` if it wrote its result. An omitted decision defaults to interactive at render time. The [dependence view](decision-views.md) declares this display input; the renderer binds the outcome into the row fingerprint and adds the saved selection path as a file input only for `called`.

`selection_summary` is independent of the checkpoints. It has no upstream graph artifact and declares the selection file whenever the run-start record names one, so even a note-only rewrite can rerun the row. The summary reads the named main configuration and selection at job time and shows a justification only when it matches the choice in force.

New writes also include `known_issues`. Preparation passes the resolved count-route entry to one helper that emits one warning per listed issue and builds the report from the same entry. The field names the chosen route even if it has no issues. On read, an absent field means an empty report for older records; `null` or a malformed report is refused.

The reader rejects missing required or unknown fields, wrong format, malformed JSON, invalid paths, empty targets, or unknown judgement state. Validation is structural: it does not prove target membership, named file existence, or consistency of every field with operator intent. Writes replace the file rather than append, and are ordinary text writes rather than an atomic state transaction.

## 4. Every engine parse gates again

The Snakefile moves its own source root to the front of `sys.path` before importing workflow code. It then calls `require_graph_start()` before defining rules. This reads the run-start record, reloads its configuration, resolves the project revision declaration through estate bindings, and checks the executing package's checkout, declared commit, and cleanliness through the revision gate. After the gate it constructs the producer map and checkpoint traversal from `run_graph(RUN_START)`, which resolves the design from the prepared table and seed relative to the configuration directory. A file-backed design is read during resolution; its contents are not embedded in `run_start.json`.

This backstop also applies to a direct Snakemake invocation; no environment switch disables it. It does not repeat all CLI/pre-run checks, such as selection-form validation or mode binding. Graph refusal occurs after the CLI has launched an engine and therefore belongs to execution failure, unlike pre-run refusal. See [execution and recovery](../operations/execution-and-recovery.md) for bands and interruption behavior.

## 5. Runtime checkpoint cuts

The graph names readers on `observed_record_licence` (`licence.json`) and `event_frequency_fit` (`exceedance_fits.json`). Snakemake renders those rows as checkpoints. Its target function starts with the prepared list, loads the selection document if named, and passes each applicable reader the checkpoint's first output. A nonempty result cuts downstream targets, not the checkpoint itself. A checkpoint cut by an earlier reader, or with no remaining target downstream, is not queried. A row in the cut can survive if it publishes a report item, has selection stage `none`, and none of its transitive producers are in the cut. This lets a decision page show the evidence needed to clear the stop.

The licence reader checks `required_entries` (`variable.pooling_key`) from the actual comparison output. Only an exact `pool` ruling at that key releases a rejected statistic. A licence cut retains the pooling view because both of its inputs come from the checkpoint itself. The threshold view and independent selection summary also remain; the cut drops merge, fit and the frequency view. The merge body also enforces the pooling decision when called directly.

The fit row reads the merge's `observed_record.json` and the preparation-time settings and seed, not a freshly loaded configuration. Without an assessment table it still writes `exceedance_fits.json`, with the record identity and no fits. With configured members it fits each configured statistic, duration and method, keying bootstrap streams on the fit identifiers.

The fit reader inspects `exceedance_fits.json`, not `required_entries`. When the prepared targets include frequency labelling, it requires choices for every fitted statistic and duration. Otherwise it checks only the fits the configured rain or surge selection methods read. A frequency choice must match a fitted family and must name the method when both annual maxima and peaks over threshold were fitted. A pooling ruling does not satisfy this check. The cut retains the frequency view because its only input is the fit checkpoint's output; it drops combined event identification and its consumers, including the exclusion view. Missing choices can yield a shorter successful run if retained work closes normally; malformed input or a failed fit is not a checkpoint stop.

To continue after a runtime stop, supply the missing pooling rulings or frequency choices and rerun against the same output directory. To extend a preparation-shortened run, supply marginal choices, then a joint setting (or complete the latter through an applicable automatic route). Existing upstream artifacts can be reused if Snakemake still considers them up to date and no explicit rerun forces them.

## 6. Default target and dependency ownership

`all` is the first rule, so a launch with no explicit target builds the prepared targets as filtered at runtime. Both `all` and `end_of_run` are local rules.

Normal row inputs are resolved through a producer map from artifact name to `<rule>/<output>`. Method attribution consumes the same post-checkpoint targets, excluding its own outputs and the final record to avoid cycles. It therefore survives either cut without waiting for artifacts the run no longer targets.

Candidate marginal fitting consumes `event_set.json` and writes `candidate_marginals.json` without reading the selection. Its calibration streams are keyed by fit identifier. Marginal acceptance consumes both files and uses the recorded selection and pair sides to publish the three acceptance artifacts without drawing random numbers. The event-set producer reads the merged observed fields and the per-source measures, refuses fits bound to a different observed record, and publishes the donor index beside `event_set.json`.

Synthesis has fixed inputs from joint modelling, occurrence slots and candidate pools, and observed record assembly. Its `lag_supports.json` input from marginal acceptance is a *reached read*: the renderer adds the producer path only when the saved synthesis configuration requests an empirical or fitted lag draw, not for configured lags alone or an absent method list. That conditional edge orders file production; it does not register a synthesis body.

File inputs are distinct from config-driven rerun triggers. Both rendering branches bind `row_fingerprint` into Snakemake `params`; it hashes the rule name, prepared seed, own table, declared foreign fields, optional foreign tables, declared display outcomes and attached resolved settings. For the fit row this covers the assessment table, the occurrence year start and missing-day limit, and the optional combined-event-identification table in full. Candidate floors instead travel in the assembled record file, so they are tracked as a file input, not a config key. For the configured design sampler and publisher, resolved settings include the design and coordinates, including changes to a design file that do not change graph edges.

For example, a threshold change can invalidate both per-source selection and the threshold sweep because each declares the combined-event configuration table. The threshold view reruns through its `threshold_sweep.json` input. Dependence diagnostics fingerprints its own modelling table and the optional generator-validation table, and also tracks the accepted marginals and copula input as files. Its view reads the resulting diagnostics artifact.

Rows bind system and rule name into `params` before execution; delayed rule bodies do not accidentally read the final loop iteration. Report items are flags on declared outputs selected by row metadata, not a separate inventory in the Snakefile.

## 7. Closing record and engine report

`end_of_run` depends on every retained target except its own directory output. The writer takes the working directory, targets, and run-start record together or not at all. It uses the retained producers' identities to write provenance before any divergence text and escaped HTML. Missing identities refuse closure. For version comparison, a stub beside a real body in the same system uses the real body's implementation and package tuple but retains its own code version. Remaining mixes require `allow_mixed_versions`; that flag does not admit missing identities.

The final rule resolves registered pair sides from the run-start snapshot. Current is the default; selecting a pre-refactor side adds divergence text and HTML. See [provenance and randomness](../concepts/provenance-and-randomness.md) for identity and seed semantics.

Snakemake builds `report.html` after successful execution from report-flagged artifacts. The directory `end_of_run/record` is the declared final artifact, so an up-to-date invocation need not rerun or rewrite it. Preparation can still replace `run_start.json` on each CLI invocation. A failed attempt may leave partial or older files; their existence alone is not a completion receipt for the latest attempt.

## Related pages

- [System boundaries](../architecture/system-boundaries.md)
- [Estate and revision](../configuration/estate-and-revision.md)
- [Model selection](../configuration/model-selection.md)
- [Event-frequency assessment](../concepts/event-frequency-assessment.md)
- [Execution and recovery](../operations/execution-and-recovery.md)
- [Method attribution](../concepts/method-attribution.md)
