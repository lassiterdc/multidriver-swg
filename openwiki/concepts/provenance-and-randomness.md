---
type: concept
title: Producer identity, run provenance, reports, and seed contracts
description: How per-rule identity and seed origins become cumulative run provenance, and how version stacking affects completion and reports.
tags: [provenance, randomness, workflow, reporting]
verified:
  - by: openwiki/0.9.0
    at: 2027-01-02T06:14:06.660Z
sources:
  - id: openwiki-source-032771d5644a544086219fbf
    resource: repo://src/multidriver_swg/boundary_condition_output/identity.py
  - id: openwiki-source-d3d1000fc9a1ee02f232a7ee
    resource: repo://src/multidriver_swg/dependence_modelling/cvm.py
  - id: openwiki-source-5a81d5ad29578083a9f10737
    resource: repo://src/multidriver_swg/dependence_modelling/diagnostics.py
  - id: openwiki-source-776546cd08e327c5d67b2c65
    resource: repo://src/multidriver_swg/dependence_modelling/fit.py
  - id: openwiki-source-f6e5bc9329ef9eed9b651cf6
    resource: repo://src/multidriver_swg/dependence_modelling/query.py
  - id: openwiki-source-faee293e2efa16283be28693
    resource: repo://src/multidriver_swg/dependence_modelling/sampling.py
  - id: openwiki-source-72772fcb62b20fe01e7fd8ac
    resource: repo://src/multidriver_swg/dependence_modelling/seed.py
  - id: openwiki-source-311eb5e8577b5019287e5d89
    resource: repo://src/multidriver_swg/dependence_modelling/selection_procedure.py
  - id: openwiki-source-fe24b01cf79121f927abed14
    resource: repo://src/multidriver_swg/event_frequency_assessment/artifact.py
  - id: openwiki-source-1d1a67c887dbbd4b9eb92913
    resource: repo://src/multidriver_swg/event_frequency_assessment/fit.py
  - id: openwiki-source-ccbcb97d64bb5caa2f97deff
    resource: repo://src/multidriver_swg/event_frequency_assessment/multivariate.py
  - id: openwiki-source-3cacb88653612514272fc6bb
    resource: repo://src/multidriver_swg/event_frequency_assessment/pre_refactor_multivariate.py
  - id: openwiki-source-833513205ca6ee57d95ef779
    resource: repo://src/multidriver_swg/event_frequency_assessment/pre_refactor.py
  - id: openwiki-source-3c408f5f548517cb55b2580a
    resource: repo://src/multidriver_swg/event_occurrence_modelling/candidate_supply.py
  - id: openwiki-source-8eb88a2e101c6c34d3796fc6
    resource: repo://src/multidriver_swg/monte_carlo_design_storms/sampling_config.py
  - id: openwiki-source-f790ff775c8d4ccbf13b5c9a
    resource: repo://src/multidriver_swg/run_configuration/provenance.py
  - id: openwiki-source-60c33f0ac03652c4787f3080
    resource: repo://src/multidriver_swg/run_configuration/routes.py
  - id: openwiki-source-2b12b818de1c72fbacd2ea8c
    resource: repo://src/multidriver_swg/run_configuration/seed_contract.py
  - id: openwiki-source-9fe9d3061e612c252889a866
    resource: repo://src/multidriver_swg/run_configuration/seed_propagation.py
  - id: openwiki-source-62fcd54400593fae524757b0
    resource: repo://src/multidriver_swg/timeseries_synthesis/orchestrator.py
  - id: openwiki-source-a6056021dbfde44d7025a772
    resource: repo://src/multidriver_swg/timeseries_synthesis/replay_driver.py
  - id: openwiki-source-b6d763f3ae7b3354d9b6d888
    resource: repo://src/multidriver_swg/workers.py
  - id: openwiki-source-eb68fdddbdee5c63e59e0862
    resource: repo://src/multidriver_swg/workflow/bodies/event_occurrence.py
  - id: openwiki-source-0a1a55ae1a1203be303d69b5
    resource: repo://src/multidriver_swg/workflow/end_of_run.py
  - id: openwiki-source-9239874f5ebb25aa0025708c
    resource: repo://src/multidriver_swg/workflow/exercised_set.py
  - id: openwiki-source-5e9410740dc9e2cc20ec239e
    resource: repo://src/multidriver_swg/workflow/fingerprint.py
  - id: openwiki-source-b27a2f93c215033e37aa355a
    resource: repo://src/multidriver_swg/workflow/graph.py
  - id: openwiki-source-3303966fafffac5ffac9a0e7
    resource: repo://src/multidriver_swg/workflow/missing_computation.py
  - id: openwiki-source-f0ef694cda92c207cdb31d2a
    resource: repo://src/multidriver_swg/workflow/pre_run.py
  - id: openwiki-source-bf6c4c7df02271a2625e7715
    resource: repo://src/multidriver_swg/workflow/report_items.py
  - id: openwiki-source-7e6fcbe79be386d124a4a73d
    resource: repo://src/multidriver_swg/workflow/rule_bodies.py
  - id: openwiki-source-4502e3299f4e21e60492892a
    resource: repo://src/multidriver_swg/workflow/rule_runner.py
  - id: openwiki-source-bf0baac1e6499a4b9ba451d5
    resource: repo://src/multidriver_swg/workflow/run_graph.py
  - id: openwiki-source-1d27f6195bd3e6ecb6f6a9b5
    resource: repo://src/multidriver_swg/workflow/Snakefile
generated: { by: "omp", at: "2027-01-02T06:14:06.660Z" }
---

# Producer identity, run provenance, reports, and seed contracts

## Identity is declared by producers

`ImplementationIdentity` names a system, implementation, code version, and declared package versions. `run_rule()` takes the system from the graph row, the implementation from the body, and the code version from the running checkout. After the body returns, the runner writes method entries and then `implementation_identity.json`; it persists the body's returned `SeedOrigin` or explicit null. A raised exception or invalid return prevents these writes for that attempt. The runner uses no third-party package versions. Attribution stamps `use-resolution`, frequency fitting stamps `frequency-rules`, and placeholders stamp `stub`.

The registered diagnostics body stamps `dependence-diagnostics` and the labelling body stamps `frequency-rules`. The threshold sweep shares `event-rules` with the event-selection bodies; the interactive decision views stamp `view`. These are implementation names from the registry, not graph system names or artifact filenames.

`resolve_package_versions()` resolves declared distribution names against the running environment and refuses absent distributions. It is not a census of installed packages: the shipped runner passes an empty tuple directly.

`implementation-identity:3` stores format, system, implementation, code version, package versions and seed origin. The writer requires a seed origin or explicit null, rejects repeated distribution names, and does not create parent directories. The reader rejects malformed or unknown fields and old formats, sorts package pairs, and admits whitespace-only text in identity fields. Older `:1` and `:2` identities require rebuilding the producing rules.

`capture(inputs, seeds, identities)` holds caller-supplied mappings in a frozen `ProvenanceRecord`; freezing prevents field rebinding, **not mutation of those mappings**. `require_complete()` compares identity keys with a separately supplied exercised-system iterable and refuses missing producers. It cannot establish whether that supplied set describes the actual run.

## From target closure to cumulative producers

Pre-run targets all declared outputs for a complete selection or delegated choice. Otherwise, it walks the graph in order, admitting rows whose selection stage is reached and whose producer dependencies are admitted. A rulings-only document has readiness `none`; readiness `marginals` admits intermediate dependence diagnostics but not complete-selection consumers. Attribution is retained and the final record is appended. At engine time, checkpoint readers can prune more downstream targets. Attribution and the closing rule use the resulting post-checkpoint list.

The closing rule waits on that list minus its own record. `exercised_set.producing_rules()` reads those exact inputs from the engine's `.snakemake/metadata` store; it does not independently expand the graph. A caller using a narrower input list receives provenance only for that list.

Metadata must be a JSON object with `record_format_version == 6`, `incomplete is False`, and a rule name present in `GRAPH`. Missing records, malformed data, version changes, or unknown rules raise `ExercisedSetError` naming the target/file. The rule-to-system mapping comes from graph ownership.

`build_provenance()` reads one persisted identity per producing rule, refuses missing identities and ownership mismatches, and checks coverage against the exercised systems. It captures the configuration path, actual target list, selection path, judgement state and compute-system tables from `run-start:4`, not from a reread of the main TOML. The `seeds` mapping holds only non-null origins from producer files, keyed by rule; an all-stub run therefore has an empty mapping.

Run preparation records the resolved occurrence count route in `run_start.json` under `known_issues`, even if that route has no declared issues. The same report builder emits one `RouteKnownIssueWarning` per declared issue. This records a route choice, not that the route executed: closing provenance does not copy `known_issues` into `inputs`.

This producer set is **cumulative**: outputs reused from previous invocations still retain their producers. `invocation_rules()` is a separate informational list, in graph order, based on metadata `endtime >=` the run-start file's modification time. A missing/non-numeric end time is refused. Direct engine reuse of an old run-start record broadens that time window; it is not a fresh-invocation detector independent of run preparation.

Version stacking compares producer identities within each system, including package versions but excluding seed origins. When a real body is present, stubs are compared using that body's implementation and package versions but retain their own code version. Unequal effective identities refuse completion by default. With `[version_stacking].allow_mixed_versions = true`, the record lists mixed systems and retains every producer's original identity; the system summary takes the effective identity of the graph-last producer, not the most recently invoked one.

## Content IDs and rerun fingerprints

An implementation identity describes a producer, not its data. For frequency assessment the record ID hashes the assembled record bytes, and a fit ID hashes that record ID plus the statistic and method settings, not measured scores. Boundary-condition `identify()` instead hashes the stored-value projection and binds it to a parent ID if present, rather than hashing the file bytes.

`row_fingerprint()` is a separate `row-fingerprint:1` hash of non-file inputs: row name, the run-start seed, the row's own table, declared foreign fields, and any declared optional foreign tables (including their absence). When declared, it also includes effective method sides, selection values with notes, writers and stamps stripped, and resolved settings. The Snakefile binds it into `params` for both checkpoint and ordinary rows. Candidate floors reach the fit through `observed_record.json`, a tracked file input, not through a duplicate fingerprint field.

For a configured design, the run graph attaches the resolved target document and configured coordinates to the sampler and publisher rows. Their fingerprints include those resolved settings, so a change to the targets inside a design file can trigger a rebuild even when the configured file path is unchanged.

Design synthesis additionally fingerprints the storm list and its referenced file digests. A changed pattern file affects synthesis and its consumers, not the sampler's fingerprint.

Rows with display inputs also fingerprint their declared decisions' procedure outcomes; a missing outcome means `interactive`. For example, `ids_dependence` declares the `dependence` outcome. The Snakefile passes that outcome to the runner and appends the prepared selection as a display input only when the procedure was `called`. Separately, `selection_summary` declares a selection-document input whenever run-start names a document, so even a note-only rewrite can rerun that row.

On normal preparation a needed row is scheduled for rebuild if its previous identity says `stub`, or if a declared output exists but its identity is missing. Targeted downstream consumers join the rebuild list, even if a checkpoint can still cut them. `rebuild_pending.json` retains per-row tokens across starts; after a real body succeeds, the runner writes the matching `{row}/rebuilt.json` token so the next preparation can clear that entry. Stub bodies do not acknowledge rebuilds.

## Completion persistence and report ownership

The final record is the directory `end_of_run/record`. Under the normal workflow, `write_end_of_run_record()` receives working directory, targets, and run-start together, writes `provenance.json`, then conditionally writes divergence reports. Supplying only some of those three arguments raises `TypeError`; supplying none supports a divergence-only record without making a provenance claim.

Resource accounting is separate from the scientific fingerprint. The runner writes `{row}/granted.json` and passes the granted CPU count to the body; both engine row forms declare `{row}/benchmark.tsv`. The closing step writes `resource_use.json` for rows with a benchmark file, joining configured request, actual grant, elapsed seconds, CPU seconds and sampled peak memory. Missing benchmark measurements (`NA`) become null.

The current `end-of-run-provenance:4` envelope contains `format`, `inputs`, `seeds`, `identities`, `exercised_systems`, `invocation_rules`, `side_record`, `rule_identities`, and `mixed_systems`. System and rule identities carry implementation, code version and package versions. The side mapping is carried unchanged. The reader checks the closed envelope and parses seed origins to validate them, but returns the JSON document, not parsed `SeedOrigin` objects. An old `:3` record needs the final step rerun.

Divergence text and HTML are written only when the side record selects at least one `pre_refactor` side. HTML escapes the text actually written inside a `pre` block. The closing step fills the pair registry and resolves the side selection saved in run-start, including configured overrides. This is a record of choices, not proof of function invocation.

The final step writes report artifacts, not the engine's assembled report. The Snakefile flags declared report outputs using graph `report_items`, flags the final directory's HTML under `Divergence report`, and keeps the final rule local to the driver. `ReportItem` requires a nonempty heading and a case-sensitive page-native suffix (`.html`, `.svg`, `.png`, `.jpg`, `.jpeg`, or `.gif`) on the file or on the entry page of a directory. The graph requires the item to name its own declared output. The `ids_*` view directories use `index.html` under `Decision views`; the selection summary appears under `Selections`.

The graph flags `citation_section.html` under `Citation`, and `occurrence_figures.html` and `candidate_figures.html` under `Event occurrence`. The occurrence-count row can enter the target list once its observed-record and event-set producers are admitted; the candidate row needs complete selection or delegation and its own input producers. Checkpoint pruning can still remove either row. Both occurrence rows have registered bodies that publish their HTML pages when given computed inputs.

## Random streams and their origins

Stochastic functions take a caller-owned `numpy.random.Generator` named `rng`, with no default or global generator. `require_seed()` checks the signature for presence and absence of a default, not annotations, body fallbacks, callsite propagation, or adoption by all random sites. The contract module does not create a generator or draw.

`seed_keyring()` builds a job generator from the run seed and a two-integer spawn key derived from the rule name and canonical sorted wildcard JSON. `object_generator()` appends the digest of an object identifier to that job key; `object_seed()` uses the same extended seed sequence and returns its first `uint32` for callers that need an integer seed. Derivation does not depend on construction order. Both methods share a registry: requesting the same identifier twice, even through different methods, is refused; distinct identifiers with digest collisions are admitted.

`SeedOrigin` records `run_seed`, `spawn_key`, `wildcards`, `bit_generator`, and `extensions` (identifier/digest pairs in construction order). It records how to reconstruct a stream, not a generator's state after draws. `seeded_generator()` returns the job generator and an origin with no object extensions; a body using object streams snapshots its keyring after creating them and returns that origin to the runner.

`event_frequency_fit` keys a bootstrap stream on each fit identifier. It returns its keyring's origin when it produces fits; if the frequency-assessment table is absent, it writes a no-fit artifact and returns `None`. An empty result likewise returns `None`, so neither case adds a fit seed to cumulative provenance.

`marginal_distribution_fitting` uses the same per-object pattern: calibrated candidates draw from streams keyed by their fit identifiers. The rule writes `candidate_marginals.json` and reports an origin only when the keyring has object extensions, so an empty event set or the legacy screen adds no seed entry. The separate marginal-acceptance body draws nothing.

On the pre-refactor target-interval routes, `event_frequency_labelling` requests an integer seed per bootstrap replicate for the local legacy random state. Current multivariate calculations instead use object generators keyed by class for refits and by class, subset, and event for queries. After writing the outputs, the body returns the shared keyring's origin only if extensions were recorded; a no-draw route adds no origin.

## Dependence-specific random streams

`vine_seeds()` turns the caller's NumPy generator into a one-element integer seed list in the inclusive range 0 to 2³¹−1. Each seeded library call consumes one integer regardless of the requested sample size. `class_generator()` derives a stream keyed by the `event_class` wildcard from the run seed and rule name. Fitting, sampling, exceedance queries and calibrated CDF evaluations fix library thread counts at one.

The workflow's [dependence diagnostics](dependence-diagnostics.md) draw from a separate class stream for each event class and use a rule-keyring object stream named `two_sample_tests` for the two-sample battery. Diagnostic evidence includes the seed sequence and starting generator state for the candidate's test. The body returns the rule keyring's origin when it publishes diagnostic records; this is not a substitute for the per-candidate state. Without validation settings or with a zero-byte upstream input, it writes empty diagnostics without drawing and returns `None`; an empty record set also returns `None`.

The automatic `lowest-bic-calibrated` selection procedure uses a separate generator derived from the run seed, rule name `dependence_modelling_selection`, and empty wildcards. It shares that generator across classes in the procedure's input order, rather than using `class_generator()`. The completed selection document carries the origin under `stamp.seeds.dependence-modelling` and the procedure identity, toolkit version and declared dependency versions under `stamp.identities.dependence-modelling`. This selection stamp is distinct from the workflow producer identities.

## Occurrence candidate streams

`supply_candidates()` takes a caller-owned `SeedKeyring` and requests one object stream per model type, named `candidates:{type}`. Changing one type's reserve does not advance another type's stream. The library returns pools, not a persisted seed origin. The registered occurrence candidate body returns the keyring's origin when it publishes pools, so the runner can persist it.

Synthesis prepares candidates and their keyed choices in input order before dispatching admitted candidates to workers. It collects the worker results in index order and reinserts admission failures in their original positions. The CPU grant changes where candidate attempts run, not their output order; the serial and forked paths both limit numerical libraries to one thread.

## Design-target streams

The design sampler keys placement and companion streams by `magnitude_key`, and timing by `target_id`. All three also include the run seed, the stream name, and the attempt index. Reordering targets, consuming another stream, or refusing an earlier attempt does not advance a later attempt's stream. These are reproducible stream keys, not saved generator state. The registered sampler body returns `None`, so it contributes no rule-level seed origin to cumulative provenance.

## Replay is not seed restoration

The synthesis replay driver starts from a published statistics row and independently bound inputs, not generator state. A row without a token returns its published admission reason without executing anything. With a token, the driver validates the recorded counters and donor choices against the applicable policy and support, then uses the recorded outcomes to dispatch the terminal rebuild. The driver does not prove the full attempt history or check that the caller's bound recomposition and rescaling functions are draw-free.

## Related pages

- [System boundaries](../architecture/system-boundaries.md)
- [Legacy correspondence](legacy-correspondence.md)
- [Event frequency assessment](event-frequency-assessment.md)
- [Method attribution](method-attribution.md)
- [Model selection](../configuration/model-selection.md)
- [Run lifecycle](../workflows/run-lifecycle.md)
