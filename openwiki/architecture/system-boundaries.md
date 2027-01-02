---
type: architecture
title: System boundaries and scientific workflow graph
description: The scientific library APIs, the installed workflow's artifact and checkpoint graph, and the boundaries between generation, validation and publication.
tags: [architecture, workflow, scientific-computing]
verified:
  - by: openwiki/0.9.0
    at: 2027-01-02T06:14:06.660Z
sources:
  - id: openwiki-source-98b4fef5bee3b5a0d880f16b
    resource: repo://docs/api.md
  - id: openwiki-source-06d6c722b8b86cdeb7a0d39c
    resource: repo://legacy_corpus_record.toml
  - id: openwiki-source-23775c3de52f3ab95a13cb8b
    resource: repo://README.md
  - id: openwiki-source-237081be6decbd2758994ca4
    resource: repo://src/multidriver_swg/__init__.py
  - id: openwiki-source-6c4154aa2df032b30d5f9a2f
    resource: repo://src/multidriver_swg/boundary_condition_output/catalog.py
  - id: openwiki-source-eaa7c87e315eeef87b542a2e
    resource: repo://src/multidriver_swg/dependence_modelling/__init__.py
  - id: openwiki-source-537855d51c8182373b454e4d
    resource: repo://src/multidriver_swg/event_frequency_assessment/checkpoint.py
  - id: openwiki-source-db27de156f52bb5a141cb99c
    resource: repo://src/multidriver_swg/event_occurrence_modelling/__init__.py
  - id: openwiki-source-771d8899838a4b811bf33c63
    resource: repo://src/multidriver_swg/interactive_decision_support/adapters/statistics.py
  - id: openwiki-source-7115e31ca7cbbb17b17e68ad
    resource: repo://src/multidriver_swg/interactive_decision_support/judgements.py
  - id: openwiki-source-3a10c8a620aceddcc9ceacf7
    resource: repo://src/multidriver_swg/method_attribution/resolution.py
  - id: openwiki-source-daf4751ab732654a5a7adc3d
    resource: repo://src/multidriver_swg/monte_carlo_design_storms/row.py
  - id: openwiki-source-1f8e9f3cb81fce4b82aa20ba
    resource: repo://src/multidriver_swg/observed_record_assembly/__init__.py
  - id: openwiki-source-366d5c0f5370b0d8004e489b
    resource: repo://src/multidriver_swg/timeseries_synthesis/__init__.py
  - id: openwiki-source-62fcd54400593fae524757b0
    resource: repo://src/multidriver_swg/timeseries_synthesis/orchestrator.py
  - id: openwiki-source-104db43f5abe7c4d0ddc8ce2
    resource: repo://src/multidriver_swg/timeseries_synthesis/timing.py
  - id: openwiki-source-722d10e1618f7e57844d8dad
    resource: repo://src/multidriver_swg/workflow/bodies/boundary_condition_output.py
  - id: openwiki-source-06818197a51b29730a364b83
    resource: repo://src/multidriver_swg/workflow/bodies/dependence_modelling.py
  - id: openwiki-source-89aced4de5f8b49205b0af8b
    resource: repo://src/multidriver_swg/workflow/bodies/design_storms.py
  - id: openwiki-source-eb68fdddbdee5c63e59e0862
    resource: repo://src/multidriver_swg/workflow/bodies/event_occurrence.py
  - id: openwiki-source-8ffbded8b1ae5fcc3419901f
    resource: repo://src/multidriver_swg/workflow/bodies/generator_validation.py
  - id: openwiki-source-2083a4949749e43cc2acee7c
    resource: repo://src/multidriver_swg/workflow/bodies/timeseries_synthesis.py
  - id: openwiki-source-c7dd7424a5e091be0ce95938
    resource: repo://src/multidriver_swg/workflow/design_graph.py
  - id: openwiki-source-5e9410740dc9e2cc20ec239e
    resource: repo://src/multidriver_swg/workflow/fingerprint.py
  - id: openwiki-source-b27a2f93c215033e37aa355a
    resource: repo://src/multidriver_swg/workflow/graph.py
  - id: openwiki-source-3303966fafffac5ffac9a0e7
    resource: repo://src/multidriver_swg/workflow/missing_computation.py
  - id: openwiki-source-7e6fcbe79be386d124a4a73d
    resource: repo://src/multidriver_swg/workflow/rule_bodies.py
  - id: openwiki-source-4502e3299f4e21e60492892a
    resource: repo://src/multidriver_swg/workflow/rule_runner.py
  - id: openwiki-source-685829dfcc70e72379d29f44
    resource: repo://src/multidriver_swg/workflow/ruling_stop.py
  - id: openwiki-source-bf0baac1e6499a4b9ba451d5
    resource: repo://src/multidriver_swg/workflow/run_graph.py
  - id: openwiki-source-1d27f6195bd3e6ecb6f6a9b5
    resource: repo://src/multidriver_swg/workflow/Snakefile
  - id: openwiki-source-de9274ba9e42deec3d3631b9
    resource: repo://src/multidriver_swg/workflow/stubs.py
generated: { by: "omp", at: "2027-01-02T06:14:06.660Z" }
---

# System boundaries and scientific workflow graph

## What is implemented

The package exposes callable scientific APIs even where the installed workflow does not call them. `observed_record_assembly` adapts delivered rainfall and water-level products, builds coverage calendars, and aligns time steps. `combined_event_identification` exposes event independence, statistics, pairing, event-type predicates, and configurable rain and surge selection. `dependence_modelling` exposes joint-model artifact reading, fitting and refitting, sampling (including conditional sampling), and exceedance queries.

`event_occurrence_modelling` exposes observed occurrence records, count simulation, slot construction, and candidate draws and assignment. `timeseries_synthesis` exposes donor and rescaling tools, timing, tide composition, and sea-level scenario decisions. Library callers can load a design-storm catalog with `read_design_storm_catalog()`, adapt an entry with `design_storm_candidate()`, and pass it to `synthesize()` in return-level mode. The candidate uses the entry's form and arm and calls the shared composition attempt.

The package root's `__all__` and the API reference list the same 22 public modules, including the archive-form and worker helpers as well as the scientific subsystems. These exports do not determine which workflow rows run: that is the job of the body registry and its dispatch fallback.

The observed-record spine is registered: pre-selection reads the prepared products and rejects changed digests; per-source selection uses the run-start event definitions; the licence checkpoint writes comparison evidence and paired data. Priority merge requires an explicit `pool` ruling for a rejected statistic, including when the body is called outside Snakemake. It writes the observed record and assembly manifest.

`event_frequency_fit` runs `exceedance-fit` on the merged record. Without a frequency-assessment table it writes an input-identified artifact with no fits; configured fits use the assembled calendar and candidates. The reader requires usable choices for every fitted statistic when `event_frequency_labelling` is a run-start target; otherwise it checks only fitted statistics read by the configured selection methods. Combined event identification reads the merged fields, fits and per-source measures, verifies the fits identify the same record, and applies the recorded selection when present.

`marginal_distribution_fitting` runs the candidate-fit body: it reads `event_set.json` and the run-start fitting settings, side selection and seed, not the model selection, and writes `candidate_marginals.json`. `marginal_acceptance` runs a separate deterministic body against the recorded model selection. It writes accepted fits, copula input, lag supports and the modelled statistic vocabulary, or refuses before writing them if a modelled statistic lacks exactly one passing fit or a required lag support cannot be produced.

Dependence diagnostics and final joint fitting are separate registered computations. The occurrence counts row publishes observed and simulated occurrence records and event slots; the candidate row uses the selected joint models and margins to supply pools for those slots. Both publish occurrence report figures. Stochastic synthesis consumes the slots and pools and writes forcing and realized statistics as NetCDF.

Three consumers branch from synthesis. Frequency labelling writes empty NetCDF tables and a reason when inactive; when active it publishes univariate labels, target intervals and the multivariate rows returned by the selected assignment. Current assignment with joint models needs accepted marginals and observed occurrence. Boundary-condition publication lays out synthesized events and publishes through the NetCDF conformance gate. Generator validation uses synthesis artifacts directly, together with observed evidence, occurrence and candidate records, modelled statistics, and simulated typing and commensurability evidence; it does not read the published boundary-condition file.

The fitted-level design branch has three registered rows under one system owner. The sampler checks the engine inputs against the resolved design's read set and writes structured empty files if no design is configured. Design synthesis adapts sampler vectors to return-level inputs and calls the shared synthesis orchestrator; the publisher assembles those results and writes the NetCDF design catalog through the library publication gate. Registered design synthesis and publication bodies can write stub outputs for absent design or empty upstream inputs; that is not an unregistered row.

The workflow separates three owners:

- `workflow/graph.py` declares the design-less rows, their owners, artifact edges, checkpoint readers, selection flags, and reports. `workflow/run_graph.py` resolves the configured design and `workflow/design_graph.py` adds its edges and copula outputs.
- `workflow/Snakefile` validates graph start, renders the rows, resolves dynamic targets, and closes the run.
- `workflow/rule_bodies.py` chooses the computation. `workflow/rule_runner.py` runs it and writes the method entries and implementation identity.

## Artifact graph

`graph.GRAPH` is the ordered tuple of frozen `RuleSpec` records for a run with no design table. The Snakefile renders `run_graph(RUN_START)` instead, so a configured run gets design-specific fixed edges. Each output resolves to `<producing-rule>/<output>`. The table describes declared interfaces, not guarantees that the files contain scientific results.

| Rule | Input artifacts (fixed unless noted) | Declared output artifacts |
| --- | --- | --- |
| `observed_record_pre_selection` | — | `pre_selection.json`, `pre_selection_status.json`, `observed_tide.json` |
| `per_source_event_selection` | `pre_selection.json` | `per_source_event_sets.json` |
| `threshold_sweep` | `pre_selection.json` | `threshold_sweep.json` |
| `observed_record_licence` (checkpoint) | `pre_selection.json`, `pre_selection_status.json`, `per_source_event_sets.json` | `licence.json`, `licence_pairs.json` |
| `observed_record_assembly` | `licence.json`, `pre_selection.json`, `per_source_event_sets.json` | `observed_record.json`, `assembly_manifest.json` |
| `event_frequency_fit` (checkpoint) | `observed_record.json` | `exceedance_fits.json` |
| `combined_event_identification` | `observed_record.json`, `exceedance_fits.json`, `per_source_event_sets.json` | `event_set.json`, `observed_donor_index.json` |
| `marginal_distribution_fitting` | `event_set.json` | `candidate_marginals.json` |
| `event_occurrence_counts` | `observed_record.json`, `event_set.json` | `observed_occurrence.json`, `simulated_occurrence.json`, `event_slots.json`, `occurrence_figures.html` |
| `marginal_acceptance` | `candidate_marginals.json`, `event_set.json` | `accepted_marginals.json`, `copula_input.json`, `lag_supports.json`, `modelled_statistics.json` |
| `dependence_diagnostics` | `accepted_marginals.json`, `copula_input.json` | `dependence_diagnostics.json` |
| `ids_thresholds` | `threshold_sweep.json` | `ids_thresholds_view` |
| `ids_exclusion` | `event_set.json` | `ids_exclusion_view` |
| `ids_statistic_evidence` | `event_set.json` | `statistic_evidence.json` |
| `ids_statistics` | `statistic_evidence.json`, `event_set.json` | `ids_statistics_view` |
| `ids_pooling` | `licence.json`, `licence_pairs.json` | `ids_pooling_view` |
| `ids_marginals`, `ids_lag_supports` | `event_set.json`, `candidate_marginals.json` | Separate `ids_*_view` directories |
| `ids_dependence` | `dependence_diagnostics.json`; prepared selection if the procedure ran | `ids_dependence_view` |
| `ids_frequency` | `exceedance_fits.json` | `ids_frequency_view` |
| `selection_summary` | Run-start configuration; selection document when named | `selection_summary.html` |
| `dependence_modelling` | `accepted_marginals.json`, `copula_input.json`, `event_set.json` | `joint_model.json`, `fit_input_census.json`, plus one file per copula identifier read by the configured design |
| `event_occurrence_candidates` | `event_slots.json`, `joint_model.json`, `accepted_marginals.json`, `event_set.json` | `candidate_pools.json`, `rejected_draws.json`, `candidate_figures.html` |
| `timeseries_synthesis` | `joint_model.json`, `event_slots.json`, `candidate_pools.json`, `observed_record.json`, `observed_tide.json`, `observed_donor_index.json`, `event_set.json`; `lag_supports.json` when reached | `synthetic_forcing.nc`, `synthesis_statistics.nc` |
| `simulated_event_typing` | `event_set.json`, `per_source_event_sets.json`, `event_slots.json`, `synthesis_statistics.nc`, `accepted_marginals.json` | `simulated_labels.json`, `commensurability.json` |
| `event_frequency_labelling` | `exceedance_fits.json`, `event_set.json`, both synthesis NetCDF files, `joint_model.json`, `accepted_marginals.json`, both occurrence records | `univariate_labels.nc`, `multivariate_labels.nc`, `univariate_target_intervals.json` |
| `boundary_condition_output` | Both synthesis NetCDF files, both occurrence records, `event_slots.json` | `boundary_conditions.nc` |
| `generator_validation` | Observed record and event set, both occurrence records, slots, pools and rejected draws, both synthesis NetCDF files, simulated typing outputs and `modelled_statistics.json` | `validation_results.json` |
| `monte_carlo_design_storms` | the union of the configured targets' resolved reads (`resolve_target_reads`); none when no design is configured | `design_storm_targets.json`, `design_storm_attempts.json`, `design_storm_modal_vectors.json` |
| `timeseries_synthesis_design` | `design_storm_attempts.json`, `design_storm_modal_vectors.json`; observed record, predicted tide, event set and donor index under `observed_event_rescaling` | `design_storm_forcing.nc`, `design_storm_synthesis_statistics.nc` |
| `boundary_condition_output_design` | The five outputs of the two rows above, plus the sampler's union | `design_storm_catalog.nc` |
| `method_attribution` | dynamic; see below | `method_citations.json`, `citation_section.html` |

Every fixed read has an earlier producer. The row name identifies a job; one system can own several rows. Marginal fitting and acceptance share an owner, and both dependence rows read acceptance outputs. Fit and labelling share an owner, but labelling consumes synthesis rather than gating it.

The design branch does not read stochastic generator outputs. The configured target read sets instead determine the sampler's input union, which the publisher also reads. The sampler and publisher carry the resolved targets and configured coordinates in their row fingerprints, so changing a design file can invalidate the rows even when the graph edges stay the same. Design synthesis also fingerprints the storm list and its pattern files.

The renderer adds the `lag_supports.json` edge only if the synthesis configuration names an empirical or fitted lag draw. A missing synthesis table, missing lag-supply methods, or a configured-lag-only route does not add that input. This changes scheduling, not which rule body runs.

`judgement_rules()` derives the selection consumers from `selection_stage`: combined event identification and marginal acceptance require `marginals`; dependence modelling, occurrence candidate supply, timeseries synthesis, event-frequency labelling, and generator validation require `complete`. Occurrence counts and dependence diagnostics have no selection stage of their own, but depend on upstream rows that do. The stages describe how much recorded selection a row needs, not whether its scientific body is registered.

The two occurrence rows declare `occurrence_figures.html` and `candidate_figures.html` under the Occurrence report category. The report flags control presentation; the registered bodies generate the figures.

All eight decision-view rows run the shared view engine with the adapters and renderers named in the judgement table. Each declares a report directory with an `index.html` entry under Decision Views. `ids_statistic_evidence` ranks and correlates event statistics; `ids_statistics` uses that evidence and the event values to draw pair figures. Only `ids_dependence` declares a display input, and the prepared selection becomes its file dependency only when the procedure outcome is `called`. Separately, the registered `selection_summary` row reports the choices in force and matching notes; a named selection document is a file dependency even for note-only rewrites.

## Rendering and dynamic edges

At parse time the Snakefile puts this checkout's `src` first on `sys.path` and calls `require_graph_start()`. The first rule, `all`, uses the validated run-start targets after checkpoint cuts. A row with a reader path becomes a Snakemake checkpoint. The reader receives the first output and the run's selection; a non-empty response puts the checkpoint's fixed descendants in the cut, not the checkpoint itself. Readers are skipped for checkpoints already cut or with no surviving downstream target.

Before filtering targets, the stop logic can retain a cut report row if its selection stage is `none` and none of its transitive producers are cut. This walk checks both fixed and declared reached reads. For example, a licence stop can retain a targeted pooling view that reads only licence outputs; a fit stop can retain a targeted frequency view that reads only the fit artifact. Cuts made by unconfirmed evidence in review mode are not eligible for this retention.

`method_attribution` consumes the surviving targets except its own outputs and `END_OF_RUN_RECORD`. It reads the reached producers' method-entry files and publishes the citation record and HTML section. `end_of_run` is a local rule outside `GRAPH`; it waits on all surviving targets other than its own record directory, including attribution.

The renderer derives producer paths and report flags from the run's rule table. Both rendering branches bind `system` and `rule_name` into job `params` and call the same runner, so the job uses its own row rather than the rendering loop's last value.

## Stub lifecycle and extension boundary

Ordinary stubs write zero-byte declared files, or a directory containing an empty index for directory report items. Both installed ruling checkpoints have registered bodies and read real artifacts. Outside explicit stub-graph runs, the workflow refuses surviving targets that reach unimplemented rows. This registry-level check is distinct from a registered body's handling of a zero-byte upstream input. The runner records the bound system, body implementation, and running revision; it writes method entries and `implementation_identity.json` only after the body returns a valid result. Neither side file is a declared scientific output. A hand-called runner is responsible for supplying the correct rule/owner and artifact paths.

To wire in a scientific implementation, register its body in `RULE_BODIES` and update the row if its interfaces or reader change; do not add dependency logic to the shared renderer. `RuleSpec` rejects empty outputs, repeated edges, self-reads, invalid selection stages, and invalid or duplicate report items. `downstream_of()` follows the fixed edges in the supplied table, including design edges already resolved into `reads`. It excludes renderer-only reached reads such as optional lag supports, and dynamic attribution edges.

## Legacy and acquisition boundary

The legacy corpora are snapshots for correspondence, not the active workflow implementation. They were removed from the default branch and are preserved at `legacy-corpus-1`; `legacy_corpus_record.toml` records the revision and corpus paths. The preserved Stormy README assigns AORC downloads, NCEI station processing, MRMS-to-subcatchment averaging, and NOAA CO-OPS acquisition to `hydro-fetch`. Observed-record assembly starts from delivered products.

## Related pages

- [Legacy correspondence](../concepts/legacy-correspondence.md)
- [Observed record](../concepts/observed-record.md)
- [Event selection](../concepts/event-selection.md)
- [Method attribution](../concepts/method-attribution.md)
- [Provenance and randomness](../concepts/provenance-and-randomness.md)
- [Time-series synthesis](../concepts/timeseries-synthesis.md)
- [Design-storm composition](../workflows/design-storm-composition.md)
- [Event-frequency assessment](../concepts/event-frequency-assessment.md)
- [Marginal distribution fitting](../concepts/marginal-distribution-fitting.md)
- [Boundary-condition publication](../workflows/boundary-condition-publication.md)
- [Generator validation](../workflows/generator-validation.md)
- [Model selection](../configuration/model-selection.md)
- [Run lifecycle](../workflows/run-lifecycle.md)
