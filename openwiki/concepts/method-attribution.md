---
type: concept
title: Method attribution and citation artifacts
description: How runtime method tags, producer records, and equation status determine the citations published by a workflow run.
tags: [method-attribution, citations, conformance, workflow]
verified:
  - by: openwiki/0.9.0
    at: 2027-01-02T06:14:06.660Z
sources:
  - id: openwiki-source-858f8095aec9f647d9896eb7
    resource: repo://docs/method-register.md
  - id: openwiki-source-2ad8d46f963d4ae256e63884
    resource: repo://mkdocs_hooks.py
  - id: openwiki-source-fe66beec6e350b4238a60393
    resource: repo://src/multidriver_swg/boundary_condition_output/citations.py
  - id: openwiki-source-032771d5644a544086219fbf
    resource: repo://src/multidriver_swg/boundary_condition_output/identity.py
  - id: openwiki-source-1d3f9918f6fcdf5f3f6e47a8
    resource: repo://src/multidriver_swg/marginal_distribution_fitting/candidate_fitting.py
  - id: openwiki-source-7b976f4402c3b747094314c9
    resource: repo://src/multidriver_swg/method_attribution/citation_record.py
  - id: openwiki-source-2eab8ac53684c4a193ee9b81
    resource: repo://src/multidriver_swg/method_attribution/method_register.toml
  - id: openwiki-source-3a10c8a620aceddcc9ceacf7
    resource: repo://src/multidriver_swg/method_attribution/resolution.py
  - id: openwiki-source-dcde26550cdf4ee11f74baab
    resource: repo://src/multidriver_swg/method_attribution/scanner.py
  - id: openwiki-source-b68308bd6c2a1cf8f56e1fff
    resource: repo://src/multidriver_swg/method_attribution/status_table.py
  - id: openwiki-source-e238ed551355000b144f57ca
    resource: repo://src/multidriver_swg/method_attribution/tag.py
  - id: openwiki-source-62fcd54400593fae524757b0
    resource: repo://src/multidriver_swg/timeseries_synthesis/orchestrator.py
  - id: openwiki-source-b6d763f3ae7b3354d9b6d888
    resource: repo://src/multidriver_swg/workers.py
  - id: openwiki-source-c7dd7424a5e091be0ce95938
    resource: repo://src/multidriver_swg/workflow/design_graph.py
  - id: openwiki-source-0a1a55ae1a1203be303d69b5
    resource: repo://src/multidriver_swg/workflow/end_of_run.py
  - id: openwiki-source-9239874f5ebb25aa0025708c
    resource: repo://src/multidriver_swg/workflow/exercised_set.py
  - id: openwiki-source-b27a2f93c215033e37aa355a
    resource: repo://src/multidriver_swg/workflow/graph.py
  - id: openwiki-source-bf6c4c7df02271a2625e7715
    resource: repo://src/multidriver_swg/workflow/report_items.py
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
generated: { by: "omp", at: "2027-01-02T06:14:06.660Z" }
---

# Method attribution and citation artifacts

The packaged `method_register.toml` defines stable work IDs, bibliographic metadata, citation policy, equation bindings, and any recorded relation to the code. A `derived-from` entry says the code took the method from that work; `converges-with` says the code reached the same method independently of the work as a source. Neither relation is a generic assertion of method use. The runtime validates the register before citing it. The shipped register currently has a header and entry template but no live entries.

## Static declarations versus recorded exercise

`@implements_method("entry-id")` wraps a function without changing its return value. A call records the ID only after it returns successfully and only while a recording scope is open. One process-wide scope admits calls from job threads, rejects nested scopes, and closes to a sorted, deduplicated snapshot. The shared rule runner opens that scope around the body and writes `<rule>/method_entries.json` after the body returns a valid result. An empty file in the sense of an empty entries list means the job recorded no tags; a missing file is not equivalent.

With one CPU, units run inside the parent rule's scope. Process workers do not share it: each unit opens its own scope and returns the identifiers along with its result. The parent merges those identifiers before taking the rule snapshot. `map_units` does this for joblib workers, including marginal fits and calibration; synthesis uses `map_forked`, whose initializer clears the inherited scope so workers can open their own. Worker records are not written as separate producer files.

The runner writes `implementation_identity.json` separately from the method entries. The body registry assigns identities such as `frequency-rules` for frequency fitting and labelling, `event-rules` for event selection and the threshold sweep, `marginal-fitting` for both marginal rows, `dependence-diagnostics` for diagnostics and joint fitting, and `view` for judgement pages. Those identities describe which body ran; none identifies a published work or qualifies it for an `on-exercise` citation. The producer entry file supplies that evidence.

The AST scanner counts source tags and parsed modules without importing the scanned modules. It can expose tag placement, nonliteral arguments, function kinds, and renamed imports for precision checks. It does not see arbitrary dynamic decoration or definitions nested in function bodies. Neither these counts nor the citation section proves that all published methods have entries, every implementation is tagged, or the recorded relation is true.

## From workflow targets to dispositions

1. The Snakefile gives `method_attribution` the post-checkpoint target list minus attribution's own outputs and the closing record. The first path component identifies the producer directory. Resolution reads one entry file per distinct producer, including records left by reused outputs; it does not require those jobs to execute again in the current invocation. An unreadable or missing entry file, or an identifier absent from the register, prevents attribution.
2. An `on-exercise` entry is named only if a producer recorded it. An `unconditional` entry is named even with no producers. Named entries and their producer lists are sorted independently of scheduling order.
3. Bound equations are checked against `conformance/equation_status.json`. An absent table or missing equation gives the ground `status not readable` for that equation. A blocking status gives its equation, verdict, and binding as a ground. Malformed table content raises an error rather than acting like an absent table.
4. Entries with any ground are `EXERCISED-BUT-BLOCKED`; entries without grounds are `CITED`, including entries with no bound equations. The label alone is not proof of runtime exercise: check the policy and producer list.

Attribution remains a target when a checkpoint stops the run: its inputs are computed after the cut rather than declared as fixed downstream edges. A checkpoint cut can retain a report row if its selection stage is `none` and none of its direct or transitive producers were cut. A review cut is not undone by this exception. If a retained view is among the post-checkpoint targets, attribution reads its producer entry file too. Producers whose targets were cut are not scanned.

The target list comes from the graph resolved for the run's design configuration. A design-storm row contributes a producer directory when one of its outputs survives the checkpoints, just like any other row. Attribution groups by producer directory, not by compute system: the sampler, design synthesis, and design publisher all belong to `monte-carlo-design-storms`, but each producer has its own entry file.

This citation disposition is distinct from the exercised-system set in the closing provenance record. Closing reads the engine's persisted producer metadata for its own surviving inputs and maps those producers to their owning systems. A system can appear in provenance even when its producer entries contain no citation tags.

## Reading the published artifacts

`method_attribution/method_citations.json` carries the register schema and content revision, toolkit and code versions, scan counts, status-table availability, and the resolved entries with producer and equation evidence. `method_attribution/citation_section.html` renders that same record under the report's **Citation** heading. Sorted data and the absence of timestamps, hosts and job names make both artifacts deterministic for the same code and inputs. The MkDocs method-register page instead renders the shipped register (or an empty-state message); it has no run producer or equation-disposition data.

**Citation** is the category for `citation_section.html`; the corresponding JSON is a workflow artifact, not a report item. Other categories include **Event occurrence** for occurrence figures, **Decision views** for the interactive-decision-support directories (opened at `index.html`), and **Selections** for `selection_summary.html`. The Snakefile separately flags the closing HTML under **Divergence report**. Published categories depend on which targets the run reaches.

Report flags affect presentation, not which surviving targets attribution reads. A surviving decision-view target names its producer like any other target. The prepared selection document is a display input to `ids_dependence` only when the procedure outcome is `called`; it is not a separate attribution producer input. By contrast, the selection summary takes the recorded selection document whenever one is named, so a rewrite that changes only a note can rebuild the summary.

## Embedding in boundary-condition output

The publication library's `embed_citations` takes the citation record by value. It stores compact, key-sorted JSON as the root `method_citation_record` attribute and derives `references` by joining entry IDs in record order, rather than reading another citation list or reparsing the report HTML. It refuses an unserializable record or malformed entry identifiers. Neither attribute enters the dataset binding identifier, so a citation-only correction does not change that identifier.

This is a [publication library](../workflows/boundary-condition-publication.md) operation, not a dependency of either installed boundary-output row. The generator publisher reads `synthetic_forcing.nc`, `synthesis_statistics.nc`, the two occurrence records, and the slot table. The design publisher reads the sampler and design synthesis outputs plus the resolved design reads. Neither takes the attribution artifacts as inputs.

See [Run lifecycle](../workflows/run-lifecycle.md) for target cuts and closing, [Provenance and randomness](provenance-and-randomness.md) for producer identity, and [Publication conformance](../testing/publication-conformance.md) for the equation status vocabulary.
