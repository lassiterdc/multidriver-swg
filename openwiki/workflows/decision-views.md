---
type: workflow
title: Decision evidence, offline views, and applying selections
description: Follow statistics evidence from the event set to offline comparison figures, then validate and apply a decision fragment to the run's documents.
tags: [decision-support, evidence, reporting, selection]
verified:
  - by: openwiki/0.9.0
    at: 2026-12-26T05:53:26.385Z
sources:
  - id: openwiki-source-771d8899838a4b811bf33c63
    resource: repo://src/multidriver_swg/interactive_decision_support/adapters/statistics.py
  - id: openwiki-source-8b776fe3b5f0e43128b53341
    resource: repo://src/multidriver_swg/interactive_decision_support/apply.py
  - id: openwiki-source-7115e31ca7cbbb17b17e68ad
    resource: repo://src/multidriver_swg/interactive_decision_support/judgements.py
  - id: openwiki-source-533c43261d73b8d8dc2d2e08
    resource: repo://src/multidriver_swg/interactive_decision_support/static/controller.js
  - id: openwiki-source-e2878a50e4612d65f670d733
    resource: repo://src/multidriver_swg/interactive_decision_support/statistic_evidence.py
  - id: openwiki-source-cbe72cc984be72be9238163e
    resource: repo://src/multidriver_swg/interactive_decision_support/views.py
  - id: openwiki-source-b27a2f93c215033e37aa355a
    resource: repo://src/multidriver_swg/workflow/graph.py
  - id: openwiki-source-7e6fcbe79be386d124a4a73d
    resource: repo://src/multidriver_swg/workflow/rule_bodies.py
  - id: openwiki-source-4502e3299f4e21e60492892a
    resource: repo://src/multidriver_swg/workflow/rule_runner.py
  - id: openwiki-source-e6732b5e2c894519d2f82693
    resource: repo://src/multidriver_swg/workflow/run_start.py
  - id: openwiki-source-0456890892b7dbb86ee83807
    resource: repo://src/multidriver_swg/workflow/selection_summary.py
  - id: openwiki-source-1d27f6195bd3e6ecb6f6a9b5
    resource: repo://src/multidriver_swg/workflow/Snakefile
  - id: openwiki-source-de9274ba9e42deec3d3631b9
    resource: repo://src/multidriver_swg/workflow/stubs.py
generated: { by: "omp", at: "2026-12-26T05:53:26.385Z" }
---

# Decision evidence, offline views, and applying selections

## Which judgement uses which evidence?

`interactive_decision_support.judgements.JUDGEMENTS` owns the closed mapping from judgement to evidence, choice key, destination, writer and loader. It does not own the scientific calculation or write decisions. The designated main-configuration and selection-document targets are distinct from what the generic page emits.

| Judgement | Evidence named by the judgement | Choice key and destination |
| --- | --- | --- |
| Thresholds | `threshold_sweep.json` | Variable → threshold field in main configuration |
| Pooling | `licence.json`, `licence_pairs.json` | Statistic → selection `pooling` ruling |
| Exclusion | `event_set.json` | Run → main-configuration exclusions table |
| Statistics | `statistic_evidence.json` | Event class → selection statistic set |
| Marginals | `candidate_marginals.json`, `event_set.json` | Event class and statistic → selection fit identifier |
| Lag supports | `candidate_marginals.json`, `event_set.json` | Event class and lag statistic → selection lag-support request |
| Dependence | `dependence_diagnostics.json` | Event class → selection dependence setting |
| Frequency | `exceedance_fits.json` | Statistic and duration → selection frequency setting |

A row adapter supplies candidates and comparison units separately. A candidate is a choice-keyed selectable identifier with metrics and figure inputs. A comparison unit contains one identifier or a pair; the absence of a comparable pair does not disable an otherwise available choice. Adapter resolution is lazy (`module:object`). Only the statistics judgement registers an adapter; the generic body supplies empty candidate and comparison collections for the other judgements.

## From evidence bytes to an offline page

`run_view` reads each evidence input once, computes SHA-256 over those exact bytes, and parses the same bytes for the adapter. The page gets run-relative paths and digests rather than a reference to an external evidence service. `write_view` embeds candidates, comparison units, evidence and normalized display state as JSON in `index.html`, alongside a local controller and the Tabulator JavaScript, CSS and MIT licence. The page loads its assets by relative paths.

`ids_statistic_evidence` reads `event_set.json` and writes `statistic_evidence.json`. The artifact records each event class's positions under the plotting-position and tie-rule registries and pair coefficients and sample counts under the correlation registry. Undefined coefficients are null. `ids_statistics` reads both artifacts: `statistic_evidence.json` is the decision evidence; `event_set.json` supplies raw values for the figures and is not listed or hashed in the fragment.

The statistics adapter offers one candidate per statistic per event class and one comparison unit per pair row, keyed to its class so identical statistic names in two classes cannot mix figures. It writes SVG variants for the plotting-position conventions, using Cunnane initially when available. A class with one statistic can still offer that choice without showing a pair.

The dependence row alone declares a display input. Preparation records the outcome under `procedure_outcome` in `run_start.json`; the Snakefile supplies the outcome to the row and appends the prepared selection path only for `called`. That selection is display context, not scientific evidence for the page or a member of the fragment's evidence header.

| Outcome | What the callable renderer and controller show |
| --- | --- |
| `interactive` | No procedure result is shown. An older run-start record without the field is treated this way. |
| `elected-not-called` | No procedure result exists yet. |
| `called` | Compare the procedure's recorded evidence digests with the page's evidence. With matching evidence, mark the corresponding choice key and identifier when present; otherwise report that the result was made on other evidence and do not mark a choice. |

## What is emitted and what is persisted?

The controller generates copyable TOML for a selected choice, not an applied decision. Its header names the judgement, the interactive writer and the evidence path/digest pairs. Its body carries the entry type, selected identifiers, the choice-key fields and optional justification. It neither edits the prepared selection nor updates the main configuration; those remain the responsibility of the designated writer and loader.

The workflow declares eight `ids_*` view directories, each with `index.html` as its report entrypoint. Only `ids_statistics` has a registered rendering body. The other seven fall through to the stub: when a row runs, it writes an empty index and records `stub` as its implementation. For example, pooling's graph row currently reads only `licence.json` although its judgement names both licence records, and thresholds and exclusion have no graph evidence reads. A report attachment alone does not establish that a view rendered.

## Apply a fragment

Save the emitted text as a TOML file and run `multidriver-swg select apply FRAGMENT RUN_DIR`. Apply requires exactly the judgement's evidence records, recomputes their digests under the run directory, and rejects a mismatch before staging writes. It resolves paths from `run_start.json` and the main configuration, then verifies that each chosen identifier belongs to its own choice key. Neither the figure-only inputs nor the prepared selection used for procedure display belong in the fragment's evidence header.

Apply validates staged writes before committing. Selection-target judgements update their addressed entries in the selection document. Threshold and exclusion edits can stage both a note in the selection document and a main-configuration edit. The selection file is renamed first: if the configuration rename fails, the command reports incomplete application but cannot roll back the committed note. Reapplying an unchanged configuration choice with a new note updates the note without rewriting the configuration.

The separate `selection_summary.html` report reads the choices currently in force and shows a justification only when its recorded choice matches the canonical value at that address. A note left by a failed configuration rename therefore does not explain a different value.

## Related pages

- [Dependence diagnostics](../concepts/dependence-diagnostics.md)
- [Model selection](../configuration/model-selection.md)
- [Run lifecycle](run-lifecycle.md)
- [Verification map](../testing/verification-map.md)
- [Release verification](../operations/release-verification.md)
