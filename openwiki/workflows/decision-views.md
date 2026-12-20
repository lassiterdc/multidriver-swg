---
type: workflow
title: Decision evidence and offline report views
description: Maps modelling judgements to their evidence and choice keys, and distinguishes the callable offline renderer from the workflow's empty decision-view outputs.
tags: [decision-support, evidence, reporting, selection]
verified:
  - by: openwiki/0.9.0
    at: 2026-12-20T05:24:00.409Z
sources:
  - id: openwiki-source-7115e31ca7cbbb17b17e68ad
    resource: repo://src/multidriver_swg/interactive_decision_support/judgements.py
  - id: openwiki-source-533c43261d73b8d8dc2d2e08
    resource: repo://src/multidriver_swg/interactive_decision_support/static/controller.js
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
  - id: openwiki-source-1d27f6195bd3e6ecb6f6a9b5
    resource: repo://src/multidriver_swg/workflow/Snakefile
  - id: openwiki-source-de9274ba9e42deec3d3631b9
    resource: repo://src/multidriver_swg/workflow/stubs.py
generated: { by: "omp", at: "2026-12-20T05:24:00.409Z" }
---

# Decision evidence and offline report views

## Which judgement uses which evidence?

`interactive_decision_support.judgements.JUDGEMENTS` owns the closed mapping from judgement to evidence, choice key, destination, writer and loader. It does not own the scientific calculation or write decisions. The designated main-configuration and selection-document targets are distinct from what the generic page emits.

| Judgement | Evidence named by the judgement | Choice key and destination |
| --- | --- | --- |
| Thresholds | `threshold_sweep.json` | Variable → threshold field in main configuration |
| Pooling | `licence.json`, `licence_pairs.json` | Statistic → selection `pooling` ruling |
| Exclusion | Missing-data measure | Run → main-configuration exclusions table |
| Statistics | `statistic_evidence.json` | Event class → selection statistic set |
| Marginals | `candidate_marginals.json`, `event_set.json` | Event class and statistic → selection fit identifier |
| Lag supports | `candidate_marginals.json`, `event_set.json` | Event class and lag statistic → selection lag-support request |
| Dependence | `dependence_diagnostics.json` | Event class → selection dependence setting |
| Frequency | `exceedance_fits.json` | Statistic and duration → selection frequency setting |

A row adapter supplies candidates and comparison units separately. A candidate is a choice-keyed selectable identifier with metrics and figure inputs. A comparison unit contains one identifier or a pair; the absence of a comparable pair does not disable an otherwise available choice. Adapter resolution is lazy (`module:object`). None of the eight judgement records currently registers an adapter; calling the generic body for them yields no candidates or comparison units.

## From evidence bytes to an offline page

`run_view` reads each evidence input once, computes SHA-256 over those exact bytes, and parses the same bytes for the adapter. The page gets run-relative paths and digests rather than a reference to an external evidence service. `write_view` embeds candidates, comparison units, evidence and normalized display state as JSON in `index.html`, alongside a local controller and the Tabulator JavaScript, CSS and MIT licence. The page loads its assets by relative paths.

The dependence row alone declares a display input. Preparation records the outcome under `procedure_outcome` in `run_start.json`; the Snakefile supplies the outcome to the row and appends the prepared selection path only for `called`. That selection is display context, not scientific evidence for the page or a member of the fragment's evidence header.

| Outcome | What the callable renderer and controller show |
| --- | --- |
| `interactive` | No procedure result is shown. An older run-start record without the field is treated this way. |
| `elected-not-called` | No procedure result exists yet. |
| `called` | Compare the procedure's recorded evidence digests with the page's evidence. With matching evidence, mark the corresponding choice key and identifier when present; otherwise report that the result was made on other evidence and do not mark a choice. |

## What is emitted and what is persisted?

The controller generates copyable TOML for a selected choice, not an applied decision. Its header names the judgement, the interactive writer and the evidence path/digest pairs. Its body carries the entry type, selected identifiers, the choice-key fields and optional justification. It neither edits the prepared selection nor updates the main configuration; those remain the responsibility of the designated writer and loader.

The Snakemake graph declares eight `ids_*` directory report items with `index.html`. Their reads are only the available subset of the judgement evidence: thresholds, exclusion and statistics read none; pooling reads only `licence.json`. Although the library defines `VIEW_BODY`, the workflow's `RULE_BODIES` does not register it for any of the eight rows. When an `ids_*` row runs, the fallback writes an empty `index.html`; report attachment is not evidence that it rendered a functioning view. The runner records the implementation as `stub`.

## Related pages

- [Dependence diagnostics](../concepts/dependence-diagnostics.md)
- [Model selection](../configuration/model-selection.md)
- [Run lifecycle](run-lifecycle.md)
- [Verification map](../testing/verification-map.md)
- [Release verification](../operations/release-verification.md)
