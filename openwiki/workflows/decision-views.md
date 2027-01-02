---
type: workflow
title: Decision evidence, offline views, and applying selections
description: Follow eight decision views from workflow evidence to offline comparisons, checkpoint availability, and persistent selection or configuration changes.
tags: [decision-support, evidence, reporting, selection]
verified:
  - by: openwiki/0.9.0
    at: 2027-01-02T06:14:06.660Z
sources:
  - id: openwiki-source-771d8899838a4b811bf33c63
    resource: repo://src/multidriver_swg/interactive_decision_support/adapters/statistics.py
  - id: openwiki-source-8b776fe3b5f0e43128b53341
    resource: repo://src/multidriver_swg/interactive_decision_support/apply.py
  - id: openwiki-source-d66c405a8c3f1f4b62b591dd
    resource: repo://src/multidriver_swg/interactive_decision_support/figures/frequency.py
  - id: openwiki-source-51e3b254f50a660675b87b26
    resource: repo://src/multidriver_swg/interactive_decision_support/figures/marginal.py
  - id: openwiki-source-34c8abbd455f8f934070f313
    resource: repo://src/multidriver_swg/interactive_decision_support/figures/source_scatter.py
  - id: openwiki-source-2d5529e937612d5bf0fc92a5
    resource: repo://src/multidriver_swg/interactive_decision_support/figures/statistic_pair.py
  - id: openwiki-source-08eed44764d23511473e5569
    resource: repo://src/multidriver_swg/interactive_decision_support/figures/threshold_sweep.py
  - id: openwiki-source-798780e2e0fafb6d67a3c4ff
    resource: repo://src/multidriver_swg/interactive_decision_support/figures/vine_gof.py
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
  - id: openwiki-source-685829dfcc70e72379d29f44
    resource: repo://src/multidriver_swg/workflow/ruling_stop.py
  - id: openwiki-source-e6732b5e2c894519d2f82693
    resource: repo://src/multidriver_swg/workflow/run_start.py
  - id: openwiki-source-0456890892b7dbb86ee83807
    resource: repo://src/multidriver_swg/workflow/selection_summary.py
  - id: openwiki-source-1d27f6195bd3e6ecb6f6a9b5
    resource: repo://src/multidriver_swg/workflow/Snakefile
generated: { by: "omp", at: "2027-01-02T06:14:06.660Z" }
---

# Decision evidence, offline views, and applying selections

## Which judgement uses which evidence?

`interactive_decision_support.judgements.JUDGEMENTS` owns the closed mapping from judgement to evidence, choice key, destination, writer and loader. It does not own the scientific calculation or write decisions. The designated main-configuration and selection-document targets are distinct from what the generic page emits.

| Judgement | Evidence named by the judgement | Choice key and destination | Figure |
| --- | --- | --- | --- |
| Thresholds | `threshold_sweep.json` | Variable → threshold field in main configuration | Events per year by source, with the candidate threshold marked |
| Pooling | `licence.json`, `licence_pairs.json` | Statistic → selection `pooling` ruling | Radar versus gridded rain rates, by hour and by event |
| Exclusion | `event_set.json` | Run → main-configuration exclusions table | Missing fraction by event and variable; the inline list view marks chosen events |
| Statistics | `statistic_evidence.json` | Event class → selection statistic set | Paired values and plotting-position variants; raw values come from the figure-only `event_set.json` |
| Marginals | `candidate_marginals.json`, `event_set.json` | Event class and statistic → selection fit identifier | Fit diagnostics against transformed event observations |
| Lag supports | `candidate_marginals.json`, `event_set.json` | Event class and lag statistic → selection lag-support request | Fit diagnostics for lag observations |
| Dependence | `dependence_diagnostics.json` | Event class → selection dependence setting | Observed pseudo-observations over the published simulated sample, pair by pair for one setting |
| Frequency | `exceedance_fits.json` | Statistic and duration → selection frequency setting | Fitted density, quantile plot and published return levels |

All eight judgements register an adapter and figure renderer, both resolved lazily (`module:object`). An adapter supplies choice-keyed candidates separately from figure comparison units. Statistics uses pair units within an event class; the other views compare single-candidate units. A statistic with no comparable pair remains selectable. The controller keeps comparison state separate from the selection emitted in a fragment. Statistics and exclusion accept composite choices; exclusion also exposes a typed missing-percent input and a preview of the selected event list.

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

Separate from the procedure result, the view lists the choices in force from the run's configuration and selection. It shows the recorded writer when available and marks a choice as confirmed on the evidence shown only when its recorded evidence matches the page evidence.

## What is emitted and what is persisted?

The controller generates copyable TOML for a selected choice, not an applied decision. Its header names the judgement, the interactive writer and the evidence path/digest pairs. Its body carries the entry type, selected identifiers, the choice-key fields and optional justification. It neither edits the prepared selection nor updates the main configuration; those remain the responsibility of the designated writer and loader.

## Which views are available at a checkpoint?

All eight judgement view rows use the shared `view` body and publish a report directory with `index.html` when reached. The threshold sweep reads pre-selection data; the pooling view reads both outputs of the licence checkpoint, and the frequency view reads the fit checkpoint's output. When targeted, the threshold and pooling pages can be present at a licence stop, and the frequency page can be present at a fit stop. A checkpoint stop can retain a report row in its cut only if the row needs no selection stage and none of its transitive producers were cut. Views that depend on the combined event set or later evidence cannot be built at those stops.

With human review enabled, the last producer of a judgement's evidence is also a checkpoint. For a relevant interactive judgement, the review checks the evidence stamps at all needed choice addresses against the artifacts just built. If any confirmation is missing or stale, it cuts the judgement's consumers and their downstream work, not the producers of the judgement's evidence. The report-row exception does not reinstate rows explicitly cut by review.

## Apply a fragment

Save the emitted text as a TOML file and run `multidriver-swg select apply FRAGMENT RUN_DIR`. Apply requires exactly the judgement's evidence records, recomputes their digests under the run directory, and rejects a mismatch before staging writes. It resolves paths from `run_start.json` and the main configuration, then verifies that each chosen identifier belongs to its own choice key. Neither the figure-only inputs nor the prepared selection used for procedure display belong in the fragment's evidence header.

Apply validates staged writes before committing. Selection-target judgements update their addressed entries in the selection document. Thresholds and exclusions edit the event-definition table in a standalone configuration, or in the referenced run definition for a run-entry configuration. If the selection document exists, apply also records the evidence there, even when the configured value is unchanged. An application with no justification clears an old note at that address; a fragment with a justification requires a selection document. When both files change, the selection file is renamed first: a failure to rename the configuration or run definition reports incomplete application and does not roll back the committed selection write.

The separate `selection_summary.html` report reads the choices currently in force and shows a justification only when its recorded choice matches the canonical value at that address. A note left by a failed configuration rename therefore does not explain a different value.

## Related pages

- [Dependence diagnostics](../concepts/dependence-diagnostics.md)
- [Model selection](../configuration/model-selection.md)
- [Run lifecycle](run-lifecycle.md)
- [Verification map](../testing/verification-map.md)
- [Release verification](../operations/release-verification.md)
