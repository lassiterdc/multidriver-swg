---
type: configuration
title: Model selection, frequency choices, and pooling rulings
description: The versioned modelling-choice TOML contract, from marginal and joint selections to frequency choices, pooling rulings, stamps, and workflow stops.
tags: [configuration, selection, marginals, dependence, provenance]
verified:
  - by: openwiki/0.9.0
    at: 2026-12-02T17:03:26.765Z
sources:
  - id: openwiki-source-9fe9d3061e612c252889a866
    resource: repo://src/multidriver_swg/run_configuration/seed_propagation.py
  - id: openwiki-source-643c9664231d31231875d321
    resource: repo://src/multidriver_swg/run_configuration/selection_artifact.py
  - id: openwiki-source-b27a2f93c215033e37aa355a
    resource: repo://src/multidriver_swg/workflow/graph.py
  - id: openwiki-source-f0ef694cda92c207cdb31d2a
    resource: repo://src/multidriver_swg/workflow/pre_run.py
  - id: openwiki-source-685829dfcc70e72379d29f44
    resource: repo://src/multidriver_swg/workflow/ruling_stop.py
  - id: openwiki-source-e6732b5e2c894519d2f82693
    resource: repo://src/multidriver_swg/workflow/run_start.py
generated: { by: "omp", at: "2026-12-02T17:03:26.765Z" }
---

# Model selection, frequency choices, and pooling rulings

## A recorded choice, not a fitted model

`run_configuration/selection_artifact.py` validates recorded choices; it does not fit distributions, write the document, or implement the interactive emission surface. Passing validation does not establish scientific validity or consumer adoption.

`load_selection(path)` reads the explicit TOML file named by `{project}.selection`. The current `modelled-selection:3` allows only `rule`, `pooling`, `selection`, `dependence`, `stamp`, `copula_input`, and `frequency`. `:2` is read only without marginal selection, permits only the first five keys, and uses four-key seed origins. A `:2` marginal selection must be rewritten with the current copula input route; `:1` is refused.

## Marginal identifiers: four axes

Every `selection` entry is a string in this order:

```text
event_class.statistic.distribution_family.transformation_chain
```

`FitIdentifier` has exactly those four fields. The first three are non-empty `[A-Za-z0-9_-]+` segments. The last is one or more step names using the same charset, joined by `+`. Internally it is an ordered tuple: `('identity',)` represents no transformation. Programmatic construction refuses a bare string or list as the chain, empty chains, and immediately repeated steps. Non-adjacent recurrence is not the same refusal.

For example, `compound.rainfall_depth.gamma.identity` is a syntactic identifier, not a recommendation or proof of a valid fitted gamma model. Order matters: two distinct transformation orderings remain distinct identifiers. `selection` must be a non-empty array of strings, and duplicate parsed identifiers are rejected rather than merged; document order is preserved.

Goodness-of-fit scores and fitted parameters are not identifier axes. This avoids renaming a curated model choice whenever it is re-fitted. There are important limits:

- Legal segments can still smuggle metric-like text such as `gamma_ks003`; a charset cannot establish semantic discipline.
- Two fits differing only by a transformation's fitted parameter have the same identifier. Hazard scenario and estimation method are also not axes, so such alternatives cannot both be recorded under one spelling.
- The parser has no enumerated vocabulary of valid event classes, statistics, distribution families, or transformations. A well-formed name need not denote a supported model.

## Joint-model selection is separate

A dependence entry is not a marginal identifier. `selection` and `dependence` must be present together or both omitted. When present, `dependence` is a non-empty array with at most one entry per event class. Each entry has exactly:

| Field | Contract |
| --- | --- |
| `event_class` | One legal name segment |
| `marginals` | Ordered array of at least two distinct selected fit-identifier strings |
| `structure` | One legal name segment describing the structure convention |
| `copula_families` | Ordered family names, exactly `d(d-1)/2` for `d` marginals |

The artifact checks that every marginal reference exists in `selection` and belongs to the entry's event class. It constructs `DependenceSelection` values from those parsed identifiers. Repeated marginal references fail; repeated copula family names are allowed and are the way to express a uniform family at every edge. A single family is not shorthand for all edges.

The edge-count check is structural, not a vine implementation. Which edge a family position denotes depends on the structure convention shared by emitter and consumer; the validator does not enumerate structures or establish that convention. Additional fields such as fitted copula parameters are refused. It also does not require every selected marginal/event class to be used by a dependence entry: references must be sound, but coverage is not exhaustively checked. Multiple alternative structures for one event class cannot be represented in one artifact.

In `:3`, a marginal selection also requires `[copula_input]`; the table is refused without marginal selection. Set `copula_input_values` to `fitted-marginal` or `rank` (no default route). The positive `m_out_bound_per_n` defaults to `0.5`; `m_out_bound(n)` divides it by the positive integer sample size.

## Frequency choices and pooling rulings

`[frequency.<statistic>.<duration>]` records a required `family` and an optional `method` (`annual-maxima` or `peaks-over-threshold`). The statistic, duration and family use the name-segment grammar. Use a nested table, not a quoted flat dotted key. `frequency_selection(statistic, duration)` returns the frozen choice or `None`; `holds_frequency` does not imply `holds_selection`.

`[pooling.<statistic>]` records a decision and its writer, plus optional justification. It carries no fit or test statistic. Checkpoint requirements can name `event_class.statistic`, but the reader matches the statistic alone. A frequency choice or marginal fit does not meet a missing ruling. An unmet ruling prunes downstream targets, leaving the checkpoint, attribution, and closing record.

## Provenance stamp

`stamp` contains exactly three tables: `inputs`, `seeds`, and `identities`.

- `inputs` must be a table; it may be empty and its application-specific contents are not interpreted here.
- `seeds` may be empty. If populated it holds seed-origin objects, not integers: `:3` requires all five keys including `extensions`, while `:2` takes the older four-key form.
- `identities` must be non-empty if marginal fits or frequency choices are present; a rulings-only document can leave it empty. Each identity holds `system`, `implementation`, `code_version`, and `package_versions`. The system text must match its key; package version values must be non-empty text, but the table can be empty.

The constructor checks types but not emptiness of the three identity text fields, Git versions, or exercised-system completeness.

Before `capture()`, nested TOML input tables and arrays become read-only proxies and tuples. Parsed seed origins and identities are exposed through read-only mappings; later edits to the source document cannot rewrite the validated TOML values.

## Selection controls the target set

`prepare_run()` first resolves estate paths and checks whether the selection path is a file. Inspection errors become `PreRunError`, not an invented absent selection. If the configuration names `judgement.automatic_selection`, preparation refuses it: no automatic-selection procedure is provided today.

| Artifact state | Run-start selection field | Initial targets |
| --- | --- | --- |
| Missing file | `null` | Shortened, `kept-absent` |
| Valid rulings-only or frequency-only file | Absolute path | Shortened, `kept-absent` |
| Valid file holding marginal selection | Absolute path | All declared outputs plus final record, `present` |

The shortened list excludes selection-reading rules and their transitive consumers, including the combined event set and downstream marginal fitting. It retains the pre-selection stages through `event_frequency_fit`, attribution and the final record. Checkpoints may then cut the list further.

`run_start.json` (`run-start:4`) carries configuration path, targets, nullable selection path and judgement, plus the compute-system tables, seed, side selection and mixed-version switch. The schema also admits `delegated` although preparation refuses it. Path and target shape checks alone do not establish existence, graph membership or selection/judgement consistency.

## Errors and repair boundaries

Catch `SelectionArtifactError` for selection-document refusals. `load_selection()` adds the path and preserves subclasses including `UnsupportedSelectionVersionError`, `UnstampedSelectionError` and `UndescribedDependenceError`; unreadable paths raise the underlying OS error. Repair the recorded choice or emitter rather than substituting a default model.

## Related pages

- [System boundaries](../architecture/system-boundaries.md)
- [Provenance and randomness](../concepts/provenance-and-randomness.md)
- [Estate paths and revision gates](estate-and-revision.md)
- [Run lifecycle](../workflows/run-lifecycle.md)
