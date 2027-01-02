---
type: configuration
title: Model selection, frequency choices, and pooling rulings
description: The versioned modelling-choice TOML contract, from marginal and joint selections to frequency choices, pooling rulings, stamps, and workflow stops.
tags: [configuration, selection, marginals, dependence, provenance]
verified:
  - by: openwiki/0.9.0
    at: 2027-01-02T06:14:06.660Z
sources:
  - id: openwiki-source-39ccdd774090cab494a239ef
    resource: repo://src/multidriver_swg/combined_event_identification/pairing.py
  - id: openwiki-source-311eb5e8577b5019287e5d89
    resource: repo://src/multidriver_swg/dependence_modelling/selection_procedure.py
  - id: openwiki-source-537855d51c8182373b454e4d
    resource: repo://src/multidriver_swg/event_frequency_assessment/checkpoint.py
  - id: openwiki-source-8b776fe3b5f0e43128b53341
    resource: repo://src/multidriver_swg/interactive_decision_support/apply.py
  - id: openwiki-source-a88c847960ca511076de24d3
    resource: repo://src/multidriver_swg/marginal_distribution_fitting/acceptance.py
  - id: openwiki-source-62154a2ba3ebe2a0e0084cb7
    resource: repo://src/multidriver_swg/marginal_distribution_fitting/chain_maps.py
  - id: openwiki-source-fc6372b3c2905a5d03013e30
    resource: repo://src/multidriver_swg/observed_record_assembly/pooling_licence.py
  - id: openwiki-source-7030645839129425893ea6ad
    resource: repo://src/multidriver_swg/run_configuration/main_configuration.py
  - id: openwiki-source-9fe9d3061e612c252889a866
    resource: repo://src/multidriver_swg/run_configuration/seed_propagation.py
  - id: openwiki-source-643c9664231d31231875d321
    resource: repo://src/multidriver_swg/run_configuration/selection_artifact.py
  - id: openwiki-source-c7dd7424a5e091be0ce95938
    resource: repo://src/multidriver_swg/workflow/design_graph.py
  - id: openwiki-source-b27a2f93c215033e37aa355a
    resource: repo://src/multidriver_swg/workflow/graph.py
  - id: openwiki-source-f0ef694cda92c207cdb31d2a
    resource: repo://src/multidriver_swg/workflow/pre_run.py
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

# Model selection, frequency choices, and pooling rulings

## A recorded choice, not a fitted model

`run_configuration/selection_artifact.py` validates recorded choices; it does not fit distributions, write the document, or implement the interactive emission surface. Passing validation does not establish scientific validity or consumer adoption.

`load_selection(path)` reads the explicit TOML file named by `{project}.selection`. The current `modelled-selection:4` allows only `rule`, `pooling`, `selection`, `dependence`, `stamp`, `copula_input`, `frequency`, `lag_supports`, `statistics`, and `justifications`. Older `:3` and `:2` documents are accepted only without marginal or dependence selection; `:2` permits only the first five keys and uses four-key seed origins. Rewrite marginal choices under `:4`, and reselect old joint entries rather than inferring settings from their structures and families. `:1` is refused.

## Marginal identifiers: four axes

Every `selection` entry is a string in this order:

```text
event_class.statistic.distribution_family.transformation_chain
```

`FitIdentifier` has exactly those four fields. The first three are non-empty `[A-Za-z0-9_-]+` segments, and the event class must be `rain`, `surge`, or `combined`, with no aliases. The last field is one or more step names using the same charset, joined by `+`. Internally it is an ordered tuple: `('identity',)` represents no transformation. Programmatic construction refuses a bare string or list as the chain, empty chains, and immediately repeated steps. Non-adjacent recurrence is not the same refusal.

For example, `combined.rainfall_depth.gamma.identity` is a syntactic identifier, not a recommendation or proof of a valid fitted gamma model. Order matters: two distinct transformation orderings remain distinct identifiers. `selection` must be a non-empty array of strings, and duplicate parsed identifiers are rejected rather than merged; document order is preserved.

Goodness-of-fit scores and fitted parameters are not identifier axes. This avoids renaming a curated model choice whenever it is re-fitted. There are important limits:

- Legal segments can still smuggle metric-like text such as `gamma_ks003`; a charset cannot establish semantic discipline.
- Two fits differing only by a transformation's fitted parameter have the same identifier. Hazard scenario and estimation method are also not axes, so such alternatives cannot both be recorded under one spelling.
- Apart from event class, the parser does not enumerate statistics, distribution families, or transformations. A well-formed name need not denote a supported model.

## Joint-model selection is separate

A dependence entry is not a marginal identifier. A `selection` without `dependence` is valid; dependence requires selection. When present, `dependence` is a non-empty array with at most one entry per event class. Each entry has exactly:

| Field | Contract |
| --- | --- |
| `event_class` | `rain`, `surge`, or `combined` |
| `marginals` | Ordered array of at least two distinct selected fit-identifier strings |
| `fit_setting` | One table of vine-library selection controls |

The artifact checks that every marginal reference exists in `selection` and belongs to the entry's event class. It constructs `DependenceSelection` values from parsed identifiers and rejects duplicate marginal references.

`FitSetting` requires `selection_criterion` (`loglik`, `aic`, `bic`), `parametric_method` (`mle`, `itau`), `tree_criterion` (`tau`, `hoeffd`, `rho`, `mcor`), and boolean `select_trunc_lvl`. Optional `conditioning_set` is an ordered array of distinct statistic names; a nonempty set requires `select_trunc_lvl = false`. The library selects the structure and pair families; neither is recorded as a selection field. Fitted parameters are refused too. The parser does not check full coverage of selected marginals/classes or scientific admissibility for the data. Alternative settings for one class cannot coexist in one selection.

In `:4`, a marginal selection also requires `[copula_input]`; the table is refused without marginal selection. Set `copula_input_values` to `fitted-marginal` or `rank` (no default route). The positive `m_out_bound_per_n` defaults to `0.5`; `m_out_bound(n)` divides it by the positive integer sample size.

Run preparation refuses `rank` when the run selects the pre-refactor side of the copula-input pair, which offers only `fitted-marginal`. A document can therefore be structurally valid yet incompatible with the run's side selection.

## Frequency choices and pooling rulings

`[frequency.<statistic>.<duration>]` records a required `family` and an optional `method` (`annual-maxima` or `peaks-over-threshold`). The statistic, duration and family use the name-segment grammar. Use a nested table, not a quoted flat dotted key. `frequency_selection(statistic, duration)` returns the frozen choice or `None`; `holds_frequency` does not imply marginal readiness.

The [frequency fit checkpoint](../concepts/event-frequency-assessment.md) checks every fitted statistic when the initial targets include `event_frequency_labelling`. Otherwise it checks only fitted statistics that the configured rain or surge selection methods read. Both the targets and event definitions come from `run_start.json`. A choice must match the fitted family. It may omit `method` when exactly one method was fitted; otherwise name a fitted method. Missing or mismatched choices are reported as `<statistic>.<duration>` and stop dependent computations. This is a separate gate from marginal and joint readiness, though readiness affects which targets the reader sees.

`[pooling.<statistic>]` records a decision and its writer, plus optional justification. It carries no fit or test statistic. The assembly licence names required entries with a prefix and a pooling key separated by a dot; the checkpoint looks up the key after the dot. Only `pool` releases a required entry. A missing ruling, `do-not-pool`, a frequency choice, or a marginal fit does not release it. Unreleased entries prune downstream targets without dropping attribution or the closing record. A cut can retain a report row at stage `none` if none of its direct or transitive producers is cut. The pooling view can therefore still show the licence evidence at a pooling stop; the frequency view can similarly show the fits at a frequency stop.

`[judgement] review = true` adds evidence checkpoints and requires a selection file at preparation. For a reached interactive judgement, each needed address of a choice already in force must have a matching evidence record under `stamp.inputs`. The check compares the current evidence files' digests, not the presence of a note. A missing or stale confirmation cuts the judgement's consumers and their descendants but exempts its own evidence producers. Review skips automatically elected judgements and judgements with no targeted consumer or needed address. The pooling and frequency checkpoint readers still enforce their own choice requirements.

## Lag support requests

Optional `[[lag_supports]]` entries name a `key`, `class`, and `statistic`, plus an optional `fit_identifier`. A scalar string key and a one-element array key are distinct; duplicates of the same typed key are refused. A requested fit must name the entry's own class and statistic. The parser does not check that the sample or fit exists. Marginal acceptance resolves the request against the event set and candidate record and writes `lag_supports.json`, with a fit only when requested and representable in the consumer's distribution form.

## Provenance stamp

`stamp` contains exactly three tables: `inputs`, `seeds`, and `identities`.

- `inputs` must be a table; it may be empty and its application-specific contents are not interpreted here.
- `seeds` may be empty. If populated it holds seed-origin objects, not integers: `:4` and `:3` require all five keys including `extensions`, while `:2` takes the older four-key form.
- `identities` must be non-empty if marginal fits or frequency choices are present; a rulings-only document can leave it empty. Each identity holds `system`, `implementation`, `code_version`, and `package_versions`. The system text must match its key; package version values must be non-empty text, but the table can be empty.

The constructor checks types but not emptiness of the three identity text fields, Git versions, or exercised-system completeness.

Before `capture()`, nested TOML input tables and arrays become read-only proxies and tuples. Parsed seed origins and identities are exposed through read-only mappings; later edits to the source document cannot rewrite the validated TOML values.

## Selection controls the target set

`prepare_run()` first resolves estate paths and checks whether the selection path is a file. Inspection errors become `PreRunError`, not an invented absent selection. The selection reader distinguishes three readiness stages; the initial graph includes only rows whose stage and producer dependencies are reached.

| Artifact state | Run-start selection field | Judgement |
| --- | --- | --- |
| Missing file | `null` | `kept-absent` |
| Valid rulings-only or frequency-only file | Absolute path | `kept-absent` |
| Marginal selection without joint fit setting | Absolute path | `marginals-selected` |
| Complete selection | Absolute path | `present` |

Marginal readiness allows marginal acceptance and dependence diagnostics once their input producers are admitted. Occurrence counts need no marginal choice of their own; they can run once the observed record and event set are admitted. Occurrence candidate supply needs the joint model and complete selection or successful delegation. Complete readiness admits the configured run's rows by the same dependency rule. Attribution and the final record remain in all initial lists. Checkpoints may cut the list further.

The run's graph also depends on the configured design. Without a design table, normal preparation leaves all three design rows out of the initial targets; the design-less graph's sampler definition has no artifact inputs. With a configured design, the sampler reads the union of artifacts required by its targets. This can make the sampler ineligible even though it has no selection stage of its own: an occurrence record needs the occurrence-count producer, and a copula file needs the complete-stage dependence-modelling producer. Design synthesis waits for the sampler's ledgers; if a target reads the observed donor index it also reads that index, the observed record, observed tide and event set. Publication waits for the five preceding branch artifacts and the target read union.

Readiness schedules the rule; it does not accept any fit. The registered `marginal_acceptance` body reads the recorded selection, candidate fit record, and event set. For each class named by the selection it requires exactly one passing fit per modelled statistic, matching class and statistic components rather than substrings. A passing fit needs a calibrated p-value at or above the candidate record's lower threshold and `m_out` within the selection's bound. Coverage, fit and lag-support refusals are collected before writing `accepted_marginals.json`, `copula_input.json`, `lag_supports.json`, or the derived `modelled_statistics.json` class-to-statistics table. The rule does not refit or substitute candidates.

The default `interactive` route preserves the person's choices. `judgement.automatic_selection = "lowest-bic-calibrated"` chooses only the joint fit setting, not the marginals. It refuses readiness `none`; with marginal readiness but no diagnostic file yet, it leaves the document unchanged so diagnostics can be produced. On subsequent preparation it requires diagnostics for every selected class, reads accepted marginals and copula input, ranks settings by finite BIC and chooses the first whose recomputed calibration passes. It replaces the document with the completed selection and updated stamp, then targets the configured run's full graph with judgement `delegated`. An already complete selection is left unchanged.

The registered [dependence diagnostics](../concepts/dependence-diagnostics.md) body reads accepted marginals and copula input and writes the configured grid's evidence for modelled classes. Without validation settings or with a zero-byte upstream input it writes an empty record; a class with only one modelled statistic contributes no joint-model record. Automatic delegation refuses an existing file that is not valid JSON or lacks a nonempty class mapping. The empty-mapping error still describes the body as unregistered; the current body is registered.

`run_start.json` (`run-start:4`) carries configuration path, targets, nullable selection path and one of four judgement states, plus the compute-system tables, seed, side selection and mixed-version switch. The optional `procedure_outcome` and `known_issues` default to empty; omitted `review` and `stub_graph` flags default to false. Shape checks alone do not establish path existence, graph membership or selection/judgement consistency.

The `dependence` procedure outcome describes what preparation did, not what the selection contains:

| Outcome | Meaning | Possible judgement |
| --- | --- | --- |
| `interactive` | No automatic procedure elected | `kept-absent`, `marginals-selected`, `present` |
| `elected-not-called` | Procedure elected, but diagnostics are absent or the selection is already complete | `marginals-selected`, `present` |
| `called` | Procedure ran and wrote its result | `delegated` |

The `ids_dependence` row uses the outcome as a display input; absent outcomes mean `interactive`. Only `called` adds the prepared selection as a file input. A complete person-supplied document therefore does not by itself select procedure-result display.

## Apply a decision and see the choices in force

`statistics` maps a class (`rain`, `surge`, or `combined`) to a nonempty ordered list of distinct statistic identifiers. Like justifications, statistic choices do not by themselves create marginal or complete readiness. `justifications` entries store `writer`, `text`, and the canonical `choice` at the decision address.

`multidriver-swg select apply FRAGMENT RUN_DIR` checks the fragment's evidence digests against the named run and validates the selected identifiers against the candidate domain for its choice key. It stages and validates edits before committing. Threshold and exclusion changes go into the flat configuration or the run definition pointed to by a layered entry. The selection document stores the evidence confirmation and any note. The command renames the selection file first, then the configuration if the value changes. If the second rename fails, the first is not rolled back. A note-only change for the value already in force does not rewrite the configuration.

The `Selections` report shows choices in force. For justifications it displays a note only when the stored canonical choice matches the active value, so a failed configuration rename cannot attach the new note to the old value. Pooling rulings carry their own author and optional note. See [Decision views](../workflows/decision-views.md).

## Errors and repair boundaries

Catch `SelectionArtifactError` for selection-document refusals. `load_selection()` adds the path and preserves subclasses `UnsupportedSelectionVersionError` and `UnstampedSelectionError`; malformed dependence uses the root error. Unreadable paths raise the underlying OS error. Repair the recorded choice or emitter rather than substituting a default model.

## Related pages

- [System boundaries](../architecture/system-boundaries.md)
- [Provenance and randomness](../concepts/provenance-and-randomness.md)
- [Dependence diagnostics](../concepts/dependence-diagnostics.md)
- [Marginal distribution fitting](../concepts/marginal-distribution-fitting.md)
- [Estate paths and revision gates](estate-and-revision.md)
- [Run lifecycle](../workflows/run-lifecycle.md)
