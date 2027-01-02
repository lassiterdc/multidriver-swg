---
type: configuration
title: Estate forms, project binding, and revision admission
description: Flat and layered TOML, pointer bases, machine and project ownership, and the checkout gates before launch and engine parsing.
tags: [configuration, estate, paths, reproducibility]
verified:
  - by: openwiki/0.9.0
    at: 2027-01-02T06:14:06.660Z
sources:
  - id: openwiki-source-b98a31da6c93ba1cdb628ccb
    resource: repo://docs/main-configuration.md
  - id: openwiki-source-9b81cc7255679ec1905ffd7e
    resource: repo://src/multidriver_swg/combined_event_identification/configuration.py
  - id: openwiki-source-311eb5e8577b5019287e5d89
    resource: repo://src/multidriver_swg/dependence_modelling/selection_procedure.py
  - id: openwiki-source-537855d51c8182373b454e4d
    resource: repo://src/multidriver_swg/event_frequency_assessment/checkpoint.py
  - id: openwiki-source-5ecb7f1965f3f4ae30c4ac49
    resource: repo://src/multidriver_swg/event_occurrence_modelling/count_routes.py
  - id: openwiki-source-8b776fe3b5f0e43128b53341
    resource: repo://src/multidriver_swg/interactive_decision_support/apply.py
  - id: openwiki-source-cbcf88ccd16d13117580636e
    resource: repo://src/multidriver_swg/monte_carlo_design_storms/design_source.py
  - id: openwiki-source-ea5a4dfd97624b9d4aee409b
    resource: repo://src/multidriver_swg/observed_record_assembly/rules.py
  - id: openwiki-source-7030645839129425893ea6ad
    resource: repo://src/multidriver_swg/run_configuration/main_configuration.py
  - id: openwiki-source-aad4c9e5762f6ebc3cfec001
    resource: repo://src/multidriver_swg/run_configuration/path_resolver.py
  - id: openwiki-source-3c8444a85a2033a86bf58062
    resource: repo://src/multidriver_swg/run_configuration/revision_gate.py
  - id: openwiki-source-60c33f0ac03652c4787f3080
    resource: repo://src/multidriver_swg/run_configuration/routes.py
  - id: openwiki-source-57635c94b7662644faa5b8e2
    resource: repo://src/multidriver_swg/timeseries_synthesis/admission.py
  - id: openwiki-source-6aa56301a05baa87e38a7e49
    resource: repo://src/multidriver_swg/timeseries_synthesis/design_storms.py
  - id: openwiki-source-641b427a161fe67856980999
    resource: repo://src/multidriver_swg/workflow/attempt.py
  - id: openwiki-source-2083a4949749e43cc2acee7c
    resource: repo://src/multidriver_swg/workflow/bodies/timeseries_synthesis.py
  - id: openwiki-source-4848d71ba0714fc9991173c8
    resource: repo://src/multidriver_swg/workflow/cli.py
  - id: openwiki-source-9239874f5ebb25aa0025708c
    resource: repo://src/multidriver_swg/workflow/exercised_set.py
  - id: openwiki-source-432e9e79a89827275cf0b537
    resource: repo://src/multidriver_swg/workflow/graph_start.py
  - id: openwiki-source-3303966fafffac5ffac9a0e7
    resource: repo://src/multidriver_swg/workflow/missing_computation.py
  - id: openwiki-source-dddaeeacffc9b17104ad6989
    resource: repo://src/multidriver_swg/workflow/modes.py
  - id: openwiki-source-f0ef694cda92c207cdb31d2a
    resource: repo://src/multidriver_swg/workflow/pre_run.py
  - id: openwiki-source-cbac3372e9a703b54177f859
    resource: repo://src/multidriver_swg/workflow/requests.py
  - id: openwiki-source-7e6fcbe79be386d124a4a73d
    resource: repo://src/multidriver_swg/workflow/rule_bodies.py
  - id: openwiki-source-bf0baac1e6499a4b9ba451d5
    resource: repo://src/multidriver_swg/workflow/run_graph.py
  - id: openwiki-source-e6732b5e2c894519d2f82693
    resource: repo://src/multidriver_swg/workflow/run_start.py
  - id: openwiki-source-1d27f6195bd3e6ecb6f6a9b5
    resource: repo://src/multidriver_swg/workflow/Snakefile
generated: { by: "omp", at: "2027-01-02T06:14:06.660Z" }
---

# Estate forms, project binding, and revision admission

## Ownership and resolution chain

Machine-specific configuration belongs to the external estate, not tracked toolkit defaults. The operator supplies a path to `MainConfiguration.load(path)`; the toolkit neither creates the configuration nor chooses its location. A per-machine/project configuration and a flat binding file such as `config/paths_{machine}.toml` are estate conventions. The loaders never discover a hostname or check it against a filename.

The normal resolution chain is:

1. Main configuration supplies `estate_root`, relative `bindings`, and `project`.
2. The caller composes `Path(estate_root) / bindings` and loads that TOML document.
3. For `project = "{domain}.{project}"`, the pre-run step resolves `{project}.run_output`, `{project}.project_directory`, and `{project}.selection` through the binding map.
4. `run_output` is the engine working/output directory; `project_directory` contains `toolkit_revision.toml`; `selection` names the model-selection file, which may not yet exist.

For a local launch, create the bound `run_output` directory before starting: preparation writes its rebuild list and `run_start.json` there without creating the parent. A cluster start creates the attempt directory tree during the claim, stages `run_start.json` with that attempt, and publishes it at the run-output root only after the engine job wins the run fence.

Here `{project}` in the three keys means the entire two-segment configuration value. Braced expressions are explanatory placeholders, not deployable path values. No actual machine paths are supplied by this page.

### Layered run entry

Instead of passing a flat file, pass a `run-entry:1` file under the project's `machines` directory. Its closed key set is `rule`, `estate`, `machine`, and `run`. The three pointers must be non-empty relative text:

| Pointer | Base directory | Target |
| --- | --- | --- |
| `estate` | The resolved entry's directory | Estate root |
| `machine` | Estate root | `machine:1` TOML |
| `run` | The resolved entry's directory | `run-definition:1` TOML |

The machine file owns `mode`, `[local]`, `[slurm]`, and `[bindings]`. The run definition owns `project`, `seed`, compute and judgement settings, pair selection, and version stacking. Both require their own exact `rule` and reject foreign or unknown keys instead of overriding one another. The loader composes these values into the same validated `main-configuration:1` object, using the resolved estate root and the machine pointer for `estate_root` and `bindings`.

Before revision lookup, the loader checks that the entry's project directory lies beneath the resolved estate root and corresponds to the run definition's `domain.project`. It also resolves the machine's `<domain>.<project>.project_directory` binding and requires it to resolve to that same directory. A layered entry cannot borrow another project's revision declaration by pointing either layer at it.

The entry remains the launch configuration and is the path recorded in `run_start.json`. When the decision UI applies a threshold or exclusion edit, it resolves the run-definition file through the entry's `run` pointer and validates the proposed replacement through the original entry. It does not write run values into the pointer file or machine file.

## Flat main configuration and shared validation

The flat file's exact version literal is `main-configuration:1`. Its closed top-level keys are `rule`, `estate_root`, `bindings`, `project`, `mode`, `seed`, `marginal_distribution_fitting`, `event_occurrence_modelling`, `pre_refactor_method`, `pre_refactor_pairs`, `judgement`, `local`, `slurm`, `version_stacking`, `dependence_modelling`, `timeseries_synthesis`, `event_frequency_assessment`, `combined_event_identification`, `generator_validation`, `reconciliation`, `observed_record_assembly`, and `monte_carlo_design_storms`. The loader refuses unknown keys rather than ignoring them.

Required scalars include the rule, an absolute estate root, a non-empty relative bindings path, a two-segment project, a mode, and an explicit non-negative integer `seed` (zero allowed; no default or booleans). Project segments use the logical-key grammar; `shared` is forbidden as the project segment. These checks establish syntax, not that the estate or project exists. Checking that `bindings` is relative does not establish canonical containment under the estate root.

| Mode | Required settings | Intended launch boundary |
| --- | --- | --- |
| `local` | `[local] cores` | Local engine workers |
| `batch_job` | `[slurm] partition`, `account`, `jobs`; `[slurm.default]` and `[slurm.engine]` resource requests | Engine in its own scheduler job; scheduler jobs per rule |
| `1_job_many_srun_tasks` | `[slurm] partition`, `account`; `[slurm.default]` request and `[slurm.allocation]` with `cpus`, `memory_mb`, `time_minutes`, `engine_cpus`, `engine_memory_mb` | Engine and rule steps share one allocation |

All limits are positive integers, not booleans. Any present `[slurm]` table requires `partition`, `account` and `[slurm.default]`, even in a local configuration. A resource request declares `cpus`, `memory_mb`, and `time_minutes`; `[slurm.rows.<row>]` can override individual fields. Preparation checks the requests against the graph and the capacity left after the engine's share in allocation mode. The parser does not establish scheduler account or partition existence or admissible wall time.

`[judgement]` accepts `automatic_selection` and `review`. Preparation checks the route registry: omission or `interactive` keeps the person-written selection; `lowest-bic-calibrated` can complete a marginal-only document once dependence diagnostics exist. With no marginal selection it refuses; with no diagnostic file yet it leaves the marginal-only run to produce diagnostics; with a complete document it leaves the selection unchanged. Unknown route names are refused. `review = true` requires a selection document at preparation, so checkpoint evidence can be checked against recorded confirmations. See [model selection](model-selection.md).

### Compute settings and pair selection

The loader **requires** `[marginal_distribution_fitting]`, including on a run that stops before fitting. Set `fit_metric_set` (`legacy-scales` or `real-space-likelihood`), `gof_pvalue_calibration` (`legacy-screen` or `parametric-bootstrap`), and `pvalue_thresholds` (two numbers with $0 < p_1 < p_2 < 1$). `bootstrap_replicates` defaults to `1999`; omitted `calibration_finalists` means calibrate every candidate. Explicit counts must be positive integers. These are run-level settings, not choices in the selection artifact.

The loader also **requires** `[event_occurrence_modelling]`. Set `year_start` (`MM-DD`, never `02-29`), `missing_day_limit`, `synthetic_years` and `draw_limit` (positive integers), and `reserve` (a number of at least `0`); `count_route` is optional text, and its absence means the system's default route. A count route the system does not register is refused at run preparation, not by the loader.

Preparation resolves an omitted `count_route` to `resample_record_years`. It records the resolved route, its decision and its declared issues in `run_start.json` under `known_issues` and emits a warning per issue from the same declaration. `independent_poisson` declares that it loses dependence between annual counts of different event types. The report records the choice even if no occurrence rule runs; it is not a closing-provenance input.

`[dependence_modelling]` optionally defines an ordered `candidate_grid` for pre-selection diagnostics, defaulting to the 48-setting legacy grid. Each entry names `selection_criterion`, `parametric_method`, `tree_criterion`, `select_trunc_lvl`, and optionally an ordered `conditioning_set`. Empty grids, duplicate settings and malformed entries are refused. Class-specific admissibility is checked when the settings are used, not at configuration load. Final fitting reads the selected setting, not the grid.

The run-start compute-table snapshot omits `[dependence_modelling]` when the grid equals the default, including an explicitly supplied identical grid. A nondefault grid is serialized in order with each entry's conditioning set.

`[event_frequency_assessment]` is optional. If present it must declare `members`, `methods`, `plotting_convention`, and `min_valid_replicate_share`; the loader resolves defaults for other fit settings. Omitting it does not choose a default fit: the fit row writes `exceedance_fits.json` with no fits. If any member is enabled, the row requires `[combined_event_identification]` for the variable's separation and inactive level.

When the frequency table is present, preparation also checks its multivariate route names against the multivariate registries. An unknown route is refused before launch.

`[combined_event_identification]` is optional at load time, where it is accepted as a table. Preparation validates a supplied table through the event-definition reader, using the selection-method and route registries. Fit-backed thresholds require a modelled duration for an enabled fit member; methods that threshold configured rain depth or surge peak/count evidence do not need a fit. The same reader is shared with the fit body and checkpoint. After computing the initial target list, preparation refuses an absent table if the targets include `per_source_event_sets.json` or `event_set.json`. This check runs before checkpoint pruning. Supplying the table is not equivalent to enabling a fit.

The event-definition reader validates optional `[combined_event_identification.threshold_sweep]` keys `rain` (mm) and `surge` (ft). Each supplied list must be nonempty and contain finite, distinct numbers; each omitted key takes its own five legacy candidates. These lists configure the evidence built in `threshold_sweep.json`, not the threshold used for event selection. The run-start snapshot retains the supplied event-definition mapping rather than expanding its sweep defaults.

`[timeseries_synthesis]` is optional at load time. The loader checks the shape of the named decision tables, including `pattern_resampling`, `huff_derivation`, `surge_shape_derivation`, `surge_source`, `acceptance_policy`, and `window`, and the ordered `lag_supply.methods` list. It checks route text, not registry membership. Named route tables take `route` and optional `parameters`. A file that supplies `[timeseries_synthesis]` must supply `[reconciliation]` with explicit finite, non-negative `rtol` and `atol` for each registered reconciliation pair.

The synthesis library's preflight requires `[timeseries_synthesis]` when called, resolves selections for the reached form and arm against the decision registry, and checks decisions explicitly named even if the arm does not reach them. A rainfall-pattern input reaches `pattern_resampling`; an NTR-pattern input reaches `surge_source`; a catalog declaring a `huff_derived` pattern reaches `huff_derivation`; and the `derived_ntr_pattern` source reaches `surge_shape_derivation`. For a reached NTR pattern, preflight checks the basis declared by the selected catalog source (`surge_event_set` or `supplied_ntr_shape`) against the form's required basis. A missing or mismatched declaration is refused, not converted.

The catalog reader separately validates the JSON catalog, including its pattern declarations and unique event IDs. Workflow run preparation does not invoke synthesis preflight. See [Time-series synthesis](../concepts/timeseries-synthesis.md) and [Design-storm composition](../workflows/design-storm-composition.md).

### Design source and coordinates

The optional `[monte_carlo_design_storms]` table belongs to the run configuration, not machine bindings. `source = "inline"` (the default) reads the table's own `targets` and optional `selections`. `source = "file"` reads those design fields from the JSON or TOML file named by `path`. A relative `path` resolves from the directory of the configuration passed to run preparation (the run entry for a layered configuration), not the estate root or an output directory.

The loader rejects unregistered sources and keys the selected source does not read. Both sources accept `coordinates` in the run table: each entry identifies a statistic, unit, synthesis role and driver, optionally with duration and quantity. Duplicate statistics are refused. Preparation loads and parses the resolved design to build the run graph; an unreadable design file or invalid design is a pre-run refusal. Without the table, the run uses the design-less graph.

The optional `composition_catalog` (storm list) path also resolves relative to the launched configuration. Preparation reads that catalog and its referenced files and checks that the resolved targets can be composed before launch.

`pre_refactor_method = true` selects the legacy side by default; otherwise the default is `current`. `[pre_refactor_pairs]` overrides named pairs. Preparation checks the keys against the populated registry. Fitting routes and configured synthesis decisions with a legacy pair derive the side for their registered pairs. The loader refuses a separate per-pair override when a route already decides that pair.

`[version_stacking]` defaults to no `rerun_rules` and `allow_mixed_versions = false`. Preparation validates rerun names and refuses checkpoint-crossing lists that would leave stale outputs; the launcher passes accepted names to Snakemake via `--forcerun`. The mixed-version switch controls completion, not which rules run. See [run provenance](../concepts/provenance-and-randomness.md).

`run-start:4` snapshots the compute-system tables, seed, side selection and the mixed-version switch, but not the rerun list. Closing provenance copies the compute-system tables from the snapshot rather than rereading TOML. The run-start reader accepts an omitted `known_issues` field as an empty report.

Preparation also records the dependence procedure outcome separately from judgement readiness: `interactive`, `elected-not-called` (already complete or awaiting diagnostics), or `called` (the procedure wrote the selection). A reader of a record without the outcome treats it as interactive for display routing.

## Binding document and logical keys

Bindings use exact rule `path-bindings:1` and a flat `[paths]` table; these are the only top-level fields. Keys are exactly three dot-separated segments, each matching `[A-Za-z0-9_-]+`, with project segment other than literal `shared`. The grammar checks shape, not an estate vocabulary.

In `machine:1`, `[bindings]` embeds that same complete document: put `rule = "path-bindings:1"` in `[bindings]` and the quoted dotted keys in `[bindings.paths]`. `load_bindings()` validates the machine key set but leaves launch-setting validation to `MainConfiguration`.

Quote the **entire** dotted key. Unquoted dots create TOML nested tables; the loader explicitly rejects table-valued bindings and tells the operator to quote the key rather than reporting a misleading lookup miss.

Every value must be an absolute string without `$` or `{`. This rejects unresolved shell/template tokens, including `${...}`; the resolver does not expand them. This placeholder refusal belongs to binding values, not a general promise that every text field in every configuration rejects placeholders. Validated paths are exposed read-only.

`resolve()` returns the bound `Path` or raises `UnboundPathKeyError` listing the requested key, document, and available keys. It invents no fallback and does not establish that the returned path exists or contains the intended data. The separate `estate_root()` helper likewise requires an explicit absolute argument rather than consulting environment, hostname, working directory, or defaults.

### Observed source products

`[observed_record_assembly]` is optional at load time. If supplied, set `n_bootstrap`, `n_per_sample`, `alpha`, and a nonempty `products` table. Each product declares `legacy_product`, `priority`, and a logical `path_key`. Priorities must be distinct positive integers; the lowest rank takes precedence.

Preparation resolves each product key through the same binding document as the three fixed project keys, hashes the file bytes, and snapshots `resolved_path` and `sha256` in the run-start copy of the table. The source TOML must not supply either prepared field. The pre-selection reader checks the snapped digest against the bytes it opens and refuses a source changed after preparation. See [Observed record](../concepts/observed-record.md) for how the products are used.

## Revision authority

The project declaration is `toolkit_revision.toml` with exact rule `toolkit-revision:1`, required `commit`, and optional `tag`; all other keys fail. Commit must be exactly forty lowercase hexadecimal characters. A present tag must be non-empty text. **Only the commit governs**: the tag is descriptive and is never compared or resolved as authority.

`require_revision_gate()` checks, in order:

1. The imported package belongs to a Git checkout, and its resolved directory is precisely that checkout's `src/multidriver_swg`. A wheel installed inside an unrelated clone does not qualify merely because Git finds an enclosing repository.
2. The running full commit equals the declared commit.
3. The checkout has no tracked changes or non-ignored untracked files.

Ignored files do not dirty the gate. Git status explicitly requests normal untracked reporting even if user Git configuration suppresses it. Child Git calls strip repository-location environment variables so inherited `GIT_DIR`/index/worktree settings cannot redirect the comparison to another checkout; Git configuration settings remain available.

## Two enforcement points and repair

Preparation resolves all three keys, loads the project's declaration, and applies the revision gate before writing the run-start record. The Snakefile then calls `require_graph_start()` on every parse, including direct engine invocation. That backstop reads the run-start record, reloads its named configuration and project declaration through estate bindings, then applies the same checkout/commit/clean checks. Failures become Snakemake `WorkflowError`; no skip flag/environment bypass is supplied.

The graph-start backstop is not a replacement for preparation: it does not validate selection contents, outputs, or launch bindings. It checks internal consistency, not whether the operator chose the right estate/declaration.

Repair the named boundary rather than supplying a toolkit default:

- Configuration/grammar error: repair the named field or versioned document.
- Unbound key: add the fully quoted key to the selected machine's bindings.
- Missing declaration: provide the project's `toolkit_revision.toml` with the intended full commit.
- Wrong imported package: launch from that checkout's source, not a copied wheel.
- Commit mismatch: use the declared checkout revision, or deliberately change the estate declaration to the intended revision.
- Dirty checkout: preserve and reconcile user changes before running; the gate is not a request to discard work.

## Related pages

- [Model selection](model-selection.md)
- [Execution and recovery](../operations/execution-and-recovery.md)
- [Quickstart](../quickstart.md)
- [Run lifecycle](../workflows/run-lifecycle.md)
