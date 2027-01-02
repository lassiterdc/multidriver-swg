---
type: concept
title: Legacy corpus, paired implementations, and deliberate divergence
description: How frozen stormy source relates to import-time implementation pairs, strict side selection, and auditable deliberate departures without implying scientific equivalence.
tags: [legacy, correspondence, provenance, divergence]
verified:
  - by: openwiki/0.9.0
    at: 2027-01-02T06:14:06.660Z
sources:
  - id: openwiki-source-191a678c740b0d4e6eb5b163
    resource: repo://.github/workflows/state-check.yml
  - id: openwiki-source-a55b1eaa43892421d129f18d
    resource: repo://.github/workflows/whole-suite.yml
  - id: openwiki-source-4d1645cb6317345817452838
    resource: repo://.pre-commit-config.yaml
  - id: openwiki-source-06d6c722b8b86cdeb7a0d39c
    resource: repo://legacy_corpus_record.toml
  - id: openwiki-source-05ccef8d4cf1698187f20464
    resource: repo://pyproject.toml
  - id: openwiki-source-23775c3de52f3ab95a13cb8b
    resource: repo://README.md
  - id: openwiki-source-12c2b96a0dbe04845cef63d8
    resource: repo://src/multidriver_swg/archive_form.py
  - id: openwiki-source-3cad5b5a455758e0582635bd
    resource: repo://src/multidriver_swg/combined_event_identification/predicates.py
  - id: openwiki-source-19ee173e8beea204d2daa418
    resource: repo://src/multidriver_swg/dependence_modelling/pre_refactor_models.py
  - id: openwiki-source-af801c2ddf446f02266690b4
    resource: repo://src/multidriver_swg/dispatch.py
  - id: openwiki-source-5a6619b4eff14b15dbb8c02e
    resource: repo://src/multidriver_swg/divergence_ledger.py
  - id: openwiki-source-ea9543ad3f08971dd655a07b
    resource: repo://src/multidriver_swg/divergence_ledger.toml
  - id: openwiki-source-4454d8231da861a9d43fdabb
    resource: repo://src/multidriver_swg/divergence_report.py
  - id: openwiki-source-f00a533552ba08fa8ae6866e
    resource: repo://src/multidriver_swg/event_frequency_assessment/intervals.py
  - id: openwiki-source-833513205ca6ee57d95ef779
    resource: repo://src/multidriver_swg/event_frequency_assessment/pre_refactor.py
  - id: openwiki-source-3a10c8a620aceddcc9ceacf7
    resource: repo://src/multidriver_swg/method_attribution/resolution.py
  - id: openwiki-source-fc6372b3c2905a5d03013e30
    resource: repo://src/multidriver_swg/observed_record_assembly/pooling_licence.py
  - id: openwiki-source-f6a0a9a879630fb79950cd94
    resource: repo://src/multidriver_swg/pairs.py
  - id: openwiki-source-121b7cb515f2d231a10b2fce
    resource: repo://src/multidriver_swg/side_record.py
  - id: openwiki-source-eb68fdddbdee5c63e59e0862
    resource: repo://src/multidriver_swg/workflow/bodies/event_occurrence.py
  - id: openwiki-source-c8eae0b6ec2e047bdabbe7d0
    resource: repo://src/multidriver_swg/workflow/bodies/legacy_typing.py
  - id: openwiki-source-2083a4949749e43cc2acee7c
    resource: repo://src/multidriver_swg/workflow/bodies/timeseries_synthesis.py
  - id: openwiki-source-0a1a55ae1a1203be303d69b5
    resource: repo://src/multidriver_swg/workflow/end_of_run.py
generated: { by: "omp", at: "2027-01-02T06:14:06.660Z" }
---

# Legacy corpus, paired implementations, and deliberate divergence

## Frozen input, not the runtime implementation

The legacy directories were removed from the default branch, not from history. `legacy_corpus_record.toml` names `legacy-corpus-1` at commit `60fd001892c637d7cbda2d0229e2fac0ae5ccb64` as the preserved tree. Its stormy section describes the manually selected snapshot of 15 scripts under `_old_code_to_refactor/`: upstream revision `c74c8a4052efcbb1345981721532f462090d1a12`, branch `working-ornl-hpc11`, and path `stochastic_storm_rescaling`. The record carries file and manifest digests, retained/ceded groups, and a dated result of 16 upstream-sourced files being byte-identical.

A second corpus section pins `_old_code_to_refactor_flood_frequency/` to `lassiterdc/flood-frequency-toolkit` revision `a53adf20910bbe6e0fc0e686cf8fe2592071548d`, branch `develop`. It records a separate manifest and a dated result of four upstream-sourced files being byte-identical (three scripts and the license).

## Correspondence checks and recorded results

Both State check and Whole suite explicitly fetch `legacy-corpus-1`. The committed correspondence reader uses `preserved_commit` to read the original bytes from Git objects rather than from deleted directories. Without that commit in the clone, it reports that the preserved input is absent. The correspondence harness is tracked at `HEAD` but is not materialized in this checkout. Pytest collects from `tests/`; the corpus manifest and installed divergence ledger cannot run correspondence tests without that harness.

Corpus, extent, and extraction checks establish different things. The committed extraction check does not read the legacy files: it compares stored text with the cutting-rule and copy digests, checks both directions between in-scope ranges and record rows, and rejects stray files other than the required licence. A stored extract or `refactor_reminder` is not a passing comparison, a registered replacement callable, or evidence that an original script runs. The installed multivariate frequency pairs identify specific replacements for parts of the late flood-frequency corpus.

State check selects `state_check and not refactor_reminder`; it does not independently exclude `equivalence`. Whole suite runs without a marker filter and uploads a result record. The manifest's **1128 passed, 0 failed** on `equivalence or state_check`, **2 sections and 23 files** on the corpus check, and **152 extraction rows** on the extraction check are recorded results at the preserved commit, not fresh verification of this checkout.

Stored numerical references also record the environment that produced them. The pinned test group treats a different environment as distinct from a scientific divergence. The committed migration record (`tests/correspondence/reference_values_migration.toml`) distinguishes bounded numerical rounding from explicitly listed changes to seeded samples during the Python 3.12 migration; it does not isolate the effect of the interpreter from the other dependency changes.

The corpus is not a claim that all scripts execute. The record marks the water-level acquisition, NCEI, and abandoned water-level-generator scripts `DOES-NOT-RUN`, while other files are generally `UNESTABLISHED`, not certified runnable. Stop-site entries distinguish unconditional exits from exits inside functions or loops that require those paths to execute. The stormy README preserved at `legacy-corpus-1` records that AORC and NOAA acquisition, NCEI processing, and MRMS-to-subcatchment averaging were ceded to `hydro-fetch`.

Licenses have separate scopes: the root README identifies the legacy corpora as MIT-licensed, while `pyproject.toml` declares the toolkit `AGPL-3.0-or-later`. The preserved stormy `NOTICE.md` covers one third-party block; copied source extracts carry the MIT notice in the test tree. None of these notices changes the toolkit's licence.

## Registration and selection

A stable pair identifier associates a `pre_refactor` function with its `current` replacement. `@pair_side(pair="...", side="...")` registers at module import and returns the original callable unchanged. Registration does not discover or import every implementation automatically. A second registration for the same pair/side raises `DuplicatePairRegistration`; invalid side names are refused. Literal decorator arguments support the source-scanning contract documented by the module.

`EXPECTED_PAIR_COUNT` is **49**. The expected count is a coverage check against the registry and a static scan, not an equivalence result. Both sides are declared in source; the live registry contains only what has been imported.

`SideSelection` defaults to `current`, with per-pair overrides copied into an immutable mapping. Side spellings are validated at construction; registry membership is checked later because imports populate the registry. `side_for()` only resolves policy. `function_for()` consults the live registry and returns the selected callable. Unknown requested pairs or overrides raise `UnknownPairError`; a missing selected side raises `UnregisteredSideError`. **There is no fallback to the other implementation.** `selected_sides()` validates every registered pair and returns choices sorted by identifier.

Registration is not a promise that every workflow row can feed either side. The occurrence rows dispatch legacy count simulation, numbering, candidate typing, and candidate keeping. The legacy typing adapter requires exactly one statistic key per driver criterion before it can build the observed threshold tables. By contrast, the installed synthesis row refuses the legacy fill-and-extend and finalisation sides: those callables expect the legacy record and frames, not the row's published donor inputs.

## Capturing the run's choice

`side_record(selection)` captures the choices over the registry as it exists at that moment. `SideRecord` copies, sorts, and freezes the mapping; `as_mapping()` returns a fresh dict for persistence. This module itself writes nothing and reads no settings.

An empty mapping means no registered pairs were selected; it is distinct from an omitted record. Every registered pair appears, including those selected on `current`. The record establishes selection, not whether a function was actually called. Despite its name, `ran_pre_refactor` is computed from whether any recorded selection is `pre_refactor`.

At run end, `run_side_record` populates the pair registry and captures the selector saved in the run-start record, not a later configuration edit. `end_of_run` writes provenance before optionally writing text and HTML divergence reports; the report condition is **any pre-refactor selection**, not proof that a legacy function ran. Publication [method attribution](method-attribution.md) instead reads method-entry files from reached producers and applies citation policy.

## Ledger: agreement and intentional disagreement

The packaged `divergence_ledger.toml` distinguishes:

- **Pair entries:** both implementations' callable/fingerprint descriptions, plus `diverges`. A true flag requires `changed`, `why`, and `judged_correct_when`; a false flag forbids those reason fields, making agreement explicit.
- **Unpaired departure entries:** legacy unit/site, allowed kind (`licensed`, `finding-3`, or `finding-4`), register or triage grounds, replacement status, reason, and correctness criterion. Fingerprints may be added when replacement code is registered. `finding-4` requires a `future_pair`; other kinds cannot carry one.

The packaged ledger has 49 pair entries and 35 top-level departures. Four pairs mark agreement (`diverges = false`): joint calendar, empirical joint probability, CvM distance, and synthesis attempt reading. The other 45 mark intentional changes. For example, the current gauge adapter keeps a marked missing hour missing rather than replacing it with zero, and nearest surge alignment refuses a reading outside half the target step rather than matching at any distance.

Two licensed resampling departures for `_utils.py:991-1055` record that the current comparison takes first-sample picks and then second-sample picks from the same caller-supplied generator. Equal seeds reproduce each sample's picks; the legacy comparison resamples without a seed.

Duration-based reclassification still has a `new_code = "not yet written"` departure. The partial-overlap merge departure now documents whole-event priority merging: an overlapping added event cannot truncate a preferred event with any valid reading. The ledger also records summing log densities and the chain's log-derivative instead of multiplying densities, upper-tail refitting CvM, seeded copula sampling, and occurrence candidate filtering and seed isolation. Tide shift and tide year retain the placeholder even with a fingerprint. Neither the status text nor a fingerprint alone establishes that a correction runs in the workflow.

The later entries make three boundaries explicit: marginal acceptance matches identifier components exactly and refuses incomplete or duplicate coverage, naming the class and statistic. The legacy side matches by substring, warns on missing coverage, and does not check duplicates. Synthesis finalises per attempt and publishes only events that pass the gate rather than finalising and writing all events of a type in one pass. Boundary-condition output uses the exact international-foot factor `0.3048` on the current side and the rounded reciprocal on the pre-refactor side. See [Marginal distribution fitting](marginal-distribution-fitting.md), [Timeseries synthesis](timeseries-synthesis.md), and [Boundary-condition publication](../workflows/boundary-condition-publication.md).

Read `new_code` as the status recorded for that legacy site, not as a census of callable library behavior. For example, the simulated reclassification departure still says `not yet written`, while the `simulated-type` pair already documents and implements current typing by the two resolved criteria.

The two univariate frequency pairs are deliberate divergences. `univariate-assignment` labels observed and generated events from a fitted law on the current side; the legacy side instead derives empirical return periods from generated rain depths and surge peaks only. `univariate-target-interval` uses stored fit replicates on the current side and resamples synthetic years on the pre-refactor side. Each empirical replicate has its own run-derived seed; a replicate drawing no event year contributes no row, and an all-empty bootstrap reports the interval as unavailable. See [Event frequency assessment](event-frequency-assessment.md).

The two multivariate frequency pairs also diverge. The current assignment uses fitted joint exceedance; the pre-refactor side estimates empirical AND and OR periods on generated events, binding the simulated year count that the original combination function left unbound. The current target interval uses record-year bootstraps; the pre-refactor side resamples generated years with a separate, run-derived `mv-bs/{bs_id}` seed per replicate.

The original study's saved joint models are a distinct replay path. `pre_refactor_models` resolves estate path keys to the original vine JSON files and fitted-CDF input files, rather than embedding machine paths. It compares refits against saved models leaf by leaf and also reports differences in draws made with the original literal seed `[24]`. These legacy files are not the current joint-model artifact schema. See [Dependence diagnostics](dependence-diagnostics.md) for the distinctions between current, legacy and manuscript checks.

`load()` parses TOML; `validate()` reports schema findings, including unknown keys, malformed pointers, invalid kinds, and malformed `canon-ast:<version>:<64 lowercase hex>` labels. It does **not** establish that units or register keys exist, or recompute fingerprints against code. The module delegates semantic checks to detectors; the test-tree divergence detector compares recorded fingerprints with recomputed source closures. Neither schema validation nor the detector is an output-equivalence test.

## Comparing published output with the archive

`read_archive_form` reads the legacy annual-count CSV, event-summary CSV, and event-series NetCDF. `run_in_archive_form` reads a new `boundary_conditions.nc`, takes its simulated count rows, and uses the published forcing series to recompute the requested archive statistics rather than copying the run's fitted targets. Both return an in-memory `ArchiveForm`: annual counts by year, summaries by `(event_type, year, event_id)`, and aligned event series with an added `timestep` dimension. The old combined label is normalized to `combined` and the current event number is used as the archive-shaped event ID.

The common layout makes counts, summaries, and forcing values comparable; it does not establish that the methods or their outputs agree. In particular, maxima can tie at different steps, so comparing a lag requires checking the tied maxima rather than accepting a blanket time-step difference.

## Reporting without overclaiming

`build_report()` validates the ledger before creating a report and raises `LedgerInvalidError` on findings. The report counts ledger pairs and fully registered pairs separately, sorts divergent pairs by identifier and departures by unit/site, and renders explicit empty-state statements. A `finding-4` departure disappears only once its future pair has both sides registered, avoiding duplicate reporting while retaining incomplete pairs' departures.

The report does not prove that ledger identities match registered code and does not decide when to emit itself. Callers choose emission using captured run state; a printed pair count is not an equivalence certificate.

## Related pages

- [System boundaries](../architecture/system-boundaries.md)
- [Provenance and randomness](provenance-and-randomness.md)
- [Observed record](observed-record.md)
- [Event selection](event-selection.md)
- [Event frequency assessment](event-frequency-assessment.md)
- [Event occurrence and candidate supply](event-occurrence.md)
- [Verification map](../testing/verification-map.md)
- [Release verification](../operations/release-verification.md)
- [Publication conformance](../testing/publication-conformance.md)
