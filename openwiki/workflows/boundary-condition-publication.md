---
type: workflow
title: Publish and inspect boundary-condition artifacts
description: Assemble and publish checked netCDF-4 or Zarr artifacts, compute stored-content identity, and assess drift against the pinned hhemt input contract.
tags: [boundary-conditions, netcdf, identity, hhemt]
verified:
  - by: openwiki/0.9.0
    at: 2027-01-02T06:14:06.660Z
sources:
  - id: openwiki-source-a8cb4e7d8305f878b0a1a8f4
    resource: repo://src/multidriver_swg/boundary_condition_output/artifact_table.toml
  - id: openwiki-source-dbbb2739a85a74fcee6454a2
    resource: repo://src/multidriver_swg/boundary_condition_output/assembly.py
  - id: openwiki-source-6c4154aa2df032b30d5f9a2f
    resource: repo://src/multidriver_swg/boundary_condition_output/catalog.py
  - id: openwiki-source-6360d56876b4b5e5230474e3
    resource: repo://src/multidriver_swg/boundary_condition_output/checks.toml
  - id: openwiki-source-fe66beec6e350b4238a60393
    resource: repo://src/multidriver_swg/boundary_condition_output/citations.py
  - id: openwiki-source-0d2cddab5b6db90c9948de8c
    resource: repo://src/multidriver_swg/boundary_condition_output/container.py
  - id: openwiki-source-3f8b939c6c47fb055088ad65
    resource: repo://src/multidriver_swg/boundary_condition_output/counts.py
  - id: openwiki-source-b629fd922349c6b83d608be9
    resource: repo://src/multidriver_swg/boundary_condition_output/drift_pin.toml
  - id: openwiki-source-64e1a906b8491b7c4105a5f3
    resource: repo://src/multidriver_swg/boundary_condition_output/drift_register.toml
  - id: openwiki-source-63b52b9e1a3aa31dd9fd7622
    resource: repo://src/multidriver_swg/boundary_condition_output/drift_report.py
  - id: openwiki-source-f092f192e816e9c62b86b3d6
    resource: repo://src/multidriver_swg/boundary_condition_output/event_layout.py
  - id: openwiki-source-17ab622b7c689af5a5c73d28
    resource: repo://src/multidriver_swg/boundary_condition_output/gate.py
  - id: openwiki-source-032771d5644a544086219fbf
    resource: repo://src/multidriver_swg/boundary_condition_output/identity.py
  - id: openwiki-source-d6233d5c021bd8062c3c3cc4
    resource: repo://src/multidriver_swg/boundary_condition_output/label_tables.py
  - id: openwiki-source-0ef749bd915931c053482f60
    resource: repo://src/multidriver_swg/boundary_condition_output/label_tables.toml
  - id: openwiki-source-a6409b1fc26ce45d9d3b60d5
    resource: repo://src/multidriver_swg/boundary_condition_output/projection.py
  - id: openwiki-source-71d880f82ecc03278b00eda2
    resource: repo://src/multidriver_swg/boundary_condition_output/reconciliation.py
  - id: openwiki-source-82327c47052b42028bbdf2e8
    resource: repo://src/multidriver_swg/boundary_condition_output/registry.py
  - id: openwiki-source-9c1f069564fda787ba0efaef
    resource: repo://src/multidriver_swg/boundary_condition_output/tables.py
  - id: openwiki-source-1a639fb60afded58db6852ad
    resource: repo://src/multidriver_swg/boundary_condition_output/time_axis.py
  - id: openwiki-source-4e12bb6eceda1fa53b641685
    resource: repo://src/multidriver_swg/boundary_condition_output/units.py
  - id: openwiki-source-441890e193539e52f6103ae1
    resource: repo://src/multidriver_swg/boundary_condition_output/writer.py
  - id: openwiki-source-1f0e6350284393662b2d8414
    resource: repo://src/multidriver_swg/boundary_condition_output/year_count.py
  - id: openwiki-source-24b0845566d5fdd0475e171a
    resource: repo://src/multidriver_swg/boundary_condition_output/zarr_store.py
  - id: openwiki-source-32de9fd94d381bb9c1c2ddea
    resource: repo://src/multidriver_swg/monte_carlo_design_storms/catalog_contract.py
  - id: openwiki-source-722d10e1618f7e57844d8dad
    resource: repo://src/multidriver_swg/workflow/bodies/boundary_condition_output.py
  - id: openwiki-source-89aced4de5f8b49205b0af8b
    resource: repo://src/multidriver_swg/workflow/bodies/design_storms.py
  - id: openwiki-source-b27a2f93c215033e37aa355a
    resource: repo://src/multidriver_swg/workflow/graph.py
  - id: openwiki-source-7e6fcbe79be386d124a4a73d
    resource: repo://src/multidriver_swg/workflow/rule_bodies.py
generated: { by: "omp", at: "2027-01-02T06:14:06.660Z" }
---

# Publish and inspect boundary-condition artifacts

## Workflow integration and library boundary

The ordinary Snakemake row `boundary_condition_output` reads five files: `synthetic_forcing.nc`, `synthesis_statistics.nc`, `observed_occurrence.json`, `simulated_occurrence.json`, and `event_slots.json`. Its registered body builds a publication with an occurrence table, takes reconciliation tolerances and the conversion side from declared settings, lays out the events, and calls `gate.publish` with `NetCDF4Container` to write `boundary_conditions.nc`. The year count comes from simulated occurrence. The Zarr and region APIs below are separate library interfaces, not alternate storage selected by this row.

The configured design branch is separate: `monte_carlo_design_storms` writes targets, attempts and modal vectors; `timeseries_synthesis_design` composes the handed-on vectors; `boundary_condition_output_design` assembles a `DesignStormSet` from these files and publishes `design_storm_catalog.nc` through the catalog gate.

The separate `event_frequency_labelling` row writes netCDF-4: `univariate_labels.nc` contains `tables/labels_univariate`, and `multivariate_labels.nc` contains `tables/labels_multivariate`. An inactive run writes two empty tables; an active run writes the multivariate rows returned by its selected assignment route and carries unlabelled and unresolved entries in root attributes. The shared contract keys the tables by `(event, statistic, duration)` and `(event, statistic_subset, kind)` respectively. The row builds one `label_tables` publication per file, takes nullable columns from the contract, and calls `write_file` with `NetCDF4Container` directly. This is workflow interchange, not a call to `gate.publish`; it does not get the gate's ordered checks or no-clobber commit. The labelling row checks its own coverage before writing active current-side univariate labels.

The labelling row also writes `univariate_target_intervals.json` as a separate output, not as a netCDF group. An inactive run writes an inactive interval record alongside the empty tables. Do not use the presence of these interchange files to infer that either forcing publisher ran.

## Assemble the publication

For generated series, event order follows the slots, keyed by event type, year and event number. The layout puts all events on shared `event` and `timestep` dimensions and pads shorter series with NaN. It refuses missing or extra events, mixed forms or time steps, and missing units. It converts and encodes the laid-out data, adds statistics and slots, carries the year count, and computes the content ID last.

The artifact table describes the roles: generated series and design-storm catalogs use the series contract; statistics, occurrence, slots and univariate/multivariate labels have named groups under `tables/`; the citation record is a root attribute. The observed-event dataset identifier is an `identify()` call, not a separate file the writer creates. The hhemt event-selection and window CSVs are explicitly not produced.

- Use `to_published_units` with the registered conversion callable selected for the run. The current side multiplies feet by `0.3048`; the pre-refactor side divides by `3.28084`. For present `water_level`, `surge`, `tide`, and `mean_sea_level_term`, the helper sets units to `m` and records the source units and the conversion of one source unit. It refuses missing source units, repeat conversion, narrower floats, and casts that change values. Year, event number and count names use `int64`; other numeric variables use `float64`.
- Use `encode_time` for the `timestep` coordinate. It selects the coarsest exact unit among hours, minutes and seconds from the arbitrary epoch `2025-08-31`, with `int64` offsets and the proleptic Gregorian calendar. A missing datetime or subsecond offset is refused. An existing `year` gets units `1`.
- Use `carry_year_count(publication, record)` to copy the occurrence record's `n_synthetic_years` to the root. A conflicting root value or table column is refused before the publication is changed; the count is not recomputed from the series.
- The attribute registry declares allowed root and variable metadata by artifact kind. `check_attributes` collects undeclared, registry-only, and wall-clock/coverage attributes if present; it is an explicit check, not a pass that populates or completes metadata. `write_file` does not call the registry, conversion, time, or count helpers for the caller.

`series_publication` wraps a dataset and tables as `generated_series`. `gate_inputs` binds the occurrence record, the selected conversion side and any configured reconciliation tolerances. `catalog_publication` wraps a producer-owned dataset as `design_storm_catalog` without adding columns or attributes. `GateInputs` are for checks, not stored content. Use `embed_citations` to attach the citation record by value as compact sorted-key JSON in `method_citation_record`, with comma-separated entry identifiers in `references`.

## Check and commit to a final path

Use `gate.publish(publication, destination, container)`, not the unchecked `write_file`. The gate resolves the kind's checks from `checks.toml`, runs them in order and stops at the first refusal:

| Artifact kind | Ordered checks |
|---|---|
| `generated_series` | Count, year count, reconciliation, identity, attributes |
| `label_tables` | Label keys, identity, attributes |
| `design_storm_catalog` | Design keys, counts and completeness, parentage, donor provenance, policy; then identity and attributes |

Count checks that the series event keys and statistics rows each fill exactly the carried `tables/slots`. Reconciliation joins by event key and compares registered statistics recomputed from the series with the table values after the selected unit conversion. The run must supply a relative and absolute tolerance for each registered pair. The identity check requires a carried `id` that equals the computed identifier. Label checks require at least one declared label table and reject missing columns, null key values and repeated keys; `read_label_table` returns declared key columns first but does not rerun uniqueness checks.

The gate writes to a private sibling, then takes an exclusive `<destination>.lock`, checks again that the destination is absent and renames the staging path. It never replaces an existing destination; an existing lock also refuses, including one left by a crashed publisher. A failed write or commit removes staging and releases only the lock this call acquired.

## Reconcile and publish a design-storm catalog

Library callers pass a `DesignStormSet`, destination and container to `publish_design_storm_catalog`. The builder creates the keyed tables, attaches a content identifier, and carries the set as nonstored gate input. Unlike a generated-series publication, the catalog does not read an occurrence record or store a scenario or root `n_synthetic_years`. Target rows carry the text `not applicable` in `synthetic_years`, never zero or a count.

| Table | Key | Reconciliation |
|---|---|---|
| `design_storm_targets` | `target_id` | One row per configured target, carrying its resolved model references, observed parent and product choices. |
| `design_storm_attempts` | `design_event_id`; `target_id` refers to the target table | One row per sampler attempt, joined to its synthesis outcome. A sampler refusal has no synthesis outcome; a handed-on attempt must be rejected or delivered. Only delivered rows carry forcing references. |
| `modal_products` | `target_id`, also a foreign key to the target table | Separate optional table for the most-likely product, reconciled against its modal hand-off and any synthesis outcome; it is not a Monte Carlo attempt. |

For sampled targets the ledger length must equal the requested realizations. The gate rebuilds attempted, refused, rejected and delivered counts; a target is complete only if at least one attempt exists and all were delivered. The return-period-labelled projection contains only delivered attempts of complete targets. An unsampled target has no attempt rows, null requested/attempt counts, and completeness `not_applicable`.

Parentage checks require a re-read record for every resolved input of each target, with all such records naming the target row’s observed dataset. Reference columns must name the records actually read, or be null for unused record kinds. For delivered attempts using `observed_event_rescaling`, the gate reads the donor index again and checks the recorded index identifier and digest, each donor event’s membership and trace role (including surge for NTR), and each trace’s observed-dataset binding. Policy also refuses emitted events that took `apply_unscaled` and intervals without the required scope.

## Read a single netCDF-4 file

The low-level `write_file` projects the root and each table. With `NetCDF4Container` the root write replaces the file and the writer appends each table to `tables/<name>`; a failure during append can leave a partial file if called directly. A table is a DataFrame or a `Table` with column attributes. Columns become variables on `row`; a non-default DataFrame index is refused rather than silently discarded.

The container uses xarray's netCDF-4 backend in `NETCDF4` format and defines all variables in a group before writing their values. Nonempty, nonscalar data variables use zlib level 5, shuffle, and one chunk of the variable's shape; floating data variables carry a NaN fill value. `project` applies CF encoding and normalizes text to one-dimensional strings. Missing text is refused unless its variable is declared nullable. For nullable text it writes empty text at masked positions plus a `uint8` `<column>_is_missing` variable; `read_table` consumes that mask and restores `None`, preserving real empty strings.

## Fill and commit a Zarr store by region

`ZarrContainer` uses Zarr format 2 and the same root/group layout. For parallel writers, `allocate(template, staging, regions)` creates a private store at final shape. The template owns coordinates, tables and attributes; the declared region boxes do not overlap, and chunks align with their boundaries.

`write_region` admits one active writer per named region. It writes data variables only, removes an old completion record before rewriting, and certifies completion only after the new write succeeds. A failed retry therefore cannot leave a stale completion certificate. Writers refuse once finalization starts.

`commit_regions` creates the finalizing marker before waiting for active writers. If the wait times out, it leaves staging and the marker intact: an admitted writer may still finish, and a later commit can reuse the marker. Once quiescent, the commit requires a completion record for every declared region; allocated fill does not qualify. It removes the writer records, checks that the destination is available, reads back and checks the assembled publication, consolidates metadata, then takes the destination lock and renames without clobbering. Failure after quiescence removes staging.

## Identify the stored content

`identify` applies the same projection as `write_file`. Compute it over the assembled `Publication`, or over the stored groups opened with `xarray.open_datatree(path, decode_times=False)`. A bare dataset includes only the root. This is a `sha256:` digest under `multidriver-swg-id:1.0`, not a checksum of the netCDF file bytes. Groups and variables are serialized in name order; canonical numeric values are little-endian with normalized signed zero and NaNs. The digest includes dimensions, shapes, values, and selected semantic attributes (`units`, `calendar`, `vertical_datum`, `tidal_epoch`, `elevation_meaning`), plus root scenario ID, synthetic-year count and parent binding. An explicit `bound_to` cannot contradict a carried nonempty `parent_id`.

Equivalent stored content has the same identifier in Zarr and netCDF-4: container bytes, chunking and compression are not the content identity. A matching digest does not establish that a consumer can read the container or understands its schema.

## Check the hhemt contract separately

`generate_report` reads the pinned *Git commit* of an hhemt clone. It verifies both digests, checks that the reference configurations exist there, and refuses a register with missing or extra tier-one fields, a cited site without a marker, or any uncited census marker.

1. **Tier 1 — reflected configuration fields.** The digest covers the sorted names of `weather_*`, `water_level_boundary_*`, and `rainfall_units` fields on `analysis_config`.
2. **Tier 2 — weather-read invariants.** The curated register cites `# FORCING-READ:` lines under `src/`; the census digest covers sorted path/stripped-line-text pairs. Moving a marker within the same file without changing its text does not move the digest.

`snapshot_status` compares both digests at a single resolved clone `HEAD`, ignoring uncommitted edits. A later commit can still be `current`; other results distinguish a tier-one change, a census change, or both. `resolve_clone` takes the binding document from `MULTIDRIVER_SWG_PATH_BINDINGS` and the clone key from `MULTIDRIVER_SWG_HHEMT_CLONE_KEY`, requiring a checkout root with a commit. No hhemt import is needed.

The report distinguishes `conforms`, `departs`, and `declared-not-read`; it does not transform the publication. The reference hhemt configuration names `mm_per_hr` and `waterlevel_m`, so configure the consuming run to use the actual published names. Supply hhemt's event-selection and windows inputs separately. hhemt reads rainfall units and vertical offsets from configuration, not those file attributes. A `current` snapshot means the two compatibility inventories have not drifted; it does not mean the published contract has no departures.

## Related pages

- [Time-series synthesis](../concepts/timeseries-synthesis.md)
- [Provenance and randomness](../concepts/provenance-and-randomness.md)
- [Run lifecycle](run-lifecycle.md)
- [Verification map](../testing/verification-map.md)
- [Release verification](../operations/release-verification.md)
- [Design-storm composition](design-storm-composition.md)
- [Event-frequency labelling](event-frequency-labelling.md)
- [Publication conformance](../testing/publication-conformance.md)
- [Monte Carlo design-storm sampling](../concepts/design-storm-sampling.md)
