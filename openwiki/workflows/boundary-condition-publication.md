---
type: workflow
title: Publish and inspect boundary-condition artifacts
description: Write and read grouped netCDF-4 publications, compute stored-content identity, and assess drift against the pinned hhemt input contract.
tags: [boundary-conditions, netcdf, identity, hhemt]
verified:
  - by: openwiki/0.9.0
    at: 2026-12-16T05:45:49.739Z
sources:
  - id: openwiki-source-a8cb4e7d8305f878b0a1a8f4
    resource: repo://src/multidriver_swg/boundary_condition_output/artifact_table.toml
  - id: openwiki-source-0d2cddab5b6db90c9948de8c
    resource: repo://src/multidriver_swg/boundary_condition_output/container.py
  - id: openwiki-source-b629fd922349c6b83d608be9
    resource: repo://src/multidriver_swg/boundary_condition_output/drift_pin.toml
  - id: openwiki-source-64e1a906b8491b7c4105a5f3
    resource: repo://src/multidriver_swg/boundary_condition_output/drift_register.toml
  - id: openwiki-source-63b52b9e1a3aa31dd9fd7622
    resource: repo://src/multidriver_swg/boundary_condition_output/drift_report.py
  - id: openwiki-source-032771d5644a544086219fbf
    resource: repo://src/multidriver_swg/boundary_condition_output/identity.py
  - id: openwiki-source-a6409b1fc26ce45d9d3b60d5
    resource: repo://src/multidriver_swg/boundary_condition_output/projection.py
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
  - id: openwiki-source-b27a2f93c215033e37aa355a
    resource: repo://src/multidriver_swg/workflow/graph.py
  - id: openwiki-source-7e6fcbe79be386d124a4a73d
    resource: repo://src/multidriver_swg/workflow/rule_bodies.py
generated: { by: "omp", at: "2026-12-16T05:45:49.739Z" }
---

# Publish and inspect boundary-condition artifacts

## Callable library, not a workflow target

`boundary_condition_output` is a library for callers with an assembled xarray dataset and optional tabular data. In the Snakemake graph, the row of the same name still consumes `synthetic_forcing.json` and writes a `boundary_conditions.json` stub. It does not call `write_file` or produce a netCDF publication.

## Assemble the publication

The artifact table describes the roles: generated series and design-storm catalogs use the series contract; statistics, occurrence, slots and univariate/multivariate labels have named groups under `tables/`; the citation record is a root attribute. The observed-event dataset identifier is an `identify()` call, not a separate file the writer creates. The hhemt event-selection and window CSVs are explicitly not produced.

- Use `to_published_units` on source data that requires conversion. It multiplies present `water_level`, `surge`, and `tide` variables by the caller's factor, sets units to `m`, records the incoming units and factor, and refuses an already-converted variable. Numeric casts must preserve values; year and count names use `int64`, other numeric fields use `float64`, and a narrower float is refused rather than widened.
- Use `encode_time` for the `timestep` coordinate. It selects the coarsest exact unit among hours, minutes and seconds from the arbitrary epoch `2025-08-31`, with `int64` offsets and the proleptic Gregorian calendar. A missing datetime or subsecond offset is refused. An existing `year` gets units `1`.
- Use `carry_year_count(publication, record)` to copy the occurrence record's `n_synthetic_years` to the root. A conflicting root value or table column is refused before the publication is changed; the count is not recomputed from the series.
- The attribute registry declares allowed root and variable metadata by artifact kind. `check_attributes` collects undeclared, registry-only, and wall-clock/coverage attributes if present; it is an explicit check, not a pass that populates or completes metadata. `write_file` does not call the registry, conversion, time, or count helpers for the caller.

## Write and read a single file

Pass `Publication(dataset, tables, nullable)` and a `NetCDF4Container` to `write_file`. The root write replaces the file and the writer appends each table to `tables/<name>`; it does not derive metadata. A table is a DataFrame or a `Table` with column attributes. Columns become variables on `row`; a non-default DataFrame index is refused rather than silently discarded. Because the writer replaces the root before appending groups, a later table error is not an atomic publication failure.

The container uses xarray's `netcdf4` engine with `NETCDF4` format. Nonempty, nonscalar data variables use zlib level 5, shuffle, and one chunk of the variable's shape; floating data variables carry a NaN fill value. `project` applies CF encoding and normalizes text to one-dimensional strings. Missing text is refused unless its variable is declared nullable. For nullable text it writes empty text at masked positions plus a `uint8` `<column>_is_missing` variable; `read_table` consumes that mask and restores `None`, preserving real empty strings.

## Identify the stored content

`identify` applies the same projection as `write_file`. Compute it over the assembled `Publication`, or over the stored groups opened with `xarray.open_datatree(path, decode_times=False)`. A bare dataset includes only the root. This is a `sha256:` digest under `multidriver-swg-id:1.0`, not a checksum of the netCDF file bytes. Groups and variables are serialized in name order; canonical numeric values are little-endian with normalized signed zero and NaNs. The digest includes dimensions, shapes, values, and selected semantic attributes (`units`, `calendar`, `vertical_datum`, `tidal_epoch`, `elevation_meaning`), plus root scenario ID, synthetic-year count and parent binding. An explicit `bound_to` cannot contradict a carried nonempty `parent_id`.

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
