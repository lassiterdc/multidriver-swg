"""Assemble the `DesignStormSet` of a run from the files its rows wrote.

`design_storm_set` joins the three sampler files, the two synthesis files of the design branch, the fits and the observed
donor index. It reads and joins; the publisher's gate checks judge the joined content (`catalog_contract`). It refuses
only what no table could show: a targets file that is not the run's design, a delivered event with no series or a series
with no delivered event, and a synthesis outcome of an event the sampler holds none of.

A reference to an event is `{file name}#{design_event_id}`. The observed dataset of a fit is the fits' `record`, and of
the donor index its identifier. An occurrence record and a copula state no dataset, so a target that reads one is
refused by the parentage check. A univariate target carries the level interval of its fit (`univariate_interval`).
"""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from typing import Any

from multidriver_swg.combined_event_identification.event_set import read_donor_index
from multidriver_swg.event_frequency_assessment import artifact as fits_artifact
from multidriver_swg.monte_carlo_design_storms import catalog_contract as contract
from multidriver_swg.monte_carlo_design_storms import routes
from multidriver_swg.monte_carlo_design_storms.design_source import coordinates_of
from multidriver_swg.monte_carlo_design_storms.ledger import ATTEMPTS_FILE, MODAL_FILE, AttemptLedger, ModalLedger
from multidriver_swg.monte_carlo_design_storms.row import (
    DONOR_INDEX_ARTIFACT,
    FITS_ARTIFACT,
    TARGETS_FILE,
    targets_document,
)
from multidriver_swg.monte_carlo_design_storms.sampling_config import SamplingConfig, TargetConfig, resolve_target_reads
from multidriver_swg.monte_carlo_design_storms.uncertainty import univariate_interval
from multidriver_swg.monte_carlo_design_storms.vectors import bind_coordinates
from multidriver_swg.timeseries_synthesis import candidate_table
from multidriver_swg.timeseries_synthesis.output_files import read_series, read_statistics, series_by_event

SERIES_FILE = "design_storm_forcing.nc"
STATISTICS_FILE = "design_storm_synthesis_statistics.nc"

TARGETS_FILE_MISMATCH = "targets_file_mismatch"
SERIES_MISMATCH = "series_mismatch"

# The trace a donor's index role fills, the reverse of the role each trace must find in the index.
_TRACE_OF_ROLE = {role: trace for trace, role in contract.TRACE_INDEX_ROLE.items()}


def _donor(row: candidate_table.CandidateRow) -> contract.DonorProvenance | None:
    """The donor record of a delivered event, from the unit its replay token holds; None for a storm-list entry."""
    unit = None if row.token is None else row.token.body.get("unit")
    if not isinstance(unit, Mapping):
        return None
    identifier = unit["donor_index_identifier"]
    return contract.DonorProvenance(
        identifier,
        unit["donor_index_digest"],
        tuple(
            contract.DonorTrace(_TRACE_OF_ROLE[trace["role"]], trace["event_identifier"], identifier)
            for trace in unit["traces"]
        ),
    )


def _roles(design: SamplingConfig, table: Mapping[str, Any]) -> tuple[dict[str, dict[str, str]], dict[str, str]]:
    """Each target's synthesis role by statistic, and each configured statistic's unit."""
    specs, attainable = coordinates_of(table)
    roles = {}
    for target in design.targets:
        binding = bind_coordinates(
            (*target.statistics, *target.companions), specs, attainable, target.coordinate_scope.value
        )
        roles[target.target_id] = {bound.statistic: bound.role.name for bound in binding.bound}
    return roles, {statistic: spec.unit for statistic, spec in specs.items()}


def _outcome(row: candidate_table.CandidateRow, roles: Mapping[str, str]) -> contract.SynthesisOutcome:
    event_id = row.design_event_id
    assert event_id is not None
    delivered = row.candidate_outcome == candidate_table.EMITTED
    realized = {}
    for statistic, role in roles.items():
        record = row.statistics.get(role)
        if record is not None and record.realized is not None and record.residual is not None:
            realized[statistic] = (record.realized, record.residual)
    return contract.SynthesisOutcome(
        event_id,
        contract.DELIVERED if delivered else contract.REJECTED,
        None if delivered else row.terminal_reason or row.candidate_reason,
        f"{STATISTICS_FILE}#{event_id}",
        f"{SERIES_FILE}#{event_id}" if delivered else None,
        realized=realized,
        donor=_donor(row) if delivered else None,
    )


def _outcomes(
    files: Mapping[str, Path], events: Mapping[str, str], roles: Mapping[str, Mapping[str, str]]
) -> dict[str, contract.SynthesisOutcome]:
    """The synthesis outcome of each event, checked against the sampler's events and the published series."""
    rows = candidate_table.read_table(read_statistics(files[STATISTICS_FILE]).frame)
    unknown = sorted(str(row.design_event_id) for row in rows if row.design_event_id not in events)
    if unknown:
        raise contract.CatalogContractError(
            contract.CONTRADICTORY_LINK, f"synthesis states outcomes for events the sampler holds none of: {unknown}"
        )
    outcomes = {
        row.design_event_id: _outcome(row, roles.get(events[row.design_event_id], {}))  # pyright: ignore[reportArgumentType]
        for row in rows
    }
    delivered = {event_id for event_id, outcome in outcomes.items() if outcome.outcome == contract.DELIVERED}
    path = Path(files[SERIES_FILE])
    series = set(series_by_event(read_series(path), path))
    if delivered != series:
        raise contract.CatalogContractError(
            SERIES_MISMATCH,
            f"delivered events with no series: {sorted(delivered - series)}; "
            f"series with no delivered event: {sorted(series - delivered)}",
        )
    return outcomes  # pyright: ignore[reportReturnType]


def _facts(
    target: TargetConfig,
    reads: Any,
    fits: Mapping[str, fits_artifact.FitRecord],
    datasets: Mapping[tuple[str, str], str],
    units: Mapping[str, str],
) -> contract.TargetFacts:
    records = []
    record_years = {}
    for read in reads.all():
        if read.kind == routes.MARGINAL_FIT:
            if read.identifier not in fits:
                continue
            record_years[read.identifier] = fits[read.identifier].fit.years
        records.append(contract.ReadRecord(read.kind, read.identifier, datasets.get((read.kind, read.identifier))))
    interval = None
    if target.level_read == routes.UNIVARIATE:
        fit = fits.get(target.fit_identifier(target.statistics[0]))
        if fit is not None:
            # A stored fit carries the members the interval reads.
            interval = contract.interval_record(univariate_interval(fit, target.return_period))  # pyright: ignore[reportArgumentType]
    return contract.TargetFacts(
        target,
        reads,
        tuple(records),
        fit_record_years=record_years,
        units={name: units[name] for name in (*target.statistics, *target.companions) if name in units},
        interval=interval,
    )


def design_storm_set(
    design: SamplingConfig, table: Mapping[str, Any], files: Mapping[str, Path]
) -> contract.DesignStormSet:
    """The publisher's set of `design`, from the run's files by name.

    `files` holds the sampler's three files, the design branch's series and statistics files, `exceedance_fits.json` and,
    when a target reads it, `observed_donor_index.json`. `table` is the run's `[monte_carlo_design_storms]` table.
    """
    if Path(files[TARGETS_FILE]).read_bytes() != targets_document(design):
        raise contract.CatalogContractError(
            TARGETS_FILE_MISMATCH, f"{TARGETS_FILE} differs from the targets of the run's design"
        )
    attempts = AttemptLedger.from_bytes(Path(files[ATTEMPTS_FILE]).read_bytes()).rows
    modal = ModalLedger.from_bytes(Path(files[MODAL_FILE]).read_bytes()).rows
    roles, units = _roles(design, table)
    events = {row[contract.ATTEMPT_KEY]: row["target_id"] for row in (*attempts, *modal)}

    stored = fits_artifact.read(files[FITS_ARTIFACT])
    fits = {record.identifier: record for by_method in stored.fits.values() for record in by_method.values()}
    datasets = {(routes.MARGINAL_FIT, identifier): stored.record for identifier in fits}
    donor_index = files.get(DONOR_INDEX_ARTIFACT)
    if donor_index is not None:
        dataset = read_donor_index(donor_index).observed_event_dataset_id
        for target in design.targets:
            if target.donor_index is not None:
                datasets[(routes.OBSERVED_DONOR_INDEX, target.donor_index)] = dataset

    reads = resolve_target_reads(design)
    return contract.DesignStormSet(
        tuple(_facts(target, reads[target.target_id], fits, datasets, units) for target in design.targets),
        attempts,
        modal,
        outcomes=_outcomes(files, events, roles),
        donor_index=donor_index,
    )


__all__ = [
    "SERIES_FILE",
    "SERIES_MISMATCH",
    "STATISTICS_FILE",
    "TARGETS_FILE_MISMATCH",
    "design_storm_set",
]
