"""The sampler row of the workflow graph: its read set, its read-set check, and the run of every target through the ledger.

The workflow graph's sampler row (`monte_carlo_design_storms`) reads the UNION of the resolved read sets of the
configured targets, which `resolve_target_reads` states. This module is the one place a read is named as a graph
artifact, so the graph's edges and the row's own check state one mapping:

- a marginal fit is read from `exceedance_fits.json`, the artifact that holds every fit under its identifier;
- the return-period copula and the timing copula are each read from the file of their own,
  `{identifier}.json`, which `dependence_modelling.fit.publish_copulas` writes one per identifier;
- the occurrence record is `observed_occurrence.json`;
- the observed donor index is `observed_donor_index.json`.

THE READ-SET CHECK. A row's body is handed the paths the engine resolved from the graph's edges. `serialize_read_set`
states the sampling design's read set as canonical JSON (the artifacts the union names, and each target's reads under
its identifier), and `check_read_set` refuses a serialized read set whose artifacts differ from the graph's reads,
naming what the graph lacks and what it holds beyond the design. A row therefore never samples from inputs another
design resolved to: the graph built for one design is refused by a body running another.

THE RUN. `run_row` takes a `SamplingConfig` and the inputs the run holds (`SamplerInputs`), checks the read set, runs
every target through admission, the coordinate binding, the timing plan, the attempt envelopes and their completion,
and the modal product, and writes the three files of the branch: `design_storm_targets.json` (one row per configured
target: its identities, routes and resolved reads), `design_storm_attempts.json` and `design_storm_modal_vectors.json`.

THE ENGINE BODY. `run_engine_row` is the body the engine runs: it reads the sampling design the run's working directory
holds (`sampling_design.json`; a run that holds none samples no target), checks the read set against the paths the
engine handed the rule, and writes the three files. A design that names targets needs the inputs `SamplerInputs`
carries (the per-event margins, the attainable roles and statistic specifications of the synthesis route, and the lag
margin), and no run-level source states those, so the engine body refuses such a design by name rather than
sampling from inputs it did not read.

Not established: that the graph's read set is the one a run's configuration resolves to, when the run holds no
sampling design: the shipped graph is built from none.
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from multidriver_swg.monte_carlo_design_storms import routes
from multidriver_swg.monte_carlo_design_storms.companions import sample_target, solve_target_level_set
from multidriver_swg.monte_carlo_design_storms.design_inputs import DesignInputs, admit_target
from multidriver_swg.monte_carlo_design_storms.ledger import (
    ATTEMPTS_FILE,
    MODAL_FILE,
    AttemptLedger,
    ModalLedger,
    write_ledgers,
)
from multidriver_swg.monte_carlo_design_storms.most_likely import modal_product
from multidriver_swg.monte_carlo_design_storms.sampling_config import (
    Read,
    SamplingConfig,
    TargetConfig,
    parse_sampling_design,
    resolve_target_reads,
)
from multidriver_swg.monte_carlo_design_storms.target_level import resolve_target_level
from multidriver_swg.monte_carlo_design_storms.timing_draw import TimingInputs, prepare_timing
from multidriver_swg.monte_carlo_design_storms.vectors import (
    AttainableRole,
    StatisticSpec,
    bind_target,
    complete_attempt,
    complete_modal,
)

DESIGN_FILE = "sampling_design.json"
TARGETS_FILE = "design_storm_targets.json"
TARGETS_KIND = "design_storm_targets"
SCHEMA = 1
OUTPUTS = (TARGETS_FILE, ATTEMPTS_FILE, MODAL_FILE)

FITS_ARTIFACT = "exceedance_fits.json"
OCCURRENCE_ARTIFACT = "observed_occurrence.json"
DONOR_INDEX_ARTIFACT = "observed_donor_index.json"


class RowError(ValueError):
    """A sampler row that cannot run: a read set that differs from the graph's, or inputs it holds no source for."""


class ReadSetMismatchError(RowError):
    """A serialized read set whose artifacts differ from the reads the graph gives the row."""


class RowInputError(RowError):
    """A sampling design the engine body holds no source of inputs for."""


@dataclass(frozen=True)
class SamplerInputs:
    """What a run of the row reads beyond the configuration: the admitted design inputs, the synthesis route's roles and the lag margin.

    `design` holds the margins, copulas and occurrence records under the identifiers the design names them by;
    `specs` and `roles` bind each coordinate to an attainable role of the selected synthesis route; `timing` is the lag
    margin and sign convention of the timing draw, needed only where a target reads a timing copula.
    """

    design: DesignInputs
    specs: Mapping[str, StatisticSpec]
    roles: Sequence[AttainableRole]
    timing: TimingInputs | None = None


def read_artifact(read: Read) -> str:
    """The graph artifact a read names: the file the row's input for it is."""
    if read.kind == routes.MARGINAL_FIT:
        return FITS_ARTIFACT
    if read.kind in (routes.DESIGN_STORM_COPULA, routes.TIMING_COPULA_READ):
        return f"{read.identifier}.json"
    if read.kind == routes.OCCURRENCE_RECORD:
        return OCCURRENCE_ARTIFACT
    if read.kind == routes.OBSERVED_DONOR_INDEX:
        return DONOR_INDEX_ARTIFACT
    raise RowError(f"a read of kind {read.kind!r} names no graph artifact; the kinds are {list(routes.READ_KINDS)}")


def read_artifacts(config: SamplingConfig) -> tuple[str, ...]:
    """The union over the targets of the artifacts their resolved read sets name, each once, sorted by name."""
    names = {read_artifact(read) for reads in resolve_target_reads(config).values() for read in reads.all()}
    return tuple(sorted(names))


def serialize_read_set(config: SamplingConfig) -> str:
    """The design's read set as canonical JSON: the artifacts of the union, and each target's reads by `target_id`."""
    reads = resolve_target_reads(config)
    document = {
        "artifacts": list(read_artifacts(config)),
        "targets": {
            target_id: [[read.kind, read.identifier] for read in target_reads.all()]
            for target_id, target_reads in sorted(reads.items())
        },
    }
    return json.dumps(document, sort_keys=True, separators=(",", ":"))


def check_read_set(serialized: str, graph_reads: Iterable[str]) -> None:
    """Refuse a serialized read set whose artifacts are not exactly `graph_reads`, naming the two differences.

    A body running a design other than the one its graph was built from sees the difference here, before it reads or
    draws anything.
    """
    try:
        document = json.loads(serialized)
        artifacts = set(document["artifacts"])
    except (ValueError, KeyError, TypeError) as error:
        raise ReadSetMismatchError(f"the serialized read set is not a read set: {error!r}") from error
    held = set(graph_reads)
    if artifacts != held:
        raise ReadSetMismatchError(
            f"the design's read set differs from the graph's: the graph lacks {sorted(artifacts - held)} "
            f"and holds {sorted(held - artifacts)} beyond the design"
        )


def _target_row(target: TargetConfig, reads: Sequence[Read]) -> dict[str, Any]:
    return {
        "target_id": target.target_id,
        "magnitude_key": target.magnitude_key,
        "formulation": target.formulation,
        "return_period": target.return_period,
        "statistics": list(target.statistics),
        "companions": list(target.companions),
        "requested": target.realizations,
        "design_products": list(target.design_products),
        "fits": dict(target.fits),
        "copula": target.copula,
        "occurrence_record": target.occurrence_record,
        "occurrence_count": target.occurrence_count,
        "timing_copula_identifier": target.timing_copula,
        "donor_index": target.donor_index,
        "synthesis": dict(target.synthesis),
        "routes": target.routes_record(),
        "reads": [[read.kind, read.identifier] for read in reads],
    }


def targets_document(config: SamplingConfig) -> bytes:
    """`design_storm_targets.json` as canonical JSON: one row per configured target, in the design's order."""
    reads = resolve_target_reads(config)
    rows = [_target_row(target, reads[target.target_id].all()) for target in config.targets]
    document = {"kind": TARGETS_KIND, "schema": SCHEMA, "rows": rows}
    return (json.dumps(document, sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n").encode("utf-8")


def run_row(
    config: SamplingConfig, inputs: SamplerInputs, directory: Path, *, graph_reads: Iterable[str]
) -> tuple[Path, Path, Path]:
    """Check the read set against `graph_reads`, run every target, and write the branch's three files into `directory`.

    Returns the paths of the targets, attempts and modal files. A target is admitted, bound and planned before any of
    its attempts is drawn, and a refusal of any of those is raised before a file of the run is written.
    """
    check_read_set(serialize_read_set(config), graph_reads)
    attempts, modal = AttemptLedger(), ModalLedger()
    for target in config.targets:
        prepared = admit_target(target, inputs.design)
        binding = bind_target(prepared, inputs.specs, inputs.roles)
        plan = prepare_timing(prepared, inputs.timing)
        if target.draws_attempts:
            attempts.record_all(
                complete_attempt(prepared, envelope, binding, config.seed, plan)
                for envelope in sample_target(prepared, config.seed)
            )
        if target.wants_modal_product:
            level = resolve_target_level(prepared)
            level_set, refusal = solve_target_level_set(prepared, level)
            modal.record(complete_modal(modal_product(prepared, level, level_set, refusal), binding))
    directory.mkdir(parents=True, exist_ok=True)
    targets_path = directory / TARGETS_FILE
    targets_path.write_bytes(targets_document(config))
    attempts_path, modal_path = write_ledgers(directory, attempts, modal)
    return targets_path, attempts_path, modal_path


def run_engine_row(inputs: Sequence[Path], outputs: Sequence[Path], working_directory: Path, seed: int) -> None:
    """The engine's body of the sampler row: the design the working directory holds, the paths the engine handed, the three files.

    `inputs` are the paths the engine resolved from the graph's edges for this row and `outputs` its declared outputs,
    in the order the graph declares them (`OUTPUTS`). A working directory with no `sampling_design.json` holds no
    target, so the row writes the three files empty: a run that configured no design-storm target has nothing to
    sample, and the read set it serializes is empty, which the graph built from no design also reads.
    """
    if tuple(path.name for path in outputs) != OUTPUTS:
        raise RowError(f"the sampler row writes {list(OUTPUTS)}, and the engine handed {[p.name for p in outputs]}")
    graph_reads = [path.name for path in inputs]
    design_path = working_directory / DESIGN_FILE
    if not design_path.is_file():
        config = SamplingConfig(seed=seed, targets=(), unused_selections=())
        check_read_set(serialize_read_set(config), graph_reads)
        directory = outputs[0].parent
        directory.mkdir(parents=True, exist_ok=True)
        outputs[0].write_bytes(targets_document(config))
        write_ledgers(directory, AttemptLedger(), ModalLedger())
        return
    config = parse_sampling_design(json.loads(design_path.read_text(encoding="utf-8")), seed=seed)
    check_read_set(serialize_read_set(config), graph_reads)
    raise RowInputError(
        f"{design_path.name} names {len(config.targets)} target(s), and the run holds no source of the per-event "
        "margins, the attainable roles and statistic specifications of the synthesis route, or the lag margin that "
        "`SamplerInputs` carries; the row samples from `run_row` given those inputs and from nothing it did not read"
    )


__all__ = [
    "DESIGN_FILE",
    "DONOR_INDEX_ARTIFACT",
    "FITS_ARTIFACT",
    "OCCURRENCE_ARTIFACT",
    "OUTPUTS",
    "TARGETS_FILE",
    "TARGETS_KIND",
    "ReadSetMismatchError",
    "RowError",
    "RowInputError",
    "SamplerInputs",
    "check_read_set",
    "read_artifact",
    "read_artifacts",
    "run_engine_row",
    "run_row",
    "serialize_read_set",
    "targets_document",
]
