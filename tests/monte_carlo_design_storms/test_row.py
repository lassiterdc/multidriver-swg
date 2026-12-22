"""Tests of the sampler row: its read set against the graph's, its refusal of a different one, and its three files."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from multidriver_swg.monte_carlo_design_storms import ledger, routes, row
from multidriver_swg.monte_carlo_design_storms.row import (
    ReadSetMismatchError,
    RowInputError,
    SamplerInputs,
    check_read_set,
    read_artifacts,
    run_engine_row,
    run_row,
    serialize_read_set,
)
from multidriver_swg.workflow.design_graph import build_graph
from multidriver_swg.workflow.graph import rule_named
from tests.monte_carlo_design_storms import (
    DESIGN_COPULA,
    NTR,
    PAIR_COPULA,
    RAIN,
    SEED,
    VOLUME,
    config,
    design_inputs,
    target,
)
from tests.monte_carlo_design_storms.test_vectors import ROLES, SPECS


def _inputs() -> SamplerInputs:
    return SamplerInputs(design_inputs(), SPECS, ROLES)


def _sampler_reads(design) -> tuple[str, ...]:
    return next(rule for rule in build_graph(design) if rule.name == "monte_carlo_design_storms").reads


def test_the_serialized_read_set_names_the_artifacts_the_graph_gives_the_sampler_row():
    """Property: for a design, the artifacts its serialized read set names are exactly the reads of the graph built from it.

    Class: a joint target and an `MCDS-AND` target with companions and a second copula.
    Why it is required: the row refuses a read set that differs from the graph's, so the two must agree for the design the graph was built from.
    What kills it: a row mapping that names a copula by anything but its own file.
    Second correct implementation: the graph's own union, which this compares against.
    """
    design = config(
        [
            target(routes.MCDS_OR),
            target(routes.MCDS_AND, copula=DESIGN_COPULA, statistics=[RAIN, NTR], companions=[VOLUME]),
        ]
    )

    check_read_set(serialize_read_set(design), _sampler_reads(design))
    assert set(json.loads(serialize_read_set(design))["artifacts"]) == set(read_artifacts(design))


def test_a_serialized_read_set_that_differs_from_the_graphs_is_refused_naming_both_differences():
    """Property: a read set whose artifacts are not the graph's is refused, and the refusal names what the graph lacks and what it holds beyond.

    Class: the graph built from one design checked against the serialized read set of another naming a different copula.
    Why it is required: a body must never sample from inputs the graph did not give it.
    What kills it: comparing only the count of reads, or only one direction of the difference.
    Second correct implementation: comparing the two sorted tuples.
    """
    built_from = config([target(routes.MCDS_OR)])
    running = config([target(routes.MCDS_OR, copula=DESIGN_COPULA, statistics=[RAIN, NTR], companions=[VOLUME])])

    with pytest.raises(ReadSetMismatchError) as refusal:
        check_read_set(serialize_read_set(running), _sampler_reads(built_from))

    assert f"{DESIGN_COPULA}.json" in str(refusal.value)
    assert f"{PAIR_COPULA}.json" in str(refusal.value)


def test_a_serialized_read_set_that_is_not_one_is_refused():
    """Property: text that is not a read set is refused as a read-set mismatch, not as a parse failure of another kind."""
    with pytest.raises(ReadSetMismatchError):
        check_read_set("{", ())
    with pytest.raises(ReadSetMismatchError):
        check_read_set(json.dumps({"targets": {}}), ())


def test_run_row_writes_one_target_row_and_one_terminal_row_per_attempt(tmp_path: Path):
    """Property: a run writes the targets document (one row per target) and the ledgers, with one terminal attempt row per requested realization.

    Class: one joint target requesting three realizations, run through the real admission, placement and ledger.
    Why it is required: the row is the one place the sampler's parts meet; a row that dropped an attempt would leave a design event with no terminal row.
    What kills it: skipping `sample_target` for a drawing target, or recording an attempt twice.
    Second correct implementation: counting `sample_target`'s envelopes directly.
    """
    design = config([target(routes.MCDS_OR, realizations=3)])

    paths = run_row(design, _inputs(), tmp_path, graph_reads=_sampler_reads(design))

    assert [path.name for path in paths] == list(row.OUTPUTS)
    targets = json.loads(paths[0].read_text())
    attempts = ledger.AttemptLedger.from_bytes(paths[1].read_bytes())
    assert [entry["target_id"] for entry in targets["rows"]] == [design.targets[0].target_id]
    assert len(attempts) == design.targets[0].realizations
    assert len(ledger.ModalLedger.from_bytes(paths[2].read_bytes())) == 0
    assert design.seed == SEED


def test_run_row_refuses_a_different_read_set_before_it_writes_anything(tmp_path: Path):
    """Property: a design whose read set differs from the graph's writes no file.

    Class: a run of one design against the graph built from another.
    Why it is required: a refusal after the ledgers are written would leave files of a run that was refused.
    What kills it: checking after the ledgers are written.
    Second correct implementation: running against a read-only directory.
    """
    built_from = config([target(routes.MCDS_OR)])
    running = config([target(routes.MCDS_OR, copula=DESIGN_COPULA, statistics=[RAIN, NTR], companions=[VOLUME])])

    with pytest.raises(ReadSetMismatchError):
        run_row(running, _inputs(), tmp_path / "out", graph_reads=_sampler_reads(built_from))

    assert not (tmp_path / "out").exists()


def _engine_paths(tmp_path: Path, reads: tuple[str, ...]) -> tuple[list[Path], list[Path]]:
    work = tmp_path / "work"
    inputs = [work / "upstream" / name for name in reads]
    outputs = [work / "monte_carlo_design_storms" / name for name in row.OUTPUTS]
    return inputs, outputs


def test_the_engine_body_with_no_design_writes_the_three_files_empty(tmp_path: Path):
    """Property: a run configuring no design yields three files holding no row, under an empty read set.

    Class: the design-less run the shipped graph is built for.
    Why it is required: the shipped graph's sampler reads nothing, and the engine must still find its three outputs.
    What kills it: writing nothing, or writing a ledger row for a target no design named.
    Second correct implementation: running `run_row` over an empty design, which the design parser refuses.
    """
    inputs, outputs = _engine_paths(tmp_path, ())

    run_engine_row(inputs, outputs, None, None, SEED)

    assert ledger.AttemptLedger.from_bytes(outputs[1].read_bytes()).rows == ()
    assert json.loads(outputs[0].read_text())["rows"] == []


def test_the_engine_body_refuses_inputs_that_are_not_the_designs_and_names_an_input_it_cannot_read(tmp_path: Path):
    """Property: a design is checked against the engine's inputs first, and a matching design whose input file cannot be read is refused naming the file.

    Class: the same design under the inputs of another design, then under its own, whose files are the stubs' empty ones.
    Why it is required: the row samples only from inputs it read, and a stub's empty copula is no copula.
    What kills it: sampling with whatever inputs were handed, or reading the inputs before checking the set.
    Second correct implementation: reading the files by hand.
    """
    design = config([target(routes.MCDS_OR)])

    inputs, outputs = _engine_paths(tmp_path, ("exceedance_fits.json",))
    with pytest.raises(ReadSetMismatchError):
        run_engine_row(inputs, outputs, design, None, SEED)

    inputs, outputs = _engine_paths(tmp_path, _sampler_reads(design))
    for path in inputs:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"")
    with pytest.raises(RowInputError, match="cannot be read"):
        run_engine_row(inputs, outputs, design, None, SEED)


def test_the_graphs_sampler_outputs_are_the_ones_the_row_writes():
    """Property: the outputs the graph declares for the sampler row are the ones the row writes, in the same order."""
    assert rule_named("monte_carlo_design_storms").outputs == row.OUTPUTS
