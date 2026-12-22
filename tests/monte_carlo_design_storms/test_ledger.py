"""Tests of the attempt ledger and the modal entries: one terminal row per attempt, byte for byte."""

from __future__ import annotations

import json
from dataclasses import replace

import pytest

from multidriver_swg.dependence_modelling import sampling
from multidriver_swg.monte_carlo_design_storms import ledger, routes, timing_draw
from multidriver_swg.monte_carlo_design_storms.companions import (
    CONDITIONAL_DRAW_REFUSED,
    NOT_DRAWN,
    NOT_PLACED,
    PLACEMENT_REFUSED,
    sample_target,
    solve_target_level_set,
)
from multidriver_swg.monte_carlo_design_storms.design_inputs import admit_target
from multidriver_swg.monte_carlo_design_storms.ledger import AttemptLedger, LedgerError, ModalLedger
from multidriver_swg.monte_carlo_design_storms.most_likely import MODAL_POINT_REFUSED, modal_product
from multidriver_swg.monte_carlo_design_storms.sampling_config import modal_event_id
from multidriver_swg.monte_carlo_design_storms.target_level import resolve_target_level
from multidriver_swg.monte_carlo_design_storms.timing_draw import TIMING_DRAW_REFUSED, prepare_timing
from multidriver_swg.monte_carlo_design_storms.vectors import (
    ATTAINABILITY_VIOLATED,
    HANDED_ON,
    MAXIMUM_ACCUMULATION,
    RAIN_DRIVER,
    REFUSED,
    AttainableRole,
    StatisticSpec,
    bind_coordinates,
    bind_target,
    complete_attempt,
    complete_modal,
)
from tests.monte_carlo_design_storms import (
    NTR,
    PAIR_COPULA,
    RAIN,
    SEED,
    VOLUME,
    admitted,
    config,
    design_inputs,
    target,
)
from tests.monte_carlo_design_storms.test_vectors import LAG_INPUTS, ROLES, SPECS, timing_fields

# RAIN is the 12-hour and NTR the 24-hour maximum accumulation of one series: (40, 60) passes and (60, 40) is refused.
ACCUMULATION_SPECS = {
    RAIN: StatisticSpec(RAIN, "mm", 12.0, MAXIMUM_ACCUMULATION),
    NTR: StatisticSpec(NTR, "mm", 24.0, MAXIMUM_ACCUMULATION),
}
ACCUMULATION_ROLES = [
    AttainableRole("acc_12h", RAIN_DRIVER, RAIN, "mm", 12.0),
    AttainableRole("acc_24h", RAIN_DRIVER, NTR, "mm", 24.0),
]
PASSES, FAILS = {RAIN: 40.0, NTR: 60.0}, {RAIN: 60.0, NTR: 40.0}


def _timed(realizations: int = 5):
    return target(routes.MCDS_OR, realizations=realizations, **timing_fields())


def _scenario(monkeypatch=None):
    """Five attempts of one target that end as: delivered, placement refused, companion refused, violated, timing refused."""
    prepared = admitted(_timed(5))
    binding = bind_target(prepared, ACCUMULATION_SPECS, ACCUMULATION_ROLES)
    plan = prepare_timing(prepared, LAG_INPUTS)
    base = list(sample_target(prepared, SEED))
    envelopes = [
        replace(base[0], target_values=dict(PASSES)),
        replace(
            base[1],
            outcome=PLACEMENT_REFUSED,
            reason="not bracketed",
            target_values={RAIN: NOT_PLACED, NTR: NOT_PLACED},
            coordinates={},
        ),
        replace(base[2], outcome=CONDITIONAL_DRAW_REFUSED, reason="moved", companion_values={VOLUME: NOT_DRAWN}),
        replace(base[3], target_values=dict(FAILS)),
        replace(base[4], target_values=dict(PASSES)),
    ]
    original = sampling.sample_conditional
    calls = []

    def refuse_third_timing_draw(*args, **kwargs):
        calls.append(1)
        if len(calls) == 3:
            raise sampling.SamplingError("the library returned a given value that moved")
        return original(*args, **kwargs)

    if monkeypatch is not None:
        monkeypatch.setattr(timing_draw.sampling, "sample_conditional", refuse_third_timing_draw)
    return [complete_attempt(prepared, e, binding, SEED, plan) for e in envelopes]


def test_every_attempt_ends_in_exactly_one_terminal_row_with_one_typed_reason(monkeypatch):
    """T-7 (ledger half): one row per attempt, delivered or refused with one reason of the closed set."""
    completed = _scenario(monkeypatch)
    table = AttemptLedger()
    table.record_all(completed)
    rows = table.rows
    assert [row["design_event_id"] for row in rows] == [c.envelope.design_event_id for c in completed]
    assert len({row["design_event_id"] for row in rows}) == len(rows) == 5
    assert [(row["outcome"], row["reason"]) for row in rows] == [
        (HANDED_ON, None),
        (REFUSED, PLACEMENT_REFUSED),
        (REFUSED, CONDITIONAL_DRAW_REFUSED),
        (REFUSED, ATTAINABILITY_VIOLATED),
        (REFUSED, TIMING_DRAW_REFUSED),
    ]
    counts = table.counts()
    assert (counts.attempted, counts.refused, counts.handed_on) == (5, 4, 1)
    assert counts.refused_by_reason == {
        PLACEMENT_REFUSED: 1,
        CONDITIONAL_DRAW_REFUSED: 1,
        ATTAINABILITY_VIOLATED: 1,
        TIMING_DRAW_REFUSED: 1,
    }
    assert counts.attempted == counts.refused + counts.handed_on


def test_an_attempt_refused_at_the_timing_draw_keeps_its_identity_and_values_in_its_one_row(monkeypatch):
    """T-7: admitted at placement, refused at timing: one terminal row with identity and values, and no vector."""
    refused = _scenario(monkeypatch)[4]
    row = ledger.terminal_row(refused)
    assert row["sampling_outcome"] == "admitted" and row["reason"] == TIMING_DRAW_REFUSED and row["vector"] is None
    assert row["design_event_id"] == refused.envelope.design_event_id and row["attempt_index"] == 4
    assert row["target_values"] == PASSES and row["timing"]["outcome"] == timing_draw.REFUSED
    assert "moved" in row["detail"] and row["timing"]["lag_hours"] is None
    assert row["attainability"]["checked"] is False
    assert row["coordinates"] == refused.envelope.coordinates and row["return_period"] == refused.envelope.return_period


def test_a_refused_attempt_names_its_realization_and_the_attainability_row_lists_the_violation(monkeypatch):
    """ASR-14: the attainability refusal names the design event and statistics, and the row lists the constraint."""
    row = ledger.terminal_row(_scenario(monkeypatch)[3])
    assert row["design_event_id"] in row["detail"] and RAIN in row["detail"] and NTR in row["detail"]
    assert row["attainability"]["checked"] and row["attainability"]["violations"][0]["statistics"] == [RAIN, NTR]
    assert row["target_values"] == FAILS and row["vector"] is None


def test_a_later_attempts_row_is_unchanged_by_an_earlier_refusal(monkeypatch):
    """refusing the third timing draw changes no other row, because each attempt draws on its own keyed substreams."""
    baseline = AttemptLedger()
    baseline.record_all(_scenario())
    refused = AttemptLedger()
    refused.record_all(_scenario(monkeypatch))
    unchanged = [index for index in range(5) if baseline.rows[index] == refused.rows[index]]
    assert unchanged == [0, 1, 2, 3]
    assert baseline.rows[4]["outcome"] == HANDED_ON and refused.rows[4]["outcome"] == REFUSED
    assert {key: value for key, value in baseline.rows[4].items() if key in ("design_event_id", "target_values")} == {
        key: value for key, value in refused.rows[4].items() if key in ("design_event_id", "target_values")
    }


def test_a_rerun_reproduces_every_terminal_row_byte_for_byte_and_the_recorded_ledger_replays():
    """T-7: two runs of one seed write the same bytes, and a recorded ledger replays to the same rows and bytes."""

    def run() -> AttemptLedger:
        table = AttemptLedger()
        table.record_all(_scenario())
        return table

    first, second = run(), run()
    assert first.serialize() == second.serialize()
    replayed = AttemptLedger.from_bytes(first.serialize())
    assert list(replayed.rows) == json.loads(first.serialize())["rows"] and replayed.serialize() == first.serialize()
    assert first.serialize().endswith(b"\n")
    different_seed = AttemptLedger()
    prepared = admitted(_timed(2), seed=SEED + 1)
    binding = bind_target(prepared, SPECS, ROLES)
    plan = prepare_timing(prepared, LAG_INPUTS)
    different_seed.record_all(
        complete_attempt(prepared, e, binding, SEED + 1, plan) for e in sample_target(prepared, SEED + 1)
    )
    assert different_seed.serialize() != first.serialize()


def test_a_second_terminal_row_for_one_design_event_is_refused_and_so_is_a_document_that_is_not_a_ledger():
    """A row is written once, and a recorded document must be a ledger of this kind with unique keys."""
    completed = _scenario()
    table = AttemptLedger()
    table.record(completed[0])
    with pytest.raises(LedgerError, match="terminal row"):
        table.record(completed[0])
    document = json.loads(table.serialize())
    document["rows"].append(document["rows"][0])
    with pytest.raises(LedgerError, match="terminal row"):
        AttemptLedger.from_bytes(json.dumps(document).encode())
    with pytest.raises(LedgerError, match="not a design_storm_attempts"):
        AttemptLedger.from_bytes(ModalLedger().serialize())
    with pytest.raises(LedgerError, match="not JSON"):
        AttemptLedger.from_bytes(b"{")


def test_adding_a_target_ahead_of_a_target_or_permuting_the_order_leaves_its_ledger_rows_unchanged():
    """T-7: a target's rows depend on its own keyed streams, not on the targets beside it or the order they run in."""
    other = target(routes.MCDS_OR, realizations=3, return_period=20.0)
    own = target(routes.MCDS_OR, realizations=3)

    def rows_of(targets: list[dict], position: int) -> list[dict]:
        parsed = config(targets)
        prepared = admit_target(parsed.targets[position], design_inputs())
        binding = bind_target(prepared, SPECS, ROLES)
        table = AttemptLedger()
        table.record_all(complete_attempt(prepared, e, binding, SEED) for e in sample_target(prepared, SEED))
        return list(table.rows)

    alone = rows_of([own], 0)
    assert rows_of([other, own], 1) == alone and rows_of([own, other], 0) == alone
    assert rows_of([own, other], 1) != alone


# --- the modal entries ---------------------------------------------------------------------------------------------


def _modal_raw(**fields):
    return target(
        routes.MCDS_U,
        companions=[NTR],
        copula=PAIR_COPULA,
        realizations=0,
        design_products=[routes.MOST_LIKELY_DESIGN_STORM],
        **fields,
    )


def _modal(specs, roles, **fields):
    prepared = admitted(_modal_raw(**fields))
    level = resolve_target_level(prepared)
    level_set, refusal = solve_target_level_set(prepared, level)
    product = modal_product(prepared, level, level_set, refusal)
    binding = bind_coordinates([RAIN, NTR], specs, roles, prepared.target.coordinate_scope.value)
    return product, complete_modal(product, binding)


def test_the_modal_entry_is_keyed_by_its_target_has_no_attempt_and_maps_onto_the_synthesis_input():
    """one entry per target, its own design event, the product kind and the vector, with no attempt index."""
    product, completed = _modal(SPECS, ROLES)
    entry = ledger.modal_entry(completed)
    assert completed.outcome == HANDED_ON and entry["design_event_id"] == modal_event_id(admitted(_modal_raw()).target)
    assert entry["product_kind"] == routes.MOST_LIKELY_DESIGN_STORM and "attempt_index" not in entry
    assert entry["vector"]["synthesis_input"] == {
        "identity": product.design_event_id,
        "rain_roles": ["rain_depth"],
        "ntr_peak_target": product.companion_values[NTR],
    }
    assert entry["vector"]["rain_values"] == {"rain_depth": product.values[RAIN]}


def test_a_modal_vector_that_fails_attainability_is_refused_with_its_reason_and_no_vector():
    """`attainability_violated` and no vector for a modal vector that breaks a constraint."""
    _, completed = _modal(ACCUMULATION_SPECS, ACCUMULATION_ROLES)
    entry = ledger.modal_entry(completed)
    assert (entry["outcome"], entry["reason"], entry["vector"]) == (REFUSED, ATTAINABILITY_VIOLATED, None)
    assert RAIN in entry["detail"] and NTR in entry["detail"] and entry["design_event_id"] in entry["detail"]


def test_a_modal_point_the_maximiser_refused_is_a_typed_refusal_with_no_vector():
    """a modal product that was never computed is `modal_point_refused`, checks nothing and hands nothing on."""
    product, _ = _modal(SPECS, ROLES)
    refused = replace(product, outcome=MODAL_POINT_REFUSED, reason="no convergence", values=None, companion_values=None)
    binding = bind_coordinates([RAIN, NTR], SPECS, ROLES, routes.ATTAINED_ROLES)
    entry = ledger.modal_entry(complete_modal(refused, binding))
    assert (entry["outcome"], entry["reason"], entry["detail"], entry["vector"]) == (
        REFUSED,
        MODAL_POINT_REFUSED,
        "no convergence",
        None,
    )
    assert entry["attainability"]["checked"] is False


def test_the_modal_ledger_holds_one_entry_per_target_and_replays():
    """One modal entry per target: a second is refused, and the recorded document replays byte for byte."""
    _, completed = _modal(SPECS, ROLES)
    table = ModalLedger()
    table.record(completed)
    with pytest.raises(LedgerError, match="terminal row"):
        table.record(completed)
    assert ModalLedger.from_bytes(table.serialize()).serialize() == table.serialize()
    assert [row["target_id"] for row in table.rows] == [completed.product.target_id]


def test_both_files_are_written_together_with_the_ledgers_bytes(tmp_path):
    """The sampler row's two outputs are written with the canonical bytes, the modal file empty where no target selects it."""
    attempts = AttemptLedger()
    attempts.record_all(_scenario())
    paths = ledger.write_ledgers(tmp_path / "outputs", attempts)
    assert [path.name for path in paths] == [ledger.ATTEMPTS_FILE, ledger.MODAL_FILE]
    assert paths[0].read_bytes() == attempts.serialize()
    assert json.loads(paths[1].read_bytes())["rows"] == []
    _, completed = _modal(SPECS, ROLES)
    modal = ModalLedger()
    modal.record(completed)
    paths = ledger.write_ledgers(tmp_path / "outputs", attempts, modal)
    assert paths[1].read_bytes() == modal.serialize() and len(json.loads(paths[1].read_bytes())["rows"]) == 1
