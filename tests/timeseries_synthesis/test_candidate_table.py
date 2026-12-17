"""Witnesses of the statistics table (`candidate_table`): one row per candidate, explicit nulls, units and the token column.

Every fixture is invented; the expected values are decided by hand from the fixtures, never read back from the module under test.
"""

from __future__ import annotations

import json
import math

import pandas
import pytest

from multidriver_swg.timeseries_synthesis import forms
from multidriver_swg.timeseries_synthesis.candidate_table import (
    ADMISSIBLE_UNASSIGNED,
    ASSIGNED,
    ATTEMPT_REASONS,
    EMITTED,
    REJECTED,
    CandidateRow,
    CandidateTableError,
    DriverSearch,
    ReplayToken,
    StatisticRecord,
    build_table,
    parse_token,
    read_table,
)

PROVENANCE = {"provenance_record_id": "prov-1", "provenance_record_sha256": "ab" * 32}
UNITS = {"event_depth": "mm", "peak_surge": "m"}


def _stochastic(index: int, outcome: str = ASSIGNED, **fields) -> CandidateRow:
    defaults = {
        "event_form": forms.COASTAL_ONLY_CONSTANT,
        "arm": "absolute",
        "candidate_outcome": outcome,
        "event_type": "compound",
        "candidate_index": index,
        "emission_identity": f"slot-{index}" if outcome == ASSIGNED else None,
        "token": ReplayToken("none"),
        **PROVENANCE,
    }
    return CandidateRow(**{**defaults, **fields})


def _split_token() -> ReplayToken:
    return ReplayToken(
        "failed_driver",
        searches={
            "rain": DriverSearch(cursor=4, attempts=2, skips=2, position=3, donor="d-17"),
            "ntr": DriverSearch(cursor=1, attempts=1, skips=0, position=1, donor=9),
        },
        compositions=1,
        earlier_failures={"rescaling_not_converged": 1},
        last_composition={"rain": 5, "ntr": 2},
        body={"routes": {"donor": "n_nearest"}, "outcomes": [1.5, 2]},
    )


def test_the_table_has_one_row_per_candidate_with_explicit_nulls_and_units_on_every_statistic_column():
    rows = [
        _stochastic(0, statistics={"event_depth": StatisticRecord(10.0, 12.5)}),
        _stochastic(1, ADMISSIBLE_UNASSIGNED),
        _stochastic(2, REJECTED, candidate_reason="no_valid_attempt", terminal_reason="attainment_missed"),
    ]
    table = build_table(rows, UNITS)
    frame = table.frame
    assert len(frame) == 3
    assert frame["emission_identity"].tolist() == ["slot-0", None, None]
    assert frame["candidate_reason"].tolist() == [None, None, "no_valid_attempt"]
    assert frame["design_event_id"].isna().all()
    assert frame.loc[0, "event_depth__residual"] == pytest.approx(2.5)
    assert frame.loc[1, ["event_depth__target", "event_depth__realized", "event_depth__residual"]].isna().all()
    assert frame["peak_surge__target"].isna().all()
    assert table.column_attrs["event_depth__residual"] == {"units": "mm"}
    assert table.column_attrs["peak_surge__target"] == {"units": "m"}
    assert set(table.column_attrs) == {
        f"{name}__{part}" for name in UNITS for part in ("target", "realized", "residual")
    }
    for reason in ATTEMPT_REASONS:
        assert frame[f"earlier_{reason}_count"].tolist() == [0, 0, 0]


def test_the_evaluation_key_is_unique_within_the_run():
    with pytest.raises(CandidateTableError, match="more than one row"):
        build_table([_stochastic(3), _stochastic(3, ADMISSIBLE_UNASSIGNED)], UNITS)
    twin = _stochastic(3, event_type="other")
    assert len(build_table([_stochastic(3), twin], UNITS).frame) == 2


def test_a_return_level_row_is_keyed_by_the_design_event_alone():
    row = CandidateRow(
        event_form=forms.COASTAL_ONLY_CONSTANT,
        arm="absolute",
        candidate_outcome=EMITTED,
        design_event_id="rl-100yr",
        emission_identity="rl-100yr",
        token=ReplayToken("composition", compositions=1),
        **PROVENANCE,
    )
    frame = build_table([row], UNITS).frame
    assert frame.loc[0, "design_event_id"] == "rl-100yr" and pandas.isna(frame.loc[0, "event_type"])
    assert pandas.isna(frame.loc[0, "candidate_index"])
    with pytest.raises(CandidateTableError):
        CandidateRow(
            event_form=forms.COASTAL_ONLY_CONSTANT,
            arm="absolute",
            candidate_outcome=ASSIGNED,
            design_event_id="rl-100yr",
            emission_identity="rl-100yr",
            token=ReplayToken("none"),
            **PROVENANCE,
        )
    with pytest.raises(CandidateTableError, match="emission identity"):
        CandidateRow(
            event_form=forms.COASTAL_ONLY_CONSTANT,
            arm="absolute",
            candidate_outcome=EMITTED,
            design_event_id="rl-100yr",
            emission_identity="other",
            token=ReplayToken("none"),
            **PROVENANCE,
        )


def test_a_rejected_row_carries_no_emission_identity_and_an_emitted_row_must_carry_one():
    with pytest.raises(CandidateTableError):
        _stochastic(0, REJECTED, candidate_reason="no_valid_attempt", emission_identity="slot-0")
    with pytest.raises(CandidateTableError):
        _stochastic(0, ASSIGNED, emission_identity=None)
    with pytest.raises(CandidateTableError):
        _stochastic(0, ADMISSIBLE_UNASSIGNED, candidate_reason="no_valid_attempt")
    with pytest.raises(CandidateTableError):
        _stochastic(0, REJECTED, candidate_reason="made_up")


def test_only_an_admission_rejection_may_have_no_token():
    row = _stochastic(0, REJECTED, candidate_reason="unsupported_roles", token=None)
    frame = build_table([row], UNITS).frame
    assert frame.loc[0, "replay_token"] is None
    assert read_table(frame)[0].token is None
    with pytest.raises(CandidateTableError, match="no replay token"):
        _stochastic(0, REJECTED, candidate_reason="no_valid_attempt", token=None)
    with pytest.raises(CandidateTableError, match="no replay token"):
        _stochastic(0, ASSIGNED, token=None)


def test_the_token_is_canonical_json_and_round_trips_through_the_frame():
    token = _split_token()
    row = _stochastic(0, token=token, earlier_counts={"rescaling_not_converged": 1}, rain_skip_count=2)
    text = build_table([row], UNITS).frame.loc[0, "replay_token"]
    assert text == json.dumps(json.loads(text), sort_keys=True, separators=(",", ":"))
    parsed = json.loads(text)
    assert parsed["token_schema"] == 1 and parsed["terminal_kind"] == "failed_driver"
    assert parsed["searches"]["rain"] == {"cursor": 4, "attempts": 2, "skips": 2, "position": 3, "donor": "d-17"}
    assert parsed["searches"]["ntr"]["donor"] == 9
    assert parsed["n"] == 1 and parsed["E"] == {"rescaling_not_converged": 1}
    back = read_table(build_table([row], UNITS).frame)[0]
    assert back.token == token
    assert back == row


@pytest.mark.parametrize("kind", ["none", "failed_driver", "passing_driver", "composition", "archive"])
def test_each_terminal_kind_round_trips(kind):
    token = ReplayToken(kind, compositions=None if kind == "archive" else 0)
    assert parse_token(token.serialise()) == token


def test_an_unknown_token_schema_or_kind_is_refused_on_read():
    frame = build_table([_stochastic(0, token=_split_token())], UNITS).frame
    body = json.loads(frame.loc[0, "replay_token"])
    for bad in (2, 0, None, "1", True):
        frame.loc[0, "replay_token"] = json.dumps({**body, "token_schema": bad})
        with pytest.raises(CandidateTableError, match="token_schema"):
            read_table(frame)
    frame.loc[0, "replay_token"] = json.dumps({**body, "terminal_kind": "teleport"})
    with pytest.raises(CandidateTableError, match="terminal_kind"):
        read_table(frame)
    frame.loc[0, "replay_token"] = json.dumps({**body, "extra": 1})
    with pytest.raises(CandidateTableError, match="unknown keys"):
        read_table(frame)
    with pytest.raises(CandidateTableError):
        ReplayToken("none", token_schema=2)


@pytest.mark.parametrize(
    "damage",
    [
        {"E": [1]},
        {"E": {"x": -1}},
        {"E": {"x": True}},
        {"n": -1},
        {"n": 1.5},
        {"searches": {"rain": 3}},
        {"searches": {"moon": {"cursor": 0, "attempts": 0, "skips": 0}}},
        {"searches": {"rain": {"cursor": 0}}},
        {"searches": [1]},
        {"body": [1, 2]},
        {"last_composition": "text"},
    ],
)
def test_a_malformed_token_is_refused_by_the_tables_own_error(damage):
    body = {**json.loads(_split_token().serialise()), **damage}
    with pytest.raises(CandidateTableError):
        parse_token(json.dumps(body))


def test_a_token_that_is_not_json_text_is_refused():
    for bad in ("{", "[]", "3", None, 7):
        with pytest.raises(CandidateTableError):
            parse_token(bad)


def test_a_body_json_cannot_hold_or_a_non_finite_number_is_refused():
    with pytest.raises(CandidateTableError):
        ReplayToken("none", body={"x": math.nan})
    with pytest.raises(CandidateTableError):
        ReplayToken("none", body={"x": {1, 2}})


def test_the_cursor_and_the_terminal_position_stay_apart():
    search = DriverSearch(cursor=7, attempts=1, skips=6, position=0, donor="d-1")
    assert (search.cursor, search.position) == (7, 0)
    assert DriverSearch(cursor=0, attempts=0, skips=0).position is None
    for bad in ({"cursor": -1}, {"attempts": 1.5}, {"skips": True}, {"position": True}, {"donor": ""}, {"donor": True}):
        with pytest.raises(CandidateTableError):
            DriverSearch(**{"cursor": 0, "attempts": 0, "skips": 0, **bad})


def test_a_statistic_the_units_do_not_declare_is_refused_and_a_name_with_the_separator_is_refused():
    row = _stochastic(0, statistics={"mystery": StatisticRecord(1.0, 1.0)})
    with pytest.raises(CandidateTableError, match="units"):
        build_table([row], UNITS)
    with pytest.raises(CandidateTableError):
        build_table([_stochastic(0)], {"a__b": "mm"})
    with pytest.raises(CandidateTableError):
        build_table([_stochastic(0)], {"depth": ""})
    with pytest.raises(CandidateTableError):
        _stochastic(0, statistics={"a__b": StatisticRecord(1.0, 1.0)})


def test_a_statistic_with_one_value_computed_survives_a_round_trip():
    row = _stochastic(0, statistics={"peak_surge": StatisticRecord(2.0, None)})
    back = read_table(build_table([row], UNITS).frame)[0]
    assert back == row


def test_a_residual_is_realized_minus_target_and_null_when_either_is_missing():
    assert StatisticRecord(10.0, 7.5).residual == -2.5
    assert StatisticRecord(None, 7.5).residual is None
    assert StatisticRecord(10.0, None).residual is None
    for bad in (math.nan, math.inf, True, "1"):
        with pytest.raises(CandidateTableError):
            StatisticRecord(bad, 1.0)


def test_a_frame_missing_a_column_or_part_of_a_statistic_is_refused():
    frame = build_table([_stochastic(0)], UNITS).frame
    with pytest.raises(CandidateTableError, match="lacks the columns"):
        read_table(frame.drop(columns=["replay_token"]))
    with pytest.raises(CandidateTableError, match="lacks the columns"):
        read_table(frame.drop(columns=["event_depth__realized"]))


def test_an_empty_table_keeps_its_columns_and_reads_back_empty():
    table = build_table([], UNITS)
    assert len(table.frame) == 0 and "replay_token" in table.frame.columns
    assert read_table(table.frame) == []


def test_an_earlier_count_for_an_unknown_reason_is_refused_and_counts_survive_the_round_trip():
    with pytest.raises(CandidateTableError):
        _stochastic(0, earlier_counts={"made_up": 1})
    row = _stochastic(0, earlier_counts={"tide_pool_empty": 3, "rescaling_not_converged": 1}, ntr_skip_count=4)
    frame = build_table([row], UNITS).frame
    assert frame.loc[0, "earlier_tide_pool_empty_count"] == 3
    assert frame.loc[0, "ntr_skip_count"] == 4
    assert read_table(frame)[0] == row


def test_the_form_binds_the_observed_dataset_field():
    bound = [n for n in forms.FORMS.names() if forms.form(n).observed_parent == forms.OBSERVED_PARENT_BOUND]
    free = [n for n in forms.FORMS.names() if forms.form(n).observed_parent == forms.OBSERVED_PARENT_NOT_APPLICABLE]
    assert bound and free
    for name in bound:
        arm = next(iter(forms.form(name).published_variables))
        with pytest.raises(CandidateTableError, match="observed_event_dataset_id"):
            _stochastic(0, event_form=name, arm=arm)
    for name in free:
        arm = next(iter(forms.form(name).published_variables))
        with pytest.raises(CandidateTableError, match="observed_event_dataset_id"):
            _stochastic(0, event_form=name, arm=arm, observed_event_dataset_id="obs-1")


def test_an_arm_the_form_does_not_have_is_refused():
    with pytest.raises(CandidateTableError, match="arm"):
        _stochastic(0, arm="no_such_arm")


def test_a_row_records_the_form_as_the_reason_its_fields_are_not_applicable():
    declared = forms.form(forms.COASTAL_ONLY_CONSTANT).not_applicable["absolute"]
    assert declared
    frame = build_table([_stochastic(0, not_applicable_fields=declared)], UNITS).frame
    assert frame.loc[0, "not_applicable_reason"] == forms.COASTAL_ONLY_CONSTANT
    assert read_table(frame)[0].not_applicable_fields == tuple(declared)
    assert build_table([_stochastic(0)], UNITS).frame.loc[0, "not_applicable_reason"] is None
