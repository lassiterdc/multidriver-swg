"""Witnesses of the replay driver: a statistics row replays from its token alone, drawing nothing in any kind.

Every fixture is invented and every expected value is decided by hand from the fixture. The rebuild handlers, the
composition and the donor rescalings are counting fakes, so a replay that drew, composed or rescaled more than its token
allows shows as a call count, and a replay that should touch none of them shows as zero calls.
"""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest

from multidriver_swg.timeseries_synthesis import donors, forms, replay
from multidriver_swg.timeseries_synthesis.acceptance import (
    CURRENT_THREE_CHECKS,
    LEGACY_ATTAINMENT_ONLY,
    AcceptancePolicy,
)
from multidriver_swg.timeseries_synthesis.admission import UNSUPPORTED_ROLES
from multidriver_swg.timeseries_synthesis.attempt import AttemptResult, DesignStormComposition
from multidriver_swg.timeseries_synthesis.candidate_table import (
    ASSIGNED,
    ATTEMPT_REASONS,
    EMITTED,
    EMPTY_ATTEMPT_SEQUENCE,
    MISSING_NTR_SOURCE,
    REJECTED,
    CandidateRow,
    DriverSearch,
    ReplayToken,
)
from multidriver_swg.timeseries_synthesis.gate import GateFailure, Pass
from multidriver_swg.timeseries_synthesis.outcomes import TideFailure, TideOffset
from multidriver_swg.timeseries_synthesis.rain import RESCALING_NOT_CONVERGED
from multidriver_swg.timeseries_synthesis.replay import register_rebuild
from multidriver_swg.timeseries_synthesis.replay_driver import (
    ReplayInputs,
    ReplayRefusal,
    ReplayResult,
)
from multidriver_swg.timeseries_synthesis.replay_driver import replay as replay_row

PROVENANCE = {"provenance_record_id": "prov-1", "provenance_record_sha256": "ab" * 32}
K = 3
LIMIT = 4
SUPPORT = {"rain": {"r1", "r2", "r3"}, "ntr": {"n1", "n2", "n3"}}
TIDE_POOL_EMPTY = "tide_pool_empty"
GATE_REASON = next(reason for reason in ATTEMPT_REASONS if reason not in (RESCALING_NOT_CONVERGED, TIDE_POOL_EMPTY))

CURRENT = AcceptancePolicy(
    CURRENT_THREE_CHECKS,
    LIMIT,
    0.1,
    0.1,
    100.0,
    outside_event_type=True,
    lag_out_of_bound=True,
    lag_bound_hours=1.0,
)
PRE_REFACTOR = AcceptancePolicy(LEGACY_ATTAINMENT_ONLY, LIMIT, 0.1, 0.1, 100.0)


def _result(reason: str | None = None, *, tide_failure: bool = False) -> AttemptResult:
    """An attempt result that passed (reason None), failed the gate (any other reason) or failed its tide."""
    composition = DesignStormComposition(
        design_event_id="de-1",
        form=forms.SAMPLED_COMPONENTS,
        arm="stochastic",
        month=None,
        forcing=None,
        not_applicable=(),
        patterns=(),
        catalog_sha256="sha-1",
        rain_role=None,
        rain_target=None,
        surge_source_route=None,
        surge_shape_digest=None,
        tide_resolution=None,
        lag=None,
        lag_token=None,
        scenario_term=None,
        static_datum=None,
        failure=reason if tide_failure else None,
    )
    gate = None if tide_failure else (Pass() if reason is None else GateFailure(reason))
    return AttemptResult(composition, gate)


class Compose:
    """A composition that records its calls and returns one fixed result, or raises."""

    def __init__(self, result: Any = None, error: Exception | None = None) -> None:
        self.calls: list[tuple[Any, Any]] = []
        self.result = result
        self.error = error

    def __call__(self, unit: Any, outcomes: Any) -> Any:
        self.calls.append((unit, outcomes))
        if self.error is not None:
            raise self.error
        return self.result


class Rescale:
    """A donor rescaling that records the donors it is asked about."""

    def __init__(self, attempt: donors.Attempt) -> None:
        self.attempt = attempt
        self.calls: list[str | int] = []

    def __call__(self, donor: str | int) -> donors.Attempt:
        self.calls.append(donor)
        return self.attempt


def _inputs(policy: AcceptancePolicy = CURRENT, **given: Any) -> ReplayInputs:
    return ReplayInputs(policy=policy, n_neighbors=K, support=SUPPORT, **given)


def _row(token: ReplayToken | None, *, terminal_reason: str | None = None, **fields: Any) -> CandidateRow:
    defaults: dict[str, Any] = {
        "event_form": forms.SAMPLED_COMPONENTS,
        "arm": "stochastic",
        "candidate_outcome": ASSIGNED,
        "event_type": "compound",
        "candidate_index": 1,
        "emission_identity": "slot-1",
        "observed_event_dataset_id": "obs-1",
        "terminal_reason": terminal_reason,
        "token": token,
        **PROVENANCE,
    }
    return CandidateRow(**{**defaults, **fields})


def _rejected(reason: str, **fields: Any) -> CandidateRow:
    """A row rejected at admission: no attempt ran, so it carries no token."""
    return _row(None, candidate_outcome=REJECTED, emission_identity=None, candidate_reason=reason, **fields)


def _empty_row(token: ReplayToken) -> CandidateRow:
    """A row whose candidate found no valid attempt."""
    return _row(token, candidate_outcome=REJECTED, emission_identity=None, candidate_reason=EMPTY_ATTEMPT_SEQUENCE)


def _search(cursor: int, attempts: int, skips: int, position: int | None = None, donor: str | None = None):
    return DriverSearch(cursor, attempts, skips, position, donor)


def _split_body(**extra: Any) -> dict[str, Any]:
    return {
        "event_form": forms.SAMPLED_COMPONENTS,
        "arm": "stochastic",
        "route": donors.LEGACY_TWO_SEARCH,
        **extra,
    }


def _composition_token(**over: Any) -> ReplayToken:
    """Two rain attempts and one NTR attempt, one composition, one earlier failure: within every bound."""
    fields: dict[str, Any] = {
        "terminal_kind": "composition",
        "searches": {"rain": _search(2, 2, 0, 2, "r2"), "ntr": _search(1, 1, 0, 1, "n1")},
        "compositions": 1,
        "earlier_failures": {RESCALING_NOT_CONVERGED: 1},
        "body": _split_body(unit={"rain": "r2", "ntr": "n1"}, outcomes={"tide": {"start_offset": 3}}),
    }
    return ReplayToken(**{**fields, **over})


def _driver_token(kind: str, **over: Any) -> ReplayToken:
    """The rain driver's rescaling of donor r2 (position 2) is the terminal attempt; the NTR driver ran one attempt."""
    fields: dict[str, Any] = {
        "terminal_kind": kind,
        "searches": {"rain": _search(2, 1, 1, 2, "r2"), "ntr": _search(1, 1, 0, 1, "n1")},
        "compositions": 0,
        "earlier_failures": {},
        "body": _split_body(driver="rain", donor="r2", position=2),
    }
    return ReplayToken(**{**fields, **over})


def _none_token(**over: Any) -> ReplayToken:
    """The NTR driver skipped both positions it scanned and the rain driver scanned none: no attempt ran."""
    fields: dict[str, Any] = {
        "terminal_kind": "none",
        "searches": {"rain": _search(0, 0, 0), "ntr": _search(2, 0, 2)},
        "compositions": 0,
        "earlier_failures": {},
        "body": _split_body(),
    }
    return ReplayToken(**{**fields, **over})


def _archive_token(accepted: dict[str, Any] | None = None, outcomes: Any = None) -> ReplayToken:
    return ReplayToken(
        "archive",
        body={
            "event_form": forms.LEGACY_COMPONENTS,
            "arm": "legacy",
            "accepted": accepted or {"rain": {"donor": "r1", "index": 1}, "ntr": {"donor": "n3", "index": 3}},
            "outcomes": {"tide": {"start_offset": 2}} if outcomes is None else outcomes,
        },
    )


def _legacy_row(token: ReplayToken) -> CandidateRow:
    return _row(token, event_form=forms.LEGACY_COMPONENTS, arm="legacy")


# ---- a row with no token ----


@pytest.mark.parametrize(
    "row",
    [
        _rejected(UNSUPPORTED_ROLES),
        _rejected(MISSING_NTR_SOURCE),
        _rejected(
            MISSING_NTR_SOURCE,
            event_form=forms.COASTAL_ONLY_CONSTANT,
            arm="absolute",
            observed_event_dataset_id=None,
        ),
    ],
)
def test_a_row_with_no_token_returns_its_published_reason_and_touches_nothing(
    row: CandidateRow, monkeypatch: pytest.MonkeyPatch
) -> None:
    """No handler is registered for any pair here, so a lookup, a parse or an execution would show."""
    monkeypatch.setattr(replay, "_HANDLERS", {})
    compose, rescale = Compose(), Rescale(donors.Attempt.PASSED)

    result = replay_row(row, _inputs(compose=compose, rescale={"rain": rescale, "ntr": rescale}))

    assert result == ReplayResult(None, row.candidate_reason)
    assert result.replayed is False
    assert result.passed is None
    assert compose.calls == [] and rescale.calls == []


# ---- handler dispatch by form and arm ----


def test_a_pair_with_no_handler_is_refused_naming_the_form_and_the_arm(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(replay, "_HANDLERS", {})
    row = _row(_composition_token(), terminal_reason=GATE_REASON)

    refusal = replay_row(row, _inputs(compose=Compose(_result(GATE_REASON))))

    assert isinstance(refusal, ReplayRefusal)
    assert (refusal.form, refusal.arm) == (forms.SAMPLED_COMPONENTS, "stochastic")
    assert forms.SAMPLED_COMPONENTS in refusal.message and "stochastic" in refusal.message


def test_a_donor_row_a_pattern_row_and_a_configured_entry_row_each_reach_their_own_handler(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(replay, "_HANDLERS", {})
    seen: dict[str, list[Any]] = {"donor": [], "pattern": [], "configured": []}

    def donor_handler(unit: Any, input: Any, compose: Any, outcomes: Any) -> AttemptResult:  # noqa: A002
        seen["donor"].append(unit)
        return _result()

    def pattern_handler(unit: Any, input: Any, selections: Any, outcomes: Any) -> AttemptResult:  # noqa: A002
        seen["pattern"].append(unit)
        return _result()

    def configured_handler(unit: Any, input: Any, selections: Any, outcomes: Any) -> AttemptResult:  # noqa: A002
        seen["configured"].append(unit)
        return _result()

    register_rebuild(forms.SAMPLED_COMPONENTS, "stochastic", donor_handler)
    register_rebuild(forms.SAMPLED_COMPONENTS, "conventional_rainfall_target", pattern_handler)
    register_rebuild(forms.COASTAL_ONLY_CONSTANT, "absolute", configured_handler)
    selections = SimpleNamespace(
        catalog=SimpleNamespace(sha256="sha-1", entry=lambda identifier: ("entry", identifier))
    )
    entry_body = {"unit": "entry-1", "catalog_sha256": "sha-1", "outcomes": {"tide": {"start_offset": 0}}}
    pattern_token = ReplayToken(
        "composition",
        compositions=1,
        body={"event_form": forms.SAMPLED_COMPONENTS, "arm": "conventional_rainfall_target", **entry_body},
    )
    configured_token = ReplayToken(
        "composition",
        compositions=1,
        body={"event_form": forms.COASTAL_ONLY_CONSTANT, "arm": "absolute", **entry_body},
    )
    inputs = _inputs(input=object(), selections=selections, compose=Compose())

    donor = replay_row(_row(_composition_token()), inputs)
    pattern = replay_row(_row(pattern_token, arm="conventional_rainfall_target"), inputs)
    configured = replay_row(
        _row(
            configured_token,
            event_form=forms.COASTAL_ONLY_CONSTANT,
            arm="absolute",
            observed_event_dataset_id=None,
            candidate_outcome=EMITTED,
            event_type=None,
            candidate_index=None,
            design_event_id="de-1",
            emission_identity="de-1",
        ),
        inputs,
    )

    assert [type(r) for r in (donor, pattern, configured)] == [ReplayResult] * 3
    assert seen["donor"] == [donors.DonorUnit("r2", "n1")]
    assert seen["pattern"] == [("entry", "entry-1")]
    assert seen["configured"] == [("entry", "entry-1")]


def test_a_catalog_other_than_the_one_the_token_recomposed_from_is_refused_before_its_handler_runs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(replay, "_HANDLERS", {})
    calls: list[Any] = []
    register_rebuild(forms.SAMPLED_COMPONENTS, "conventional_rainfall_target", lambda *args: calls.append(args))
    token = ReplayToken(
        "composition",
        compositions=1,
        body={
            "event_form": forms.SAMPLED_COMPONENTS,
            "arm": "conventional_rainfall_target",
            "unit": "entry-1",
            "catalog_sha256": "sha-1",
        },
    )
    other = SimpleNamespace(catalog=SimpleNamespace(sha256="sha-2", entry=lambda identifier: identifier))

    refusal = replay_row(_row(token, arm="conventional_rainfall_target"), _inputs(input=object(), selections=other))

    assert isinstance(refusal, ReplayRefusal) and refusal.field == "body.catalog_sha256"
    assert calls == []


# ---- kind composition ----


def test_a_composition_token_recomposes_its_last_composition_with_every_recorded_outcome_injected() -> None:
    token = _composition_token(
        body=_split_body(
            unit={"rain": "r2", "ntr": "n1"},
            outcomes={"tide": {"rejected_offsets": [1, 2], "exhausted": True}},
        )
    )
    compose = Compose(_result(GATE_REASON))

    result = replay_row(_row(token, terminal_reason=GATE_REASON), _inputs(compose=compose))

    assert isinstance(result, ReplayResult)
    assert (result.kind, result.reason, result.passed) == ("composition", GATE_REASON, False)
    assert result.attempt is compose.result
    ((unit, outcomes),) = compose.calls
    assert unit == donors.DonorUnit("r2", "n1")
    assert outcomes.tide == TideFailure((1, 2), True)


def test_a_passing_composition_replays_as_a_pass() -> None:
    compose = Compose(_result())

    result = replay_row(_row(_composition_token(), terminal_reason=None), _inputs(compose=compose))

    assert isinstance(result, ReplayResult)
    assert (result.reason, result.passed) == (None, True)
    ((_, outcomes),) = compose.calls
    assert outcomes.tide == TideOffset(3)


def test_a_recorded_tide_pool_empty_replays_and_a_replay_that_no_longer_fails_is_refused() -> None:
    token = _composition_token(earlier_failures={})
    row = _row(token, terminal_reason=TIDE_POOL_EMPTY)

    same = replay_row(row, _inputs(compose=Compose(_result(TIDE_POOL_EMPTY, tide_failure=True))))
    changed = replay_row(row, _inputs(compose=Compose(_result())))

    assert isinstance(same, ReplayResult) and same.reason == TIDE_POOL_EMPTY
    assert isinstance(changed, ReplayRefusal) and changed.field == "terminal_reason"


def test_a_composition_that_reproduces_a_different_reason_than_the_row_publishes_is_refused() -> None:
    row = _row(_composition_token(), terminal_reason=RESCALING_NOT_CONVERGED)

    refusal = replay_row(row, _inputs(compose=Compose(_result(GATE_REASON))))

    assert isinstance(refusal, ReplayRefusal) and refusal.field == "terminal_reason"


def test_a_composition_the_bound_inputs_refuse_is_returned_as_a_refusal() -> None:
    row = _row(_composition_token(), terminal_reason=GATE_REASON)

    refusal = replay_row(row, _inputs(compose=Compose(error=ValueError("the pool changed"))))

    assert isinstance(refusal, ReplayRefusal) and refusal.field == "recomposition"
    assert "the pool changed" in refusal.message


def test_a_composition_that_needs_an_input_nobody_bound_is_refused_naming_it() -> None:
    row = _row(_composition_token(), terminal_reason=GATE_REASON)

    refusal = replay_row(row, _inputs())

    assert isinstance(refusal, ReplayRefusal) and refusal.field == "inputs.compose"


def test_an_unreadable_recorded_outcome_is_refused_naming_the_outcomes() -> None:
    token = _composition_token(body=_split_body(unit={"rain": "r2", "ntr": "n1"}, outcomes={"tide": {"bogus": 1}}))
    compose = Compose(_result(GATE_REASON))

    refusal = replay_row(_row(token, terminal_reason=GATE_REASON), _inputs(compose=compose))

    assert isinstance(refusal, ReplayRefusal) and refusal.field == "body.outcomes"
    assert compose.calls == []


# ---- kinds failed_driver and passing_driver ----


def test_a_failed_driver_token_reproduces_the_rescaling_failure_from_that_driver_alone() -> None:
    rescale = {"rain": Rescale(donors.Attempt.FAILED), "ntr": Rescale(donors.Attempt.PASSED)}
    compose = Compose(_result())

    result = replay_row(
        _row(_driver_token("failed_driver"), terminal_reason=RESCALING_NOT_CONVERGED),
        _inputs(compose=compose, rescale=rescale),
    )

    assert isinstance(result, ReplayResult)
    assert (result.kind, result.reason, result.passed) == ("failed_driver", RESCALING_NOT_CONVERGED, False)
    assert rescale["rain"].calls == ["r2"] and rescale["ntr"].calls == []
    assert compose.calls == []


def test_a_passing_driver_token_reproduces_the_pass_with_no_composition() -> None:
    rescale = {"rain": Rescale(donors.Attempt.PASSED), "ntr": Rescale(donors.Attempt.FAILED)}
    compose = Compose(_result())

    result = replay_row(
        _row(_driver_token("passing_driver"), terminal_reason=None), _inputs(compose=compose, rescale=rescale)
    )

    assert isinstance(result, ReplayResult)
    assert (result.kind, result.reason, result.passed) == ("passing_driver", None, True)
    assert rescale["rain"].calls == ["r2"] and compose.calls == []


@pytest.mark.parametrize(
    ("kind", "terminal_reason", "outcome"),
    [
        ("failed_driver", RESCALING_NOT_CONVERGED, donors.Attempt.PASSED),
        ("passing_driver", None, donors.Attempt.FAILED),
        ("failed_driver", RESCALING_NOT_CONVERGED, donors.Attempt.INAPPLICABLE),
    ],
)
def test_a_rescaling_that_does_not_reproduce_the_recorded_outcome_is_refused(
    kind: str, terminal_reason: str | None, outcome: donors.Attempt
) -> None:
    rescale = {"rain": Rescale(outcome), "ntr": Rescale(outcome)}

    refusal = replay_row(_row(_driver_token(kind), terminal_reason=terminal_reason), _inputs(rescale=rescale))

    assert isinstance(refusal, ReplayRefusal) and refusal.field == "body.donor"


def test_a_driver_terminal_row_whose_published_reason_disagrees_with_its_kind_is_refused_before_any_rescaling() -> None:
    rescale = {"rain": Rescale(donors.Attempt.FAILED), "ntr": Rescale(donors.Attempt.FAILED)}

    refusal = replay_row(_row(_driver_token("failed_driver"), terminal_reason=None), _inputs(rescale=rescale))

    assert isinstance(refusal, ReplayRefusal) and refusal.field == "terminal_reason"
    assert rescale["rain"].calls == []


def test_a_driver_terminal_token_whose_donor_is_not_the_search_donor_is_refused() -> None:
    token = _driver_token("failed_driver", body=_split_body(driver="rain", donor="r3", position=2))
    rescale = {"rain": Rescale(donors.Attempt.FAILED), "ntr": Rescale(donors.Attempt.FAILED)}

    refusal = replay_row(_row(token, terminal_reason=RESCALING_NOT_CONVERGED), _inputs(rescale=rescale))

    assert isinstance(refusal, ReplayRefusal) and refusal.field == "body.rain"
    assert rescale["rain"].calls == []


# ---- kind none ----


def test_a_valid_none_token_with_two_ntr_skips_returns_the_empty_sequence_and_executes_nothing() -> None:
    compose, rescale = Compose(_result()), Rescale(donors.Attempt.PASSED)

    result = replay_row(_empty_row(_none_token()), _inputs(compose=compose, rescale={"rain": rescale, "ntr": rescale}))

    assert isinstance(result, ReplayResult)
    assert (result.kind, result.reason, result.passed) == ("none", EMPTY_ATTEMPT_SEQUENCE, None)
    assert result.replayed is False
    assert compose.calls == [] and rescale.calls == []


@pytest.mark.parametrize(
    ("over", "field"),
    [
        ({"searches": {"rain": _search(1, 1, 0, 1, "r1"), "ntr": _search(2, 0, 2)}}, "searches.rain.attempts"),
        ({"earlier_failures": {RESCALING_NOT_CONVERGED: 1}}, f"E[{RESCALING_NOT_CONVERGED}]"),
        ({"compositions": 1}, "n"),
        ({"searches": {"rain": _search(0, 0, 0), "ntr": _search(2, 0, 1)}}, "searches.ntr.cursor"),
    ],
)
def test_a_none_token_that_breaks_its_bound_contract_is_refused_naming_the_field(
    over: dict[str, Any], field: str
) -> None:
    refusal = replay_row(_empty_row(_none_token(**over)), _inputs())

    assert isinstance(refusal, ReplayRefusal) and refusal.field == field


# ---- the bound contract ----


@pytest.mark.parametrize(
    ("over", "field"),
    [
        # a + s != c
        ({"searches": {"rain": _search(3, 1, 1, 2, "r2"), "ntr": _search(1, 1, 0, 1, "n1")}}, "searches.rain.cursor"),
        # c > K
        ({"searches": {"rain": _search(4, 2, 2, 2, "r2"), "ntr": _search(1, 1, 0, 1, "n1")}}, "searches.rain.cursor"),
        # a donor outside the driver's support
        ({"searches": {"rain": _search(2, 2, 0, 2, "zz"), "ntr": _search(1, 1, 0, 1, "n1")}}, "searches.rain.donor"),
        # a position beyond the cursor
        (
            {"searches": {"rain": _search(2, 2, 0, 3, "r2"), "ntr": _search(1, 1, 0, 1, "n1")}},
            "searches.rain.position",
        ),
        # n beyond the policy's attempt limit
        ({"compositions": LIMIT + 1}, "n"),
        # n beyond a_rain + a_ntr - 1
        ({"compositions": 3}, "n"),
        # two compositions with no earlier failure recorded
        ({"compositions": 2, "earlier_failures": {}}, "E"),
        # earlier failures above executed + n - 1
        ({"earlier_failures": {GATE_REASON: 4}}, "E"),
        # E names something that is no attempt reason
        ({"earlier_failures": {"made_up_reason": 1}}, "E[made_up_reason]"),
        # a composition token with no composition
        ({"compositions": 0, "earlier_failures": {}}, "n"),
    ],
)
def test_a_composition_token_outside_the_bound_contract_is_refused_before_anything_is_composed(
    over: dict[str, Any], field: str
) -> None:
    compose = Compose(_result(GATE_REASON))

    refusal = replay_row(_row(_composition_token(**over), terminal_reason=GATE_REASON), _inputs(compose=compose))

    assert isinstance(refusal, ReplayRefusal) and refusal.field == field
    assert compose.calls == []


def test_a_second_composition_is_refused_under_the_pre_refactor_policy_and_admitted_under_the_current_one() -> None:
    token = _composition_token(compositions=2, earlier_failures={GATE_REASON: 1})
    compose = Compose(_result(GATE_REASON))

    pre_refactor = replay_row(_row(token, terminal_reason=GATE_REASON), _inputs(PRE_REFACTOR, compose=compose))
    current = replay_row(_row(token, terminal_reason=GATE_REASON), _inputs(CURRENT, compose=compose))

    assert isinstance(pre_refactor, ReplayRefusal) and pre_refactor.field == "n"
    assert isinstance(current, ReplayResult) and current.reason == GATE_REASON
    assert len(compose.calls) == 1


def test_a_split_token_is_refused_naming_the_neighbour_count_when_none_is_bound() -> None:
    refusal = replay_row(
        _row(_composition_token(), terminal_reason=GATE_REASON),
        ReplayInputs(policy=CURRENT, support=SUPPORT, compose=Compose(_result(GATE_REASON))),
    )

    assert isinstance(refusal, ReplayRefusal) and refusal.field == "inputs.n_neighbors"


# ---- kind archive ----


def test_a_valid_archive_token_hands_its_accepted_donors_and_tide_offset_to_the_legacy_routes() -> None:
    compose = Compose("legacy-result")

    result = replay_row(_legacy_row(_archive_token()), _inputs(compose=compose))

    assert isinstance(result, ReplayResult)
    assert (result.kind, result.reason, result.rebuilt) == ("archive", None, "legacy-result")
    ((accepted, outcomes),) = compose.calls
    assert accepted == {"rain": "r1", "ntr": "n3"}
    assert outcomes.tide == TideOffset(2)


@pytest.mark.parametrize(
    ("accepted", "field"),
    [
        ({"rain": {"donor": "r1", "index": 1}, "ntr": {"donor": "n3", "index": K + 1}}, "body.accepted.ntr.index"),
        ({"rain": {"donor": "r1", "index": 0}, "ntr": {"donor": "n3", "index": 1}}, "body.accepted.rain.index"),
        ({"rain": {"donor": "r1", "index": True}, "ntr": {"donor": "n3", "index": 1}}, "body.accepted.rain.index"),
        ({"rain": {"donor": "r1", "index": 1}, "ntr": {"donor": "n9", "index": 1}}, "body.accepted.ntr.donor"),
        ({"rain": {"donor": "n1", "index": 1}, "ntr": {"donor": "n3", "index": 1}}, "body.accepted.rain.donor"),
    ],
)
def test_an_archive_token_with_an_index_outside_one_to_k_or_a_donor_outside_its_support_is_refused(
    accepted: dict[str, Any], field: str
) -> None:
    compose = Compose("legacy-result")

    refusal = replay_row(_legacy_row(_archive_token(accepted)), _inputs(compose=compose))

    assert isinstance(refusal, ReplayRefusal) and refusal.field == field
    assert compose.calls == []


def test_an_archive_token_carries_no_counter_so_no_counter_check_applies_to_it() -> None:
    """The archive token has no n, no E and no searches, so even an attempt limit of zero does not matter to it."""
    policy = AcceptancePolicy(LEGACY_ATTAINMENT_ONLY, 0, 0.1, 0.1, 100.0)

    result = replay_row(_legacy_row(_archive_token()), _inputs(policy, compose=Compose("legacy-result")))

    assert isinstance(result, ReplayResult) and result.rebuilt == "legacy-result"


def test_an_archive_token_whose_tide_outcome_cannot_be_read_is_refused_and_not_raised() -> None:
    compose = Compose("legacy-result")

    refusal = replay_row(_legacy_row(_archive_token(outcomes={"tide": {"bogus": 1}})), _inputs(compose=compose))

    assert isinstance(refusal, ReplayRefusal) and refusal.field == "body.outcomes"
    assert compose.calls == []


# ---- the token and the row must agree ----


def test_a_token_that_names_another_arm_than_its_row_is_refused() -> None:
    token = _composition_token(body=_split_body(arm="legacy", unit={"rain": "r2", "ntr": "n1"}))
    compose = Compose(_result(GATE_REASON))

    refusal = replay_row(_row(token, terminal_reason=GATE_REASON), _inputs(compose=compose))

    assert isinstance(refusal, ReplayRefusal) and refusal.field == "body.arm"
    assert compose.calls == []
