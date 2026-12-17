"""Witnesses of the candidate orchestrator: the attempt loop, the stop rule, the split-route stream, the assignment join and the run failures.

Every fixture is invented. A candidate's units are scripted: a unit's composition is looked up in a table of outcomes the
test states, so each expected row, count and token field is decided by hand from that script and never read back from the
module under test.
"""

from __future__ import annotations

import numpy
import pandas
import pytest

from multidriver_swg.event_occurrence_modelling.candidate_supply import CandidatePool
from multidriver_swg.timeseries_synthesis import donors, forms
from multidriver_swg.timeseries_synthesis import orchestrator as orchestrator_module
from multidriver_swg.timeseries_synthesis.acceptance import current_three_checks, legacy_attainment_only
from multidriver_swg.timeseries_synthesis.admission import (
    UNSUPPORTED_ROLES,
    PreflightError,
    PreflightInputs,
    Refusal,
)
from multidriver_swg.timeseries_synthesis.attempt import AttemptResult, DesignStormComposition
from multidriver_swg.timeseries_synthesis.candidate_table import read_table
from multidriver_swg.timeseries_synthesis.gate import (
    ATTAINMENT_MISSED,
    NTR,
    RAIN,
    GateFailure,
    GateInput,
    Pass,
    StatisticTarget,
)
from multidriver_swg.timeseries_synthesis.orchestrator import (
    Candidate,
    RunInputs,
    Skipped,
    SnapshotGuardReached,
    StochasticType,
    SynthesisRunFailure,
    synthesize,
)

FORM, ARM = forms.COASTAL_ONLY_CONSTANT, "absolute"
UNITS = {"peak": "m"}
_LIMITS = {"attempt_limit": 3, "rtol": 0.1, "atol": 0.1, "max_length_hours": 100.0}
LEGACY = legacy_attainment_only(_LIMITS)
CURRENT = current_three_checks(
    {**_LIMITS, "outside_event_type": False, "lag_out_of_bound": False, "lag_bound_hours": 0.0}
)
HOUR = pandas.Timedelta(hours=1)
PASS = "pass"
FAIL = "fail"
FAIL_RAIN = "fail_rain"
FAIL_NTR = "fail_ntr"
PASSING, FAILING, SKIPPED = donors.Attempt.PASSED, donors.Attempt.FAILED, donors.Attempt.INAPPLICABLE


class Log:
    """The order of the run's observable calls: preflight, admission, composition and draw."""

    def __init__(self) -> None:
        self.events: list[str] = []

    def count(self, prefix: str) -> int:
        return sum(1 for event in self.events if event.startswith(prefix))

    def object_generator(self, identifier: str) -> numpy.random.Generator:
        self.events.append(f"draw:{identifier}")
        return numpy.random.default_rng(0)


@pytest.fixture
def log(monkeypatch) -> Log:
    """Stand in for the selection machinery (a run's configuration is the preflight's concern) and record the order of calls."""
    seen = Log()
    real_admit = orchestrator_module.admit

    def preflight(configuration, inputs, mode):
        seen.events.append("preflight")

    def admit(input, form, selections):  # noqa: A002
        seen.events.append(f"admit:{input.identity}")
        if input.identity.startswith("bad"):
            return Refusal(UNSUPPORTED_ROLES, "rainfall", "roles", "invented")
        return real_admit(input, form, selections)

    monkeypatch.setattr(orchestrator_module, "preflight", preflight)
    monkeypatch.setattr(orchestrator_module, "admit", admit)
    monkeypatch.setattr(orchestrator_module, "_selections_by_form", lambda run_inputs, configuration: {(FORM, ARM): {}})
    return seen


def _forcing(level: float) -> pandas.DataFrame:
    index = pandas.TimedeltaIndex([HOUR * i for i in range(3)], name="time")
    return pandas.DataFrame({"boundary": numpy.full(3, level)}, index=index)


def _composition(identity: str, level: float) -> DesignStormComposition:
    return DesignStormComposition(
        design_event_id=identity,
        form=FORM,
        arm=ARM,
        month=None,
        forcing=_forcing(level),
        not_applicable=(),
        patterns=(),
        catalog_sha256="0" * 64,
        rain_role=None,
        rain_target=None,
        surge_source_route=None,
        surge_shape_digest=None,
        tide_resolution=None,
        lag=None,
        lag_token=None,
        scenario_term=None,
        static_datum=None,
    )


def _result(verdict: str, identity: str) -> AttemptResult:
    gate = {
        PASS: Pass(),
        FAIL: GateFailure(ATTAINMENT_MISSED),
        FAIL_RAIN: GateFailure(ATTAINMENT_MISSED, RAIN),
        FAIL_NTR: GateFailure(ATTAINMENT_MISSED, NTR),
    }[verdict]
    return AttemptResult(_composition(identity, 1.5 if verdict == PASS else 9.0), gate)


def _input(identity: str) -> GateInput:
    peak = StatisticTarget("peak", None, 1.5, lambda frame: float(frame["boundary"].max()))
    return GateInput(identity, statistics=(peak,))


def _candidate(identity: str, script, log: Log, **fields) -> Candidate:
    """A candidate whose `compose(unit)` looks the unit up in `script`: a verdict, or `Skipped`, per unit."""

    def compose(unit):
        paired = isinstance(unit, donors.DonorUnit)
        log.events.append(f"compose:{identity}:{unit.rain if paired else unit}")
        outcome = script[(unit.rain, unit.ntr) if paired else unit]
        return outcome if isinstance(outcome, Skipped) else _result(outcome, identity)

    return Candidate(
        form=FORM,
        arm=ARM,
        input=_input(identity),
        provenance_record_id="prov",
        provenance_record_sha256="ab" * 32,
        compose=compose,
        **fields,
    )


def _return_level(identity: str, script, log: Log) -> Candidate:
    return _candidate(identity, script, log, design_event_id=identity, units=tuple(script))


def _run(candidates, log: Log, policy=LEGACY, **fields):
    inputs = RunInputs((PreflightInputs(FORM, ARM),), policy, UNITS, return_level=candidates, **fields)
    return synthesize(inputs, None, log)


def _rows(outputs):
    return {row.evaluation_key: row for row in read_table(outputs.statistics)}


# ---- the stop rule ----


def test_a_skipped_unit_consumes_none_of_the_limit_and_the_candidate_stops_at_its_first_pass(log):
    script = {"a": Skipped((RAIN,)), "b": FAIL, "c": Skipped((NTR,)), "d": FAIL, "e": PASS, "f": PASS}
    outputs = _run([_return_level("X", script, log)], log)
    row = _rows(outputs)["X"]
    assert log.count("compose:X") == 5  # a to e: the pass at e stops the candidate and f is never composed
    assert row.candidate_outcome == "emitted" and row.candidate_reason is None and row.terminal_reason is None
    assert (row.rain_skip_count, row.ntr_skip_count) == (1, 1)
    assert row.earlier_counts[ATTAINMENT_MISSED] == 2
    assert row.token.terminal_kind == "composition" and row.token.compositions == 3
    assert "X__boundary" in outputs.series.data_vars


def test_a_candidate_stops_at_the_attempt_limit_and_is_rejected_with_the_terminal_reason(log):
    outputs = _run([_return_level("X", dict.fromkeys("abcde", FAIL), log)], log)
    row = _rows(outputs)["X"]
    assert log.count("compose:X") == 3  # the limit
    assert row.candidate_outcome == "rejected" and row.candidate_reason == "no_valid_attempt"
    assert row.terminal_reason == ATTAINMENT_MISSED
    assert row.earlier_counts[ATTAINMENT_MISSED] == 2 and row.token.compositions == 3
    assert row.emission_identity is None and len(outputs.series.data_vars) == 0


def test_an_empty_sequence_and_a_sequence_of_skips_are_rejected_empty_attempt_sequence(log):
    skips = {"a": Skipped((RAIN,)), "b": Skipped((RAIN,))}
    outputs = _run([_return_level("E", {}, log), _return_level("S", skips, log)], log)
    rows = _rows(outputs)
    for key, skipped in (("E", 0), ("S", 2)):
        assert rows[key].candidate_reason == "empty_attempt_sequence" and rows[key].terminal_reason is None
        assert rows[key].token.terminal_kind == "none" and rows[key].rain_skip_count == skipped
    assert len(outputs.series.data_vars) == 0


def test_an_inadmissible_candidate_is_rejected_at_admission_without_an_attempt(log):
    outputs = _run([_return_level("bad1", {"a": PASS}, log), _return_level("ok", {"a": PASS}, log)], log)
    rows = _rows(outputs)
    assert rows["bad1"].candidate_reason == UNSUPPORTED_ROLES and rows["bad1"].token is None
    assert log.count("compose:bad1") == 0
    assert rows["ok"].candidate_outcome == "emitted" and rows["ok"].emission_identity == "ok"
    assert set(outputs.series.data_vars) == {"ok__boundary"}


def test_the_statistics_row_carries_the_target_and_the_realized_value_of_the_final_series(log):
    outputs = _run([_return_level("X", {"a": FAIL}, log), _return_level("Y", {"a": PASS}, log)], log)
    rows = _rows(outputs)
    assert (rows["Y"].statistics["peak"].target, rows["Y"].statistics["peak"].realized) == (1.5, 1.5)
    assert rows["X"].statistics["peak"].realized == 9.0  # the failed composition's series, recomputed
    assert outputs.statistics_column_attrs["peak__target"] == {"units": "m"}


# ---- the run: order, modes and failures ----


def test_preflight_runs_before_the_first_admission_composition_or_draw(log):
    _run([_return_level("X", {"a": PASS}, log)], log)
    assert log.events[0] == "preflight"
    assert log.events.index("admit:X") < log.events.index("compose:X:a")


def test_a_refused_configuration_fails_before_any_composition_or_draw():
    seen: list[str] = []
    candidate = Candidate(
        form=FORM,
        arm=ARM,
        input=_input("X"),
        provenance_record_id="prov",
        provenance_record_sha256="ab" * 32,
        compose=lambda unit: seen.append(unit),
        design_event_id="X",
        units=("a",),
    )
    inputs = RunInputs((PreflightInputs(FORM, ARM),), LEGACY, UNITS, return_level=[candidate])

    class Keyring:
        def object_generator(self, identifier):
            seen.append(identifier)

    with pytest.raises(PreflightError):
        synthesize(inputs, None, Keyring())
    assert seen == []


def test_a_run_holds_the_candidates_of_exactly_one_mode(log):
    candidate = _return_level("X", {"a": PASS}, log)
    group = _stochastic_type("rain", [{"a": PASS}], [2000], log)
    with pytest.raises(ValueError, match="exactly one input mode"):
        RunInputs((PreflightInputs(FORM, ARM),), LEGACY, UNITS, return_level=[candidate], stochastic=[group])
    with pytest.raises(ValueError, match="exactly one input mode"):
        RunInputs((PreflightInputs(FORM, ARM),), LEGACY, UNITS)


def _stochastic_type(name: str, scripts, slot_years, log: Log) -> StochasticType:
    pool = CandidatePool(name, pandas.DataFrame({"v": [float(i) for i in range(len(scripts))]}), len(scripts), 0, 0)
    slots = pandas.DataFrame({"event_type": name, "year": slot_years, "event_number": [1] * len(slot_years)})
    candidates = [_candidate(f"{name}{i}", script, log, units=tuple(script)) for i, script in enumerate(scripts)]
    return StochasticType(name, pool, slots, candidates)


def _run_stochastic(types, log: Log, policy=LEGACY, **fields):
    return synthesize(RunInputs((PreflightInputs(FORM, ARM),), policy, UNITS, stochastic=types, **fields), None, log)


def test_the_assignment_gives_slots_to_admitted_candidates_in_order_and_the_rest_get_a_row_and_no_series(log):
    passing, failing = {"a": PASS}, {"a": FAIL}
    # candidates 0, 2 and 3 pass and 1 fails; the type has two slots, so candidate 3 is admissible and unassigned
    group = _stochastic_type("rain", [passing, failing, passing, passing], [2001, 1999], log)
    outputs = _run_stochastic([group], log)
    rows = _rows(outputs)
    assert rows[("rain", 0)].candidate_outcome == "assigned" and rows[("rain", 0)].emission_identity == "rain_1999_1"
    assert rows[("rain", 2)].candidate_outcome == "assigned" and rows[("rain", 2)].emission_identity == "rain_2001_1"
    assert rows[("rain", 1)].candidate_outcome == "rejected" and rows[("rain", 1)].emission_identity is None
    assert rows[("rain", 3)].candidate_outcome == "admissible_unassigned"
    assert rows[("rain", 3)].emission_identity is None and rows[("rain", 3)].candidate_reason is None
    assert set(outputs.series.data_vars) == {"rain_1999_1__boundary", "rain_2001_1__boundary"}


def test_each_type_is_assigned_from_its_own_pool_and_slots(log):
    rain = _stochastic_type("rain", [{"a": PASS}], [2000], log)
    surge = _stochastic_type("surge", [{"a": FAIL}, {"a": PASS}], [2000], log)
    outputs = _run_stochastic([rain, surge], log)
    rows = _rows(outputs)
    assert rows[("surge", 1)].emission_identity == "surge_2000_1" and rows[("surge", 0)].candidate_outcome == "rejected"
    assert set(outputs.series.data_vars) == {"rain_2000_1__boundary", "surge_2000_1__boundary"}


def test_a_candidate_shortfall_ends_the_run_with_every_candidate_of_the_type_and_publishes_nothing(log):
    rain = _stochastic_type("rain", [{"a": PASS}, {"a": FAIL}, {"a": PASS}], [2000, 2001, 2002], log)
    never = _stochastic_type("surge", [{"a": PASS}], [2000], log)
    with pytest.raises(SynthesisRunFailure) as raised:
        _run_stochastic([rain, never], log)
    record = raised.value.record
    assert record.kind == "candidate_shortfall" and record.event_type == "rain"
    assert [(c.key, c.outcome, c.reason, c.terminal_reason) for c in record.candidates] == [
        (("rain", 0), "admissible_unassigned", None, None),
        (("rain", 1), "rejected", "no_valid_attempt", ATTAINMENT_MISSED),
        (("rain", 2), "admissible_unassigned", None, None),
    ]
    assert log.count("compose:surge") == 0  # the run stopped at the first type that fell short


def test_the_return_level_mode_calls_no_assignment_and_emits_every_admissible_input(log, monkeypatch):
    def refuse(*args, **kwargs):
        raise AssertionError("the return-level mode calls no assignment")

    monkeypatch.setattr(orchestrator_module, "assign", refuse)
    outputs = _run([_return_level(name, {"a": PASS}, log) for name in ("P", "Q")], log)
    assert {k: r.candidate_outcome for k, r in _rows(outputs).items()} == {"P": "emitted", "Q": "emitted"}
    assert set(outputs.series.data_vars) == {"P__boundary", "Q__boundary"}


def test_a_reached_snapshot_guard_ends_the_run_under_the_pre_refactor_policy_only(log):
    def guarded(unit):
        raise SnapshotGuardReached("the_guard")

    candidate = Candidate(
        form=FORM,
        arm=ARM,
        input=_input("X"),
        provenance_record_id="prov",
        provenance_record_sha256="ab" * 32,
        compose=guarded,
        design_event_id="X",
        units=("a",),
    )
    with pytest.raises(SynthesisRunFailure) as raised:
        _run([candidate], log, policy=LEGACY)
    assert (raised.value.record.kind, raised.value.record.detail) == ("snapshot_guard", "the_guard")
    assert raised.value.record.candidates == ()
    with pytest.raises(SnapshotGuardReached):
        _run([candidate], log, policy=CURRENT)


# ---- the diagnostic record ----


def test_a_skip_then_an_attempt_are_diagnostic_ordinals_one_and_two_and_the_ordinary_outputs_do_not_change(log):
    script = {"a": Skipped((RAIN,)), "b": PASS}
    on = _run([_return_level("X", script, log)], log, diagnostic_record=True)
    off = _run([_return_level("X", script, log)], log)
    frame = on.diagnostic
    assert frame["diagnostic_ordinal"].tolist() == [1, 2]
    assert frame["entry_kind"].tolist() == ["skip", "composition"]
    assert pandas.isna(frame["executed_position"].tolist()[0]) and frame["executed_position"].tolist()[1] == 1
    assert off.diagnostic is None
    pandas.testing.assert_frame_equal(on.statistics, off.statistics)
    assert on.series.identical(off.series)

    stochastic = _run_stochastic([_stochastic_type("rain", [script], [2000], log)], log, diagnostic_record=True)
    assert stochastic.diagnostic["diagnostic_ordinal"].tolist() == [1, 2]
    assert stochastic.diagnostic["event_type"].tolist() == ["rain", "rain"]


# ---- the split route ----


def _split(identity: str, orders, rescale, script, log: Log) -> Candidate:
    def own(driver):
        return lambda donor: rescale[driver][donor]

    return _candidate(
        identity,
        script,
        log,
        design_event_id=identity,
        route=donors.LEGACY_TWO_SEARCH,
        orders=orders,
        rescale={driver: own(driver) for driver in ("rain", "ntr")},
    )


def _bounded(token, policy):
    """A split token's counters keep to the bound contract: a cursor is the donors scanned, and compositions stay within the limit."""
    for search in token.searches.values():
        assert search.cursor == search.attempts + search.skips
    assert token.compositions <= policy.attempt_limit


def test_two_failed_rain_rescalings_and_no_composition_end_on_the_second_rescaling(log):
    candidate = _split(
        "X",
        {"rain": ["r1", "r2"], "ntr": ["n1", "n2"]},
        {"rain": {"r1": FAILING, "r2": FAILING}, "ntr": {"n1": SKIPPED, "n2": SKIPPED}},
        {},
        log,
    )
    row = _rows(_run([candidate], log))["X"]
    token = row.token
    assert log.count("compose:") == 0
    assert token.terminal_kind == "failed_driver" and token.compositions == 0
    assert token.body["driver"] == "rain" and (token.body["donor"], token.body["position"]) == ("r2", 2)
    assert token.earlier_failures == {"rescaling_not_converged": 1}
    assert row.candidate_reason == "no_valid_attempt" and row.terminal_reason == "rescaling_not_converged"
    assert row.ntr_skip_count == 2 and row.rain_skip_count == 0
    assert (token.searches["rain"].cursor, token.searches["rain"].attempts) == (2, 2)
    ntr = token.searches["ntr"]
    assert (ntr.cursor, ntr.skips, ntr.attempts) == (2, 2, 0)
    _bounded(token, LEGACY)


def test_a_failed_composition_then_only_skips_keeps_the_last_composition_positions_and_advances_the_cursor(log):
    candidate = _split(
        "X",
        {"rain": ["r1"], "ntr": ["n1", "n2", "n3"]},
        {"rain": {"r1": PASSING}, "ntr": {"n1": PASSING, "n2": SKIPPED, "n3": SKIPPED}},
        {("r1", "n1"): FAIL_NTR},
        log,
    )
    row = _rows(_run([candidate], log, policy=CURRENT))["X"]
    token = row.token
    assert log.count("compose:") == 1
    assert token.terminal_kind == "composition" and token.compositions == 1 and token.earlier_failures == {}
    ntr = token.searches["ntr"]
    assert (ntr.position, ntr.donor) == (1, "n1")  # the last composition's donor stays the terminal one
    assert (ntr.cursor, ntr.skips, ntr.attempts) == (3, 2, 1)  # the skips advanced the cursor and the count only
    assert token.searches["rain"].donor == "r1" and token.searches["rain"].cursor == 1
    assert row.candidate_reason == "no_valid_attempt" and row.terminal_reason == ATTAINMENT_MISSED
    assert row.ntr_skip_count == 2
    _bounded(token, CURRENT)


def test_a_passing_rescaling_after_a_failed_composition_with_the_partner_exhausted_is_the_terminal_attempt(log):
    candidate = _split(
        "X",
        {"rain": ["r1", "r2"], "ntr": ["n1"]},
        {"rain": {"r1": PASSING, "r2": PASSING}, "ntr": {"n1": PASSING}},
        {("r1", "n1"): FAIL},  # unattributed: both drivers continue, and the NTR order has no further donor
        log,
    )
    row = _rows(_run([candidate], log))["X"]
    token = row.token
    assert log.count("compose:") == 1
    assert token.terminal_kind == "passing_driver" and token.compositions == 1
    assert token.body["driver"] == "rain" and token.body["donor"] == "r2"
    assert row.candidate_reason == "no_valid_attempt" and row.terminal_reason is None
    assert token.earlier_failures == {ATTAINMENT_MISSED: 1}
    _bounded(token, LEGACY)


def test_three_compositions_under_a_limit_of_three_stop_the_candidate_whatever_the_donor_positions(log):
    orders = {"rain": ["r1", "r2", "r3", "r4"], "ntr": ["n1", "n2", "n3", "n4"]}
    own = {"rain": dict.fromkeys(orders["rain"], PASSING), "ntr": dict.fromkeys(orders["ntr"], PASSING)}
    script = {(f"r{i}", f"n{i}"): FAIL for i in range(1, 5)}
    row = _rows(_run([_split("X", orders, own, script, log)], log))["X"]
    assert log.count("compose:") == 3
    assert row.token.terminal_kind == "composition" and row.token.compositions == 3
    assert row.token.earlier_failures == {ATTAINMENT_MISSED: 2}
    assert row.token.searches["rain"].position == 3 and row.token.searches["ntr"].position == 3
    _bounded(row.token, LEGACY)


def test_the_current_policy_advances_only_the_attributed_driver_and_the_pre_refactor_policy_both(log):
    orders = {"rain": ["r1", "r2", "r3"], "ntr": ["n1", "n2", "n3"]}
    own = {"rain": dict.fromkeys(orders["rain"], PASSING), "ntr": dict.fromkeys(orders["ntr"], PASSING)}
    script = {("r1", "n1"): FAIL_RAIN, ("r2", "n1"): FAIL_RAIN, ("r3", "n1"): PASS}
    current = _rows(_run([_split("X", orders, own, script, log)], log, policy=CURRENT))["X"]
    assert current.candidate_outcome == "emitted" and current.token.compositions == 3
    assert current.token.searches["rain"].position == 3 and current.token.searches["ntr"].position == 1

    script = {("r1", "n1"): FAIL_RAIN, ("r2", "n2"): FAIL_RAIN, ("r3", "n3"): PASS}
    legacy = _rows(_run([_split("Y", orders, own, script, log)], log, policy=LEGACY))["Y"]
    assert legacy.candidate_outcome == "emitted" and legacy.token.compositions == 3
    assert legacy.token.searches["rain"].position == 3 and legacy.token.searches["ntr"].position == 3


def test_a_donor_order_supplied_as_a_function_receives_the_candidates_own_generator(log):
    seen: list[object] = []

    def orders(generator):
        seen.append(generator)
        return {"rain": ["r1"], "ntr": ["n1"]}

    candidate = _split("X", orders, {"rain": {"r1": PASSING}, "ntr": {"n1": PASSING}}, {("r1", "n1"): PASS}, log)
    _run([candidate], log)
    assert len(seen) == 1 and isinstance(seen[0], numpy.random.Generator)
    assert "draw:donor_orders:X" in log.events


def test_a_split_candidate_without_its_orders_and_rescaling_is_refused(log):
    candidate = _candidate("X", {}, log, design_event_id="X", route=donors.LEGACY_TWO_SEARCH)
    with pytest.raises(ValueError, match="donor orders"):
        _run([candidate], log)
