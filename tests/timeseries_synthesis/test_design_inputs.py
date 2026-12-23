"""Witnesses of the return-level design inputs the vector files, the carried delay, the combined-family consent and the refusal of the unscaled NTR waiver.

The vector files are invented documents shaped as `monte_carlo_design_storms.ledger` writes them (each vector is the
`to_dict` of a real `VectorEntry`). The compositions reuse the invented catalogs of the design-storm composition tests,
whose depths, rain peak and surge shape are decidable by hand.
"""

from __future__ import annotations

import json
from pathlib import Path

import pandas
import pytest

from multidriver_swg.monte_carlo_design_storms.vectors import VectorEntry
from multidriver_swg.timeseries_synthesis import forms, replay
from multidriver_swg.timeseries_synthesis.admission import UNSUPPORTED_ROLES, Refusal, admit
from multidriver_swg.timeseries_synthesis.decisions import DECISIONS
from multidriver_swg.timeseries_synthesis.design_inputs import (
    CONVENTIONAL_SHAPES,
    TIMING_COPULA,
    ConsentError,
    DesignInputError,
    FamilyConsent,
    family_of,
    gate_input,
    read_design_vectors,
    resolve_family,
    vector_candidate,
)
from multidriver_swg.timeseries_synthesis.design_storms import COMBINED_TARGET
from multidriver_swg.timeseries_synthesis.gate import GateInput
from multidriver_swg.timeseries_synthesis.orchestrator import Candidate, _evaluate
from multidriver_swg.timeseries_synthesis.timing import (
    CARRIED_DELAY,
    SIGN_NTR_MINUS_RAIN,
    SIGN_RAIN_MINUS_NTR,
    CarriedDelay,
    LagToken,
)
from tests.timeseries_synthesis.test_design_storm_composition import (
    DEPTH,
    HOUR,
    POLICY,
    CountingGenerator,
    _catalog,
    _combined,
    _depth,
    _ntr_peak,
    _route,
    _selections,
    _supplied_shape,
)

ATTEMPTS, MODAL = "attempts.json", "modal.json"


def _vector_entry(identity: str, *, delay: CarriedDelay | None = None, ntr: float | None = 1.5, target: str = "t1"):
    return VectorEntry(identity, target, {DEPTH: 12.0}, None if ntr is None else "ntr_peak", ntr, delay, {})


def _row(entry: VectorEntry, structure: str, *, handed_on: bool = True) -> dict:
    return {
        "design_event_id": entry.identity,
        "target_id": entry.target_id,
        "outcome": "handed_on" if handed_on else "refused",
        "reason": None if handed_on else "timing_draw_refused",
        "timing": {"temporal_structure": structure},
        "routes": {"temporal_structure": structure},
        "vector": entry.to_dict() if handed_on else None,
    }


def _write(directory: Path, name: str, kind: str, rows: list[dict]) -> Path:
    path = directory / name
    path.write_text(json.dumps({"kind": kind, "schema": 1, "rows": rows}))
    return path


def _files(directory: Path, attempts: list[dict], modal: list[dict] | None = None):
    first = _write(directory, ATTEMPTS, "design_storm_attempts", attempts)
    second = None if modal is None else _write(directory, MODAL, "design_storm_modal_vectors", modal)
    return first, second


# ---- the reader ----


def test_the_reader_yields_each_handed_on_vector_with_its_delay_and_lists_the_refused(tmp_path: Path) -> None:
    """Property: handed-on attempt and modal entries become vectors that map onto the admission input and the lag view; a refused row yields none.

    Class: a reader that drops the carried delay, reads a refused row as a vector, or loses the NTR target in the admission input.
    Why it is required: the synthesis candidates are exactly the handed-on entries, and the delay is what places the NTR peak.
    What kills it: reading `carried_delay` as None, filtering on the wrong outcome, or building the admission input from the wrong fields.
    Second correct implementation: reading each row through the sampler's `VectorEntry` type.
    """
    delay = CarriedDelay(6.0, SIGN_NTR_MINUS_RAIN)
    timed = _vector_entry("event-1", delay=delay)
    plain = _vector_entry("event-2", ntr=None)
    refused = _vector_entry("event-3")
    modal = _vector_entry("modal-1", target="t2")
    attempts, modal_path = _files(
        tmp_path,
        [
            _row(timed, TIMING_COPULA),
            _row(plain, CONVENTIONAL_SHAPES),
            _row(refused, TIMING_COPULA, handed_on=False),
        ],
        [_row(modal, CONVENTIONAL_SHAPES)],
    )
    files = read_design_vectors(attempts, modal_path)
    assert [vector.identity for vector in files.vectors] == ["event-1", "event-2", "modal-1"]
    assert files.refused == (("event-3", "timing_draw_refused"),)
    first, second, third = files.vectors
    assert first.delay == delay and first.temporal_structure == TIMING_COPULA and first.product == "attempt"
    assert first.synthesis_input() == timed.synthesis_input()
    assert first.lag_vector() == timed.lag_vector()
    assert second.delay is None and second.ntr_peak_target is None and not second.lag_vector().places_lag
    assert third.product == "modal" and third.target_id == "t2"


def _unregistered(rows):
    rows[0].update(timing={"temporal_structure": "nowhere"}, routes={"temporal_structure": "nowhere"})


def _delay_without_timing_copula(rows):
    rows[0].update(timing={"temporal_structure": CONVENTIONAL_SHAPES})


def _repeated(rows):
    rows.append(dict(rows[0]))


def _mismatched(rows):
    rows[0]["vector"]["synthesis_input"].update(identity="other")


@pytest.mark.parametrize(
    ("mutate", "message"),
    [
        (_unregistered, "not registered"),
        (_delay_without_timing_copula, "only 'timing_copula' draws one"),
        (_repeated, "held twice"),
        (_mismatched, "does not match"),
    ],
)
def test_a_vector_file_that_contradicts_the_contract_is_refused_by_name(tmp_path: Path, mutate, message: str) -> None:
    """Property: an unregistered temporal structure, a delay under a structure that draws none, a repeated identifier and a mismatched admission input are each refused naming the fault.

    Class: a reader that trusts the file and lets a delay reach a vector whose structure never drew one.
    Why it is required: a delay recorded under another structure would be applied without the draw that justifies it.
    What kills it: skipping the registry check or the structure check on the delay.
    Second correct implementation: validating through the sampler's own admission before reading.
    """
    rows = [_row(_vector_entry("event-1", delay=CarriedDelay(6.0, SIGN_NTR_MINUS_RAIN)), TIMING_COPULA)]
    mutate(rows)
    attempts, _ = _files(tmp_path, rows)
    with pytest.raises(DesignInputError, match=message):
        read_design_vectors(attempts)


def test_a_file_of_another_kind_is_refused(tmp_path: Path) -> None:
    """Property: a document that is not a `design_storm_attempts` document of schema 1 is refused, whatever it holds.

    Class: a reader pointed at the modal file where the attempts file is expected, which would read modal entries as attempts.
    Why it is required: the two files hold different keys, and the product of a vector is the file it came from.
    What kills it: reading `rows` without the `kind` check.
    Second correct implementation: keying the reader on the file name.
    """
    path = _write(tmp_path, ATTEMPTS, "design_storm_modal_vectors", [])
    with pytest.raises(DesignInputError, match="not a design_storm_attempts document"):
        read_design_vectors(path)


# ---- the carried delay ----


def _combined_candidate(tmp_path: Path, delay: CarriedDelay):
    catalog = _catalog(tmp_path, [_combined("template", lag=3, duration_hours=12)], **_supplied_shape())
    attempts, _ = _files(tmp_path, [_row(_vector_entry("event-1", delay=delay), TIMING_COPULA)])
    vector = read_design_vectors(attempts).vectors[0]
    candidate = vector_candidate(
        vector,
        catalog.entry("template"),
        gate_input(vector, (_depth(), _ntr_peak())),
        _selections(catalog),
        provenance_record_id="vectors",
        provenance_record_sha256="ab" * 32,
    )
    return catalog, vector, candidate


@pytest.mark.parametrize(
    "delay",
    [CarriedDelay(6.0, SIGN_NTR_MINUS_RAIN), CarriedDelay(-6.0, SIGN_RAIN_MINUS_NTR)],
    ids=["ntr_minus_rain", "rain_minus_ntr"],
)
def test_a_carried_delay_of_six_hours_places_the_ntr_peak_six_hours_after_the_rain_peak(
    tmp_path: Path, delay: CarriedDelay
) -> None:
    """Property: an entry with a +6 h delay, under either sign convention, composes an NTR peak 6 h after the rain peak by the lag method `carried_delay`, ignoring the entry's configured lag.

    Class: a delay that is ignored (the configured 3 h lag applies), applied under the wrong sign, or recorded under another method.
    Why it is required: the sampler drew this delay on the timing copula, and the emitted forcing must carry exactly it.
    What kills it: passing `LagVector(places_lag=True)` without the delay, or reading the delay's value without its convention.
    Second correct implementation: shifting the NTR series after composition by the difference between the delay and the placed lag.
    """
    _, _, candidate = _combined_candidate(tmp_path, delay)
    (unit,) = candidate.units
    result = candidate.compose(unit)
    forcing = result.composition.forcing
    assert result.passed and forcing is not None
    assert forcing["separated_ntr"].idxmax() - forcing["rainfall"].idxmax() == 6 * HOUR
    lag = result.composition.lag
    assert lag is not None and lag.method == CARRIED_DELAY and lag.lag == 6.0
    assert result.composition.lag_token == LagToken(CARRIED_DELAY, 6.0, "carried delay")
    assert candidate.design_event_id == "event-1" and candidate.attributes["temporal_structure"] == TIMING_COPULA


def test_a_replay_applies_the_recorded_lag_and_draws_nothing(tmp_path: Path) -> None:
    """Property: a rebuild from the recorded outcomes, with no delay in its selections, reproduces the frames, the lag method and the lag, and draws nothing.

    Class: a replay that consults a lag method for the carried-delay token, refuses it, or draws a fresh tide.
    Why it is required: a replayed row must reproduce the emitted series and may not consume the run's stream.
    What kills it: dropping the recorded token's lag from the lag vector, so the first applicable method answers instead.
    Second correct implementation: storing the delay itself in the token and passing it to the rebuild.
    """
    catalog, vector, candidate = _combined_candidate(tmp_path, CarriedDelay(6.0, SIGN_NTR_MINUS_RAIN))
    (unit,) = candidate.units
    first = candidate.compose(unit)
    spy = CountingGenerator(seed=99)
    bare = _selections(catalog, tide_route=_route(spy))  # carries no delay
    assert bare.carried_delay is None
    rebuilt = replay.rebuild_handler(unit.form_name, unit.arm)(
        unit, gate_input(vector, (_depth(), _ntr_peak())), bare, first.composition.outcomes
    )
    assert spy.draws == 0
    pandas.testing.assert_frame_equal(rebuilt.composition.forcing, first.composition.forcing)
    assert rebuilt.composition.lag.method == CARRIED_DELAY and rebuilt.composition.lag.lag == 6.0
    assert rebuilt.composition.lag_token == first.composition.lag_token


def test_a_vector_without_a_delay_keeps_the_configured_lag_method(tmp_path: Path) -> None:
    """Property: an entry that carries no delay is placed by the sequence's own method, so the carried delay is a choice of the vector and no default.

    Class: a carried-delay path taken for every combined entry.
    Why it is required: conventional shapes are the default temporal structure and keep the entry's configured lag.
    What kills it: constructing a delay from the configured lag.
    Second correct implementation: a delay of zero hours recorded on every entry.
    """
    catalog = _catalog(tmp_path, [_combined("template", lag=3, duration_hours=12)], **_supplied_shape())
    attempts, _ = _files(tmp_path, [_row(_vector_entry("event-1"), CONVENTIONAL_SHAPES)])
    vector = read_design_vectors(attempts).vectors[0]
    candidate = vector_candidate(
        vector,
        catalog.entry("template"),
        gate_input(vector, (_depth(), _ntr_peak())),
        _selections(catalog),
        provenance_record_id="vectors",
        provenance_record_sha256="ab" * 32,
    )
    result = candidate.compose(candidate.units[0])
    assert result.composition.lag.method == "configured_lag" and result.composition.lag.lag == 3


# ---- the combined family ----


def test_a_one_coordinate_target_composes_under_the_combined_family_only_with_its_recorded_consent(
    tmp_path: Path,
) -> None:
    """Property: a rain-only vector composed under the combined family is refused without a consent naming its coordinate, and with one the statement is recorded on the event; both-coordinate vectors need none.

    Class: a combined composition of a one-coordinate target that goes unrecorded, or a consent of another coordinate accepted.
    Why it is required: the combined family changes what the event is, so the person who asked for one coordinate must have said so.
    What kills it: resolving the family without reading the consents, or matching a consent on the target alone.
    Second correct implementation: carrying the consent on the configured target and checking it at the sampler.
    """
    catalog = _catalog(tmp_path, [_combined("template", lag=3, duration_hours=12)], **_supplied_shape())
    rain_only = read_design_vectors(
        _files(tmp_path, [_row(_vector_entry("event-1", ntr=None), CONVENTIONAL_SHAPES)])[0]
    ).vectors[0]
    template = catalog.entry("template")
    assert family_of(rain_only) != COMBINED_TARGET
    with pytest.raises(ConsentError, match="consent"):
        resolve_family(rain_only, template.target_family)
    with pytest.raises(ConsentError, match="consent"):
        resolve_family(rain_only, template.target_family, {"t1": FamilyConsent("t1", "ntr", "wrong coordinate")})
    consent = FamilyConsent("t1", "rain", "run the rain-only target with the combined family, agreed in review")
    assert resolve_family(rain_only, template.target_family, {"t1": consent}) == consent
    candidate = vector_candidate(
        rain_only,
        template,
        gate_input(rain_only, (_depth(),)),
        _selections(catalog),
        provenance_record_id="vectors",
        provenance_record_sha256="ab" * 32,
        consents={"t1": consent},
    )
    assert candidate.attributes["combined_family_consent"] == consent.statement
    both = read_design_vectors(_files(tmp_path, [_row(_vector_entry("event-2"), CONVENTIONAL_SHAPES)])[0]).vectors[0]
    assert family_of(both) == COMBINED_TARGET and resolve_family(both, COMBINED_TARGET) is None
    with pytest.raises(DesignInputError, match="composes the rainfall_target family"):
        resolve_family(both, "rainfall_target")


# ---- no apply_unscaled waiver in return-level mode ----


def _ntr_selection(handling: str):
    from multidriver_swg.timeseries_synthesis import ntr  # noqa: F401  (registers the decision)

    return {"ntr": DECISIONS.select("ntr", "peak_ratio", {"nonpositive_target_handling": handling})}


def _candidate_for_waiver(target: float, compose_calls: list[object]) -> Candidate:
    def compose(unit):
        compose_calls.append(unit)
        raise AssertionError("an event the admission refuses is never composed")

    return Candidate(
        form=forms.SAMPLED_COMPONENTS,
        arm="conventional_combined_target",
        input=GateInput("event-1", (DEPTH,), target),
        provenance_record_id="vectors",
        provenance_record_sha256="ab" * 32,
        compose=compose,
        design_event_id="event-1",
        units=("unit",),
    )


@pytest.mark.parametrize("target", [0.0, -0.4])
def test_a_return_level_event_whose_ntr_target_would_take_the_waiver_is_rejected_before_any_composition(
    target: float,
) -> None:
    """Property: under `apply_unscaled`, a nonpositive NTR peak target of a design event is rejected as `unsupported_roles` before its unit is composed; nothing is emitted for it.

    Class: a design event that reaches composition and is waived, emitting a forcing that does not attain its return level.
    Why it is required: a return-level event's NTR peak is the target of its return period.
    What kills it: leaving the check to the stochastic admission, which judges `refuse` only.
    Second correct implementation: refusing in the vector reader, where the selections are not known.
    """
    calls: list[object] = []
    evaluation = _evaluate(
        _candidate_for_waiver(target, calls),
        {"design_event_id": "event-1"},
        _ntr_selection("apply_unscaled"),
        POLICY,
        None,
    )
    assert not evaluation.admissible and evaluation.candidate_reason == UNSUPPORTED_ROLES
    assert evaluation.forcing is None and calls == []


def test_the_waiver_refusal_leaves_a_positive_target_and_the_refuse_setting_alone() -> None:
    """Property: a positive target under `apply_unscaled` and any target under `refuse` are not judged by the return-level check.

    Class: a refusal keyed on the setting alone, which would reject every return-level event.
    Why it is required: the waiver only arises for a target the route cannot scale to.
    What kills it: dropping the sign test, or testing the wrong setting.
    Second correct implementation: judging the route's own result for the donor.
    """
    positive = GateInput("event-1", (DEPTH,), 1.5, return_level=True)
    negative = GateInput("event-1", (DEPTH,), -1.0, return_level=True)
    form = forms.SAMPLED_COMPONENTS
    assert not isinstance(admit(positive, form, _ntr_selection("apply_unscaled")), Refusal)
    assert "never takes" not in admit(negative, form, _ntr_selection("refuse")).detail
    refusal = admit(negative, form, _ntr_selection("apply_unscaled"))
    assert isinstance(refusal, Refusal) and "never takes that waiver" in refusal.detail
