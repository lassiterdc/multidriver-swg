"""Check the acceptance rule through its public entry points: the selection, the candidate fit record and the event set it reads, and the two documents it writes.

Every check builds a small synthetic event set, fits it with the candidate-fitting rule, optionally changes the record
the way a re-fit or a hand edit could, names fits in a selection document and asks a property of what the rule accepts,
refuses or writes. Every check names the wrong implementation it is red under.
"""

from __future__ import annotations

import copy
import json
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import numpy as np
import pytest
from scipy import stats

from multidriver_swg.dispatch import SideSelection
from multidriver_swg.marginal_distribution_fitting.acceptance import (
    ACCEPTED_RECORD_FORMAT,
    COPULA_INPUT_FORMAT,
    DOUBLY_COVERED,
    FAILED_FIT,
    M_OUT,
    NO_P_VALUE,
    P_VALUE,
    REFUSED_CHAIN,
    UNKNOWN,
    UNSELECTED,
    AcceptanceError,
    accept_marginals,
    coverage_refusals,
    legacy_coverage_warning,
    legacy_substring_match,
    match_selection,
    read_events,
    run_acceptance,
)
from multidriver_swg.marginal_distribution_fitting.candidate_fitting import fit_candidates
from multidriver_swg.marginal_distribution_fitting.gof_calibration import LEGACY_SCREEN_ROUTE
from multidriver_swg.run_configuration.main_configuration import MarginalDistributionFittingConfiguration
from multidriver_swg.run_configuration.seed_propagation import seed_keyring
from multidriver_swg.run_configuration.selection_artifact import FitIdentifier, SelectionArtifact

CLASS = "surge"
SHORT = "peak"
LONG = "peak_lag"
THRESHOLDS = (0.05, 0.1)
IDENTITY = {"system": "swg", "implementation": "vine", "code_version": "0", "package_versions": {}}
PEAK_GAMMA = f"{CLASS}.{SHORT}.gamma.identity"
PEAK_NORM = f"{CLASS}.{SHORT}.norm.identity"
LAG_GAMMA = f"{CLASS}.{LONG}.gamma.identity"
LAG_NORM = f"{CLASS}.{LONG}.norm.identity"
FITTED = "fitted-marginal"
EVENTS = 24
_TOML_STAMP = (
    "[stamp]\ninputs = {}\nseeds = {}\n[stamp.identities.swg]\n"
    'system = "swg"\nimplementation = "vine"\ncode_version = "0"\npackage_versions = {}\n'
)


def _values(low: float, seed: int) -> list[float]:
    """A fixed positive sample from a seeded generator, every value above `low`."""
    return [float(v) for v in low + np.random.default_rng(seed).gamma(3.0, 1.5, size=EVENTS)]


def _event_set(path: Path, *, bounds: dict[str, Any] | None = None) -> Path:
    """Write an event set of one class holding two statistics, one whose name is the start of the other's."""
    short, long = _values(3.0, 11), _values(1.0, 3)
    events = [{"id": f"e{i}", "class": CLASS, "statistics": {SHORT: short[i], LONG: long[i]}} for i in range(EVENTS)]
    document: dict[str, Any] = {"events": events}
    if bounds is not None:
        document["guaranteed_lower_bounds"] = bounds
    path.write_text(json.dumps(document), encoding="utf-8")
    return path


def _fit(event_set: Path) -> dict[str, Any]:
    table = MarginalDistributionFittingConfiguration(
        "real-space-likelihood", LEGACY_SCREEN_ROUTE, THRESHOLDS, bootstrap_replicates=9, calibration_finalists=None
    )
    return fit_candidates(event_set, table, SideSelection(), seed_keyring(5, "marginal_distribution_fitting", {}))


@pytest.fixture(scope="module")
def fitted(tmp_path_factory: pytest.TempPathFactory) -> tuple[Path, dict[str, Any]]:
    """The event set and the candidate fit record of it, built once; no candidate carries a calibrated p-value."""
    path = _event_set(tmp_path_factory.mktemp("accept") / "events.json")
    return path, _fit(path)


def _calibrated(
    record: dict[str, Any], p_value: float | None = 0.5, thresholds: Sequence[float] = THRESHOLDS
) -> dict[str, Any]:
    """A copy of `record` whose every candidate carries `p_value` and `thresholds` as its calibration."""
    changed = copy.deepcopy(record)
    for class_entry in changed["classes"].values():
        for statistic_entry in class_entry["statistics"].values():
            for candidate in statistic_entry["candidates"]:
                candidate["calibration"] = {"p_value": p_value, "pvalue_thresholds": list(thresholds)}
    return changed


def _selection(fits: Sequence[str], bound_per_n: float = 0.5, route: str = FITTED) -> SelectionArtifact:
    document: dict[str, Any] = {
        "rule": "modelled-selection:4",
        "stamp": {"inputs": {}, "seeds": {}, "identities": {"swg": copy.deepcopy(IDENTITY)}},
    }
    if fits:
        document["selection"] = list(fits)
        document["copula_input"] = {"copula_input_values": route, "m_out_bound_per_n": bound_per_n}
    return SelectionArtifact(document)


def _accept(record: dict[str, Any], event_set: Path, fits: Sequence[str], **kwargs: Any) -> dict[str, Any]:
    result = accept_marginals(_selection(fits, **kwargs), record, read_events(event_set), SideSelection())
    return {"accepted": result.accepted, "copula_input": result.copula_input}


def _refusals(record: dict[str, Any], event_set: Path, fits: Sequence[str], **kwargs: Any) -> list[Any]:
    with pytest.raises(AcceptanceError) as raised:
        _accept(record, event_set, fits, **kwargs)
    return list(raised.value.refusals)


def _entry(record: dict[str, Any], statistic: str, identifier: str) -> dict[str, Any]:
    candidates = record["classes"][CLASS]["statistics"][statistic]["candidates"]
    return next(c for c in candidates if c["fit_identifier"] == identifier)


def _run_files(tmp_path: Path, record: dict[str, Any], fits: Sequence[str]) -> tuple[Path, Path]:
    """Write a selection document naming `fits` and the record, returning their paths."""
    selection = tmp_path / "selection.toml"
    named = ", ".join(f'"{fit}"' for fit in fits)
    selection.write_text(
        f'rule = "modelled-selection:4"\nselection = [{named}]\n[copula_input]\ncopula_input_values = "{FITTED}"\n'
        + _TOML_STAMP,
        encoding="utf-8",
    )
    record_path = tmp_path / "record.json"
    record_path.write_text(json.dumps(record), encoding="utf-8")
    return selection, record_path


def test_a_statistic_whose_name_starts_another_is_matched_to_its_own_fit_and_both_are_accepted(
    fitted: tuple[Path, dict[str, Any]],
) -> None:
    """Property: with fits named for `peak` and for `peak_lag`, each statistic is accepted with its own fit and nothing is refused.

    Class: a class modelling two statistics where one name is a prefix of the other. Red under a substring match, which
    attributes the `peak_lag` fit to `peak` as well and so reports `peak` doubly covered.
    """
    path, record = fitted
    result = _accept(_calibrated(record), path, [PEAK_GAMMA, LAG_NORM])

    accepted = result["accepted"]["classes"][CLASS]["accepted"]
    assert {s: entry["fit_identifier"] for s, entry in accepted.items()} == {SHORT: PEAK_GAMMA, LONG: LAG_NORM}
    fits = [FitIdentifier.parse(PEAK_GAMMA), FitIdentifier.parse(LAG_NORM)]
    assert [str(f) for f in match_selection(fits, CLASS, SHORT)] == [PEAK_GAMMA]
    assert legacy_substring_match([LAG_NORM], CLASS, SHORT) == [LAG_NORM]


def test_a_modelled_statistic_no_selected_fit_names_is_refused_naming_class_and_statistic_and_nothing_is_written(
    fitted: tuple[Path, dict[str, Any]], tmp_path: Path
) -> None:
    """Property: a selection naming a fit for `peak` and none for `peak_lag` is refused for `peak_lag` and neither output file is created.

    Class: an uncovered statistic whose name contains the covered one's. Red under the legacy warning that still
    writes the tables, and under a rule that writes before it has judged every statistic.
    """
    path, record = fitted
    record = _calibrated(record)
    refusals = _refusals(record, path, [PEAK_GAMMA])
    assert [(r.kind, r.event_class, r.statistic) for r in refusals] == [(UNSELECTED, CLASS, LONG)]
    assert LONG in str(refusals[0]) and CLASS in str(refusals[0])

    selection, record_path = _run_files(tmp_path, record, [PEAK_GAMMA])
    accepted, copula = tmp_path / "accepted.json", tmp_path / "copula.json"
    with pytest.raises(AcceptanceError):
        run_acceptance(record_path, path, selection, SideSelection(), accepted, copula)
    assert not accepted.exists() and not copula.exists()


def test_a_statistic_two_selected_fits_name_is_refused_and_neither_is_picked(
    fitted: tuple[Path, dict[str, Any]],
) -> None:
    """Property: naming two different fits for `peak` refuses `peak` as doubly covered, naming both identifiers.

    Class: two identifiers, same class and statistic, different families. Red under a rule that takes the first (or the
    last) match, which is what the legacy code did by never checking.
    """
    path, record = fitted
    refusals = _refusals(_calibrated(record), path, [PEAK_GAMMA, PEAK_NORM, LAG_GAMMA])
    assert [(r.kind, r.statistic) for r in refusals] == [(DOUBLY_COVERED, SHORT)]
    assert PEAK_GAMMA in refusals[0].reason and PEAK_NORM in refusals[0].reason


def test_every_gap_of_a_selection_is_reported_in_one_refusal(fitted: tuple[Path, dict[str, Any]]) -> None:
    """Property: one selection with an uncovered statistic and a fit below the threshold raises one error holding both refusals.

    Class: two independent faults in two statistics. Red under a rule that stops at the first fault, so a repair of a
    long selection takes one run per fault.
    """
    path, record = fitted
    record = _calibrated(record)
    _entry(record, SHORT, PEAK_GAMMA)["calibration"]["p_value"] = 0.01
    with pytest.raises(AcceptanceError) as raised:
        _accept(record, path, [PEAK_GAMMA])
    assert sorted(r.kind for r in raised.value.refusals) == sorted([UNSELECTED, P_VALUE])
    assert str(raised.value).count("\n- ") == 2


def test_a_selected_identifier_the_record_cannot_honour_is_refused_with_the_records_reason_and_no_candidate_replaces_it(
    fitted: tuple[Path, dict[str, Any]],
) -> None:
    """Property: an identifier the record lists as failed, one whose chain was refused and one the record never held are each refused naming the identifier and the record's own reason.

    Class: a selected fit that fails to converge, one whose chain was refused before fitting and one the record has no
    trace of. Red under a rule that falls back to another candidate of the statistic, or one that reports every such
    fit as the same unspecific failure.
    """
    path, record = fitted
    record = _calibrated(record)
    candidates = record["classes"][CLASS]["statistics"][SHORT]
    candidates["candidates"] = [
        c for c in candidates["candidates"] if c["fit_identifier"] not in (PEAK_NORM, PEAK_GAMMA)
    ]
    candidates["failed_fits"] = [{"fit_identifier": PEAK_NORM, "problem": "did not converge"}]

    failed = _refusals(record, path, [PEAK_NORM, LAG_GAMMA])
    assert [(r.kind, r.fit_identifier) for r in failed] == [(FAILED_FIT, PEAK_NORM)]
    assert "did not converge" in failed[0].reason

    chain = _refusals(record, path, [f"{CLASS}.{SHORT}.gamma.shift", LAG_GAMMA])
    assert [(r.kind, r.statistic) for r in chain] == [(REFUSED_CHAIN, SHORT)]
    assert "no guaranteed bounds" in chain[0].reason

    unknown = _refusals(record, path, [PEAK_GAMMA, LAG_GAMMA])
    assert [(r.kind, r.fit_identifier) for r in unknown] == [(UNKNOWN, PEAK_GAMMA)]


def test_a_fit_whose_mass_outside_its_interval_exceeds_the_selection_bound_is_refused_and_one_within_it_is_accepted(
    tmp_path: Path,
) -> None:
    """Property: the same selected fit is refused under a bound below its `m_out` and accepted under a bound above it; the bound is the selection's `m_out_bound_per_n` over the fit's sample size.

    Class: a shifted fit with mass below its guaranteed bound. Red under a rule that ignores the bound or reads a fixed
    one, and under one that compares `m_out` with the bound per n without dividing by n.
    """
    path = _event_set(tmp_path / "events.json", bounds={CLASS: {SHORT: 1.0, LONG: 0.5}})
    record = _calibrated(_fit(path))
    candidates = record["classes"][CLASS]["statistics"][SHORT]["candidates"]
    leaky = next(c for c in candidates if c["m_out"] > 0.0)
    identifier, n = leaky["fit_identifier"], leaky["sample_size"]
    per_n_below, per_n_above = leaky["m_out"] * n / 2.0, leaky["m_out"] * n * 2.0

    refusals = _refusals(record, path, [identifier, LAG_GAMMA], bound_per_n=per_n_below)
    assert [(r.kind, r.fit_identifier) for r in refusals] == [(M_OUT, identifier)]
    accepted = _accept(record, path, [identifier, LAG_GAMMA], bound_per_n=per_n_above)["accepted"]
    fit = accepted["classes"][CLASS]["accepted"][SHORT]
    assert fit["m_out"] == pytest.approx(leaky["m_out"])
    assert fit["m_out_bound"] == pytest.approx(per_n_above / n)


def test_the_p_value_passes_at_the_lower_threshold_the_record_carries_and_fails_below_it(
    fitted: tuple[Path, dict[str, Any]],
) -> None:
    """Property: a p-value equal to the lower of the record's two thresholds is accepted, one below it is refused, and the thresholds are the record's: raising them in the record flips a p-value of 0.2.

    Class: p-values at, just below and above the lower threshold, and the same p-value under a record with higher
    thresholds. Red under a strict inequality at the threshold, under the higher of the two thresholds, and under a rule
    that reads a threshold from the run's configuration instead of from the record beside each p.
    """
    path, base = fitted
    fits = [PEAK_GAMMA, LAG_GAMMA]
    assert _accept(_calibrated(base, 0.05, (0.1, 0.05)), path, fits)["accepted"]["classes"]

    below = _refusals(_calibrated(base, 0.0499, (0.1, 0.05)), path, fits)
    assert {(r.kind, r.statistic) for r in below} == {(P_VALUE, SHORT), (P_VALUE, LONG)}

    assert _accept(_calibrated(base, 0.2, (0.05, 0.1)), path, fits)["accepted"]["classes"]
    stricter = _refusals(_calibrated(base, 0.2, (0.3, 0.4)), path, fits)
    assert {r.kind for r in stricter} == {P_VALUE}


def test_a_fit_with_no_calibrated_p_value_is_refused_not_passed(fitted: tuple[Path, dict[str, Any]]) -> None:
    """Property: a record from the legacy screen, whose candidates carry no calibrated p-value, refuses every selected fit as lacking one.

    Class: the uncalibrated record the candidate-fitting rule writes under the screen route. Red under a rule that
    treats a missing p-value as passing, or as 0.
    """
    path, record = fitted
    refusals = _refusals(record, path, [PEAK_GAMMA, LAG_GAMMA])
    assert {(r.kind, r.statistic) for r in refusals} == {(NO_P_VALUE, SHORT), (NO_P_VALUE, LONG)}


def test_the_refusal_rate_is_stated_beside_the_lowest_threshold_applied(fitted: tuple[Path, dict[str, Any]]) -> None:
    """Property: with two modelled statistics at lower threshold a, the document states a and 1 - (1 - a)^2 beside it and says the choice among candidates is not calibrated.

    Class: two modelled statistics under thresholds (0.05, 0.1). Red under a rate computed from the higher threshold or
    for one statistic, and under a document that presents the threshold as an evidence level.
    """
    path, record = fitted
    document = _accept(_calibrated(record), path, [PEAK_GAMMA, LAG_NORM])["accepted"]
    rate = document["refusal_rate"]
    assert rate["threshold"] == 0.05 and rate["modelled_statistics"] == 2
    assert rate["refusal_probability"] == pytest.approx(1.0 - 0.95**2)
    assert "not an evidence level" in document["criterion"]["choice"]


def test_each_accepted_fit_publishes_its_m_out_and_the_quantiles_beyond_the_largest_observation(
    fitted: tuple[Path, dict[str, Any]],
) -> None:
    """Property: an accepted normal fit carries its p-value, its `m_out` and the quantiles at 1 - 0.1/n and 1 - 0.01/n equal to the normal's own, and none of them is tested.

    Class: a normal identity fit, whose quantile is `scipy.stats.norm.ppf`. Red under quantiles at other probability
    levels or in the wrong space.
    """
    path, record = fitted
    p_value = 0.37
    document = _accept(_calibrated(record, p_value), path, [PEAK_GAMMA, LAG_NORM])["accepted"]
    fit = document["classes"][CLASS]["accepted"][LONG]
    candidate = _entry(record, LONG, LAG_NORM)

    assert fit["p_value"] == p_value and fit["m_out"] == candidate["m_out"] == 0.0
    assert fit["sample_size"] == EVENTS and fit["pvalue_threshold_applied"] == 0.05
    quantiles = {q["exceedance_per_n"]: q for q in fit["tail_quantiles"]}
    assert set(quantiles) == {0.1, 0.01}
    for exceedance, entry in quantiles.items():
        level = 1.0 - exceedance / EVENTS
        assert entry["probability"] == pytest.approx(level)
        assert entry["value"] == pytest.approx(stats.norm(*candidate["parameters"]).ppf(level), rel=1e-9)
    assert document["format"] == ACCEPTED_RECORD_FORMAT


def test_the_copula_input_is_built_for_the_accepted_fits_on_the_selections_route_and_written_with_no_infinity(
    fitted: tuple[Path, dict[str, Any]], tmp_path: Path
) -> None:
    """Property: the run writes `accepted_marginals.json` and `copula_input.json`, the second holding one row per event over the two accepted statistics on the selection's route, every cell inside (0, 1), and neither file holding NaN or a bare infinity.

    Class: a two-statistic class on the `fitted-marginal` route whose fits are unbounded (infinite interval ends in the
    first document). Red under a table built on another route or over a statistic not accepted, and under a writer that
    emits `Infinity`, which a JSON reader outside Python refuses.
    """
    path, record = fitted
    selection, record_path = _run_files(tmp_path, _calibrated(record), [PEAK_GAMMA, LAG_NORM])
    accepted_path, copula_path = tmp_path / "accepted.json", tmp_path / "copula.json"

    run_acceptance(record_path, path, selection, SideSelection(), accepted_path, copula_path)

    text = accepted_path.read_text(encoding="utf-8") + copula_path.read_text(encoding="utf-8")
    assert "Infinity" not in text and "NaN" not in text
    accepted = json.loads(accepted_path.read_text(encoding="utf-8"))
    assert accepted["classes"][CLASS]["accepted"][SHORT]["interval"] == ["-inf", "inf"]
    copula = json.loads(copula_path.read_text(encoding="utf-8"))
    assert copula["format"] == COPULA_INPUT_FORMAT
    table = copula["classes"][CLASS]
    assert table["route"] == FITTED and table["count"] == EVENTS == len(table["rows"])
    assert sorted(table["columns"]) == sorted([SHORT, LONG])
    assert all(0.0 < cell < 1.0 for row in table["rows"] for cell in row)


def test_a_selection_naming_no_fit_models_no_class_and_writes_documents_holding_none(
    fitted: tuple[Path, dict[str, Any]],
) -> None:
    """Property: an empty selection and no selection both give two documents with no class and no refusal rate, whatever the record holds.

    Class: a run that selects no marginal. Red under a rule that models every class of the record, which would refuse
    every statistic as uncovered.
    """
    path, record = fitted
    for selection in (_selection([]), None):
        result = accept_marginals(selection, _calibrated(record), read_events(path), SideSelection())
        assert result.accepted["classes"] == {} and result.copula_input["classes"] == {}
        assert result.accepted["refusal_rate"] is None


def test_a_lag_fit_is_judged_without_a_copula_input_table_when_the_selection_models_no_statistic(
    fitted: tuple[Path, dict[str, Any]], tmp_path: Path
) -> None:
    """Property: a selection that models no marginal and lists a lag support naming a passing fit accepts it and writes the fit; no refusal blames a missing copula_input table.

    Class: a lag-support-only selection, which carries no `copula_input` table. Red under a judge that reads the m_out
    bound from that table for every fit, which refuses the lag fit naming the missing table.
    """
    path, record = fitted
    document = json.loads(path.read_text(encoding="utf-8"))
    declared = dict.fromkeys(
        ("peak_definition", "sign_convention", "ntr_basis", "units", "peak_presence_rule"), "declared"
    )
    document["lag_declarations"] = {CLASS: {SHORT: declared}}
    event_set = tmp_path / "events.json"
    event_set.write_text(json.dumps(document), encoding="utf-8")
    selection = SelectionArtifact(
        {
            "rule": "modelled-selection:4",
            "stamp": {"inputs": {}, "seeds": {}, "identities": {"swg": copy.deepcopy(IDENTITY)}},
            "lag_supports": [{"key": "k", "class": CLASS, "statistic": SHORT, "fit_identifier": PEAK_GAMMA}],
        }
    )

    result = accept_marginals(
        selection,
        _calibrated(record),
        read_events(event_set),
        SideSelection(),
        {CLASS: {SHORT: declared}},
    )

    assert result.accepted["classes"] == {}
    assert [entry["fit_identifier"] for entry in result.lag_supports["fits"]] == [PEAK_GAMMA]


def test_the_pre_refactor_sides_reproduce_the_legacy_match_and_warning_where_the_current_sides_differ() -> None:
    """Property: a statistic whose name is part of another's is counted modelled by the legacy match but refused by component; the legacy warning for a truly unmodelled statistic names it and refuses nothing.

    Class: statistics `peak` and `peak_lag` with only `peak_lag` selected. Red under a pre-refactor side that matches by
    component (the two sides would then agree and the pair would record no difference), and under a current side that
    matches by substring.
    """
    names = [LAG_NORM]
    assert legacy_coverage_warning(CLASS, [SHORT, LONG], names) is None
    refusals = coverage_refusals(CLASS, [SHORT, LONG], [FitIdentifier.parse(LAG_NORM)])
    assert [(r.kind, r.statistic) for r in refusals] == [(UNSELECTED, SHORT)]

    warning = legacy_coverage_warning(CLASS, ["rain", LONG], names)
    assert warning is not None and "rain" in warning and "Non-modeled variables" in warning


def _selection_with_statistics(fits: Sequence[str], statistics: dict[str, Sequence[str]]) -> SelectionArtifact:
    document: dict[str, Any] = {
        "rule": "modelled-selection:4",
        "stamp": {"inputs": {}, "seeds": {}, "identities": {"swg": copy.deepcopy(IDENTITY)}},
        "statistics": {name: list(values) for name, values in statistics.items()},
    }
    if fits:
        document["selection"] = list(fits)
        document["copula_input"] = {"copula_input_values": FITTED, "m_out_bound_per_n": 0.5}
    return SelectionArtifact(document)


def test_the_selection_statistics_table_restricts_the_modelled_statistics_and_their_record_order(
    fitted: tuple[Path, dict[str, Any]],
) -> None:
    """Property: a selection naming only `peak_lag` accepts only it, and a list naming both in reverse order keeps the record's order."""
    path, record = fitted
    record = _calibrated(record)

    only_long = accept_marginals(
        _selection_with_statistics([LAG_NORM], {CLASS: [LONG]}), record, read_events(path), SideSelection()
    )
    assert list(only_long.accepted["classes"][CLASS]["accepted"]) == [LONG]
    assert list(only_long.copula_input["classes"][CLASS]["columns"]) == [LONG]

    both = accept_marginals(
        _selection_with_statistics([PEAK_GAMMA, LAG_NORM], {CLASS: [LONG, SHORT]}),
        record,
        read_events(path),
        SideSelection(),
    )
    assert list(both.accepted["classes"][CLASS]["accepted"]) == [SHORT, LONG]


def test_modelled_statistics_lists_only_the_named_statistics(
    fitted: tuple[Path, dict[str, Any]], tmp_path: Path
) -> None:
    """Property: `modelled_statistics.json` names the statistics the selection's table chose and no other."""
    path, record = fitted
    selection = tmp_path / "selection.toml"
    named = ", ".join(f'"{fit}"' for fit in [LAG_NORM])
    selection.write_text(
        f'rule = "modelled-selection:4"\nselection = [{named}]\n[copula_input]\ncopula_input_values = "{FITTED}"\n'
        + f'[statistics]\n{CLASS} = ["{LONG}"]\n'
        + _TOML_STAMP,
        encoding="utf-8",
    )
    record_path = tmp_path / "record.json"
    record_path.write_text(json.dumps(_calibrated(record)), encoding="utf-8")
    modelled_path = tmp_path / "modelled.json"

    run_acceptance(
        record_path,
        path,
        selection,
        SideSelection(),
        tmp_path / "accepted.json",
        tmp_path / "copula.json",
        modelled_statistics_path=modelled_path,
    )

    assert json.loads(modelled_path.read_text(encoding="utf-8")) == {CLASS: [LONG]}


def test_a_named_statistic_the_record_lacks_is_refused(fitted: tuple[Path, dict[str, Any]]) -> None:
    """Property: a selection naming `ghost` in its statistics table is refused naming `ghost`, even when every fit is covered."""
    path, record = fitted

    refusals = _refusals_for(
        _selection_with_statistics([PEAK_GAMMA], {CLASS: [SHORT, "ghost"]}), _calibrated(record), path
    )

    assert [(r.kind, r.statistic) for r in refusals] == [(UNKNOWN, "ghost")]
    assert "no such statistic" in refusals[0].reason


def test_a_selected_fit_outside_the_statistics_table_is_refused(fitted: tuple[Path, dict[str, Any]]) -> None:
    """Property: a fit for `peak_lag` is refused when the statistics table names only `peak`."""
    path, record = fitted

    refusals = _refusals_for(
        _selection_with_statistics([PEAK_GAMMA, LAG_GAMMA], {CLASS: [SHORT]}), _calibrated(record), path
    )

    assert [(r.kind, r.statistic) for r in refusals] == [(UNKNOWN, LONG)]
    assert "statistics table names no such modelled statistic" in refusals[0].reason


def _refusals_for(selection: SelectionArtifact, record: dict[str, Any], path: Path) -> list[Any]:
    with pytest.raises(AcceptanceError) as raised:
        accept_marginals(selection, record, read_events(path), SideSelection())
    return list(raised.value.refusals)
