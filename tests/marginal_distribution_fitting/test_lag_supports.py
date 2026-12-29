"""Check the lag-support writer: the real-space family it writes for an accepted fit, and the `lag_supports.json` the acceptance rule writes from a selection's `lag_supports` table.

The family checks build a chain map directly and compare the written family's distribution function with the chain
map's own forward map, which is an independent statement of the accepted law. The acceptance checks run the rule over
a small synthetic event set and read what it writes back through the timeseries-synthesis reader. Every check names the
wrong implementation it is red under.
"""

from __future__ import annotations

import copy
import dataclasses
import json
from pathlib import Path
from typing import Any

import numpy as np
import pytest
from scipy import stats

from multidriver_swg.dispatch import SideSelection
from multidriver_swg.marginal_distribution_fitting.acceptance import (
    LAG_SUPPORT,
    P_VALUE,
    UNKNOWN,
    AcceptanceError,
    accept_marginals,
    read_events,
    run_acceptance,
    write_acceptance,
)
from multidriver_swg.marginal_distribution_fitting.candidate_fitting import fit_candidates
from multidriver_swg.marginal_distribution_fitting.chain_maps import (
    BoxCox,
    ChainMap,
    Reflect,
    Shift,
    Standardize,
)
from multidriver_swg.marginal_distribution_fitting.gof_calibration import LEGACY_SCREEN_ROUTE
from multidriver_swg.marginal_distribution_fitting.lag_supports import (
    LAG_SUPPORTS_FORMAT,
    LagSupportWriteError,
    check_written_family,
    read_lag_declarations,
    rewrite_family,
    sample_identity,
)
from multidriver_swg.run_configuration.main_configuration import MarginalDistributionFittingConfiguration
from multidriver_swg.run_configuration.seed_propagation import seed_keyring
from multidriver_swg.run_configuration.selection_artifact import SelectionArtifact
from multidriver_swg.timeseries_synthesis.lag_supports import parse_lag_supports

GRID = np.linspace(-6.0, 60.0, 400)
CLASS = "surge"
SHORT = "peak"
LONG = "peak_lag"
EVENTS = 24
THRESHOLDS = (0.05, 0.1)
IDENTITY = {"system": "swg", "implementation": "vine", "code_version": "0", "package_versions": {}}
PEAK_GAMMA = f"{CLASS}.{SHORT}.gamma.identity"
OTHER_CLASS = "rain"
OTHER_GAMMA = f"{OTHER_CLASS}.{SHORT}.gamma.identity"
LAG_GAMMA = f"{CLASS}.{LONG}.gamma.identity"
LAG_NORM = f"{CLASS}.{LONG}.norm.identity"
DECLARATIONS = {
    "peak_definition": "highest stage",
    "sign_convention": "positive when the rain peak leads",
    "ntr_basis": "tide minus surge",
    "units": "hours",
    "peak_presence_rule": "a missing peak makes the lag missing",
}


def _write(distribution: str, parameters: tuple[float, ...], chain_map: ChainMap) -> tuple[str, tuple[float, ...]]:
    """The family the writer produces for `chain_map`, after both of its checks."""
    written = rewrite_family(chain_map, distribution, parameters, symmetric=distribution == "norm")
    check_written_family(chain_map, distribution, parameters, written)
    return written


def _cdf(written: tuple[str, tuple[float, ...]]) -> np.ndarray:
    return getattr(stats, written[0])(*written[1]).cdf(GRID)


def test_a_shift_then_standardization_is_written_as_the_family_whose_distribution_function_is_the_accepted_one() -> (
    None
):
    """Property: for a gamma fit through a shift and a standardization, the written gamma has the chain map's own forward map as its CDF and the chain's real support.

    Class: a chain of two location-scale steps. Red under a rewrite that moves `loc` by the shift's amount with the wrong
    sign, or that scales `loc` by the standardization's deviation but leaves `scale` alone.
    """
    chain_map = ChainMap(stats.gamma(2.5, 0.2, 1.3), (Shift(2.0), Standardize(5.0, 3.0)))

    written = _write("gamma", (2.5, 0.2, 1.3), chain_map)

    assert written[0] == "gamma"
    np.testing.assert_allclose(_cdf(written), chain_map.forward(GRID), atol=1e-12)
    assert getattr(stats, written[0])(*written[1]).support()[0] == pytest.approx(5.0 + 3.0 * 0.2 - 2.0)


def test_a_log_transform_of_a_normal_fit_is_written_as_a_lognormal_and_the_order_of_the_steps_is_kept() -> None:
    """Property: a normal fit through a Box-Cox of exponent 0 and then a shift is written as a lognormal whose CDF is the accepted one.

    Class: a transform step followed by a location step, so the inverse has to meet the shift before the Box-Cox.
    Red under a rewrite that inverts the steps in forward order, and under one that gives the lognormal the normal's
    location instead of minus the Box-Cox shift.
    """
    chain_map = ChainMap(stats.norm(1.5, 0.4), (BoxCox(0.0, 1.0), Shift(2.0)))

    written = _write("norm", (1.5, 0.4), chain_map)

    assert written[0] == "lognorm"
    np.testing.assert_allclose(_cdf(written), chain_map.forward(GRID), atol=1e-12)
    assert getattr(stats, written[0])(*written[1]).support()[0] == pytest.approx(-1.0)


def test_a_reflection_of_a_symmetric_family_is_written_where_the_fit_has_no_mass_past_the_reflection_cut() -> None:
    """Property: a normal fit through a reflection about 10, whose mass past the cut is negligible, is written as the normal at `10 - loc` with the accepted CDF.

    Class: a reflected sample of a symmetric family. Red under a check that refuses every reflection because the
    reflection cuts the fit domain at its bound, and under a rewrite that leaves `loc` unreflected.
    """
    chain_map = ChainMap(stats.norm(30.0, 1.0), (Reflect(10.0),))

    written = _write("norm", (30.0, 1.0), chain_map)

    assert written == ("norm", (-20.0, 1.0))
    np.testing.assert_allclose(_cdf(written), chain_map.forward(GRID), atol=1e-12)


def test_a_reflected_fit_with_mass_past_the_reflection_cut_is_refused_as_a_different_law() -> None:
    """Property: a normal fit through a reflection about 10 whose fit domain cuts away real mass is refused by the law check.

    Class: the accepted law is the renormalised normal on `y >= 0`, which no written normal reproduces. Red under a
    support exemption that also waives the law check, which would write an untruncated normal and let the reader draw
    values above the bound the accepted fit forbids.
    """
    chain_map = ChainMap(stats.norm(1.0, 1.0), (Reflect(10.0),))
    written = rewrite_family(chain_map, "norm", (1.0, 1.0), symmetric=True)

    with pytest.raises(LagSupportWriteError) as raised:
        check_written_family(chain_map, "norm", (1.0, 1.0), written)

    assert raised.value.step == "law"


def test_a_reflection_of_a_family_that_is_not_symmetric_is_refused_naming_the_step() -> None:
    """Property: a reflected gamma fit has no row and is refused naming the reflection, and so is a family declared symmetric whose density is not.

    Class: a reflection of an asymmetric family, and of a family the vocabulary wrongly marks symmetric. Red under a
    rewrite that reflects `loc` for every family, which draws the mirror image's mirror image.
    """
    chain_map = ChainMap(stats.gamma(2.0, 0.0, 1.0), (Reflect(10.0),))
    with pytest.raises(LagSupportWriteError) as raised:
        rewrite_family(chain_map, "gamma", (2.0, 0.0, 1.0), symmetric=False)
    assert raised.value.step == "reflect"

    skewed = ChainMap(stats.skewnorm(4.0, 30.0, 1.0), (Reflect(10.0),))
    with pytest.raises(LagSupportWriteError) as raised:
        rewrite_family(skewed, "skewnorm", (4.0, 30.0, 1.0), symmetric=True)
    assert raised.value.step == "reflect"


def test_a_box_cox_that_is_not_a_log_of_a_normal_is_refused_naming_the_step() -> None:
    """Property: a Box-Cox of a non-zero exponent, and a log transform of a family that is not normal, each have no row.

    Class: the two ways a transform step falls outside the one row the table has. Red under a rewrite that returns the
    transformed-domain family unchanged, which the reader would draw as if the transform had not been applied.
    """
    with pytest.raises(LagSupportWriteError) as raised:
        rewrite_family(ChainMap(stats.norm(2.0, 0.3), (BoxCox(0.5),)), "norm", (2.0, 0.3), symmetric=True)
    assert raised.value.step == "boxcox"

    with pytest.raises(LagSupportWriteError) as raised:
        rewrite_family(ChainMap(stats.gamma(2.0, 0.0, 1.0), (BoxCox(0.0),)), "gamma", (2.0, 0.0, 1.0), symmetric=False)
    assert raised.value.step == "boxcox"


def test_a_sample_identity_changes_with_a_value_an_event_the_class_or_the_statistic() -> None:
    """Property: the identity is stable for the same rows and differs when a value, an event identifier, the class or the statistic differs.

    Class: an identity built from the values alone, or one that leaves the statistic out. Red under either, which lets
    a fit stay attached to a sample it was not fitted to.
    """
    rows = [("a", 1.0), ("b", 2.0)]
    base = sample_identity(CLASS, LONG, rows)

    assert sample_identity(CLASS, LONG, list(rows)) == base
    assert sample_identity(CLASS, LONG, [("a", 1.0), ("b", 2.5)]) != base
    assert sample_identity(CLASS, LONG, [("a", 1.0), ("c", 2.0)]) != base
    assert sample_identity("other", LONG, rows) != base
    assert sample_identity(CLASS, SHORT, rows) != base


# ---------------------------------------------------------------------------------------------------------------
# The acceptance rule's third output.
# ---------------------------------------------------------------------------------------------------------------


def _values(low: float, seed: int) -> list[float]:
    return [float(v) for v in low + np.random.default_rng(seed).gamma(3.0, 1.5, size=EVENTS)]


def _event_set(path: Path, *, declarations: dict[str, Any] | None = None) -> Path:
    short, long = _values(3.0, 11), _values(1.0, 3)
    events = [{"id": f"e{i}", "class": CLASS, "statistics": {SHORT: short[i], LONG: long[i]}} for i in range(EVENTS)]
    other = _values(2.0, 7)
    events += [{"id": f"r{i}", "class": OTHER_CLASS, "statistics": {SHORT: other[i]}} for i in range(EVENTS)]
    document: dict[str, Any] = {"events": events}
    if declarations is not None:
        document["lag_declarations"] = {CLASS: {LONG: declarations}}
    path.write_text(json.dumps(document), encoding="utf-8")
    return path


@pytest.fixture(scope="module")
def fitted(tmp_path_factory: pytest.TempPathFactory) -> tuple[Path, dict[str, Any]]:
    """An event set declaring `peak_lag` as a lag, and the candidate fit record of it, built once."""
    path = _event_set(tmp_path_factory.mktemp("lag") / "events.json", declarations=DECLARATIONS)
    table = MarginalDistributionFittingConfiguration(
        "real-space-likelihood", LEGACY_SCREEN_ROUTE, THRESHOLDS, bootstrap_replicates=9, calibration_finalists=None
    )
    record = fit_candidates(path, table, SideSelection(), seed_keyring(5, "marginal_distribution_fitting", {}))
    for class_entry in record["classes"].values():
        for statistic_entry in class_entry["statistics"].values():
            for candidate in statistic_entry["candidates"]:
                candidate["calibration"] = {"p_value": 0.5, "pvalue_thresholds": list(THRESHOLDS)}
    return path, record


def _selection(lag_supports: list[dict[str, Any]], fits: list[str] | None = None) -> SelectionArtifact:
    document: dict[str, Any] = {
        "rule": "modelled-selection:4",
        "stamp": {"inputs": {}, "seeds": {}, "identities": {"swg": copy.deepcopy(IDENTITY)}},
        "lag_supports": lag_supports,
    }
    if fits:
        document["selection"] = fits
        document["copula_input"] = {"copula_input_values": "fitted-marginal", "m_out_bound_per_n": 0.5}
    return SelectionArtifact(document)


def _request(
    key: Any = "lag", fit: str | None = None, statistic: str = LONG, event_class: str = CLASS
) -> dict[str, Any]:
    entry: dict[str, Any] = {"key": key, "class": event_class, "statistic": statistic}
    if fit is not None:
        entry["fit_identifier"] = fit
    return entry


def _accept(path: Path, record: dict[str, Any], selection: SelectionArtifact, events: Any = None) -> dict[str, Any]:
    events = read_events(path) if events is None else events
    result = accept_marginals(selection, record, events, SideSelection(), read_lag_declarations(path))
    return result.lag_supports


def _lag_refusals(path: Path, record: dict[str, Any], selection: SelectionArtifact, events: Any = None) -> list[Any]:
    with pytest.raises(AcceptanceError) as raised:
        _accept(path, record, selection, events)
    return list(raised.value.refusals)


def test_a_selection_naming_no_lag_key_gives_the_versioned_container_with_nothing_in_it(
    fitted: tuple[Path, dict[str, Any]], tmp_path: Path
) -> None:
    """Property: with no `lag_supports` table the third document is the versioned container with empty `samples` and `fits`, and it is written where a path is given.

    Class: a selection with no lag key. Red under a rule that omits the file, which leaves the declared output absent
    for the engine, and under one that writes an unversioned empty object.
    """
    path, record = fitted
    selection = SelectionArtifact(
        {"rule": "modelled-selection:4", "stamp": {"inputs": {}, "seeds": {}, "identities": {"swg": IDENTITY}}}
    )
    result = accept_marginals(selection, record, read_events(path), SideSelection(), read_lag_declarations(path))
    destination = tmp_path / "lag_supports.json"

    write_acceptance(result, tmp_path / "a.json", tmp_path / "c.json", destination)

    assert json.loads(destination.read_text(encoding="utf-8")) == {
        "format": LAG_SUPPORTS_FORMAT,
        "samples": [],
        "fits": [],
    }


def test_a_sample_only_entry_writes_the_values_in_event_order_with_the_four_declarations_the_reader_admits(
    fitted: tuple[Path, dict[str, Any]],
) -> None:
    """Property: a key with no fit writes one sample of the statistic's values in event order, the four admitted declarations, and no fit; the reader parses it and keeps a scalar and a tuple key apart.

    Class: a sample entry with the peak-presence rule left in its declarations, or with the values reordered. Red under
    either: the reader refuses a fifth declaration field, and a reordered sample is not the sample the fit saw.
    """
    path, record = fitted
    selection = _selection([_request("lag"), _request(["lag"])])

    document = _accept(path, record, selection)

    assert document["fits"] == []
    scalar, array = document["samples"]
    assert scalar["key"] == "lag" and array["key"] == ["lag"]
    assert scalar["values"] == [event.values[LONG] for event in read_events(path) if event.event_class == CLASS]
    assert set(scalar["declarations"]) == {"peak_definition", "sign_convention", "ntr_basis", "units"}
    assert scalar["sample_identity"] == sample_identity(
        CLASS,
        LONG,
        [(event.identifier, event.values[LONG]) for event in read_events(path) if event.event_class == CLASS],
    )
    parsed = parse_lag_supports(document, sample=True, fit=True)
    assert set(parsed.samples) == {"lag", ("lag",)}


@pytest.mark.parametrize(
    "modelled",
    [[], [PEAK_GAMMA, LAG_GAMMA], [OTHER_GAMMA]],
    ids=["lag fit alone", "the class modelled with it", "another class modelled"],
)
def test_a_fit_entry_carries_the_accepted_family_and_the_identity_of_the_sample_it_was_fitted_to(
    fitted: tuple[Path, dict[str, Any]], modelled: list[str]
) -> None:
    """Property: a requested fit is written as the accepted candidate's own `scipy.stats` family and parameters, tied to the written sample's identity, and the reader parses both, whether or not the selection also models other statistics.

    Class: an identity-chain gamma fit, whose written form is the fitted parameters unchanged, requested by a selection
    that models nothing (so it carries no `copula_input` table) and by one that models another statistic. Red under a
    writer that fits again, one that writes another candidate, one whose `fit_sample_identity` differs from the
    sample's, and one that judges the lag fit against a bound only a modelling selection carries.
    """
    path, record = fitted
    candidate = next(
        c for c in record["classes"][CLASS]["statistics"][LONG]["candidates"] if c["fit_identifier"] == LAG_GAMMA
    )

    document = _accept(path, record, _selection([_request("lag", LAG_GAMMA)], fits=modelled))

    (fit,) = document["fits"]
    (sample,) = document["samples"]
    assert fit["fit_identifier"] == LAG_GAMMA
    assert fit["distribution"] == "gamma"
    assert fit["parameters"] == pytest.approx(candidate["parameters"])
    assert fit["fit_sample_identity"] == sample["sample_identity"]
    parsed = parse_lag_supports(document, sample=True, fit=True)
    assert set(parsed.fits) == {"lag"}


def test_a_fit_that_cannot_be_judged_is_refused_naming_the_key_and_the_run_writes_none_of_its_files(
    fitted: tuple[Path, dict[str, Any]], tmp_path: Path
) -> None:
    """Property: a lag fit the record does not hold, or one below the p-value threshold, is refused naming the lag key, and the run writes none of its three files.

    Class: a requested fit that the record cannot support. Red under a writer that writes the sample and skips the fit
    silently, which leaves the reader to meet a sample with no fit it was asked for.
    """
    path, record = fitted
    modelled = [OTHER_GAMMA]
    unknown = f"{CLASS}.{LONG}.nosuchfamily.identity"
    refusals = _lag_refusals(path, record, _selection([_request("lagA", unknown)], fits=modelled))
    assert [r.kind for r in refusals] == [UNKNOWN] and "lagA" in refusals[0].reason

    failing = copy.deepcopy(record)
    for candidate in failing["classes"][CLASS]["statistics"][LONG]["candidates"]:
        candidate["calibration"] = {"p_value": 0.001, "pvalue_thresholds": list(THRESHOLDS)}
    refusals = _lag_refusals(path, failing, _selection([_request("lagB", LAG_GAMMA)], fits=modelled))
    assert [r.kind for r in refusals] == [P_VALUE] and "lagB" in refusals[0].reason

    record_path = tmp_path / "record.json"
    record_path.write_text(json.dumps(failing), encoding="utf-8")
    selection_path = tmp_path / "selection.toml"
    selection_path.write_text(
        f'rule = "modelled-selection:4"\nselection = ["{OTHER_GAMMA}"]\n'
        '[copula_input]\ncopula_input_values = "fitted-marginal"\n'
        '[[lag_supports]]\nkey = "lagB"\nclass = "surge"\nstatistic = "peak_lag"\n'
        f'fit_identifier = "{LAG_GAMMA}"\n'
        '[stamp]\ninputs = {}\nseeds = {}\n[stamp.identities.swg]\nsystem = "swg"\nimplementation = "vine"\n'
        'code_version = "0"\npackage_versions = {}\n',
        encoding="utf-8",
    )
    outputs = [tmp_path / name for name in ("accepted.json", "copula.json", "lag.json")]
    with pytest.raises(AcceptanceError):
        run_acceptance(record_path, path, selection_path, SideSelection(), *outputs)
    assert not any(output.exists() for output in outputs)


def test_a_statistic_the_event_set_does_not_declare_as_a_lag_is_refused_naming_the_key_and_the_missing_declarations(
    tmp_path: Path, fitted: tuple[Path, dict[str, Any]]
) -> None:
    """Property: a lag key whose statistic has a declaration absent or blank is refused naming the key and each missing declaration, and a key whose class has no events is refused too.

    Class: a statistic with three of the five declarations stated and a fourth blank. Red under a writer that accepts
    any statistic the sample exists for, which would write a lag whose sign convention nobody stated.
    """
    _, record = fitted
    stated = {name: DECLARATIONS[name] for name in ("peak_definition", "sign_convention", "units")}
    path = _event_set(tmp_path / "events.json", declarations=stated | {"ntr_basis": "  "})

    refusals = _lag_refusals(path, record, _selection([_request("lag")]))
    assert [r.kind for r in refusals] == [LAG_SUPPORT]
    assert "lag" in refusals[0].reason and "ntr_basis" in refusals[0].reason
    assert "peak_presence_rule" in refusals[0].reason

    refusals = _lag_refusals(path, record, _selection([_request("lag", event_class="combined")]))
    assert [r.kind for r in refusals] == [LAG_SUPPORT] and "lag" in refusals[0].reason


def test_a_lag_fit_that_is_not_the_selected_fit_of_its_modelled_marginal_is_refused(
    fitted: tuple[Path, dict[str, Any]],
) -> None:
    """Property: when the selection names one fit for the statistic's modelled marginal and another for its lag support, the key is refused for naming two fits of one statistic.

    Class: a statistic with two accepted fits. Red under a rule that picks one, which gives the lag draw and the copula
    two different laws for one statistic.
    """
    path, record = fitted
    selection = _selection([_request("lag", LAG_NORM)], fits=[f"{CLASS}.{SHORT}.gamma.identity", LAG_GAMMA])

    refusals = _lag_refusals(path, record, selection)

    assert len(refusals) == 1 and "lag" in refusals[0].reason and "one accepted fit" in refusals[0].reason


def test_a_fit_whose_sample_is_not_the_lag_sample_is_refused(fitted: tuple[Path, dict[str, Any]]) -> None:
    """Property: when the event set now lists the lag statistic on fewer events than the fit was fitted to, the key is refused rather than written with an identity that names a different sample.

    Class: a record that outlives a change to the event set. Red under a writer that attaches the fit to whatever sample
    the event set yields.
    """
    path, record = fitted
    events = list(read_events(path))
    events[0] = dataclasses.replace(events[0], values={**events[0].values, LONG: None})

    selection = _selection([_request("lag", LAG_GAMMA)], fits=[OTHER_GAMMA])

    refusals = _lag_refusals(path, record, selection, events)

    assert len(refusals) == 1 and "lag" in refusals[0].reason and "23" in refusals[0].reason
