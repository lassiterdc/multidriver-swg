"""Tests of the joint-model fit: its two entrances, the bytes it writes, the controls it passes and what it refuses.

The fixtures under `fixtures/` hold two classes: `rain` (three statistics, 14 events, 12 complete) and `surge` (two
statistics, 10 events, 9 complete). Every fit here runs the installed vine library on those small tables, so the
models, controls and bytes checked are real library output.
"""

from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import pytest
import pyvinecopulib as pv

from multidriver_swg.dependence_modelling import final_fit, read_artifact, refit
from multidriver_swg.dependence_modelling import fit as fit_module
from multidriver_swg.dependence_modelling.artifact import ArtifactError, serialise, write
from multidriver_swg.dependence_modelling.fit import (
    FIT_THREADS,
    INDEPENDENCE_THRESHOLD,
    MINIMUM_EVENTS,
    FitError,
    read_joint_models,
)
from multidriver_swg.dependence_modelling.fit_input import read_fit_input
from multidriver_swg.dependence_modelling.sampling import admissible_sets
from multidriver_swg.run_configuration import DependenceSelection, FitIdentifier, FitSetting

FIXTURES = Path(__file__).parent / "fixtures"
SETTING = FitSetting("aic", "mle", "tau", False)


def _load(name):
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


def _generators(name):
    return np.random.default_rng(len(name))


def _inputs(tmp_path, copula=None, event_set=None, vocabulary=None, accepted=None, settings=None):
    """The fit inputs of the fixtures, with any of the files replaced; returns the inputs and the event set's path."""
    vocabulary = vocabulary if vocabulary is not None else _load("modelled_statistics.json")
    settings = settings or {}
    copula_path, accepted_path, event_path = (tmp_path / name for name in ("c.json", "a.json", "e.json"))
    copula_path.write_text(json.dumps(copula if copula is not None else _load("copula_input.json")), encoding="utf-8")
    accepted_path.write_text(
        json.dumps(accepted if accepted is not None else _load("accepted_marginals.json")), encoding="utf-8"
    )
    event_path.write_text(json.dumps(event_set if event_set is not None else _load("event_set.json")), encoding="utf-8")
    selection = [
        DependenceSelection(
            name,
            tuple(FitIdentifier(name, s, "gamma", ("identity",)) for s in statistics),
            settings.get(name, SETTING),
        )
        for name, statistics in vocabulary.items()
    ]
    return read_fit_input(accepted_path, copula_path, vocabulary, selection), event_path


def _run(tmp_path, folder="out", **kwargs):
    inputs, event_path = _inputs(tmp_path, **kwargs)
    out = tmp_path / folder
    out.mkdir(exist_ok=True)
    artifacts = final_fit(inputs, event_path, out / "joint_model.json", out / "fit_input_census.json", _generators)
    return inputs, artifacts, out


def test_final_fit_writes_one_artifact_per_class_and_the_census(tmp_path):
    inputs, artifacts, out = _run(tmp_path)
    joint = json.loads((out / "joint_model.json").read_text(encoding="utf-8"))
    assert list(joint) == ["rain", "surge"] == list(artifacts)
    for name, content in joint.items():
        assert content["event_class"] == name
        assert content["statistics"] == list(inputs[name].statistics)
        assert content["fit_threads"] == FIT_THREADS == 1
        assert content["library"] == {"name": "pyvinecopulib", "version": pv.__version__}
        assert content["schema"] == {"name": "dependence-modelling.joint-model", "version": 1}
        assert set(content["fit_setting"]) == {
            "selection_criterion",
            "parametric_method",
            "tree_criterion",
            "select_trunc_lvl",
            "conditioning_set",
        }
        assert pv.Vinecop.from_json(json.dumps(content["model"])).dim == len(inputs[name].statistics)
    census = json.loads((out / "fit_input_census.json").read_text(encoding="utf-8"))
    assert census["classes"]["rain"]["n_fitted"] == 12 and census["classes"]["surge"]["n_events"] == 10


def test_two_fits_of_one_input_under_one_setting_write_byte_identical_files(tmp_path):
    _, _, first = _run(tmp_path, "first")
    _, _, second = _run(tmp_path, "second")
    for name in ("joint_model.json", "fit_input_census.json"):
        assert (first / name).read_bytes() == (second / name).read_bytes()


def test_the_joint_model_file_is_the_writers_serialisation_with_one_trailing_newline(tmp_path):
    _, artifacts, out = _run(tmp_path)
    text = (out / "joint_model.json").read_text(encoding="utf-8")
    assert text == serialise(json.loads(text)) and text.endswith("}\n") and not text.endswith("\n\n")


def test_a_refit_of_a_class_input_under_its_setting_equals_the_final_fit_artifact_byte_for_byte(tmp_path):
    inputs, artifacts, out = _run(tmp_path)
    joint = json.loads((out / "joint_model.json").read_text(encoding="utf-8"))
    for name, fit_input in inputs.items():
        again = refit(name, fit_input.statistics, fit_input.table, fit_input.fit_setting, np.random.default_rng(99))
        assert again == artifacts[name]
        path = tmp_path / f"{name}.json"
        write(path, again)
        assert path.read_bytes() == serialise(joint[name]).encode("utf-8")
        assert read_artifact(path) == again


def test_the_fit_is_the_library_fit_of_the_whole_table_under_the_four_controls_and_the_threshold(tmp_path):
    inputs, artifacts, _ = _run(tmp_path, settings={"rain": FitSetting("bic", "itau", "hoeffd", True)})
    rain = inputs["rain"]
    controls = pv.FitControlsVinecop(
        num_threads=1,
        threshold=0.01,
        selection_criterion="bic",
        parametric_method="itau",
        tree_criterion="hoeffd",
        select_trunc_lvl=True,
    )
    expected = pv.Vinecop.from_data(np.array(rain.table), controls=controls).to_json()
    assert artifacts["rain"].model == json.loads(expected)
    assert rain.table.shape == (12, 3)  # every complete event is fitted, none dropped
    record = artifacts["rain"].fit_controls
    assert (record["selection_criterion"], record["parametric_method"], record["tree_criterion"]) == (
        "bic",
        "itau",
        "hoeffd",
    )
    assert record["select_trunc_lvl"] is True and record["threshold"] == INDEPENDENCE_THRESHOLD == 0.01
    assert artifacts["surge"].fit_controls["selection_criterion"] == "aic"


def test_every_other_control_keeps_the_value_the_library_gives_it(tmp_path):
    _, artifacts, _ = _run(tmp_path)
    default = dict(fit_module._artifact.fit_controls_record(pv.FitControlsVinecop()))
    record = artifacts["rain"].fit_controls
    changed = {key for key in default if record[key] != default[key]}
    assert changed == {"threshold"}  # the four controls equal the library's own defaults under this setting


def test_each_control_of_the_setting_reaches_the_library_and_changes_the_record(tmp_path):
    table = np.array(_load("copula_input.json")["classes"]["rain"]["rows"])
    names = ("volume", "intensity", "duration")
    base = refit("rain", names, table, SETTING, np.random.default_rng(0)).fit_controls
    for field, value in (
        ("selection_criterion", "loglik"),
        ("parametric_method", "itau"),
        ("tree_criterion", "mcor"),
        ("select_trunc_lvl", True),
    ):
        changed = refit(
            "rain", names, table, FitSetting(**{**SETTING.__dict__, field: value}), np.random.default_rng(0)
        )
        assert changed.fit_controls[field] == value != base[field]
        assert changed.fit_setting[field] == value


def test_a_fit_runs_on_one_thread_and_the_artifact_states_it(tmp_path, monkeypatch):
    seen = []
    original = pv.Vinecop.from_data

    def spy(data, controls=None, **kwargs):
        seen.append(controls.num_threads)
        return original(data, controls=controls, **kwargs)

    monkeypatch.setattr(pv.Vinecop, "from_data", staticmethod(spy))
    _run(tmp_path)
    # the library reports one thread as 0, so the record cannot show it; the call did name the constant
    assert seen == [0, 0] and FIT_THREADS == 1
    path = tmp_path / "one.json"
    table = np.array(_load("copula_input.json")["classes"]["surge"]["rows"])
    write(path, refit("surge", ("surge_peak", "surge_volume"), table, SETTING, np.random.default_rng(0)))
    assert json.loads(path.read_text(encoding="utf-8"))["fit_threads"] == 1


def test_a_conditioning_set_is_passed_as_one_based_positions_and_the_vine_admits_it(tmp_path):
    setting = FitSetting("aic", "mle", "tau", False, conditioning_set=("intensity", "duration"))
    inputs, artifacts, _ = _run(tmp_path, settings={"rain": setting})
    rain = artifacts["rain"]
    assert rain.fit_controls["conditioning_set"] == [2, 3]
    assert rain.fit_setting["conditioning_set"] == ["intensity", "duration"]
    assert ("intensity", "duration") in admissible_sets(rain)
    assert artifacts["surge"].fit_setting["conditioning_set"] == []


def test_a_conditioning_statistic_the_class_does_not_hold_is_refused(tmp_path):
    table = np.array(_load("copula_input.json")["classes"]["surge"]["rows"])
    setting = FitSetting("aic", "mle", "tau", False, conditioning_set=("wave_period",))
    with pytest.raises(FitError, match=r"class 'surge': the fit setting conditions on \['wave_period'\]"):
        refit("surge", ("surge_peak", "surge_volume"), table, setting, np.random.default_rng(0))


def test_a_statistic_added_to_the_modelled_statistics_is_fitted_with_no_code_change(tmp_path):
    vocabulary = _load("modelled_statistics.json")
    vocabulary["surge"] = [*vocabulary["surge"], "surge_duration"]
    copula, accepted, events = _load("copula_input.json"), _load("accepted_marginals.json"), _load("event_set.json")
    copula["classes"]["surge"]["columns"].append("surge_duration")
    copula["classes"]["surge"]["rows"] = [
        [*row, 0.1 * (i + 1)] for i, row in enumerate(copula["classes"]["surge"]["rows"])
    ]
    accepted["classes"]["surge"]["accepted"]["surge_duration"] = {
        "fit_identifier": "surge.surge_duration.gamma.identity"
    }
    for event in events["events"]:
        if event["class"] == "surge":
            event["statistics"]["surge_duration"] = 3.0
    _, artifacts, out = _run(tmp_path, copula=copula, accepted=accepted, event_set=events, vocabulary=vocabulary)
    assert artifacts["surge"].statistics == ("surge_peak", "surge_volume", "surge_duration")
    written = json.loads((out / "joint_model.json").read_text(encoding="utf-8"))["surge"]["model"]
    assert pv.Vinecop.from_json(json.dumps(written)).dim == 3


def test_a_fit_draws_nothing_and_leaves_the_callers_generator_as_it_was(tmp_path):
    table = np.array(_load("copula_input.json")["classes"]["surge"]["rows"])
    generator = np.random.default_rng(5)
    state = generator.bit_generator.state
    refit("surge", ("surge_peak", "surge_volume"), table, SETTING, generator)
    assert generator.bit_generator.state == state


@pytest.mark.parametrize("generator", [7, None, "x", np.random.RandomState(0), [1]])
def test_a_source_of_randomness_that_is_not_a_generator_is_refused_before_any_library_call(generator, monkeypatch):
    monkeypatch.setattr(pv.Vinecop, "from_data", staticmethod(lambda *a, **k: pytest.fail("the library was called")))
    with pytest.raises(TypeError, match="numpy.random.Generator"):
        refit("surge", ("a", "b"), np.full((5, 2), 0.5), SETTING, generator)


def test_a_class_with_too_few_complete_events_is_refused_with_the_class_and_the_counts(tmp_path):
    copula, events = _load("copula_input.json"), _load("event_set.json")
    entry = copula["classes"]["surge"]
    entry["events"], entry["rows"], entry["count"] = entry["events"][:1], entry["rows"][:1], 1
    for event in events["events"]:
        if event["class"] == "surge" and event["id"] != entry["events"][0]:
            event["statistics"]["surge_volume"] = None
    inputs, event_path = _inputs(tmp_path, copula=copula, event_set=events)
    joint, census = tmp_path / "joint_model.json", tmp_path / "census.json"
    with pytest.raises(FitError) as refusal:
        final_fit(inputs, event_path, joint, census, _generators)
    message = str(refusal.value)
    assert "class 'surge'" in message and "1 complete events of 10 events" in message
    assert f"at least {MINIMUM_EVENTS} complete events" in message
    assert not joint.exists() and not census.exists()  # nothing is written for any class


def test_refit_refuses_a_table_of_one_row_naming_the_class_and_count_before_the_library_is_called(monkeypatch):
    monkeypatch.setattr(pv.Vinecop, "from_data", staticmethod(lambda *a, **k: pytest.fail("the library was called")))
    with pytest.raises(FitError, match=r"class 'surge': 1 complete events are too few"):
        refit("surge", ("a", "b"), np.full((1, 2), 0.5), SETTING, np.random.default_rng(0))


def test_a_table_of_the_least_size_the_library_fits_is_fitted_under_every_setting():
    table = np.array([[0.25, 0.75, 0.5], [0.75, 0.25, 0.5]])
    assert table.shape[0] == MINIMUM_EVENTS
    for criterion in ("loglik", "aic", "bic"):
        for method in ("mle", "itau"):
            for tree in ("tau", "hoeffd", "rho", "mcor"):
                for truncation in (True, False):
                    setting = FitSetting(criterion, method, tree, truncation)
                    assert refit("c", ("a", "b", "d"), table, setting, np.random.default_rng(0)).fit_threads == 1


@pytest.mark.parametrize(
    "table, reason",
    [
        (np.array([[0.5, np.nan], [0.2, 0.3], [0.1, 0.9]]), r"row 0, statistic 'b' is not a finite number"),
        (np.array([[0.5, 0.4], [0.2, np.inf], [0.1, 0.9]]), r"row 1, statistic 'b' is not a finite number"),
        (np.full((3, 3), 0.5), "one column for each of the 2 statistics"),
        (np.full(3, 0.5), "has shape"),
        (np.array([["a", "b"], ["c", "d"], ["e", "f"]]), "not numbers"),
    ],
)
def test_a_table_that_cannot_be_fitted_is_refused_before_the_library_is_called(table, reason, monkeypatch):
    monkeypatch.setattr(pv.Vinecop, "from_data", staticmethod(lambda *a, **k: pytest.fail("the library was called")))
    with pytest.raises(FitError, match=reason):
        refit("c", ("a", "b"), table, SETTING, np.random.default_rng(0))


def test_a_joint_model_needs_at_least_two_distinct_statistics():
    for statistics in (("a",), ("a", "a")):
        with pytest.raises(FitError, match="at least two distinct statistics"):
            refit("c", statistics, np.full((4, len(statistics)), 0.5), SETTING, np.random.default_rng(0))


def test_a_refusal_in_one_class_leaves_existing_outputs_as_they_were(tmp_path):
    inputs, event_path = _inputs(tmp_path)
    joint, census = tmp_path / "joint_model.json", tmp_path / "census.json"
    joint.write_text("old joint\n", encoding="utf-8")
    census.write_text("old census\n", encoding="utf-8")

    def refusing(name):
        if name == "surge":
            raise RuntimeError("no generator for surge")
        return np.random.default_rng(0)

    with pytest.raises(RuntimeError):
        final_fit(inputs, event_path, joint, census, refusing)
    assert joint.read_text(encoding="utf-8") == "old joint\n" and census.read_text(encoding="utf-8") == "old census\n"


def test_a_table_not_cut_from_the_complete_events_is_refused_before_any_fit(tmp_path, monkeypatch):
    copula = _load("copula_input.json")
    events = copula["classes"]["rain"]["events"]
    events[0], events[1] = events[1], events[0]
    inputs, event_path = _inputs(tmp_path, copula=copula)
    monkeypatch.setattr(pv.Vinecop, "from_data", staticmethod(lambda *a, **k: pytest.fail("the library was called")))
    with pytest.raises(Exception, match="not the 12 complete events"):
        final_fit(inputs, event_path, tmp_path / "j.json", tmp_path / "c.json", _generators)


def test_the_artifact_writer_still_refuses_a_thread_count_the_fit_did_not_use(tmp_path):
    table = np.array(_load("copula_input.json")["classes"]["surge"]["rows"])
    artifact = refit("surge", ("surge_peak", "surge_volume"), table, SETTING, np.random.default_rng(0))
    with pytest.raises(ArtifactError, match="fit_threads"):
        write(tmp_path / "x.json", type(artifact)(**{**artifact.__dict__, "fit_threads": 2}))


def test_the_joint_model_file_reads_back_to_the_artifacts_that_were_written(tmp_path):
    _, artifacts, out = _run(tmp_path)
    assert read_joint_models(out / "joint_model.json") == artifacts


def test_a_file_that_is_not_an_object_keyed_by_class_is_refused(tmp_path):
    path = tmp_path / "joint_model.json"
    for text, reason in (("[]", "holds a JSON list"), ('"x"', "holds a JSON str"), ("{not json", "is not JSON")):
        path.write_text(text, encoding="utf-8")
        with pytest.raises(ArtifactError, match=reason):
            read_joint_models(path)


def test_an_empty_object_reads_as_no_classes(tmp_path):
    path = tmp_path / "joint_model.json"
    path.write_text("{}\n", encoding="utf-8")
    assert read_joint_models(path) == {}


def test_a_class_value_the_artifact_reader_refuses_is_refused_with_the_class_named(tmp_path):
    _, _, out = _run(tmp_path)
    joint = json.loads((out / "joint_model.json").read_text(encoding="utf-8"))
    joint["surge"]["fit_threads"] = 2
    path = tmp_path / "damaged.json"
    path.write_text(json.dumps(joint), encoding="utf-8")
    with pytest.raises(ArtifactError, match=r"class 'surge' of .*damaged\.json: fit_threads is 2"):
        read_joint_models(path)
    joint["surge"]["fit_threads"] = 1
    joint["rain"] = "not an artifact"
    path.write_text(json.dumps(joint), encoding="utf-8")
    with pytest.raises(ArtifactError, match=r"class 'rain' of .*does not hold exactly the fields"):
        read_joint_models(path)


def test_a_value_filed_under_another_class_is_refused(tmp_path):
    _, _, out = _run(tmp_path)
    joint = json.loads((out / "joint_model.json").read_text(encoding="utf-8"))
    path = tmp_path / "swapped.json"
    path.write_text(json.dumps({"rain": joint["surge"], "surge": joint["rain"]}), encoding="utf-8")
    with pytest.raises(ArtifactError, match=r"class 'rain' of .*holds the joint model of the class 'surge'"):
        read_joint_models(path)


def test_the_keyed_file_reader_is_not_part_of_the_packages_public_names():
    import multidriver_swg.dependence_modelling as package

    assert "read_joint_models" not in package.__all__ and not hasattr(package, "read_joint_models")
