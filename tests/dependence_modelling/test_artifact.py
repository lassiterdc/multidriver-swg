"""Tests of the saved joint model: the writer's exact-reload refusal, the reader's refusals and the bytes written.

Every artifact here is built from a vine fitted by the installed library to a small fixed table, so the
embedded model is real library output and not a hand-written stand-in.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

import numpy as np
import pytest
import pyvinecopulib as pv

from multidriver_swg.dependence_modelling import ArtifactError, JointModelArtifact, read_artifact
from multidriver_swg.dependence_modelling.artifact import fit_controls_record, serialise, write

CONTROLS = pv.FitControlsVinecop(num_threads=1)


def _artifact(**changes) -> JointModelArtifact:
    table = np.random.default_rng(0).uniform(size=(60, 3))
    model = json.loads(pv.Vinecop.from_data(table, controls=CONTROLS).to_json())
    fields = {
        "event_class": "wet",
        "statistics": ("volume", "peak", "duration"),
        "fit_setting": {
            "selection_criterion": "aic",
            "parametric_method": "mle",
            "tree_criterion": "tau",
            "select_trunc_lvl": False,
        },
        "fit_controls": fit_controls_record(CONTROLS),
        "fit_threads": 1,
        "model": model,
    }
    return JointModelArtifact(**{**fields, **changes})


def _written(tmp_path: Path, artifact: JointModelArtifact | None = None) -> Path:
    path = tmp_path / "wet.json"
    write(path, artifact or _artifact())
    return path


def _rewrite(path: Path, **changes) -> Path:
    """The file at `path` with the named top-level members replaced, in the writer's own serialisation."""
    content = json.loads(path.read_text(encoding="utf-8"))
    path.write_bytes(serialise({**content, **changes}).encode("utf-8"))
    return path


def test_a_written_artifact_reads_back_equal_and_loads_the_same_vine(tmp_path):
    artifact = _artifact()
    read = read_artifact(_written(tmp_path, artifact))
    assert read == artifact
    assert json.loads(read.vinecop().to_json()) == artifact.model


def test_the_file_holds_exactly_the_eight_fields_and_the_schema_and_library_it_names(tmp_path):
    content = json.loads(_written(tmp_path).read_text(encoding="utf-8"))
    assert set(content) == {
        "schema",
        "event_class",
        "statistics",
        "library",
        "fit_setting",
        "fit_controls",
        "fit_threads",
        "model",
    }
    assert content["schema"] == {"name": "dependence-modelling.joint-model", "version": 1}
    assert content["library"] == {"name": "pyvinecopulib", "version": pv.__version__}
    assert content["fit_threads"] == 1


def test_the_bytes_do_not_depend_on_the_order_the_dictionaries_were_built_in(tmp_path):
    artifact = _artifact()
    reordered = _artifact(
        fit_setting=dict(reversed(list(artifact.fit_setting.items()))),
        fit_controls=dict(reversed(list(artifact.fit_controls.items()))),
        model=dict(reversed(list(artifact.model.items()))),
    )
    first = _written(tmp_path, artifact).read_bytes()
    second = tmp_path / "again.json"
    write(second, reordered)
    assert first == second.read_bytes()
    assert first.endswith(b"}\n") and not first.endswith(b"\n\n")
    assert b": " not in first and b", " not in first


def test_non_ascii_text_is_written_as_it_is(tmp_path):
    path = _written(tmp_path, _artifact(event_class="été"))
    assert "été".encode() in path.read_bytes()
    assert read_artifact(path).event_class == "été"


def test_the_writer_refuses_a_model_that_the_library_does_not_reload_to_itself(tmp_path):
    """A model with a member the library drops on loading comes back changed, so nothing is published."""
    artifact = _artifact()
    changed = _artifact(model={**artifact.model, "unrecognised": 1})
    path = tmp_path / "wet.json"
    with pytest.raises(ArtifactError, match="does not reload"):
        write(path, changed)
    assert not path.exists()


def test_the_writer_refuses_a_model_the_library_cannot_load(tmp_path):
    with pytest.raises(ArtifactError, match="does not load"):
        write(tmp_path / "wet.json", _artifact(model={"not": "a vine"}))


@pytest.mark.parametrize("threads", [0, 2, 4, True, 1.0, None])
def test_the_writer_refuses_a_fit_that_did_not_run_on_one_thread(tmp_path, threads):
    path = tmp_path / "wet.json"
    with pytest.raises(ArtifactError, match="fit_threads"):
        write(path, _artifact(fit_threads=threads))
    assert not path.exists()


@pytest.mark.parametrize("threads", [0, 2, 4, True, 1.0, None, "1"])
def test_the_reader_refuses_a_file_whose_fit_threads_is_not_one(tmp_path, threads):
    path = _rewrite(_written(tmp_path), fit_threads=threads)
    with pytest.raises(ArtifactError, match="fit_threads"):
        read_artifact(path)


def test_the_reader_refuses_an_unknown_schema_name_and_an_unknown_schema_version(tmp_path):
    path = _written(tmp_path)
    _rewrite(path, schema={"name": "dependence-modelling.other", "version": 1})
    with pytest.raises(ArtifactError, match="schema"):
        read_artifact(path)
    _rewrite(path, schema={"name": "dependence-modelling.joint-model", "version": 2})
    with pytest.raises(ArtifactError, match="schema version"):
        read_artifact(path)


def test_the_reader_refuses_a_file_written_under_another_library_version(tmp_path):
    path = _rewrite(_written(tmp_path), library={"name": "pyvinecopulib", "version": "0.0.0"})
    with pytest.raises(ArtifactError, match="0.0.0"):
        read_artifact(path)


def test_the_reader_refuses_another_library(tmp_path):
    path = _rewrite(_written(tmp_path), library={"name": "other", "version": pv.__version__})
    with pytest.raises(ArtifactError, match="library"):
        read_artifact(path)


def test_the_reader_refuses_a_file_with_a_missing_or_an_extra_field(tmp_path):
    path = _written(tmp_path)
    content = json.loads(path.read_text(encoding="utf-8"))
    path.write_bytes(serialise({key: value for key, value in content.items() if key != "fit_threads"}).encode())
    with pytest.raises(ArtifactError, match="exactly the fields"):
        read_artifact(path)
    path.write_bytes(serialise({**content, "extra": 1}).encode())
    with pytest.raises(ArtifactError, match="exactly the fields"):
        read_artifact(path)


def test_the_reader_refuses_text_that_is_not_json(tmp_path):
    path = tmp_path / "wet.json"
    path.write_text("not json", encoding="utf-8")
    with pytest.raises(ArtifactError, match="not JSON"):
        read_artifact(path)


def test_the_reader_refuses_a_model_the_library_cannot_load(tmp_path):
    path = _rewrite(_written(tmp_path), model={"not": "a vine"})
    with pytest.raises(ArtifactError, match="does not load"):
        read_artifact(path)


def test_the_controls_record_is_json_and_keeps_every_key_the_library_reports(tmp_path):
    record = fit_controls_record(pv.FitControlsVinecop(num_threads=1))
    assert set(record) == set(pv.FitControlsVinecop(num_threads=1).to_dict())
    assert json.loads(json.dumps(record)) == record
    assert all(isinstance(family, str) for family in record["family_set"])
    # One thread reads as 0 in the library's own record, which is why the artifact carries `fit_threads`.
    assert record["num_threads"] == 0
    assert fit_controls_record(pv.FitControlsVinecop(num_threads=4))["num_threads"] == 4


def _constructor_keys() -> set[str]:
    """The names the library's constructor takes, read from the first line of its own signature."""
    signature = pv.FitControlsVinecop.__init__.__doc__.splitlines()[0]
    return set(re.findall(r"(\w+): ", signature.split("(self,", 1)[1]))


def _rebuild(record: dict, constructor_keys: set[str]) -> pv.FitControlsVinecop:
    """Controls rebuilt from a rendered record: constructor keys passed in, the rest set as attributes afterwards."""
    passed, afterwards = {}, {}
    for key, value in record.items():
        if key == "family_set":
            value = [getattr(pv.BicopFamily, name) for name in value]
        elif key == "weights":
            value = np.array(value, dtype=float)
        (passed if key in constructor_keys else afterwards)[key] = value
    for key in [key for key in passed if passed[key] is None]:
        afterwards[key] = passed.pop(key)
    controls = pv.FitControlsVinecop(**passed)
    for key, value in afterwards.items():
        setattr(controls, key, value)
    return controls


@pytest.mark.parametrize(
    "controls",
    [
        pv.FitControlsVinecop(),
        pv.FitControlsVinecop(
            num_threads=1,
            family_set=[pv.BicopFamily.gaussian, pv.BicopFamily.clayton, pv.BicopFamily.gumbel],
            parametric_method="itau",
            tree_criterion="rho",
            select_trunc_lvl=True,
            selection_criterion="aic",
        ),
    ],
    ids=["default", "three-families-itau-rho"],
)
def test_controls_rebuilt_from_the_record_give_the_same_record_and_the_same_fitted_model(controls):
    """A record the writer saves is complete: the library's controls are rebuilt from it and report the same record."""
    record = fit_controls_record(controls)
    keys = _constructor_keys()
    assert len(keys) == 20 and keys < set(record)
    rebuilt = _rebuild(json.loads(json.dumps(record)), keys)
    assert json.loads(json.dumps(fit_controls_record(rebuilt))) == json.loads(json.dumps(record))
    table = np.random.default_rng(1).uniform(size=(200, 3))
    original = pv.Vinecop.from_data(table, controls=controls).to_json()
    assert pv.Vinecop.from_data(table, controls=rebuilt).to_json() == original
