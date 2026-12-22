"""Tests of the model role of a joint-model artifact: which statistics each role admits, and what the file records.

Every artifact here is fitted by the installed vine library to a small fixed table, so the embedded model is real
library output.
"""

from __future__ import annotations

import json

import numpy as np
import pytest

from multidriver_swg.dependence_modelling import ArtifactError, read_artifact, refit
from multidriver_swg.dependence_modelling.artifact import lag_statistics, serialise, write
from multidriver_swg.dependence_modelling.fit import FitError
from multidriver_swg.run_configuration import FitSetting

SETTING = FitSetting("aic", "mle", "tau", False)
WITH_LAG = ("volume", "peak", "peak_lag_hours")
WITHOUT_LAG = ("volume", "peak", "duration")


def _fit(statistics, **kwargs):
    table = np.random.default_rng(0).uniform(size=(40, len(statistics)))
    return refit("wet", statistics, table, SETTING, np.random.default_rng(0), **kwargs)


def test_a_design_storm_fit_refuses_the_lag_statistic_and_names_it():
    with pytest.raises(FitError, match="peak_lag_hours"):
        _fit(WITH_LAG, model_role="design_storm")


@pytest.mark.parametrize("role", ["auxiliary_timing", "event_class"])
def test_the_other_roles_admit_the_lag_statistic(role):
    assert _fit(WITH_LAG, model_role=role).model_role == role


def test_the_role_defaults_to_event_class_and_the_file_of_that_role_is_the_file_written_before_roles_existed(tmp_path):
    artifact = _fit(WITH_LAG)
    assert artifact.model_role == "event_class"
    path = tmp_path / "wet.json"
    write(path, artifact)
    assert "model_role" not in json.loads(path.read_text(encoding="utf-8"))
    assert read_artifact(path) == artifact


@pytest.mark.parametrize(("role", "statistics"), [("design_storm", WITHOUT_LAG), ("auxiliary_timing", WITH_LAG)])
def test_a_role_other_than_event_class_is_recorded_in_the_file_and_read_back(tmp_path, role, statistics):
    artifact = _fit(statistics, model_role=role)
    path = tmp_path / "wet.json"
    write(path, artifact)
    assert json.loads(path.read_text(encoding="utf-8"))["model_role"] == role
    assert read_artifact(path) == artifact


def test_an_unknown_role_is_refused_by_the_fit_the_writer_and_the_reader(tmp_path):
    with pytest.raises(FitError, match="model_role"):
        _fit(WITHOUT_LAG, model_role="design")
    path = tmp_path / "wet.json"
    write(path, _fit(WITHOUT_LAG, model_role="design_storm"))
    content = json.loads(path.read_text(encoding="utf-8"))
    path.write_bytes(serialise({**content, "model_role": "design"}).encode("utf-8"))
    with pytest.raises(ArtifactError, match="model_role"):
        read_artifact(path)


def test_the_writer_and_the_reader_refuse_a_design_storm_that_holds_the_lag(tmp_path):
    lagged = _fit(WITH_LAG, model_role="auxiliary_timing")
    path = tmp_path / "wet.json"
    with pytest.raises(ArtifactError, match="peak_lag_hours"):
        write(path, type(lagged)(**{**lagged.__dict__, "model_role": "design_storm"}))
    assert not path.exists()
    write(path, lagged)
    content = json.loads(path.read_text(encoding="utf-8"))
    path.write_bytes(serialise({**content, "model_role": "design_storm"}).encode("utf-8"))
    with pytest.raises(ArtifactError, match="peak_lag_hours"):
        read_artifact(path)


def test_a_lag_statistic_is_one_named_with_the_word_lag_and_no_other():
    names = ("lag", "peak_lag_hours", "duration_lags", "flag", "lagoon", "volume")
    assert lag_statistics(names) == ("lag", "peak_lag_hours", "duration_lags")
