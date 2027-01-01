"""Tests of the fit input: what it reads from the published copula input and what it refuses before any library call.

The fixtures under `fixtures/` hold two classes. `rain` has three statistics and 14 events, 12 of them complete;
`surge` has two statistics and 10 events, 9 of them complete. Each test that needs a damaged file writes a changed copy
under the test's own folder and leaves the fixture as it is.
"""

from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import pytest
import pyvinecopulib as pv

from multidriver_swg.dependence_modelling.fit_input import ClassFitInput, FitInputError, read_fit_input
from multidriver_swg.run_configuration import DependenceSelection, FitIdentifier, FitSetting

FIXTURES = Path(__file__).parent / "fixtures"
SETTING = FitSetting("aic", "mle", "tau", False)


def _load(name):
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


def _entry(event_class, statistics, setting=SETTING):
    marginals = tuple(FitIdentifier(event_class, name, "gamma", ("identity",)) for name in statistics)
    return DependenceSelection(event_class, marginals, setting)


def _selection(vocabulary, **settings):
    return [_entry(name, statistics, settings.get(name, SETTING)) for name, statistics in vocabulary.items()]


def _files(tmp_path, copula=None, accepted=None):
    """Write the fixtures to `tmp_path`, with the copula input and the accepted marginals replaced when given."""
    copula_path, accepted_path = tmp_path / "copula_input.json", tmp_path / "accepted_marginals.json"
    copula_path.write_text(json.dumps(copula if copula is not None else _load("copula_input.json")), encoding="utf-8")
    accepted_path.write_text(
        json.dumps(accepted if accepted is not None else _load("accepted_marginals.json")), encoding="utf-8"
    )
    return accepted_path, copula_path


def _read(tmp_path, vocabulary=None, copula=None, accepted=None, **settings):
    vocabulary = vocabulary if vocabulary is not None else _load("modelled_statistics.json")
    accepted_path, copula_path = _files(tmp_path, copula, accepted)
    return read_fit_input(accepted_path, copula_path, vocabulary, _selection(vocabulary, **settings))


def test_each_class_is_read_with_its_table_events_route_marginals_and_setting(tmp_path):
    inputs = _read(tmp_path)
    assert list(inputs) == ["rain", "surge"]
    rain = inputs["rain"]
    assert isinstance(rain, ClassFitInput)
    assert rain.statistics == ("volume", "intensity", "duration")
    assert rain.table.shape == (12, 3) and rain.count == 12 and len(rain.events) == 12
    assert rain.route == "rank" and rain.fit_setting == SETTING
    assert rain.accepted == {name: f"rain.{name}.gamma.identity" for name in rain.statistics}
    assert inputs["surge"].table.shape == (9, 2)
    published = _load("copula_input.json")["classes"]["rain"]
    np.testing.assert_array_equal(rain.table, np.array(published["rows"]))
    assert rain.events == tuple(published["events"])


def test_the_table_is_read_only_so_a_fit_cannot_change_the_published_input(tmp_path):
    table = _read(tmp_path)["rain"].table
    assert not table.flags.writeable
    with pytest.raises(ValueError):
        table[0, 0] = 0.5


def test_the_columns_follow_the_modelled_statistics_whatever_order_the_file_writes_them(tmp_path):
    copula = _load("copula_input.json")
    rain = copula["classes"]["rain"]
    (tmp_path / "a").mkdir()
    straight = _read(tmp_path / "a", copula=copula)["rain"].table
    rain["columns"] = ["duration", "volume", "intensity"]
    rain["rows"] = [[row[2], row[0], row[1]] for row in rain["rows"]]
    (tmp_path / "b").mkdir()
    reordered = _read(tmp_path / "b", copula=copula)["rain"]
    assert reordered.statistics == ("volume", "intensity", "duration")
    np.testing.assert_array_equal(reordered.table, straight)


def test_a_new_statistic_in_the_modelled_statistics_needs_no_code_change(tmp_path):
    copula, accepted = _load("copula_input.json"), _load("accepted_marginals.json")
    vocabulary = _load("modelled_statistics.json")
    vocabulary["surge"] = [*vocabulary["surge"], "surge_duration"]
    copula["classes"]["surge"]["columns"].append("surge_duration")
    copula["classes"]["surge"]["rows"] = [[*row, 0.5] for row in copula["classes"]["surge"]["rows"]]
    accepted["classes"]["surge"]["accepted"]["surge_duration"] = {
        "fit_identifier": "surge.surge_duration.gamma.identity"
    }
    inputs = _read(tmp_path, vocabulary=vocabulary, copula=copula, accepted=accepted)
    assert inputs["surge"].statistics == ("surge_peak", "surge_volume", "surge_duration")
    assert inputs["surge"].table.shape == (9, 3)


def test_a_class_the_selection_does_not_name_is_left_unread(tmp_path):
    vocabulary = {"rain": _load("modelled_statistics.json")["rain"]}
    copula = _load("copula_input.json")
    copula["classes"]["surge"]["count"] = None  # would be refused if it were read
    inputs = _read(tmp_path, vocabulary=vocabulary, copula=copula)
    assert list(inputs) == ["rain"]


def test_a_table_that_states_no_count_is_refused(tmp_path):
    copula = _load("copula_input.json")
    del copula["classes"]["rain"]["count"]
    with pytest.raises(FitInputError, match=r"class 'rain': copula_input states no count"):
        _read(tmp_path, copula=copula)


@pytest.mark.parametrize("count", [0, -3, 12.0, "12", True])
def test_a_count_that_is_not_a_positive_whole_number_is_refused(tmp_path, count):
    copula = _load("copula_input.json")
    copula["classes"]["rain"]["count"] = count
    with pytest.raises(FitInputError, match="not a positive whole number"):
        _read(tmp_path, copula=copula)


def test_a_count_that_is_not_the_number_of_rows_is_refused_with_both_numbers(tmp_path):
    copula = _load("copula_input.json")
    copula["classes"]["surge"]["count"] = 10
    with pytest.raises(
        FitInputError, match=r"class 'surge': copula_input states the count 10 but holds 9 rows and 9 event"
    ):
        _read(tmp_path, copula=copula)


@pytest.mark.parametrize(
    "cell, reason",
    [(None, "is missing"), ("NaN", "not a number"), (float("nan"), "not finite"), (float("inf"), "not finite")],
)
def test_a_missing_or_non_finite_cell_is_refused_naming_its_row_event_and_statistic(tmp_path, cell, reason):
    copula = _load("copula_input.json")
    copula["classes"]["rain"]["rows"][2][1] = cell
    event = copula["classes"]["rain"]["events"][2]
    with pytest.raises(
        FitInputError, match=rf"class 'rain', row 2 \(event '{event}'\), statistic 'intensity': .*{reason}"
    ):
        _read(tmp_path, copula=copula)


def test_a_cell_that_is_a_truth_value_is_not_read_as_a_number(tmp_path):
    copula = _load("copula_input.json")
    copula["classes"]["surge"]["rows"][0][0] = True
    with pytest.raises(FitInputError, match=r"row 0 .*statistic 'surge_peak': the cell is True"):
        _read(tmp_path, copula=copula)


def test_a_bad_cell_is_refused_before_the_vine_library_is_touched(tmp_path, monkeypatch):
    def refuse(*args, **kwargs):
        raise AssertionError("the vine library was called")

    for name in ("Vinecop", "FitControlsVinecop", "Bicop"):
        monkeypatch.setattr(pv, name, refuse)
    copula = _load("copula_input.json")
    copula["classes"]["rain"]["rows"][11][2] = None
    with pytest.raises(FitInputError, match=r"statistic .duration.: the cell is missing"):
        _read(tmp_path, copula=copula)


def test_a_column_the_modelled_statistics_do_not_hold_is_refused_as_dangling(tmp_path):
    copula = _load("copula_input.json")
    copula["classes"]["rain"]["columns"][2] = "wave_period"
    with pytest.raises(FitInputError) as refusal:
        _read(tmp_path, copula=copula)
    assert "the columns of copula_input" in str(refusal.value)
    assert "'wave_period'" in str(refusal.value) and "lacks 'duration'" in str(refusal.value)


def test_a_modelled_statistic_with_no_accepted_marginal_is_refused_as_dangling(tmp_path):
    accepted = _load("accepted_marginals.json")
    del accepted["classes"]["rain"]["accepted"]["intensity"]
    with pytest.raises(FitInputError, match=r"class 'rain': accepted_marginals .* lacks 'intensity'"):
        _read(tmp_path, accepted=accepted)


def test_an_accepted_marginal_that_names_no_fit_is_refused(tmp_path):
    accepted = _load("accepted_marginals.json")
    accepted["classes"]["surge"]["accepted"]["surge_peak"] = {}
    with pytest.raises(FitInputError, match="accepted fit of 'surge_peak' names no 'fit_identifier'"):
        _read(tmp_path, accepted=accepted)


def test_a_selection_whose_marginals_are_not_the_modelled_statistics_is_refused_as_dangling(tmp_path):
    vocabulary = _load("modelled_statistics.json")
    accepted_path, copula_path = _files(tmp_path)
    selection = [_entry("rain", ["volume", "intensity", "wave_period"])]
    with pytest.raises(FitInputError, match=r"the selection's marginals .* 'wave_period' .* lacks 'duration'"):
        read_fit_input(accepted_path, copula_path, vocabulary, selection)


def test_a_class_a_file_does_not_hold_or_the_statistics_do_not_hold_is_refused(tmp_path):
    copula = _load("copula_input.json")
    del copula["classes"]["surge"]
    with pytest.raises(FitInputError, match="copula_input holds no entry for the class 'surge'"):
        _read(tmp_path, copula=copula)
    (tmp_path / "x").mkdir()
    accepted_path, copula_path = _files(tmp_path / "x")
    with pytest.raises(FitInputError, match="class 'combined', which the modelled statistics do not hold"):
        read_fit_input(accepted_path, copula_path, _load("modelled_statistics.json"), [_entry("combined", ["a", "b"])])


def test_the_selection_names_a_class_once(tmp_path):
    vocabulary = {"rain": _load("modelled_statistics.json")["rain"]}
    accepted_path, copula_path = _files(tmp_path)
    selection = [_entry("rain", vocabulary["rain"]), _entry("rain", vocabulary["rain"])]
    with pytest.raises(FitInputError, match="more than once"):
        read_fit_input(accepted_path, copula_path, vocabulary, selection)


def test_a_conditioning_statistic_the_class_does_not_hold_is_an_inadmissible_setting(tmp_path):
    setting = FitSetting("aic", "mle", "tau", False, conditioning_set=("wave_period",))
    with pytest.raises(
        FitInputError, match=r"class 'rain': the fit setting conditions on 'wave_period', which is not among"
    ):
        _read(tmp_path, rain=setting)


def test_a_setting_that_conditions_on_every_statistic_is_inadmissible(tmp_path):
    setting = FitSetting("aic", "mle", "tau", False, conditioning_set=("surge_peak", "surge_volume"))
    with pytest.raises(FitInputError, match="conditions on all 2 statistics, which leaves none to draw"):
        _read(tmp_path, surge=setting)


def test_an_admissible_conditioning_set_is_carried_with_the_class(tmp_path):
    setting = FitSetting("bic", "itau", "hoeffd", False, conditioning_set=("volume",))
    assert _read(tmp_path, rain=setting)["rain"].fit_setting == setting


def test_a_route_the_producer_does_not_name_is_refused(tmp_path):
    copula = _load("copula_input.json")
    copula["classes"]["rain"]["route"] = "clipped"
    with pytest.raises(FitInputError, match=r"states the route 'clipped'; it is one of 'fitted-marginal', 'rank'"):
        _read(tmp_path, copula=copula)


def test_a_file_that_is_not_a_classes_table_is_refused_naming_the_file(tmp_path):
    accepted_path, copula_path = _files(tmp_path)
    copula_path.write_text("[]", encoding="utf-8")
    with pytest.raises(FitInputError, match="copula_input .* holds no 'classes' table"):
        read_fit_input(accepted_path, copula_path, _load("modelled_statistics.json"), [])
    copula_path.write_text("{not json", encoding="utf-8")
    with pytest.raises(FitInputError, match="cannot be read as JSON"):
        read_fit_input(accepted_path, copula_path, _load("modelled_statistics.json"), [])
