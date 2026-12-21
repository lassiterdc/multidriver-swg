"""Tests of the event-definition reader the fit row, the checkpoint and the apply command share.

Each configuration is a real compute-system table set read through the reader, over the registries the run uses, so the
tests ask which selection methods a run may state and no stand-in decides it. A method whose threshold is a configured
level or an observed count reads no fit, so the reader accepts it; a method whose threshold is a fitted level needs the fit
to model the statistic at that duration, so the reader refuses a duration the run does not fit.
"""

from __future__ import annotations

import tomllib

import pytest

from multidriver_swg.combined_event_identification.configuration import ConfigurationError
from multidriver_swg.combined_event_identification.rain_selection import SINGLE_DURATION
from multidriver_swg.combined_event_identification.surge_selection import ANNUAL_RATE, PEAK_THRESHOLD
from multidriver_swg.event_frequency_assessment.checkpoint import read_event_definitions
from multidriver_swg.run_configuration.main_configuration import ComputeSystemTables
from tests.interactive_decision_support.test_apply import EVENT_DEFINITIONS
from tests.workflow.conftest import BASELINE_TABLES, baseline_compute_system_tables

SURGE_ANNUAL_RATE = EVENT_DEFINITIONS.replace('method = "peak_threshold"', 'method = "annual_rate"').replace(
    "[combined_event_identification.surge.methods.peak_threshold]\nthreshold = 3.5\n",
    "[combined_event_identification.surge.methods.annual_rate]\nevents_per_year = 2.0\n",
)
RAIN_TARGET_COUNT = EVENT_DEFINITIONS.replace("threshold = 25.0  # millimetres", "target_events_per_year = 3.0")


def _tables(event_definitions: str, *, fitted: bool = True) -> ComputeSystemTables:
    """The baseline compute-system tables over `event_definitions`, with the fit table dropped when `fitted` is false."""
    document = baseline_compute_system_tables()
    if not fitted:
        del document["event_frequency_assessment"]
    document.update(tomllib.loads(event_definitions))
    return ComputeSystemTables.from_document(document, "checkpoint event definitions test")


def test_a_configured_rain_threshold_and_a_surge_peak_threshold_are_read() -> None:
    """The methods a threshold-editing row selects declare `window_depth` and `peak`, which no fit models."""
    configuration = read_event_definitions(_tables(EVENT_DEFINITIONS))

    assert configuration is not None
    assert configuration.rain_method == SINGLE_DURATION
    assert configuration.surge_method == PEAK_THRESHOLD


@pytest.mark.parametrize("fitted", [True, False])
def test_the_threshold_methods_are_read_whether_or_not_the_run_fits_anything(fitted: bool) -> None:
    assert read_event_definitions(_tables(EVENT_DEFINITIONS, fitted=fitted)) is not None


def test_a_rain_target_count_and_a_surge_annual_rate_are_read() -> None:
    assert read_event_definitions(_tables(RAIN_TARGET_COUNT)) is not None

    configuration = read_event_definitions(_tables(SURGE_ANNUAL_RATE))
    assert configuration is not None
    assert configuration.surge_method == ANNUAL_RATE


def test_the_baseline_multi_duration_methods_over_the_fitted_durations_are_read() -> None:
    assert read_event_definitions(_tables(BASELINE_TABLES["combined_event_identification"])) is not None


def test_a_multi_duration_method_over_a_duration_the_fit_does_not_model_is_refused() -> None:
    """A fitted threshold at 6h needs a 6h fit, and the baseline run fits rain only at 24h."""
    unfitted = BASELINE_TABLES["combined_event_identification"].replace("24h", "6h")

    with pytest.raises(ConfigurationError, match=r"trailing_mean@6h.*rain fit does not model"):
        read_event_definitions(_tables(unfitted))


def test_a_multi_duration_method_is_refused_by_a_run_that_fits_nothing() -> None:
    with pytest.raises(ConfigurationError, match="does not model"):
        read_event_definitions(_tables(BASELINE_TABLES["combined_event_identification"], fitted=False))


def test_durations_listed_for_a_variable_the_fit_does_not_flag_a_member_are_not_modelled() -> None:
    """The fit row fits only flagged members, so an unflagged variable's listed durations model nothing."""
    document = baseline_compute_system_tables()
    document["event_frequency_assessment"]["members"] = {"rain": False, "surge": True}
    document.update(tomllib.loads(BASELINE_TABLES["combined_event_identification"]))
    tables = ComputeSystemTables.from_document(document, "checkpoint event definitions test")

    with pytest.raises(ConfigurationError, match=r"rain.*trailing_mean@24h"):
        read_event_definitions(tables)
