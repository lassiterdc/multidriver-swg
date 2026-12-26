"""Reviewer test of the one name of a frequency choice, `frequency.{statistic}.{duration}`, across its four parties.

The page's apply command, the fit checkpoint, labelling and event identification each read or write a choice. A fit
artifact written by the artifact's own writer is the evidence all of them share, so a party that spells the address or
the method differently from the others fails here.
"""

from __future__ import annotations

import dataclasses
import tomllib
from collections.abc import Mapping
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from multidriver_swg import dispatch
from multidriver_swg.combined_event_identification import rules
from multidriver_swg.combined_event_identification.statistics import StatisticKey
from multidriver_swg.event_frequency_assessment.artifact import ExceedanceFits, read, write
from multidriver_swg.event_frequency_assessment.checkpoint import fit_checkpoint_reader
from multidriver_swg.event_frequency_assessment.fit import FittedStatistic, fit_statistic
from multidriver_swg.event_frequency_assessment.labelling import (
    LabelError,
    fitted_variables,
    selected_fits,
    univariate_labels,
)
from multidriver_swg.event_frequency_assessment.sample import annual_maxima_sample, peaks_over_threshold_sample
from multidriver_swg.interactive_decision_support.apply import apply_fragment
from multidriver_swg.run_configuration import load_selection
from multidriver_swg.run_configuration.main_configuration import ComputeSystemTables
from multidriver_swg.run_configuration.selection_artifact import SelectionArtifact
from multidriver_swg.workflow.cli import EXIT_COMPLETED
from multidriver_swg.workflow.pre_run import compute_targets
from multidriver_swg.workflow.run_start import RUN_START_FILE, RunStart
from tests.combined_event_identification import test_rules as identification_fixture
from tests.event_frequency_assessment.fixtures.fits import generated_event, observed_event
from tests.event_frequency_assessment.test_artifact import (
    CONVENTION,
    INTERVAL,
    RAIN_DEFINITION,
    RECORD,
    TRAILING,
    YEARS,
    _fitted,
    _rain,
)
from tests.interactive_decision_support.test_apply import make_run
from tests.test_selection_artifact import _rulings_only_document, _stamp
from tests.workflow.conftest import baseline_compute_system_tables

RAIN_KEY = StatisticKey("trailing_mean", "24h")
SURGE_KEY = StatisticKey("trailing_mean", "12h")
SELECTION_ID = "a" * 64
FIT_PATH = Path("event_frequency_fit") / "exceedance_fits.json"


def _fit(key: StatisticKey, duration: str, method: str, seed: int) -> FittedStatistic:
    """A fit of `key` by `method` over the fixture's rain candidates; the values stand for either variable."""
    candidates = _rain()
    common = {
        "values": {candidate.event: candidate.statistics[str(TRAILING)] for candidate in candidates.events},
        "definition": RAIN_DEFINITION,
        "duration": duration,
        "record_years_frame": YEARS,
    }
    options: dict[str, object] = {}
    if method == "annual_maxima":
        sample = annual_maxima_sample(floor=candidates.floor, **common)
        options["year_rule"] = "censored"
    else:
        sample = peaks_over_threshold_sample(threshold=2.5, **common)
    return fit_statistic(
        sample,
        record_id=RECORD,
        key=key,
        method=method,
        estimator="mle",
        interval_method=INTERVAL,
        replicates=3,
        min_valid_share=0.5,
        plotting_convention=CONVENTION,
        generator=np.random.default_rng(seed),
        **options,
    )


def _artifact(run_directory: Path, *fits: FittedStatistic) -> Path:
    path = run_directory / FIT_PATH
    path.parent.mkdir(parents=True, exist_ok=True)
    write(path, record=RECORD, interval_method=INTERVAL, fits=fits)
    return path


def _table(members: Mapping[str, bool], methods: Mapping[str, Mapping[str, list[str]]]) -> object:
    """The run's `[event_frequency_assessment]` table as the loader reads it, with these members and methods."""
    document = baseline_compute_system_tables()
    levels = {variable: dict.fromkeys(durations, 2.5) for variable, durations in methods.items()}
    document["event_frequency_assessment"] |= {
        "members": dict(members),
        "methods": dict(methods),
        "pot_thresholds": levels,
    }
    return ComputeSystemTables.from_document(document, "test").event_frequency_assessment


def _checkpoint(run_directory: Path, fits: Path, selection: SelectionArtifact) -> tuple[str, ...]:
    """The fit checkpoint's answer over `fits` for a run that will label events."""
    RunStart(
        main_configuration=str(run_directory / "run.toml"),
        targets=compute_targets("complete", False),
        selection=None,
        judgement="present",
        compute_system_tables=ComputeSystemTables.from_document(baseline_compute_system_tables(), "test"),
    ).write(run_directory / RUN_START_FILE)
    return fit_checkpoint_reader(fits, selection)


def _selection(**frequency: dict[str, dict[str, str]]) -> SelectionArtifact:
    document = _rulings_only_document(rule="modelled-selection:3", frequency=dict(frequency), stamp=_stamp())
    return SelectionArtifact(document)


def _identification_tables(monkeypatch: pytest.MonkeyPatch) -> None:
    """Point event identification's return-period method at rain's 24h and surge's 12h fits.

    The floor is low enough to sit under every level of the fixture's fits.
    """
    for tables, duration in (
        (identification_fixture.RAIN_TABLES, "24h"),
        (identification_fixture.SURGE_TABLES, "12h"),
    ):
        table = identification_fixture._multi_table((duration,), 0.01)
        monkeypatch.setitem(tables, identification_fixture.MULTI, table)


def _identify(
    fits: ExceedanceFits,
    selection: SelectionArtifact,
    surge_method: str,
    selected: Mapping[str, object] | None = None,
) -> object:
    """The event set event identification composes over the fixture's observed record, `fits` and `selection`."""
    return rules.compose_event_set(
        identification_fixture._observed_record(selected),
        fits.record,
        identification_fixture._configuration(identification_fixture.MULTI, surge_method),
        dispatch.SideSelection(),
        fits,
        selection,
    )


def test_a_choice_the_apply_command_writes_is_read_by_the_checkpoint_labelling_and_identification(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Both statistics are fitted by both methods, and rain and surge choose different ones, so each reader must follow."""
    run = make_run(tmp_path)
    fitted = (
        _fit(RAIN_KEY, "24h", "annual_maxima", 1),
        _fit(RAIN_KEY, "24h", "peaks_over_threshold", 2),
        _fit(SURGE_KEY, "12h", "annual_maxima", 3),
        _fit(SURGE_KEY, "12h", "peaks_over_threshold", 4),
    )
    path = _artifact(run.directory, *fitted)
    records = {"exceedance_fits.json": FIT_PATH.as_posix()}
    chosen = {RAIN_KEY: ("annual_maxima", "genextreme"), SURGE_KEY: ("peaks_over_threshold", "genpareto")}
    for key, (method, family) in chosen.items():
        choice = {"statistic": key.name, "duration": str(key).partition("@")[2]}
        fragment = run.fragment("frequency", records, choice, [f"{method}:{family}"])
        assert apply_fragment(fragment, run.directory) == EXIT_COMPLETED

    written = tomllib.loads(run.selection.read_text(encoding="utf-8"))["frequency"]
    assert written == {
        "trailing_mean": {
            "24h": {"family": "genextreme", "method": "annual-maxima"},
            "12h": {"family": "genpareto", "method": "peaks-over-threshold"},
        }
    }
    selection = load_selection(run.selection)
    fits = read(path).fits

    # A directory of its own, so the run-start record the apply command read is not overwritten.
    prepared = tmp_path / "prepared"
    assert _checkpoint(prepared, _artifact(prepared, *fitted), selection) == ()

    both = ["annual_maxima", "peaks_over_threshold"]
    table = _table({"rain": True, "surge": True}, {"rain": {"24h": both}, "surge": {"12h": both}})
    observed = observed_event("evt", {"rain_trailing_mean@24h": 12.0, "surge_trailing_mean@12h": 12.0})
    rows = univariate_labels(
        fits, selection, SELECTION_ID, observed=(observed,), variables=fitted_variables(table)
    ).rows
    assert {(row.statistic, row.duration, row.method, row.fit_id) for row in rows.itertuples()} == {
        ("rain_trailing_mean", "24h", "annual_maxima", fits[RAIN_KEY]["annual_maxima"].identifier),
        ("surge_trailing_mean", "12h", "peaks_over_threshold", fits[SURGE_KEY]["peaks_over_threshold"].identifier),
    }

    _identification_tables(monkeypatch)
    event_set = _identify(read(path), selection, identification_fixture.MULTI)
    assert set(event_set.fits) == {fits[key][method].identifier for key, (method, _) in chosen.items()}


def test_a_choice_under_the_variable_prefixed_name_is_no_choice(tmp_path: Path) -> None:
    path = _artifact(tmp_path, _fitted()[0])
    old = _selection(rain_trailing_mean={"24h": {"family": "genextreme", "method": "annual-maxima"}})

    assert _checkpoint(tmp_path, path, old) == ("trailing_mean.24h",)
    with pytest.raises(LabelError, match=r"frequency\.trailing_mean\.24h"):
        selected_fits(read(path).fits, old, {RAIN_KEY: "rain"})


def test_a_choice_for_a_statistic_the_run_does_not_fit_changes_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = _artifact(tmp_path, _fitted()[0])
    artifact = read(path)
    fits = artifact.fits
    _identification_tables(monkeypatch)
    surge = identification_fixture.PEAK_THRESHOLD
    per_source = rules.compose_per_source_event_sets(
        identification_fixture._pre_selection(),
        identification_fixture._configuration(identification_fixture.MULTI, surge),
        dispatch.SideSelection(),
    )
    payload = {"surge": identification_fixture._payload(per_source.surge["gauge"])}
    held = {"24h": {"family": "genextreme", "method": "annual-maxima"}}
    extra = {"family": "genpareto", "method": "peaks-over-threshold"}
    plain = _selection(trailing_mean=held)
    padded = _selection(trailing_mean={**held, "48h": extra}, rain_trailing_mean={"48h": extra})
    observed = observed_event("evt", {"rain_trailing_mean@24h": 12.0})

    answers = [
        (
            _checkpoint(tmp_path, path, selection),
            univariate_labels(fits, selection, SELECTION_ID, observed=(observed,), variables={RAIN_KEY: "rain"}),
            _identify(artifact, selection, surge, payload),
        )
        for selection in (plain, padded)
    ]

    (checkpoint, labels, events), (padded_checkpoint, padded_labels, padded_events) = answers
    assert checkpoint == padded_checkpoint == ()
    assert events == padded_events
    assert events.fits == (fits[RAIN_KEY]["annual_maxima"].identifier,)
    assert len(labels.rows) == 1
    pd.testing.assert_frame_equal(labels.rows, padded_labels.rows)
    assert labels.unlabelled == padded_labels.unlabelled == ()


def test_a_member_flagged_false_takes_no_statistic_from_the_flagged_one(tmp_path: Path) -> None:
    """Surge lists a 24h method and is not fitted, so the 24h fit is rain's and is measured on the rain series."""
    record = read(_artifact(tmp_path, _fitted()[0])).fits[RAIN_KEY]["annual_maxima"]
    methods = {"24h": ["annual_maxima"]}
    table = _table({"rain": True, "surge": False}, {"rain": methods, "surge": methods})
    rain_level, surge_level = 5.0, 12.0
    assert record.fit.annual_period(rain_level) != record.fit.annual_period(surge_level)
    event = generated_event("rain_0_1", [rain_level] * 30)
    rain = event.series["rainfall"]
    surge = pd.Series(surge_level, index=rain.index, name="boundary")
    event = dataclasses.replace(event, series={"rainfall": rain, "boundary": surge})

    rows = univariate_labels(
        {RAIN_KEY: {"annual_maxima": record}},
        _selection(trailing_mean={"24h": {"family": "genextreme"}}),
        SELECTION_ID,
        generated=(event,),
        n_synthetic_years=1000,
        variables=fitted_variables(table),
    ).rows

    assert list(rows["statistic"]) == ["rain_trailing_mean"]
    assert rows["return_period"].iloc[0] == pytest.approx(record.fit.annual_period(rain_level))
