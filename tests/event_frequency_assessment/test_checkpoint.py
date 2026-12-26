"""Tests of the fit row's checkpoint reader: which fitted statistics a run's selection has not yet chosen a fit for.

Every fits artifact here is written through the artifact's own writer over fits of the fixture record, and every
selection is a real `SelectionArtifact`, so the reader is driven over the two forms it reads and no stand-in for either.
"""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pytest

from multidriver_swg.event_frequency_assessment.artifact import read, write
from multidriver_swg.event_frequency_assessment.checkpoint import fit_checkpoint_reader, lacking_selections
from multidriver_swg.event_frequency_assessment.fit import FittedStatistic, fit_statistic
from multidriver_swg.event_frequency_assessment.sample import peaks_over_threshold_sample
from multidriver_swg.run_configuration.main_configuration import ComputeSystemTables
from multidriver_swg.run_configuration.selection_artifact import SelectionArtifact
from multidriver_swg.workflow.pre_run import compute_targets
from multidriver_swg.workflow.ruling_stop import stop_targets
from multidriver_swg.workflow.run_start import RUN_START_FILE, RunStart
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
from tests.test_selection_artifact import _rulings_only_document, _stamp
from tests.workflow.conftest import baseline_compute_system_tables

ANNUAL, WINDOW_PEAKS = _fitted()
"""The fixture's two fits: trailing_mean@24h by annual maxima, and window_mean@24h by peaks over threshold."""

TRAILING_ENTRY = "trailing_mean.24h"
WINDOW_ENTRY = "window_mean.24h"


def _trailing_peaks() -> FittedStatistic:
    """The same statistic as `ANNUAL`, fitted by peaks over threshold, so the pair is a statistic fitted by both methods."""
    sample = peaks_over_threshold_sample(
        values={candidate.event: candidate.statistics[str(TRAILING)] for candidate in _rain().events},
        definition=RAIN_DEFINITION,
        duration="24h",
        record_years_frame=YEARS,
        threshold=2.5,
    )
    return fit_statistic(
        sample,
        record_id=RECORD,
        key=TRAILING,
        method="peaks_over_threshold",
        estimator="mle",
        interval_method=INTERVAL,
        replicates=3,
        min_valid_share=0.5,
        plotting_convention=CONVENTION,
        generator=np.random.default_rng(20261215),
    )


def _lacking(path: Path, selection: SelectionArtifact | None) -> tuple[str, ...]:
    """The entries `lacking_selections` reports when every fitted statistic is one a method reads."""
    return lacking_selections(path, selection, set(read(path).fits))


def _artifact(tmp_path: Path, *fits: FittedStatistic) -> Path:
    path = tmp_path / "exceedance_fits.json"
    write(path, record=RECORD, interval_method=INTERVAL, fits=fits)
    return path


def _selection(**frequency: dict[str, dict[str, str]]) -> SelectionArtifact:
    """A selection whose `frequency` table holds `frequency`, keyed by statistic and then duration."""
    document = _rulings_only_document(rule="modelled-selection:3", frequency=dict(frequency), stamp=_stamp())
    return SelectionArtifact(document)


def test_a_run_with_no_selection_lacks_every_fitted_statistic(tmp_path: Path) -> None:
    """With nothing chosen, each fitted statistic and duration is reported, so the run stops before the rows that read the fits."""
    path = _artifact(tmp_path, ANNUAL, WINDOW_PEAKS)
    assert _lacking(path, None) == (TRAILING_ENTRY, WINDOW_ENTRY)


def test_a_run_that_fitted_nothing_lacks_nothing_whatever_the_selection(tmp_path: Path) -> None:
    """A run prepared without the assessment table writes no fit, and nothing is owed a choice."""
    path = _artifact(tmp_path)
    assert _lacking(path, None) == ()
    assert _lacking(path, _selection(trailing_mean={"24h": {"family": "genextreme"}})) == ()


def test_a_family_chosen_for_a_statistic_fitted_by_one_method_settles_it(tmp_path: Path) -> None:
    """The family alone selects the fit of a statistic fitted by a single method, and a statistic with no choice stays lacking."""
    path = _artifact(tmp_path, ANNUAL, WINDOW_PEAKS)
    selection = _selection(trailing_mean={"24h": {"family": "genextreme"}})
    assert _lacking(path, selection) == (WINDOW_ENTRY,)
    both = _selection(trailing_mean={"24h": {"family": "genextreme"}}, window_mean={"24h": {"family": "genpareto"}})
    assert _lacking(path, both) == ()


def test_a_family_the_selected_fit_did_not_use_leaves_the_statistic_lacking(tmp_path: Path) -> None:
    """A choice of a family no fit used selects no fit, so it is not read as a decision."""
    path = _artifact(tmp_path, ANNUAL)
    assert _lacking(path, _selection(trailing_mean={"24h": {"family": "genpareto"}})) == (TRAILING_ENTRY,)


@pytest.mark.parametrize(
    ("choice", "lacking"),
    [
        pytest.param({"family": "genextreme"}, True, id="no-method"),
        pytest.param({"family": "genextreme", "method": "annual-maxima"}, False, id="annual-maxima"),
        pytest.param({"family": "genpareto", "method": "peaks-over-threshold"}, False, id="peaks-over-threshold"),
        pytest.param({"family": "genextreme", "method": "peaks-over-threshold"}, True, id="family-of-the-other-method"),
    ],
)
def test_a_statistic_fitted_by_both_methods_is_settled_only_by_naming_a_method_and_its_family(
    tmp_path: Path, choice: dict[str, str], lacking: bool
) -> None:
    """The method is named where both are fitted, and the family must be the named method's own."""
    path = _artifact(tmp_path, ANNUAL, _trailing_peaks())
    assert _lacking(path, _selection(trailing_mean={"24h": choice})) == ((TRAILING_ENTRY,) if lacking else ())


def test_a_method_the_statistic_was_not_fitted_by_leaves_it_lacking(tmp_path: Path) -> None:
    """Naming peaks over threshold for a statistic fitted only by annual maxima selects a fit that does not exist."""
    path = _artifact(tmp_path, ANNUAL)
    chosen = _selection(trailing_mean={"24h": {"family": "genpareto", "method": "peaks-over-threshold"}})
    assert _lacking(path, chosen) == (TRAILING_ENTRY,)


def test_a_fitted_statistic_no_configured_method_reads_is_never_lacking(tmp_path: Path) -> None:
    """Only the statistics the run's methods read are owed a choice; a fit outside that set stops nothing.

    Class: two fitted statistics and no selection, with the read set naming one, then none.
    Why: the checkpoint stops the run for a choice a later row reads, and a fit no method reads is no such choice.
    Kills: asking for every fitted statistic, or for none whatever the read set.
    Second implementation: filtering the artifact's keys by the read set before the loop; the same answers.
    """
    path = _artifact(tmp_path, ANNUAL, WINDOW_PEAKS)
    keys = sorted(read(path).fits, key=str)
    assert len(keys) == 2
    assert lacking_selections(path, None, {keys[0]}) == (TRAILING_ENTRY,)
    assert lacking_selections(path, None, {keys[1]}) == (WINDOW_ENTRY,)
    assert lacking_selections(path, None, set()) == ()


def _prepare(run_directory: Path, readiness: str) -> tuple[str, ...]:
    """Write the run-start record a preparation at `readiness` writes over the baseline tables; return its targets."""
    targets = compute_targets(readiness, False)
    RunStart(
        main_configuration=str(run_directory / "run.toml"),
        targets=targets,
        selection=None,
        judgement="present",
        compute_system_tables=ComputeSystemTables.from_document(baseline_compute_system_tables(), "test"),
    ).write(run_directory / RUN_START_FILE)
    return targets


def test_a_run_that_will_label_events_is_asked_for_every_fitted_statistic(tmp_path: Path) -> None:
    """A second preparation that adds labelling asks, over the same fit file, for the statistic no method reads."""
    fits = tmp_path / "event_frequency_fit" / "exceedance_fits.json"
    fits.parent.mkdir()
    write(fits, record=RECORD, interval_method=INTERVAL, fits=(ANNUAL, WINDOW_PEAKS))
    read_only = _selection(trailing_mean={"24h": {"family": "genextreme"}})

    _prepare(tmp_path, "marginals")
    assert fit_checkpoint_reader(fits, read_only) == ()

    targets = _prepare(tmp_path, "complete")
    assert fit_checkpoint_reader(fits, read_only) == (WINDOW_ENTRY,)
    kept = stop_targets(
        targets,
        lambda rule: fit_checkpoint_reader(fits, read_only) if rule.name == "event_frequency_fit" else (),
    )
    built = {target.split("/", 1)[0] for target in kept}
    assert not built & {"timeseries_synthesis", "event_frequency_labelling"}

    wrong = _selection(trailing_mean={"24h": {"family": "genextreme"}}, window_mean={"24h": {"family": "genextreme"}})
    assert fit_checkpoint_reader(fits, wrong) == (WINDOW_ENTRY,)
    right = _selection(trailing_mean={"24h": {"family": "genextreme"}}, window_mean={"24h": {"family": "genpareto"}})
    assert fit_checkpoint_reader(fits, right) == ()
