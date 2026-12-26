"""Tests of the exceedance-fits artifact and of the assembled candidates its samples are built from."""

from __future__ import annotations

import datetime
import hashlib
import json
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from multidriver_swg.combined_event_identification.configuration import (
    RAIN,
    SURGE,
    LongEventTreatment,
    MissingStepTreatment,
    VariableDefinition,
)
from multidriver_swg.combined_event_identification.independence import Event
from multidriver_swg.combined_event_identification.statistics import StatisticKey
from multidriver_swg.event_frequency_assessment.artifact import (
    ASSEMBLED_CANDIDATES,
    COVERED_DAY_CALENDAR,
    RETURN_PERIODS,
    ArtifactError,
    AssembledCandidates,
    assembled_candidates,
    covered_day_calendar,
    read,
    record_id,
    write,
)
from multidriver_swg.event_frequency_assessment.fit import (
    AnnualMaximaFit,
    FitError,
    FitReplicate,
    FittedStatistic,
    PeaksOverThresholdFit,
    fit_identifier,
    fit_statistic,
)
from multidriver_swg.event_frequency_assessment.sample import (
    AnnualMaximaSample,
    PeaksOverThresholdSample,
    annual_maxima_sample,
    peaks_over_threshold_sample,
)

FIXTURE = Path(__file__).parent / "fixtures" / "observed_record_candidates.json"
RECORD = "observed-record-1997-2004"
INTERVAL = "record_year_bootstrap"

TRAILING = StatisticKey("trailing_mean", "24h")
WINDOW = StatisticKey("window_mean", "24h")
CONVENTION = (0.44, 0.44)

# The fixture's eight record years, so a candidate either side of a boundary lands in its own year.
YEARS = pd.DataFrame(
    {
        "first_day": [pd.Timestamp(year, 1, 1) for year in range(1997, 2005)],
        "last_day": [pd.Timestamp(year, 12, 31) for year in range(1997, 2005)],
    }
)

RAIN_DEFINITION = VariableDefinition(
    variable=RAIN,
    separation=pd.Timedelta("24h"),
    inactive_level=0.0,
    long_event=LongEventTreatment.NONE,
    long_event_length=None,
    missing_step=MissingStepTreatment.INACTIVE,
)


def _rain() -> AssembledCandidates:
    """The fixture's rain candidates, read through the artifact's own contract."""
    return assembled_candidates(FIXTURE, variables=[RAIN])[RAIN]


def _fitted(record_id: str = RECORD) -> tuple[FittedStatistic, ...]:
    """The two fits the fixture's record states, one by each method, each drawn from its own fixed seed."""
    candidates = _rain()
    annual = annual_maxima_sample(
        values={candidate.event: candidate.statistics[str(TRAILING)] for candidate in candidates.events},
        definition=RAIN_DEFINITION,
        duration="24h",
        record_years_frame=YEARS,
        floor=candidates.floor,
    )
    peaks = peaks_over_threshold_sample(
        values={candidate.event: candidate.statistics[str(WINDOW)] for candidate in candidates.events},
        definition=RAIN_DEFINITION,
        duration="24h",
        record_years_frame=YEARS,
        threshold=2.5,
    )
    return (
        fit_statistic(
            annual,
            record_id=record_id,
            key=TRAILING,
            method="annual_maxima",
            year_rule="censored",
            estimator="mle",
            interval_method=INTERVAL,
            replicates=3,
            min_valid_share=0.5,
            plotting_convention=CONVENTION,
            generator=np.random.default_rng(20261213),
        ),
        fit_statistic(
            peaks,
            record_id=record_id,
            key=WINDOW,
            method="peaks_over_threshold",
            estimator="mle",
            interval_method=INTERVAL,
            replicates=3,
            min_valid_share=0.5,
            plotting_convention=CONVENTION,
            generator=np.random.default_rng(20261214),
        ),
    )


def test_the_candidates_carry_their_span_their_vector_and_the_methods_floor() -> None:
    """The record's candidate field arrives as the events, spans and values a sample is built from (DR-1)."""
    groups = assembled_candidates(FIXTURE)
    assert tuple(groups) == (RAIN, SURGE)
    rain = groups[RAIN]
    assert rain.floor == 12.7
    assert len(rain.events) == 8
    first = rain.events[0]
    assert first.event_id == "rain-1997-03-02T00"
    assert first.event == Event(pd.Timestamp("1997-03-02T00:00"), pd.Timestamp("1997-03-02T12:00"))
    assert first.statistics[str(TRAILING)] == 2.1
    assert first.statistics[str(WINDOW)] == 2.6
    assert groups[SURGE].floor is None


def test_a_record_stating_no_candidate_field_is_refused_naming_the_field(tmp_path: Path) -> None:
    """A record that carries no such field is refused, rather than read as a record with no candidates."""
    record = tmp_path / "observed_record.json"
    record.write_text(json.dumps({"schema": {"name": "observed-record", "version": 1}}), encoding="utf-8")
    with pytest.raises(ArtifactError, match=ASSEMBLED_CANDIDATES):
        assembled_candidates(record)


def test_a_field_stating_no_requested_variable_is_refused_naming_it(tmp_path: Path) -> None:
    """A variable the caller fits and the field does not state is refused, not read as a variable with no event."""
    document = json.loads(FIXTURE.read_text(encoding="utf-8"))
    document[ASSEMBLED_CANDIDATES].pop(SURGE)
    record = tmp_path / "observed_record.json"
    record.write_text(json.dumps(document), encoding="utf-8")
    with pytest.raises(ArtifactError, match=SURGE):
        assembled_candidates(record)
    assert tuple(assembled_candidates(record, variables=[RAIN])) == (RAIN,)


def test_the_record_id_is_the_sha256_of_the_files_bytes_and_moves_with_any_byte(tmp_path: Path) -> None:
    """The id names the exact bytes read, so one moved candidate is another record (G9)."""
    record = tmp_path / "observed_record.json"
    record.write_bytes(FIXTURE.read_bytes())
    assert record_id(record) == hashlib.sha256(FIXTURE.read_bytes()).hexdigest()
    record.write_bytes(FIXTURE.read_bytes().replace(b"1997-03-02T00:00:00", b"1997-03-03T00:00:00", 1))
    assert record_id(record) != hashlib.sha256(FIXTURE.read_bytes()).hexdigest()


def test_the_calendar_reads_every_covered_day_once_in_date_order() -> None:
    """The fixture states every day of its record years, and the reader returns them as dates in order."""
    days = covered_day_calendar(FIXTURE)
    assert days and list(days) == sorted(set(days))
    assert len(days) == (days[-1] - days[0]).days + 1
    assert (days[0], days[-1]) == (datetime.date(1997, 1, 1), datetime.date(2004, 12, 31))


@pytest.mark.parametrize(
    "field",
    [
        pytest.param(None, id="absent"),
        pytest.param("1997-01-01", id="text"),
        pytest.param([], id="empty"),
        pytest.param(["1997-01-01", 5], id="not-text"),
        pytest.param(["1997-1-1"], id="not-iso"),
        pytest.param(["1997-01-01", "1997-01-01"], id="repeated"),
    ],
)
def test_a_record_whose_calendar_is_absent_or_malformed_is_refused_naming_the_field(
    tmp_path: Path, field: object
) -> None:
    """Record years are counted over the days the record states it covers, so no other calendar is read."""
    document = json.loads(FIXTURE.read_text(encoding="utf-8"))
    document.pop(COVERED_DAY_CALENDAR)
    if field is not None:
        document[COVERED_DAY_CALENDAR] = field
    record = tmp_path / "observed_record.json"
    record.write_text(json.dumps(document), encoding="utf-8")
    with pytest.raises(ArtifactError, match=COVERED_DAY_CALENDAR):
        covered_day_calendar(record)


def test_the_artifact_round_trips_every_law_its_counts_and_its_identifiers(tmp_path: Path) -> None:
    """A written fit reads back with the same law, the same replicate counts and the same levels."""
    fits = _fitted()
    path = tmp_path / "exceedance_fits.json"
    write(path, record=RECORD, interval_method=INTERVAL, fits=fits)
    loaded = read(path)
    assert loaded.record == RECORD
    assert sorted(str(key) for key in loaded.fits) == sorted(str(fitted.key) for fitted in fits)
    for fitted in fits:
        stored = loaded.fits[fitted.key][fitted.method]
        assert stored.identifier == fitted.identifier
        assert stored.fit == fitted.fit
        assert stored.min_valid_share == fitted.min_valid_share
        assert stored.level(10.0) == fitted.level(10.0)
        assert len(stored.replicates) == len(fitted.replicates)
        for original, restored in zip(fitted.replicates, stored.replicates, strict=True):
            assert restored.valid == original.valid
            assert restored.years == original.years
            if not original.valid:
                assert restored.reason == original.reason
            else:
                assert restored.fit == original.fit
                assert restored.level(10.0) == original.level(10.0)
            if fitted.method == "peaks_over_threshold":
                assert restored.exceedances == original.count
        assert stored.fitted_sample == fitted.observations
        assert dict(stored.measures) == dict(fitted.measures)
        assert dict(stored.return_levels) == {
            period: fitted.fit.annual_level(period) for period in RETURN_PERIODS if period in stored.return_levels
        }
        assert stored.return_levels


def test_the_artifact_is_the_same_bytes_whatever_order_the_fits_arrive_in(tmp_path: Path) -> None:
    """The writer orders the entries, so two artifacts of the same content are the same text."""
    fits = _fitted()
    forwards = tmp_path / "forwards.json"
    backwards = tmp_path / "backwards.json"
    write(forwards, record=RECORD, interval_method=INTERVAL, fits=fits)
    write(backwards, record=RECORD, interval_method=INTERVAL, fits=tuple(reversed(fits)))
    assert forwards.read_text(encoding="utf-8") == backwards.read_text(encoding="utf-8")


def test_the_same_record_under_the_same_choices_yields_the_same_identifiers() -> None:
    """The identifier is the record's and the choices', so a refit names the same fit and another record another."""
    first = _fitted()
    second = _fitted()
    assert [fitted.identifier for fitted in first] == [fitted.identifier for fitted in second]
    elsewhere = _fitted(record_id="observed-record-1950-1960")
    assert [fitted.identifier for fitted in elsewhere] != [fitted.identifier for fitted in first]


def test_an_entry_whose_identifier_its_settings_do_not_reproduce_is_refused(tmp_path: Path) -> None:
    """A stored identifier is recomputed on read, so a hand-edited digest is refused by name."""
    path = tmp_path / "exceedance_fits.json"
    write(path, record=RECORD, interval_method=INTERVAL, fits=_fitted())
    document = json.loads(path.read_text(encoding="utf-8"))
    document["fits"][0]["identifier"] = "0" * 64
    path.write_text(json.dumps(document, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    with pytest.raises(ArtifactError, match="identifier"):
        read(path)


def test_a_period_the_law_refuses_is_absent_and_an_infinite_measure_reads_as_none(tmp_path: Path) -> None:
    """A rate of 0.25 a year reaches no two-year level, and a measure that is not finite stays readable."""
    point = PeaksOverThresholdFit(family="genpareto", parameters=(0.1, 0.0, 2.0), threshold=5.0, years=4, exceedances=1)
    fitted = FittedStatistic(
        key=WINDOW,
        method="peaks_over_threshold",
        fit=point,
        replicates=(),
        observations=(1.5,),
        measures={"aic": float("inf"), "quantile_rmse": 0.5},
        identifier=fit_identifier(
            record_id=RECORD,
            key=WINDOW,
            method="peaks_over_threshold",
            family="genpareto",
            year_rule=None,
            estimator="mle",
            interval_method=INTERVAL,
        ),
        estimator="mle",
        family="genpareto",
        min_valid_share=0.5,
    )
    path = tmp_path / "exceedance_fits.json"
    write(path, record=RECORD, interval_method=INTERVAL, fits=(fitted,))
    stored = read(path).fits[WINDOW]["peaks_over_threshold"]
    assert tuple(stored.return_levels) == (5, 10, 25, 50, 100, 200, 500)
    assert stored.return_levels[5] == point.annual_level(5)
    assert dict(stored.measures) == {"aic": None, "quantile_rmse": 0.5}


def test_a_version_one_file_is_refused_naming_its_version(tmp_path: Path) -> None:
    """A file of the earlier schema states no sample, measure or level, and is refused rather than read without them."""
    path = tmp_path / "exceedance_fits.json"
    write(path, record=RECORD, interval_method=INTERVAL, fits=())
    document = json.loads(path.read_text(encoding="utf-8"))
    document["schema"]["version"] = 1
    path.write_text(json.dumps(document), encoding="utf-8")
    with pytest.raises(ArtifactError, match="schema version 1"):
        read(path)


def test_a_replicate_keeps_its_own_count_and_the_reason_it_holds_no_fit(tmp_path: Path) -> None:
    """A replicate's own counts, and a replicate holding no law, survive the write and the read (DR-6).

    The point fit holds three exceedances where its replicates hold one, three and none, and one annual-maxima
    replicate holds no value at all, so a reader that took a rate from the point fit, dropped an invalid replicate or
    lost its reason is refused here rather than by an interval that silently divides the wrong count.
    """
    threshold = 5.0
    parameters = (0.1, 0.0, 2.0)
    point = PeaksOverThresholdFit(
        family="genpareto", parameters=parameters, threshold=threshold, years=4, exceedances=3
    )
    draws = (
        FitReplicate(
            sample=PeaksOverThresholdSample(years=4, threshold=threshold, by_year=((6.0,), (), (), ())),
            fit=PeaksOverThresholdFit(
                family="genpareto", parameters=parameters, threshold=threshold, years=4, exceedances=1
            ),
        ),
        FitReplicate(
            sample=PeaksOverThresholdSample(years=4, threshold=threshold, by_year=((), (7.5,), (9.0, 6.5), ())),
            fit=PeaksOverThresholdFit(
                family="genpareto", parameters=parameters, threshold=threshold, years=4, exceedances=3
            ),
        ),
        FitReplicate(
            sample=PeaksOverThresholdSample(years=4, threshold=threshold, by_year=((), (), (), ())),
            fit=None,
            reason="the replicate's sample holds no exceedance above its threshold",
        ),
    )
    peaks = FittedStatistic(
        key=WINDOW,
        method="peaks_over_threshold",
        fit=point,
        replicates=draws,
        observations=(1.0, 2.5, 4.0),
        measures={},
        identifier=fit_identifier(
            record_id=RECORD,
            key=WINDOW,
            method="peaks_over_threshold",
            family="genpareto",
            year_rule=None,
            estimator="mle",
            interval_method=INTERVAL,
        ),
        estimator="mle",
        family="genpareto",
        min_valid_share=0.25,
    )
    annual_draws = (
        FitReplicate(
            sample=AnnualMaximaSample(years=4, maxima=(2.0, 3.0, None, 4.0), c0=0.5),
            fit=AnnualMaximaFit(
                family="genextreme", parameters=(0.1, 0.0, 1.0), c0=0.5, p0=0.25, year_rule="censored", years=4
            ),
        ),
        FitReplicate(
            sample=AnnualMaximaSample(years=4, maxima=(None, None, None, None), c0=0.5),
            fit=None,
            reason="the replicate's sample holds no value above its censoring level",
        ),
    )
    trailing = FittedStatistic(
        key=TRAILING,
        method="annual_maxima",
        fit=AnnualMaximaFit(
            family="genextreme", parameters=(0.1, 0.0, 1.0), c0=0.5, p0=0.0, year_rule="censored", years=4
        ),
        replicates=annual_draws,
        observations=(2.0, 3.0, 4.0),
        measures={},
        identifier=fit_identifier(
            record_id=RECORD,
            key=TRAILING,
            method="annual_maxima",
            family="genextreme",
            year_rule="censored",
            estimator="mle",
            interval_method=INTERVAL,
        ),
        estimator="mle",
        family="genextreme",
        min_valid_share=0.5,
    )

    path = tmp_path / "exceedance_fits.json"
    write(path, record=RECORD, interval_method=INTERVAL, fits=(peaks, trailing))
    loaded = read(path)

    stored = loaded.fits[WINDOW]["peaks_over_threshold"]
    assert stored.identifier == peaks.identifier
    assert [replicate.exceedances for replicate in stored.replicates] == [1, 3, 0]
    assert [replicate.years for replicate in stored.replicates] == [4, 4, 4]
    assert [replicate.valid for replicate in stored.replicates] == [True, True, False]
    for original, restored in zip(draws, stored.replicates, strict=True):
        assert restored.valid == original.valid
        if original.valid:
            assert restored.fit == original.fit
            assert restored.level(4.0) == original.level(4.0)
    assert stored.replicates[2].fit is None
    assert stored.replicates[2].reason == "the replicate's sample holds no exceedance above its threshold"
    with pytest.raises(FitError):
        stored.replicates[2].level(4.0)
    point_rate = stored.fit
    assert isinstance(point_rate, PeaksOverThresholdFit)
    assert point_rate.rate == 0.75

    stored_annual = loaded.fits[TRAILING]["annual_maxima"]
    assert stored_annual.identifier == trailing.identifier
    assert [replicate.valid for replicate in stored_annual.replicates] == [True, False]
    assert stored_annual.replicates[1].years == 4
    assert stored_annual.replicates[1].exceedances is None
    assert stored_annual.replicates[1].reason == "the replicate's sample holds no value above its censoring level"
    kept = stored_annual.replicates[0].fit
    assert isinstance(kept, AnnualMaximaFit)
    assert kept.p0 == 0.25
    assert kept.years == 4
    with pytest.raises(FitError):
        stored_annual.replicates[1].level(10.0)
