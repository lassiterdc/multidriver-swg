"""Tests of the occurrence model the observed occurrence record declares.

Every calendar and event set below is invented. The record carries the occurrence model, the record year count, the
event rate lambda and the population identifier, a model no conversion is registered under is refused by name, and the
declaration survives the writer and the reader.
"""

from __future__ import annotations

import pandas as pd
import pytest

from multidriver_swg.event_frequency_assessment import conversions
from multidriver_swg.event_occurrence_modelling import (
    OccurrenceRecordError,
    observed_record,
    read_occurrence_record,
    write_occurrence_record,
)


def _calendar_and_events() -> tuple[pd.DataFrame, pd.DataFrame]:
    """A fully covered four-year calendar and an event set of five events in it (lambda 5 / 4)."""
    days = pd.date_range("2001-01-01", "2004-12-31")
    calendar = pd.DataFrame({"covered": True, "rainfall": True, "water_level": True}, index=days)
    rows = [
        ("rain", "2001-03-01"),
        ("rain", "2002-03-01"),
        ("surge", "2002-04-01"),
        ("compound", "2003-05-01"),
        ("rain", "2004-06-01"),
    ]
    events = pd.DataFrame(rows, columns=["event_type", "event_start"]).astype({"event_start": "datetime64[ns]"})
    return calendar, events


def test_the_record_carries_the_model_the_year_count_lambda_and_the_population():
    """Five events over four record years give lambda 1.25 beside the declared model and population.

    Class: the model declaration. Killed by: a record that omits the model, takes lambda over the wrong year count, or
    drops the population identifier.
    """
    calendar, events = _calendar_and_events()
    record = observed_record(calendar, events, "01-01", 5, "fixed_annual_count", "storm_events")
    assert record.occurrence_model == "fixed_annual_count"
    assert record.record_year_count == 4
    assert record.event_rate == pytest.approx(1.25)
    assert record.population == "storm_events"


def test_the_default_model_is_poisson_annual():
    """A record built without a model names `poisson_annual`, a registered conversion.

    Class: the default declaration. Killed by: a default that is not registered, or no default.
    """
    calendar, events = _calendar_and_events()
    record = observed_record(calendar, events, "01-01", 5)
    assert record.occurrence_model == conversions.POISSON_ANNUAL
    assert record.occurrence_model in conversions.registered()


def test_an_unregistered_model_is_refused_by_name_before_events_are_counted():
    """A model named `weibull_annual` is refused, the message naming it and the registered names.

    Class: the registry check. Killed by: accepting any text as the model, or refusing without naming it.
    """
    calendar, events = _calendar_and_events()
    with pytest.raises(OccurrenceRecordError, match=r"(?s)weibull_annual.*poisson_annual"):
        observed_record(calendar, events, "01-01", 5, "weibull_annual")


def test_a_model_registered_later_is_accepted():
    """A conversion registered beside the two shipped ones is then accepted as the record's model.

    Class: the registry as the authority, not a fixed list. Killed by: a hard-coded pair of model names.
    """
    calendar, events = _calendar_and_events()
    extra = conversions.Conversion(
        name="extra_annual",
        inputs=("rate",),
        forward=conversions.POISSON_ANNUAL_CONVERSION.forward,
        inverse=conversions.POISSON_ANNUAL_CONVERSION.inverse,
        domain="the Poisson domain",
        check=conversions.POISSON_ANNUAL_CONVERSION.check,
    )
    conversions.register(extra)
    try:
        assert observed_record(calendar, events, "01-01", 5, "extra_annual").occurrence_model == "extra_annual"
    finally:
        conversions.unregister("extra_annual")
    with pytest.raises(OccurrenceRecordError, match="extra_annual"):
        observed_record(calendar, events, "01-01", 5, "extra_annual")


def test_the_declaration_survives_the_file_and_the_reader_refuses_an_unregistered_model(tmp_path):
    """The written file holds the model, population, year count and lambda, reads back equal, and a doctored model is refused.

    Class: the file as the carrier between runs. Killed by: a writer that drops the declaration, or a reader that
    accepts a model no conversion is registered under.
    """
    calendar, events = _calendar_and_events()
    record = observed_record(calendar, events, "01-01", 5, "fixed_annual_count", "storm_events")
    path = tmp_path / "record.json"
    write_occurrence_record(record, path)
    document = record.to_document()
    assert (document["occurrence_model"], document["population"]) == ("fixed_annual_count", "storm_events")
    assert (document["record_year_count"], document["lambda"]) == (4, 1.25)
    assert read_occurrence_record(path) == record
    path.write_text(path.read_text(encoding="utf-8").replace("fixed_annual_count", "weibull_annual"), encoding="utf-8")
    with pytest.raises(OccurrenceRecordError, match="weibull_annual"):
        read_occurrence_record(path)
