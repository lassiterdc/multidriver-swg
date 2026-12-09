"""Check the `[event_occurrence_modelling]` table: its six fields, its refusals and its carriage in the compute-system tables.

The table is REQUIRED for the reason `[marginal_distribution_fitting]` is: the occurrence rules read it
before any selection exists. Each check goes through a real file where the refusal must name the file, and
names the cheaper implementation it is red under: an absent table defaulted, a month-day that does not
exist accepted, `02-29` accepted, a limit that is a boolean or a float accepted, `count_route` defaulted
to a name this package cannot know, and a document form that omits the table.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from multidriver_swg.run_configuration.main_configuration import (
    ComputeSystemTables,
    EventOccurrenceModellingConfiguration,
    MainConfiguration,
    MainConfigurationError,
)

_HEADER = (
    'rule = "main-configuration:1"\n'
    'estate_root = "/estate"\n'
    'bindings = "config/paths.toml"\n'
    'project = "somewhere.river"\n'
    'mode = "local"\n'
    "seed = 12345\n\n"
    "[local]\ncores = 1\n\n"
    '[marginal_distribution_fitting]\nfit_metric_set = "legacy-scales"\ngof_pvalue_calibration = "legacy-screen"\n'
    "pvalue_thresholds = [0.05, 0.1]\n\n"
)

_FIELDS = {
    "year_start": '"01-01"',
    "missing_day_limit": "10",
    "synthetic_years": "1000",
    "reserve": "0.5",
    "draw_limit": "1000000",
}


def _table(**overrides: str | None) -> str:
    """The table's text with `overrides` applied as TOML values; `None` removes a key."""
    fields = {**_FIELDS}
    for key, value in overrides.items():
        if value is None:
            fields.pop(key, None)
        else:
            fields[key] = value
    return "[event_occurrence_modelling]\n" + "".join(f"{key} = {value}\n" for key, value in fields.items())


def _load(tmp_path: Path, table_text: str) -> MainConfiguration:
    path = tmp_path / "run.toml"
    path.write_text(_HEADER + table_text, encoding="utf-8")
    return MainConfiguration.load(path)


def _refusal(tmp_path: Path, table_text: str) -> str:
    with pytest.raises(MainConfigurationError) as caught:
        _load(tmp_path, table_text)
    return str(caught.value)


def test_the_six_fields_load_with_their_types_and_an_absent_route_is_none(tmp_path: Path) -> None:
    """Property: the five required fields load as written, and an absent `count_route` loads as None.

    What kills it: defaulting the route to a name, or coercing the reserve to an integer.
    """
    table = _load(tmp_path, _table()).event_occurrence_modelling

    assert table == EventOccurrenceModellingConfiguration(
        year_start="01-01", missing_day_limit=10, synthetic_years=1000, reserve=0.5, draw_limit=1000000
    )
    assert table.count_route is None


def test_a_named_route_loads_as_text(tmp_path: Path) -> None:
    """Property: a route name loads as given; whether the system registers it is run preparation's question."""
    table = _load(tmp_path, _table() + 'count_route = "independent_poisson"\n').event_occurrence_modelling

    assert table.count_route == "independent_poisson"


def test_an_absent_table_is_refused_naming_the_table_and_the_file(tmp_path: Path) -> None:
    """Property: a file without the table is refused, naming the table and the file."""
    message = _refusal(tmp_path, "")

    assert "event_occurrence_modelling" in message
    assert str(tmp_path / "run.toml") in message


def test_an_unnamed_key_is_refused_naming_it(tmp_path: Path) -> None:
    """Property: a key the table does not name is refused, naming it."""
    message = _refusal(tmp_path, _table() + "threshold = 3\n")

    assert "threshold" in message


@pytest.mark.parametrize("key", list(_FIELDS))
def test_each_required_field_is_refused_when_absent_naming_it(tmp_path: Path, key: str) -> None:
    """Property: omitting any of the five required fields is refused, naming `event_occurrence_modelling.{key}`."""
    message = _refusal(tmp_path, _table(**{key: None}))

    assert f"event_occurrence_modelling.{key}" in message


@pytest.mark.parametrize("value", ['"02-29"', '"13-01"', '"02-30"', '"00-10"', '"1-01"', '"0101"', "101", '"01/01"'])
def test_a_year_start_that_is_not_a_month_day_every_year_holds_is_refused_naming_field_and_value(
    tmp_path: Path, value: str
) -> None:
    """Property: `02-29`, a month-day that does not exist and a value not written MM-DD are each refused.

    What kills it: validating the shape only, or validating against a leap year.
    """
    message = _refusal(tmp_path, _table(year_start=value))

    assert "event_occurrence_modelling.year_start" in message
    assert value.strip('"') in message


@pytest.mark.parametrize("field", ["missing_day_limit", "synthetic_years", "draw_limit"])
@pytest.mark.parametrize(
    ("value", "shown"), [("0", "0"), ("-1", "-1"), ("true", "True"), ("1.5", "1.5"), ('"3"', "'3'")]
)
def test_a_limit_that_is_not_a_positive_integer_is_refused_naming_field_and_value(
    tmp_path: Path, field: str, value: str, shown: str
) -> None:
    """Property: a non-positive, boolean, float or text limit is refused.

    What kills it: an integer test that admits `true` because a boolean is an integer.
    """
    message = _refusal(tmp_path, _table(**{field: value}))

    assert f"event_occurrence_modelling.{field}" in message
    assert f"is {shown}:" in message


@pytest.mark.parametrize("value", ["-0.1", "true", '"0.5"', "nan", "inf"])
def test_a_reserve_that_is_not_a_finite_number_of_at_least_zero_is_refused(tmp_path: Path, value: str) -> None:
    """Property: a negative, boolean, text or non-finite reserve is refused, and zero is admitted."""
    message = _refusal(tmp_path, _table(reserve=value))

    assert "event_occurrence_modelling.reserve" in message
    assert _load(tmp_path, _table(reserve="0")).event_occurrence_modelling.reserve == 0


def test_a_count_route_that_is_not_text_is_refused(tmp_path: Path) -> None:
    """Property: the loader checks `count_route` as text only; a number is refused naming the field."""
    message = _refusal(tmp_path, _table() + "count_route = 3\n")

    assert "event_occurrence_modelling.count_route" in message


def test_the_run_start_record_carries_the_table_by_value(tmp_path: Path) -> None:
    """Property: the compute-system tables of a loaded configuration write the table, and read back equal.

    What kills it: a document form that omits the table, or a reader that defaults it.
    """
    configuration = _load(tmp_path, _table() + 'count_route = "independent_poisson"\n')
    tables = configuration.compute_system_tables()

    document = tables.to_document()

    assert document["event_occurrence_modelling"] == {
        "year_start": "01-01",
        "missing_day_limit": 10,
        "synthetic_years": 1000,
        "count_route": "independent_poisson",
        "reserve": 0.5,
        "draw_limit": 1000000,
    }
    assert ComputeSystemTables.from_document(document, "the run-start record") == tables


def test_a_record_without_the_table_is_refused_naming_it_and_where_it_was_read() -> None:
    """Property: a compute-system document with only the first table is refused, naming the second and the record."""
    document = {
        "marginal_distribution_fitting": {
            "fit_metric_set": "legacy-scales",
            "gof_pvalue_calibration": "legacy-screen",
            "pvalue_thresholds": [0.05, 0.1],
        }
    }

    with pytest.raises(MainConfigurationError) as caught:
        ComputeSystemTables.from_document(document, "the run-start record")

    assert "event_occurrence_modelling" in str(caught.value)
    assert "the run-start record" in str(caught.value)


def test_a_hand_built_table_is_refused_on_the_same_values_the_loader_refuses() -> None:
    """Property: construction applies the same refusals as the file, so a hand-built value cannot hold a state the loader refuses."""
    with pytest.raises(MainConfigurationError, match="year_start"):
        EventOccurrenceModellingConfiguration(
            year_start="02-29", missing_day_limit=10, synthetic_years=1, reserve=0, draw_limit=1
        )
    with pytest.raises(MainConfigurationError, match="draw_limit"):
        EventOccurrenceModellingConfiguration(
            year_start="01-01", missing_day_limit=10, synthetic_years=1, reserve=0, draw_limit=0
        )
