"""The label-table contract: the declared key, the gate's duplicate-key check and the long-table reader.

Class: NEW CAPABILITY. `label_tables` does not exist on the pre-change tree, so a pre-change run is a collection error;
each test instead names the plausible wrong implementation it is red under.

The key and the row-class absences asserted here are those of the `event-frequency-assessment` master (the key decision and
the row-class decision of that master), not a copy of `label_tables.toml`.
"""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from multidriver_swg.boundary_condition_output import gate
from multidriver_swg.boundary_condition_output.container import NetCDF4Container
from multidriver_swg.boundary_condition_output.gate import load_check_table, publish
from multidriver_swg.boundary_condition_output.identity import IdentityRefusal, identify
from multidriver_swg.boundary_condition_output.label_tables import (
    LabelKeyRefusal,
    LabelTableError,
    check_label_keys,
    load_label_contracts,
    read_label_table,
)
from multidriver_swg.boundary_condition_output.registry import AttributeRefusal
from multidriver_swg.boundary_condition_output.tables import Table
from multidriver_swg.boundary_condition_output.writer import GateInputs, Publication, PublicationRefusal, write_file

CONTAINER = NetCDF4Container()
INPUTS = GateInputs(occurrence_record={"n_synthetic_years": 1000}, route_side="current")
KEYS_ONLY = (
    '[kinds.label_tables]\nrequired = ["label_keys"]\n\n[checks.label_keys]\n'
    'function = "multidriver_swg.boundary_condition_output.label_tables:check_label_keys"\n'
)


def univariate(rows: list[tuple[str, str, int]]) -> pd.DataFrame:
    """A univariate label frame with one row per (event, statistic, duration) triple, columns in a scrambled order."""
    return pd.DataFrame(
        {
            "method": pd.Series(["lmoments"] * len(rows), dtype=object),
            "duration": np.array([row[2] for row in rows], dtype="int64"),
            "return_period": np.arange(len(rows), dtype="float64") + 10.0,
            "event": pd.Series([row[0] for row in rows], dtype=object),
            "statistic": pd.Series([row[1] for row in rows], dtype=object),
        }
    )


def multivariate(rows: list[tuple[str, str, str]]) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "event": pd.Series([row[0] for row in rows], dtype=object),
            "statistic_subset": pd.Series([row[1] for row in rows], dtype=object),
            "kind": pd.Series([row[2] for row in rows], dtype=object),
            "return_period": np.arange(len(rows), dtype="float64") + 10.0,
        }
    )


def publication(tables: dict[str, pd.DataFrame | Table], **attrs: object) -> Publication:
    dataset = xr.Dataset(attrs=attrs)
    return Publication(dataset, tables, nullable=("fit_id",), kind="label_tables", inputs=INPUTS)


def identified(tables: dict[str, pd.DataFrame | Table], **attrs: object) -> Publication:
    """A label-table publication carrying the identifier of its own content."""
    pub = publication(tables, **attrs)
    pub.dataset.attrs = {**pub.dataset.attrs, "id": identify(pub)}
    return pub


@pytest.fixture
def keys_only(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """An empty destination directory, with the gate pointed at a table (kept apart) requiring only the key check."""
    tables = tmp_path / "tables"
    tables.mkdir()
    table = tables / "checks.toml"
    table.write_text(KEYS_ONLY, encoding="utf-8")
    monkeypatch.setattr(gate, "CHECKS_PATH", table)
    return tmp_path


def test_repeated_univariate_key_is_refused_by_the_gate_naming_table_and_first_repeated_key(keys_only: Path) -> None:
    """The gate refuses a repeated (event, statistic, duration), naming the table and the first row that repeats.

    Killed by: a check that never refuses, one that names no table or key, and one that reports the last repeat
    (or the earlier row of the pair) and not the first row whose key an earlier row already holds.
    """
    rows = [("e1", "depth", 5), ("e2", "depth", 5), ("e1", "depth", 5), ("e2", "depth", 5)]
    destination = keys_only / "labels.nc"

    with pytest.raises(LabelKeyRefusal) as refusal:
        publish(publication({"labels_univariate": univariate(rows)}), destination, CONTAINER)

    assert refusal.value.table == "labels_univariate"
    assert refusal.value.key == ("e1", "depth", 5)
    assert "labels_univariate" in str(refusal.value)
    assert "e1" in str(refusal.value)
    assert not destination.exists()
    assert sorted(path.name for path in keys_only.iterdir()) == ["tables"]


def test_each_key_component_distinguishes_a_row(keys_only: Path) -> None:
    """Rows differing in only one key component are not repeats, for each component of both tables.

    Killed by: a key narrower than the declared one (event only, or event and statistic) or one that ignores the
    duration, subset or kind.
    """
    one_each = [("e1", "depth", 5), ("e2", "depth", 5), ("e1", "surge", 5), ("e1", "depth", 10)]
    both = [("e1", "{a}", "AND"), ("e2", "{a}", "AND"), ("e1", "{b}", "AND"), ("e1", "{a}", "OR")]

    publish(
        publication({"labels_univariate": univariate(one_each), "labels_multivariate": multivariate(both)}),
        keys_only / "labels.nc",
        CONTAINER,
    )

    assert (keys_only / "labels.nc").exists()


def test_repeated_multivariate_key_is_refused_naming_its_table(keys_only: Path) -> None:
    """A repeated (event, statistic subset, kind) of the multivariate table is refused naming that table.

    Killed by: checking the univariate table only, and applying the univariate key to the multivariate table (which
    has no `statistic` or `duration` column).
    """
    rows = [("e1", "{a}", "AND"), ("e1", "{a}", "OR"), ("e1", "{a}", "OR")]

    with pytest.raises(LabelKeyRefusal) as refusal:
        publish(publication({"labels_multivariate": multivariate(rows)}), keys_only / "labels.nc", CONTAINER)

    assert refusal.value.table == "labels_multivariate"
    assert refusal.value.key == ("e1", "{a}", "OR")


def test_repeat_in_the_second_table_is_found_when_the_first_is_clean(keys_only: Path) -> None:
    """A clean univariate table does not excuse a repeat in the multivariate one.

    Killed by: stopping at the first carried table, and passing on the first clean table.
    """
    with pytest.raises(LabelKeyRefusal) as refusal:
        publish(
            publication(
                {
                    "labels_univariate": univariate([("e1", "depth", 5)]),
                    "labels_multivariate": multivariate([("e1", "{a}", "OR"), ("e1", "{a}", "OR")]),
                }
            ),
            keys_only / "labels.nc",
            CONTAINER,
        )

    assert refusal.value.table == "labels_multivariate"


def test_check_reads_a_table_wrapper_and_a_bare_frame_alike() -> None:
    """A repeat is refused whether the publication carries the table as a `Table` or as a bare frame.

    Killed by: reading `.frame` of a bare data frame (`AttributeError`), and ignoring a `Table`'s frame.
    """
    repeated = univariate([("e1", "depth", 5), ("e1", "depth", 5)])

    for carried in (repeated, Table(repeated)):
        with pytest.raises(LabelKeyRefusal, match="labels_univariate"):
            check_label_keys(publication({"labels_univariate": carried}), INPUTS)


def test_missing_key_column_and_missing_key_value_are_refused() -> None:
    """A table without a key column, or with a missing key value, is refused naming the table.

    Killed by: a missing column raising a bare `KeyError`, and a missing key value passing as a distinct key.
    """
    no_duration = univariate([("e1", "depth", 5)]).drop(columns="duration")
    with pytest.raises(LabelKeyRefusal, match=r"labels_univariate.*duration"):
        check_label_keys(publication({"labels_univariate": no_duration}), INPUTS)

    nan_key = univariate([("e1", "depth", 5), ("e2", "depth", 5)]).astype({"duration": "float64"})
    nan_key.loc[1, "duration"] = np.nan
    with pytest.raises(LabelKeyRefusal, match="labels_univariate"):
        check_label_keys(publication({"labels_univariate": nan_key}), INPUTS)


def test_publication_with_no_label_table_is_refused() -> None:
    """A `label_tables` publication that carries neither declared table is refused, not passed vacuously.

    Killed by: a loop over the carried tables that passes when there are none.
    """
    with pytest.raises(PublicationRefusal, match="labels_univariate"):
        check_label_keys(publication({"statistics": univariate([("e1", "depth", 5)])}), INPUTS)


def test_shipped_check_table_requires_the_key_identity_and_attribute_checks_of_a_label_table() -> None:
    """The shipped check table requires, in order, the key check, identity and attributes of kind `label_tables`.

    The design's T1 gives `label_keys, identity, attributes`. Killed by: a kind row that carries only `label_keys`, so
    a label-table publication with no identifier or an undeclared attribute reaches the destination.
    """
    assert load_check_table().required["label_tables"] == ("label_keys", "identity", "attributes")


def test_shipped_gate_refuses_a_label_publication_without_its_identifier(tmp_path: Path) -> None:
    """A label-table publication whose keys are clean but that carries no `id` is refused by identity.

    Killed by: a required set of `label_keys` alone.
    """
    pub = publication({"labels_univariate": univariate([("e1", "depth", 5)])})

    with pytest.raises(IdentityRefusal):
        publish(pub, tmp_path / "labels.nc", CONTAINER)

    assert not (tmp_path / "labels.nc").exists()


def test_shipped_gate_refuses_an_undeclared_attribute_and_publishes_a_clean_label_publication(tmp_path: Path) -> None:
    """An attribute the registry does not declare for `label_tables` is refused; the same publication without it lands.

    Killed by: a required set that omits the attribute check.
    """
    tables = {"labels_univariate": univariate([("e1", "depth", 5), ("e2", "depth", 5)])}

    with pytest.raises(AttributeRefusal, match="not_declared"):
        publish(identified(tables, not_declared="x"), tmp_path / "bad.nc", CONTAINER)
    assert not (tmp_path / "bad.nc").exists()

    publish(identified(tables), tmp_path / "good.nc", CONTAINER)
    assert (tmp_path / "good.nc").exists()


def test_read_returns_the_long_table_as_written_with_its_declared_key_first(tmp_path: Path) -> None:
    """The reader returns every row and column as written, key columns first in declared order, no wide pivot.

    Killed by: returning the file's column order (the fixture writes the key scrambled), sorting or deduplicating rows,
    pivoting duration into columns, and dropping a non-key column.
    """
    frame = univariate([("e2", "surge", 10), ("e1", "depth", 5), ("e1", "depth", 10)])
    path = tmp_path / "labels.nc"
    write_file(publication({"labels_univariate": frame}), path, CONTAINER)

    read = read_label_table(path, "labels_univariate")

    assert list(read.columns) == ["event", "statistic", "duration", "method", "return_period"]
    expected = frame.loc[:, ["event", "statistic", "duration", "method", "return_period"]]
    pd.testing.assert_frame_equal(read, expected, check_dtype=False)


def test_read_restores_the_missing_values_of_a_nullable_text_column(tmp_path: Path) -> None:
    """A nullable text column comes back with `None` where it was missing and its text elsewhere.

    Killed by: a reader that opens the group without `tables.read_table`, which returns the stored placeholder for a
    missing text value, and one that drops the rows holding a missing value.
    """
    frame = univariate([("e1", "depth", 5), ("e2", "depth", 5)])
    frame["fit_id"] = pd.Series(["fit-1", None], dtype=object)
    path = tmp_path / "labels.nc"
    write_file(publication({"labels_univariate": frame}), path, CONTAINER)

    read = read_label_table(path, "labels_univariate")

    assert len(read) == 2
    assert read["fit_id"].tolist() == ["fit-1", None]


def test_read_refuses_an_unknown_table_and_a_table_without_a_key_column(tmp_path: Path) -> None:
    """A name outside the contract and a stored table lacking a declared key column are each refused by name.

    Killed by: reading an arbitrary group, and returning a table whose key the contract does not find.
    """
    path = tmp_path / "labels.nc"
    frame = univariate([("e1", "depth", 5)]).drop(columns="duration")
    write_file(publication({"labels_univariate": frame}), path, CONTAINER)

    with pytest.raises(LabelTableError, match="statistics"):
        read_label_table(path, "statistics")
    with pytest.raises(LabelTableError, match="duration"):
        read_label_table(path, "labels_univariate")


def test_contract_states_the_keys_and_row_class_absences_of_the_master() -> None:
    """The contract carries the key and the absences of each row class stated in that master.

    Killed by: a key that differs from the master's, a pre-refactor row that keeps a fit identifier, a selection
    identifier, a record-year count or an exceedance rate, an observed-event row that carries the synthetic-year
    count, and a multivariate pre-refactor row that keeps an event rate.
    """
    contracts = load_label_contracts()
    univariate_contract = contracts["labels_univariate"]
    multivariate_contract = contracts["labels_multivariate"]

    assert set(contracts) == {"labels_univariate", "labels_multivariate"}
    assert univariate_contract.key == ("event", "statistic", "duration")
    assert multivariate_contract.key == ("event", "statistic_subset", "kind")
    assert set(univariate_contract.nullable_columns("pre_refactor")) >= {
        "fit_id",
        "selection_id",
        "n_record_years",
        "exceedance_rate",
    }
    assert "n_synthetic_years" not in univariate_contract.nullable_columns("pre_refactor")
    assert "n_synthetic_years" in univariate_contract.nullable_columns("current_observed")
    assert "n_synthetic_years" not in univariate_contract.nullable_columns("current_generated")
    assert "exceedance_rate" in univariate_contract.nullable_columns("current_generated")
    assert set(multivariate_contract.nullable_columns("pre_refactor")) == {
        "event_rate",
        "n_event_rate_years",
        "interval_lower",
        "interval_upper",
    }
    assert multivariate_contract.nullable_columns("current_generated") == ("interval_lower", "interval_upper")
    with pytest.raises(LabelTableError, match="no row class"):
        univariate_contract.nullable_columns("not_a_class")


def test_interval_columns_are_conditional_and_absent_from_pre_refactor_rows() -> None:
    """A current row with missing interval bounds is admitted; a pre-refactor row carries no interval column.

    Killed by leaving the interval columns out of `conditional`, so a current row whose interval is
    refused on share presents missing bounds the contract does not admit, and by leaving them out of
    the pre-refactor absent list, so a row the legacy code computes without an interval could carry one.
    """
    univariate_contract = load_label_contracts()["labels_univariate"]
    for column in ("interval_lower", "interval_upper"):
        assert column in univariate_contract.conditional
        assert column in univariate_contract.nullable_columns("current_observed")
        assert column in univariate_contract.nullable_columns("current_generated")
        assert column in univariate_contract.absent_by_class["pre_refactor"]
        assert column in univariate_contract.nullable_columns("pre_refactor")
