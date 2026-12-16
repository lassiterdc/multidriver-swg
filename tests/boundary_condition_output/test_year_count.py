"""The year-count carrier: the occurrence record's count as the integer root attribute, and its refusals.

Class: NEW CAPABILITY. `year_count` does not exist on the pre-change tree, so a pre-change run is a collection error;
each test instead names the plausible wrong implementation it is red under.
"""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import netCDF4
import numpy as np
import pandas as pd
import pytest
import xarray as xr

from multidriver_swg.boundary_condition_output.container import NetCDF4Container
from multidriver_swg.boundary_condition_output.tables import Table
from multidriver_swg.boundary_condition_output.writer import GateInputs, Publication, PublicationRefusal, write_file
from multidriver_swg.boundary_condition_output.year_count import YearCountRefusal, carry_year_count, check_year_count

RECORD = SimpleNamespace(n_synthetic_years=1000)
KIND = "generated_series"
INPUTS = GateInputs(occurrence_record=RECORD, route_side="current")


def publication(**attrs: object) -> Publication:
    dataset = xr.Dataset({"level": (("timestep",), np.array([0.5, 1.5]), {"units": "m"})}, attrs=attrs)
    labels = pd.DataFrame({"label": ["a", "b"], "n_synthetic_years": np.array([1000, 1000], dtype="int64")})
    return Publication(
        dataset, {"labels": Table(labels), "plain": pd.DataFrame({"x": [1.0]})}, kind=KIND, inputs=INPUTS
    )


def test_count_is_written_as_an_integer_root_attribute(tmp_path: Path) -> None:
    """The written file carries `n_synthetic_years` as an integer, equal to the record's count.

    Killed by: a count stored as text or float, or put on a variable instead of the root.
    """
    path = tmp_path / "publication.nc"
    write_file(carry_year_count(publication(), RECORD), path, NetCDF4Container())

    with netCDF4.Dataset(path) as raw:
        value = raw.getncattr("n_synthetic_years")
        assert np.issubdtype(np.asarray(value).dtype, np.integer)
        assert int(value) == 1000


def test_a_mapping_record_is_read_like_an_object_record() -> None:
    """A record given as a mapping states its count under the same name.

    Killed by: a carrier that only reads an attribute.
    """
    carried = carry_year_count(Publication(xr.Dataset(), kind=KIND, inputs=INPUTS), {"n_synthetic_years": 7})
    assert carried.dataset.attrs["n_synthetic_years"] == 7


def test_the_callers_publication_is_not_changed() -> None:
    """Carrying returns a new publication and leaves the one it was given without the attribute.

    Killed by: a carrier that mutates the caller's dataset attributes in place.
    """
    original = publication()
    carried = carry_year_count(original, RECORD)

    assert "n_synthetic_years" not in original.dataset.attrs
    assert carried.dataset.attrs["n_synthetic_years"] == 1000
    assert carried.tables == original.tables


def test_an_equal_carried_count_is_accepted() -> None:
    """A root attribute and a table column that already equal the record's count pass.

    Killed by: a refusal of any pre-existing count, or a type check that rejects an int64 attribute.
    """
    carried = carry_year_count(publication(n_synthetic_years=np.int64(1000)), RECORD)

    assert carried.dataset.attrs["n_synthetic_years"] == 1000


def test_a_root_count_that_differs_is_refused_naming_artifact_and_both_values(tmp_path: Path) -> None:
    """A different root count raises, names the root and both values, and nothing is written.

    Killed by: a carrier that overwrites a different count, or a message that names neither value.
    """
    with pytest.raises(YearCountRefusal) as refusal:
        carry_year_count(publication(n_synthetic_years=999), RECORD)

    message = str(refusal.value)
    assert "root group" in message
    assert "999" in message
    assert "1000" in message
    assert list(tmp_path.iterdir()) == []


def test_a_table_column_that_differs_is_refused_naming_the_table() -> None:
    """One wrong value in a table's `n_synthetic_years` column is refused and names that table's group.

    Killed by: a check of the root attribute alone, or of only a column's first value.
    """
    wrong = pd.DataFrame({"n_synthetic_years": np.array([1000, 1001], dtype="int64")})
    pub = Publication(xr.Dataset(), {"labels": wrong}, kind=KIND, inputs=INPUTS)

    with pytest.raises(YearCountRefusal) as refusal:
        carry_year_count(pub, RECORD)

    message = str(refusal.value)
    assert "tables/labels" in message
    assert "1001" in message
    assert "1000" in message


def test_a_record_count_that_is_not_an_integer_is_refused() -> None:
    """A float or boolean count is refused instead of being written as an integer attribute.

    Killed by: coercing `1000.5` or `True` to an integer count.
    """
    for bad in (1000.5, True):
        with pytest.raises(YearCountRefusal):
            carry_year_count(publication(), SimpleNamespace(n_synthetic_years=bad))


def test_check_year_count_refuses_a_carried_count_the_inputs_record_contradicts() -> None:
    """The gate check applies `carry_year_count`'s refusal to the record the publication's inputs carry.

    Killed by: a check that reads a count from anywhere but `inputs.occurrence_record`, or that never refuses.
    """
    check_year_count(publication(n_synthetic_years=np.int64(1000)), INPUTS)
    with pytest.raises(PublicationRefusal, match="1001"):
        check_year_count(publication(n_synthetic_years=np.int64(1001)), INPUTS)
