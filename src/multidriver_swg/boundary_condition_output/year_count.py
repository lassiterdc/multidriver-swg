"""The year-count carrier: the synthetic-year count as a checked root attribute of every publication.

The count is minted by `event-occurrence-modelling` and published with its occurrence record; this module carries it
into a publication without recomputing it. `carry_year_count` writes it as the integer root attribute
`n_synthetic_years` and refuses a publication that already carries a different count, in its root attribute or in an
`n_synthetic_years` column of any of its tables, naming the artifact and both values. Nothing is written until every
carried count has been checked, so a refusal leaves the caller's publication as it was.
"""

from __future__ import annotations

import operator
from collections.abc import Mapping
from dataclasses import replace
from typing import Any, Protocol

import numpy as np
import pandas as pd

from multidriver_swg.boundary_condition_output.tables import Table, group_path
from multidriver_swg.boundary_condition_output.writer import GateInputs, Publication, PublicationRefusal

YEAR_COUNT = "n_synthetic_years"
ROOT_ARTIFACT = "root group"


class OccurrenceRecord(Protocol):
    """The occurrence record `event-occurrence-modelling` publishes: it states the count of synthetic years."""

    n_synthetic_years: int


class YearCountRefusal(PublicationRefusal):  # noqa: N818 -- the name the design gives this refusal
    """A publication whose carried year count differs from the occurrence record's."""


def _record_count(record: OccurrenceRecord | Mapping[str, Any]) -> int:
    """The count the occurrence record states, as an integer."""
    value = record[YEAR_COUNT] if isinstance(record, Mapping) else getattr(record, YEAR_COUNT)
    if isinstance(value, bool):
        raise YearCountRefusal(f"the occurrence record's {YEAR_COUNT} must be an integer, not {value!r}")
    try:
        return operator.index(value)
    except TypeError:
        raise YearCountRefusal(f"the occurrence record's {YEAR_COUNT} must be an integer, not {value!r}") from None


def _carried(publication: Publication) -> list[tuple[str, Any]]:
    """Every count the publication carries, as `(artifact, value)`: the root attribute and each table's column values."""
    carried: list[tuple[str, Any]] = []
    if YEAR_COUNT in publication.dataset.attrs:
        carried.append((ROOT_ARTIFACT, publication.dataset.attrs[YEAR_COUNT]))
    for name, table in publication.tables.items():
        frame = table.frame if isinstance(table, Table) else table
        if YEAR_COUNT in frame.columns:
            carried.extend((group_path(name), value) for value in pd.unique(frame[YEAR_COUNT]).tolist())
    return carried


def carry_year_count(publication: Publication, record: OccurrenceRecord | Mapping[str, Any]) -> Publication:
    """`publication` with the occurrence record's count as its integer root attribute `n_synthetic_years`.

    Raises `YearCountRefusal`, naming the artifact and both values, when the root attribute or any table's
    `n_synthetic_years` column carries a value other than the record's count. The caller's publication is not changed.
    """
    count = _record_count(record)
    for artifact, value in _carried(publication):
        if isinstance(value, bool | np.bool_) or value != count:
            raise YearCountRefusal(
                f"the {artifact} carries {YEAR_COUNT} {value!r}, but the occurrence record states {count}"
            )
    dataset = publication.dataset.copy(deep=False)
    dataset.attrs = {**publication.dataset.attrs, YEAR_COUNT: np.int64(count)}
    return replace(publication, dataset=dataset)


def check_year_count(publication: Publication, inputs: GateInputs) -> None:
    """The gate's year-count check: refuse a publication whose carried count differs from the occurrence record's.

    It is `carry_year_count`'s refusal against `inputs.occurrence_record`; the publication is not changed.
    """
    carry_year_count(publication, inputs.occurrence_record)
