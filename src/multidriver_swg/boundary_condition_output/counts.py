"""The count assertion: a generated series and its statistics table each fill exactly the slots the run's counts call for.

`assert_counts` calls `event-occurrence-modelling`'s `check_cardinality` twice, once over the keys of the series' events
and once over the keys of the statistics table's rows. The series' keys are read from its explicit event-key
coordinates (`event_type`, `year`, `event_number`, the `SLOT_COLUMNS` of `event_slots`), never from the events left after
dropping missing values, so a missing value cannot hide a slot. The statistics table's keys are its columns of the same
names. A `CardinalityError` is re-raised as `CountRefusal` carrying its finding list.

`check_counts` is the gate-facing check: it reads the slot table from the publication's own `tables/slots` group and
refuses a generated-series publication that carries none, or one that carries no statistics table.

The legacy comparison of two integers (`_b7_generate_time_series_from_event_stats` lines 908-910) is not reproduced on
any route.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import pandas as pd

from multidriver_swg.boundary_condition_output.tables import Table
from multidriver_swg.boundary_condition_output.writer import PublicationRefusal
from multidriver_swg.event_occurrence_modelling.event_slots import SLOT_COLUMNS, CardinalityError, check_cardinality

if TYPE_CHECKING:
    from multidriver_swg.boundary_condition_output.writer import GateInputs, Publication

SLOTS_TABLE = "slots"
STATISTICS_TABLE = "statistics"


class CountRefusal(PublicationRefusal):
    """A series or statistics table that does not fill exactly the slots; `findings` lists every fault."""

    def __init__(self, message: str, findings: tuple[str, ...] = ()):
        self.findings = tuple(findings)
        super().__init__(message)


def _frame(table: Table | pd.DataFrame) -> pd.DataFrame:
    """The data frame of a table that is a `Table` or a bare frame."""
    return table.frame if isinstance(table, Table) else table


def _series_keys(publication: Publication) -> pd.DataFrame:
    """The event keys of the series, from its event-key coordinates and variables, refusing a dataset that lacks one."""
    dataset = publication.dataset
    absent = [column for column in SLOT_COLUMNS if column not in dataset.variables]
    if absent:
        raise CountRefusal(f"the series holds no event-key coordinate {', '.join(absent)}", (f"absent: {absent}",))
    try:
        return pd.DataFrame({column: dataset[column].to_numpy().ravel() for column in SLOT_COLUMNS})
    except ValueError as error:
        raise CountRefusal(f"the series' event-key coordinates differ in length: {error}") from error


def assert_counts(publication: Publication, slots: pd.DataFrame) -> None:
    """Refuse a publication whose series or statistics table does not fill exactly `slots`.

    Raises `CountRefusal` naming which of the two disagrees and carrying every finding of `check_cardinality`.
    """
    statistics = publication.tables.get(STATISTICS_TABLE)
    if statistics is None:
        raise CountRefusal(f"the publication carries no {STATISTICS_TABLE!r} table to count against its slots")
    for name, events in (("series", _series_keys(publication)), (f"{STATISTICS_TABLE} table", _frame(statistics))):
        try:
            check_cardinality(slots, events)
        except CardinalityError as error:
            raise CountRefusal(
                f"the {name} does not fill the slots: {'; '.join(error.findings)}", error.findings
            ) from error


def check_counts(publication: Publication, inputs: GateInputs) -> None:
    """The gate's count check: `assert_counts` against the slot table the publication carries in `tables/slots`."""
    del inputs
    slots = publication.tables.get(SLOTS_TABLE)
    if slots is None:
        raise CountRefusal(f"the generated-series publication carries no tables/{SLOTS_TABLE} group to count against")
    assert_counts(publication, _frame(slots))
