"""The adapter from a synthesis run's `SynthesisOutputs` to a publication of this system.

`publication_from_synthesis(outputs)` places the synthesis value's statistics in group `tables/statistics` as a
`Table` carrying its per-column attributes (`outputs.statistics_column_attrs`, the declared `units` of each statistic
column) and its series as the root dataset, and reads no diagnostic value: the diagnostic frame is never a group of
the publication, and the synthesis rule body writes it as its own file. It adds no table, attribute or identifier of
its own, so a caller that publishes through the gate passes the run's `GateInputs` and adds the tables it carries
(its occurrence and slot tables) and the identifier of its content; the adapter checks nothing and refuses only a
value that is not a `SynthesisOutputs`.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping
from typing import TYPE_CHECKING

from multidriver_swg.boundary_condition_output.assembly import GENERATED_SERIES
from multidriver_swg.boundary_condition_output.tables import Table
from multidriver_swg.boundary_condition_output.writer import GateInputs, Publication
from multidriver_swg.pairs import CURRENT

if TYPE_CHECKING:
    import pandas

    from multidriver_swg.timeseries_synthesis.publisher import SynthesisOutputs

__all__ = ["STATISTICS_TABLE", "publication_from_synthesis"]

STATISTICS_TABLE = "statistics"
# The inputs a publication carries when the caller states none: no occurrence record and the current route side.
_NO_INPUTS = GateInputs(occurrence_record=None, route_side=CURRENT)


def _text_columns(frame: pandas.DataFrame) -> tuple[str, ...]:
    """The text columns of the statistics frame, the ones a missing value may appear in."""
    return tuple(str(column) for column in frame.columns if frame[column].dtype == object)


def publication_from_synthesis(
    outputs: SynthesisOutputs,
    inputs: GateInputs | None = None,
    *,
    tables: Mapping[str, Table | pandas.DataFrame] | None = None,
    nullable: Collection[str] | None = None,
    kind: str = GENERATED_SERIES,
) -> Publication:
    """The `Publication` of `outputs`: its statistics table in group `tables/statistics` and its series as the root.

    The statistics table is a `Table` of `outputs.statistics` carrying `outputs.statistics_column_attrs`, and the
    root dataset is `outputs.series`; `outputs.diagnostic` is never read. `tables` are the further tables the caller
    adds (the occurrence and slot tables), and `nullable` names the text columns that may be missing, defaulting to
    the object columns of the statistics table. `inputs` is the run's `GateInputs`; with none, the publication carries
    no occurrence record and the current route side. Refuses a value that is not a `SynthesisOutputs`.
    """
    from multidriver_swg.timeseries_synthesis.publisher import SynthesisOutputs

    if not isinstance(outputs, SynthesisOutputs):
        raise TypeError(f"outputs is a SynthesisOutputs, not {type(outputs).__name__}")
    if tables is not None and STATISTICS_TABLE in tables:
        raise ValueError(
            f"tables carries {STATISTICS_TABLE!r}, which the statistics table of the synthesis outputs already fills"
        )
    all_tables: dict[str, Table | pandas.DataFrame] = {
        STATISTICS_TABLE: Table(outputs.statistics, outputs.statistics_column_attrs)
    }
    if tables is not None:
        all_tables.update(tables)
    nullable_columns = _text_columns(outputs.statistics) if nullable is None else tuple(nullable)
    return Publication(
        outputs.series,
        all_tables,
        nullable_columns,
        kind=kind,
        inputs=_NO_INPUTS if inputs is None else inputs,
    )
