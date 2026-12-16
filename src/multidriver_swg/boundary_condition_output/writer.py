"""The publication writer: one file, the root dataset and then every table as a group.

`write_file` writes the attributes the publication carries and derives none, so a publication states its own identity,
units and provenance and the writer adds nothing to them. Every dataset passes through `project` before it is stored,
the same function the content identifier reads.

`write_file` checks nothing and its root-then-append-groups write is not atomic, so no caller writes a destination with
it: `gate.publish` is the one route to a final path. A `Publication` carries the run inputs the gate's checks read
(`GateInputs`) beside the content that is written; the inputs are never written, because `write_file` stores only the
dataset and the tables.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import TYPE_CHECKING, Any

import pandas as pd
import xarray as xr

from multidriver_swg.boundary_condition_output.projection import project
from multidriver_swg.boundary_condition_output.tables import Table, group_path, table_dataset

if TYPE_CHECKING:
    from pathlib import Path

    from multidriver_swg.boundary_condition_output.container import Container


class PublicationRefusal(ValueError):  # noqa: N818 -- the name the design gives the base of every gate refusal
    """A publication, check table or destination the gate refuses; each subclass names the check and what failed."""


@dataclass(frozen=True)
class GateInputs:
    """The run inputs a publication carries and the gate's checks read; none of them is ever written to the file.

    `occurrence_record` is the record `event-occurrence-modelling` publishes (or a mapping stating its
    `n_synthetic_years`), `route_side` is the side (`current` or `pre_refactor`) the run's route selection chose for the
    publication's registered conversion pair, and `reconciliation_tolerances` maps a registered reconciliation pair to
    its configured tolerances (empty until a run configures any).
    """

    occurrence_record: Any
    route_side: str
    reconciliation_tolerances: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        """Replace the tolerances with a read-only copy, so a caller changing its dict cannot change a bound input."""
        object.__setattr__(self, "reconciliation_tolerances", MappingProxyType(dict(self.reconciliation_tolerances)))


@dataclass(frozen=True)
class Publication:
    """An assembled publication: the root dataset, its tables, and the text columns declared nullable.

    A table is a `Table` or a bare data frame, which is written without column attributes. `kind` is the artifact-table
    key of the publication and selects the required check set the gate runs; `inputs` are the run's `GateInputs`. Both
    are required and keyword-only.
    """

    dataset: xr.Dataset
    tables: Mapping[str, Table | pd.DataFrame] = field(default_factory=dict)
    nullable: Collection[str] = ()
    kind: str = field(kw_only=True)
    inputs: GateInputs = field(kw_only=True)


def write_file(publication: Publication, path: Path, container: Container) -> None:
    """Write `publication` to one file at `path` through `container`, replacing any file already there."""
    container.write(project(publication.dataset, container, nullable=publication.nullable), path)
    for name, table in publication.tables.items():
        resolved = table if isinstance(table, Table) else Table(table)
        container.write(
            project(table_dataset(name, resolved), container, nullable=publication.nullable),
            path,
            group=group_path(name),
        )
