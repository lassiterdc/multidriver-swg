"""The publication writer: one file, the root dataset and then every table as a group.

`write_file` writes the attributes the publication carries and derives none, so a publication states its own identity,
units and provenance and the writer adds nothing to them. Every dataset passes through `project` before it is stored,
the same function the content identifier reads.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

import pandas as pd
import xarray as xr

from multidriver_swg.boundary_condition_output.projection import project
from multidriver_swg.boundary_condition_output.tables import Table, group_path, table_dataset

if TYPE_CHECKING:
    from pathlib import Path

    from multidriver_swg.boundary_condition_output.container import Container


@dataclass(frozen=True)
class Publication:
    """An assembled publication: the root dataset, its tables, and the text columns declared nullable.

    A table is a `Table` or a bare data frame, which is written without column attributes.
    """

    dataset: xr.Dataset
    tables: Mapping[str, Table | pd.DataFrame] = field(default_factory=dict)
    nullable: Collection[str] = ()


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
