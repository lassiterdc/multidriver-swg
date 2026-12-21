"""The assembly manifest: what the observed record was assembled from, by which operations, and under which rulings.

`compose_manifest` returns the manifest as a JSON-ready mapping and `write_manifest` writes it as `assembly_manifest.json`
in the record's output set. The manifest names

- `products`: each delivered product with its `ProductIdentity` (the dotted path key and the `sha256:` version) and the
  input step its declaration states, in the order the caller gives;
- `operations`: each declared operation in the order applied, with its product, its method, its source step and its
  target step; `method` is the method of each of the operation's steps joined by `+` in the order the steps run;
- `calendar`: the first day, the last day and the day count of the covered-day calendar, with the sha256 of its date
  list (the covered days as ISO dates, each followed by a newline, encoded as UTF-8);
- `licence`: each statistic the licence covers, by pooling key, with the verdict the licence gives it;
- `rulings`: for each rejected statistic the merge pooled, the `pool` ruling applied, as the selection document holds it
  (decision, writer, justification).

It holds no binding identifier: how a stochastic dataset is tied to the record is not yet settled. It writes no
implementation identity either: the rule runner persists that for every row whose body is registered, so the manifest
records what was assembled and not which code assembled it.

Steps are written as seconds, so a manifest read back carries no pandas type.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import pandas as pd

from multidriver_swg.observed_record_assembly.alignment import DeclaredOperation
from multidriver_swg.observed_record_assembly.source_inputs import ProductDeclaration
from multidriver_swg.run_configuration.selection_artifact import PoolingRuling

__all__ = ["compose_manifest", "write_manifest"]

_AFFIRMATIVE = "pool"


def _seconds(step: pd.Timedelta) -> float:
    """The step as a number of seconds, the form a manifest carries; a step finer than a microsecond keeps its value."""
    return float(step / pd.Timedelta(seconds=1))


def _calendar_summary(calendar: pd.Series) -> dict[str, Any]:
    """The first covered day, the last, their count and the digest of the covered days' ISO dates."""
    if calendar.dtype != bool:
        raise ValueError(f"the calendar must be boolean by day, not {calendar.dtype}")
    covered = pd.DatetimeIndex(calendar.index[calendar.to_numpy()]).sort_values()
    if len(covered) == 0:
        raise ValueError("the calendar covers no day, so the record has nothing to describe")
    days = [day.date().isoformat() for day in covered]
    digest = hashlib.sha256("".join(f"{day}\n" for day in days).encode("utf-8")).hexdigest()
    return {"first_day": days[0], "last_day": days[-1], "day_count": len(days), "sha256": digest}


def compose_manifest(
    *,
    products: Sequence[ProductDeclaration],
    operations: Sequence[DeclaredOperation],
    calendar: pd.Series,
    licence: Mapping[str, str],
    rulings: Mapping[str, PoolingRuling],
) -> dict[str, Any]:
    """Compose the assembly manifest from what the assembly used and decided.

    `products` are the declarations of the delivered products, `operations` the declared operations in the order applied,
    `calendar` the joint covered-day calendar (boolean, indexed by day), `licence` the verdict text of each statistic the
    licence covers by pooling key, and `rulings` the pooling ruling applied for each rejected statistic by pooling key.
    Raises `ValueError` for a ruling whose statistic the licence does not cover, for a ruling whose decision is not
    exactly `pool` (a manifest records pooling that happened), for a ruling filed under a key other than its statistic,
    for an empty verdict and for a calendar that covers no day.
    """
    for key, verdict in licence.items():
        if not isinstance(verdict, str) or not verdict.strip():
            raise ValueError(f"the licence verdict of {key!r} is {verdict!r}: a verdict is non-empty text")
    for key, ruling in rulings.items():
        if key not in licence:
            raise ValueError(f"a ruling is given for {key!r}, which the licence does not cover")
        if ruling.statistic != key:
            raise ValueError(f"the ruling filed under {key!r} is for the statistic {ruling.statistic!r}")
        if ruling.decision != _AFFIRMATIVE:
            raise ValueError(
                f"the ruling for {key!r} decides {ruling.decision!r}, not {_AFFIRMATIVE!r}: only an applied pooling is recorded"
            )
    return {
        "products": [
            {
                "key": str(declaration.identity.key),
                "version": declaration.identity.version,
                "input_step_seconds": _seconds(declaration.step),
            }
            for declaration in products
        ],
        "operations": [
            {
                "op_id": operation.op_id,
                "product": operation.product.value,
                "method": "+".join(step.method.value for step in operation.steps),
                "source_step_seconds": _seconds(operation.source_step),
                "target_step_seconds": _seconds(operation.target_step),
            }
            for operation in operations
        ],
        "calendar": _calendar_summary(calendar),
        "licence": {key: licence[key] for key in sorted(licence)},
        "rulings": {
            key: {
                "decision": ruling.decision,
                "writer": ruling.writer,
                "justification": ruling.justification,
            }
            for key, ruling in sorted(rulings.items())
        },
    }


def write_manifest(path: Path | str, manifest: Mapping[str, Any]) -> None:
    """Write the manifest to `path` as indented JSON ending in a newline."""
    Path(path).write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
