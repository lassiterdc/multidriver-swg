"""The three joint models of the original study, read from the files it stored, and the test that they agree with a re-fit.

The original run fitted one vine per event type, saved each as the vine library's own JSON text, and later loaded the three
files to draw from them with a fixed seed. Two routes regenerate that run on the current library, and both are built here:
read the stored files and draw from them with the original seed, and re-fit the original copula input and compare the
result with the stored model. The comparison is what tells a reader whether the re-fit alone would have regenerated the
draws, which only the stored files can do without it.

THE LOCATION IS A PATH KEY. The stored files live on the estate's machine, and a path to them written in this package would
publish that machine's layout. The caller therefore gives a path key and the binding document that answers it, and this
module resolves the key through the toolkit's resolver and writes no estate vocabulary. The key names the folder that holds
the three files. A key the document does not bind is refused by the resolver with the document and its keys named, and a
caller that must go on without the files (a test on a machine without the estate) catches that refusal and says why it is
skipping; nothing here falls back to another location.

THE FILES ARE THE LIBRARY'S OWN TEXT, NOT AN ARTIFACT. A stored file is the JSON the vine library wrote, with none of the
fields of a joint-model artifact, so it is read with the library's own loader and not through the artifact reader, which
refuses any file that lacks those fields. This module is the one place a stored file is parsed.

THE ORIGINAL SEED IS A LITERAL. The legacy draw passes `seeds=[24]` to the library's `simulate`, the library's own seeding,
because only that form regenerates the legacy draws. That departure from the seed contract is confined to this module, which
is the pre-refactor side. The library's `simulate` is the deprecated alias of `sample` and returns what `sample` returns
under the same seed and thread count, which a test pins, so a draw here makes the original call. The library warns that
`simulate` is deprecated, and this module silences that one warning for the call it makes and for no other. Every call
names one thread.

THE AGREEMENT IS COMPARED LEAF BY LEAF. A stored model and a re-fitted one agree when their JSON objects have the same
fields and the same text values (families, rotations, structure), and they differ in the numbers by at most a stated
amount. Equal objects are `identical`. The comparison also draws the same number of vectors from each under the original
seed and reports how far apart the draws are, because the draws are what the original run used.

THE ORIGINAL COPULA INPUT is read through a second path key, bound to the folder that holds `{type}_empirical_vs_fitted.csv`, as
the legacy reader builds it: the fitted distribution function values (`cdf_fit`) of each observation (`observation_id`) under
each statistic (`data`), one column per statistic and one row per observation, the columns and the rows in the order pandas'
`pivot` gives them (ascending), and every row with a value missing dropped. It is read with the standard library's csv reader
and refuses a missing file by name. `ORIGINAL_FIT_SETTINGS` holds the fit setting the original run selected for each event
type, which is the name of the control-test file each stored file is a byte copy of, so a re-fit of that input under that
setting is the other route to the same models.
"""

from __future__ import annotations

import csv
import json
import math
import warnings
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
import pyvinecopulib as pv

from multidriver_swg.dependence_modelling.artifact import JointModelArtifact
from multidriver_swg.run_configuration import FitSetting
from multidriver_swg.run_configuration.path_resolver import PathBindings, PathKey, resolve

# Every call of the vine library that draws runs on one thread, as the draws of the current side do.
DRAW_THREADS = 1

# The literal the legacy draw seeded the library with (`random_seed = 24`).
LEGACY_SEED = 24

# The event types of the original run, each with a stored model file named `vinecop_params_{type}.json`; the
# original run's own event-table keys name those files (DQ-1).
STORED_MODEL_TYPES = ("compound_events", "rain_events", "surge_events")

# The fit setting the original run selected for each event type: the criterion, the estimation method and the tree criterion
# of the control-test fit each stored file copies, and whether the truncation level was selected.
ORIGINAL_FIT_SETTINGS = {
    "compound_events": FitSetting("loglik", "mle", "hoeffd", False),
    "rain_events": FitSetting("loglik", "mle", "tau", False),
    "surge_events": FitSetting("loglik", "mle", "tau", True),
}

# The columns of `{type}_empirical_vs_fitted.csv` the legacy reader keeps.
_INPUT_COLUMNS = ("observation_id", "data", "cdf_fit")
_MISSING_TEXT = frozenset({"", "na", "nan", "null", "none"})


class StoredModelsError(ValueError):
    """A stored model that cannot be read, or an agreement that cannot be computed, with the file or reason in its message."""


@dataclass(frozen=True)
class StoredModel:
    """One stored joint model: the event type, the file it was read from, the library's JSON text and the loaded vine."""

    event_type: str
    path: Path
    text: str
    vine: pv.Vinecop

    def content(self) -> dict[str, Any]:
        """The model as the JSON object the library wrote."""
        return json.loads(self.text)


@dataclass(frozen=True)
class Agreement:
    """How closely a stored model and a re-fitted one agree.

    - `identical` — the two JSON objects are equal.
    - `same_structure` — the two have the same fields at every position and the same text value (family, rotation,
      structure label) at every text position, so only numbers may differ.
    - `max_parameter_difference` — the largest absolute difference between corresponding numbers; infinite when the
      structures differ, because there is then no correspondence.
    - `max_draw_difference` — the largest absolute difference between the two models' draws of `n_draws` vectors under
      the original seed.
    """

    identical: bool
    same_structure: bool
    max_parameter_difference: float
    n_draws: int
    max_draw_difference: float

    def agrees(self, tolerance: float) -> bool:
        """Whether the structures match and every number and every draw differs by at most `tolerance`."""
        return (
            self.same_structure and self.max_parameter_difference <= tolerance and self.max_draw_difference <= tolerance
        )


def stored_file_name(event_type: str) -> str:
    """The name the original run gave the stored file of `event_type`."""
    return f"vinecop_params_{event_type}.json"


def read_stored_models(key: PathKey, bindings: PathBindings, document_path: str | Path) -> dict[str, StoredModel]:
    """The three stored models, keyed by event type, from the folder `key` is bound to in `bindings`.

    A key the document does not bind raises the resolver's own refusal. A missing file, and a file the library cannot
    load, are refused naming the file. No file is read for a folder that holds fewer than the three.
    """
    folder = resolve(key, bindings, document_path)
    paths = {event_type: folder / stored_file_name(event_type) for event_type in STORED_MODEL_TYPES}
    missing = [str(path) for path in paths.values() if not path.is_file()]
    if missing:
        raise StoredModelsError(
            f"the folder bound to the path key '{key}' lacks {missing}: the three stored model files of the original "
            f"run are {[stored_file_name(event_type) for event_type in STORED_MODEL_TYPES]}"
        )
    models: dict[str, StoredModel] = {}
    for event_type, path in paths.items():
        text = path.read_text(encoding="utf-8")
        try:
            json.loads(text)
            vine = pv.Vinecop.from_json(text)
        except (json.JSONDecodeError, RuntimeError, ValueError) as error:
            raise StoredModelsError(f"{path} does not load as a vine copula model: {error}") from error
        models[event_type] = StoredModel(event_type, path, text, vine)
    return models


@dataclass(frozen=True)
class OriginalInput:
    """The original copula input of one event type: its statistics in column order and its table, one row per complete observation."""

    event_type: str
    statistics: tuple[str, ...]
    table: np.ndarray


def copula_input_file_name(event_type: str) -> str:
    """The name the original run gave the file the copula input of `event_type` is read from."""
    return f"{event_type}_empirical_vs_fitted.csv"


def _ordered(values: set[str]) -> list[str]:
    """`values` in the order pandas gives an index: numbers by value when every one is a number, otherwise by text."""
    for kind in (int, float):
        try:
            return sorted(values, key=kind)
        except ValueError:
            continue
    return sorted(values)


def _read_original_input(event_type: str, path: Path) -> OriginalInput:
    """The pivot of one file: `cdf_fit` by `observation_id` and `data`, rows with a missing value dropped."""
    with path.open(encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        lacking = [name for name in _INPUT_COLUMNS if name not in (reader.fieldnames or ())]
        if lacking:
            raise StoredModelsError(
                f"{path} lacks the columns {lacking}, which the legacy reader of the copula input needs"
            )
        cells: dict[tuple[str, str], float] = {}
        for number, row in enumerate(reader, start=2):
            key = (row["observation_id"], row["data"])
            if key in cells:
                raise StoredModelsError(
                    f"{path} line {number} repeats the observation {key[0]!r} under the statistic {key[1]!r}, "
                    "which a pivot cannot place"
                )
            text = row["cdf_fit"].strip()
            if text.lower() in _MISSING_TEXT:
                cells[key] = math.nan
                continue
            try:
                cells[key] = float(text)
            except ValueError as error:
                raise StoredModelsError(
                    f"{path} line {number} holds the cdf_fit {text!r}, which is not a number"
                ) from error
    if not cells:
        raise StoredModelsError(f"{path} holds no observation")
    statistics = tuple(sorted({data for _, data in cells}))
    observations = _ordered({observation for observation, _ in cells})
    rows = [[cells.get((observation, name), math.nan) for name in statistics] for observation in observations]
    table = np.array([row for row in rows if not any(math.isnan(value) for value in row)], dtype=float)
    if table.size == 0:
        raise StoredModelsError(f"{path} holds no observation with a value under every statistic")
    table.flags.writeable = False
    return OriginalInput(event_type, statistics, table)


def read_original_copula_input(
    key: PathKey, bindings: PathBindings, document_path: str | Path
) -> dict[str, OriginalInput]:
    """The original copula input of each event type, keyed by event type, from the folder `key` is bound to in `bindings`.

    A key the document does not bind raises the resolver's own refusal. A folder that lacks a file is refused naming the
    file, and no file is read for a folder that holds fewer than the three.
    """
    folder = resolve(key, bindings, document_path)
    paths = {event_type: folder / copula_input_file_name(event_type) for event_type in STORED_MODEL_TYPES}
    missing = [str(path) for path in paths.values() if not path.is_file()]
    if missing:
        raise StoredModelsError(
            f"the folder bound to the path key '{key}' lacks {missing}: the original copula input is "
            f"{[copula_input_file_name(event_type) for event_type in STORED_MODEL_TYPES]}"
        )
    return {event_type: _read_original_input(event_type, path) for event_type, path in paths.items()}


def legacy_draws(model: StoredModel | pv.Vinecop, n: int) -> np.ndarray:
    """`n` vectors drawn as the original run drew them: the library's own seeding with the literal seed, on one thread.

    The call is the library's `simulate`, the form the original code used. The library's deprecation warning for that call
    is silenced inside this function and nowhere else, so the caller sees no warning from it, and the draws equal those of
    `sample` at the same seed and thread count.
    """
    if isinstance(n, bool) or not isinstance(n, int | np.integer) or n < 1:
        raise StoredModelsError(f"the number of vectors is {n!r}, and a draw is of a whole number of at least one")
    vine = model.vine if isinstance(model, StoredModel) else model
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", DeprecationWarning)
        return np.asarray(vine.simulate(int(n), seeds=[LEGACY_SEED], num_threads=DRAW_THREADS))


def _leaves(node: Any, path: tuple[Any, ...] = ()) -> Iterator[tuple[tuple[Any, ...], Any]]:
    """Every leaf of a JSON object with the path to it, objects by key and lists by position."""
    if isinstance(node, Mapping):
        for key in sorted(node):
            yield from _leaves(node[key], (*path, key))
    elif isinstance(node, list):
        for position, item in enumerate(node):
            yield from _leaves(item, (*path, position))
    else:
        yield path, node


def _is_number(value: Any) -> bool:
    return isinstance(value, int | float) and not isinstance(value, bool)


def compare_models(stored: StoredModel, refitted: JointModelArtifact, n_draws: int) -> Agreement:
    """How closely `stored` and the re-fit `refitted` agree, in their JSON leaves and in `n_draws` draws under the original seed."""
    left = dict(_leaves(stored.content()))
    right = dict(_leaves(refitted.model))
    same_paths = left.keys() == right.keys()
    same_text = same_paths and all(left[path] == right[path] for path in left if not _is_number(left[path]))
    same_numbers_kind = same_paths and all(_is_number(left[path]) == _is_number(right[path]) for path in left)
    same_structure = same_paths and same_text and same_numbers_kind
    if same_structure:
        gaps = [abs(float(left[path]) - float(right[path])) for path in left if _is_number(left[path])]
        parameter_difference = max(gaps, default=0.0)
    else:
        parameter_difference = float("inf")
    stored_draws = legacy_draws(stored, n_draws)
    refitted_draws = legacy_draws(refitted.vinecop(), n_draws)
    draw_difference = (
        float(np.max(np.abs(stored_draws - refitted_draws)))
        if stored_draws.shape == refitted_draws.shape
        else float("inf")
    )
    return Agreement(
        identical=stored.content() == refitted.model,
        same_structure=same_structure,
        max_parameter_difference=parameter_difference,
        n_draws=int(n_draws),
        max_draw_difference=draw_difference,
    )


__all__ = [
    "DRAW_THREADS",
    "LEGACY_SEED",
    "ORIGINAL_FIT_SETTINGS",
    "STORED_MODEL_TYPES",
    "Agreement",
    "OriginalInput",
    "StoredModel",
    "StoredModelsError",
    "compare_models",
    "copula_input_file_name",
    "legacy_draws",
    "read_original_copula_input",
    "read_stored_models",
    "stored_file_name",
]
