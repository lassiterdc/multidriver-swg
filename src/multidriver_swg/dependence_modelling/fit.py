"""The joint-model fit: one vine per event class, estimated from the copula input under the class's fit setting.

TWO ENTRANCES, ONE CODE PATH. `final_fit` is the post-selection rule: it fits every class of a run under the setting
the run's selection carries, and writes the joint models and the census of the events the fit left out. `refit` fits
one table under one setting and returns the saved form of the result, and it is what a diagnostic calls once per
candidate setting and once per bootstrap replicate. `final_fit` fits each class by calling `refit`, so a refit on a
class's own copula input under the class's own setting is the artifact `final_fit` writes for it, byte for byte.

THE SETTING IS FOUR CONTROLS AND AN OPTIONAL CONDITIONING SET, AND NOTHING ELSE IS CHOSEN. The selection criterion,
the parametric method, the tree criterion and whether the truncation level is selected come from the fit setting; a
non-empty conditioning set is passed as the positions, counted from one, of those statistics in the class's order, so
the library places them last in its sampling order. Every other control keeps the value the library gives it, and the
artifact records the library's complete controls record beside the setting. The one control this module sets itself
is the threshold, held at the legacy 0.01 below.

ONE THREAD, RECORDED. The library reports one thread and an unset count alike as 0, so the controls record cannot show
that a fit ran on one thread; the artifact states it in its own field, taken from `FIT_THREADS`, and its reader
refuses any other count.

THE FIT DRAWS NOTHING. The library's estimation of a vine is deterministic in its input and controls (measured: two
fits of one table under one setting give the same model text), so no seed reaches it. `refit` still takes the
caller's generator and refuses anything else, because the callers that replicate a fit hand every random operation of
a replicate the same generator; it does not read the generator, so a fit never moves the stream a caller draws from.

A REPLICATE YEAR LIST (DR-9). `refit` takes an optional `years` list with the `EventYears` of its table: the input is then
built by concatenating, once per occurrence in the list, the rows of the events of that year, so a year drawn twice
contributes its events twice and a year with no event contributes none (its year of exposure belongs to the rate, not
to a vine). The list is never reduced to a membership filter. The draw of the list belongs to the registered
resampling scheme in `event_occurrence_modelling.observed_occurrence`.

WHAT IS REFUSED, before any library call: a table that is not a two-dimensional array of finite numbers with one column
per statistic, a statistic named twice, a generator that is not one, and a class whose complete events are fewer than
the library needs to estimate a vine at all. The table is used as given: no row is dropped and no value is imputed.
"""

from __future__ import annotations

import json
import tempfile
from collections.abc import Callable, Hashable, Mapping, Sequence
from dataclasses import replace
from pathlib import Path
from typing import Any

import numpy as np
import pyvinecopulib as pv

import multidriver_swg.dependence_modelling.artifact as _artifact
from multidriver_swg.dependence_modelling.artifact import JointModelArtifact
from multidriver_swg.dependence_modelling.census import build_census, write_census
from multidriver_swg.dependence_modelling.fit_input import ClassFitInput
from multidriver_swg.dependence_modelling.sampling import admissible_sets
from multidriver_swg.event_occurrence_modelling.observed_occurrence import (
    EventYears,
    ResamplingError,
    replicate_rows,
)
from multidriver_swg.run_configuration import FitSetting

# Every fit runs on one thread. The thread count is part of the effective controls two fits must share to be
# byte-identical, and the library does not show it in its own record of the controls.
FIT_THREADS = 1

# The threshold the legacy fit set on its controls, held here as a recorded constant and not as a key of the setting.
# The library treats a pair of statistics whose dependence it finds below this level as independent. It is flipped
# only by a measurement on the run's own data that a different level changes the chosen models, and then in this
# line and in the setting's documented keys together.
INDEPENDENCE_THRESHOLD = 0.01

# The fewest rows the library estimates a vine from: it refuses a table of one row, and a table of two or more rows
# fitted under every one of the 48 settings of the closed value sets, for two, three and four statistics.
MINIMUM_EVENTS = 2


class FitError(ValueError):
    """A fit that cannot be run, with the class, the statistic or the counts in its message."""


def _controls(setting: FitSetting, statistics: Sequence[str]) -> pv.FitControlsVinecop:
    controls = pv.FitControlsVinecop(
        num_threads=FIT_THREADS,
        threshold=INDEPENDENCE_THRESHOLD,
        selection_criterion=setting.selection_criterion,
        parametric_method=setting.parametric_method,
        tree_criterion=setting.tree_criterion,
        select_trunc_lvl=setting.select_trunc_lvl,
    )
    if setting.conditioning_set:
        controls.conditioning_set = [statistics.index(name) + 1 for name in setting.conditioning_set]
    return controls


def _setting_record(setting: FitSetting) -> dict[str, Any]:
    return {
        "selection_criterion": setting.selection_criterion,
        "parametric_method": setting.parametric_method,
        "tree_criterion": setting.tree_criterion,
        "select_trunc_lvl": setting.select_trunc_lvl,
        "conditioning_set": list(setting.conditioning_set),
    }


def _require_enough(event_class: str, fitted: int, events: int | None = None) -> None:
    if fitted < MINIMUM_EVENTS:
        counted = f"{fitted} complete events" + (f" of {events} events" if events is not None else "")
        raise FitError(
            f"class {event_class!r}: {counted} are too few to fit a vine, which needs at least "
            f"{MINIMUM_EVENTS} complete events; the class is not fitted and nothing is imputed to reach the number"
        )


def _check_table(event_class: str, statistics: Sequence[str], table: object) -> np.ndarray:
    if len(set(statistics)) != len(statistics) or len(statistics) < 2:
        raise FitError(
            f"class {event_class!r}: a joint model needs at least two distinct statistics, not {list(statistics)}"
        )
    array = np.asarray(table)
    if array.ndim != 2 or array.shape[1] != len(statistics):
        raise FitError(
            f"class {event_class!r}: the table has shape {array.shape}, and a fit takes one column for each of the "
            f"{len(statistics)} statistics {list(statistics)}"
        )
    if array.dtype.kind not in "fiu":
        raise FitError(f"class {event_class!r}: the table holds values of type {array.dtype}, not numbers")
    _require_enough(event_class, array.shape[0])
    bad = np.argwhere(~np.isfinite(array))
    if bad.size:
        row, column = (int(index) for index in bad[0])
        raise FitError(f"class {event_class!r}: row {row}, statistic {statistics[column]!r} is not a finite number")
    return np.ascontiguousarray(array, dtype=float)


def _replicate_table(
    event_class: str, table: np.ndarray, years: Sequence[Hashable] | None, event_years: EventYears | None
) -> np.ndarray:
    """The table of the replicate input for `years`: the rows of each listed year, once per occurrence."""
    if years is None and event_years is None:
        return table
    if years is None or event_years is None:
        raise FitError(
            f"class {event_class!r}: a refit on a year list takes the year list and the event years together"
        )
    array = np.asarray(table)
    if array.ndim != 2:
        return table  # the table check refuses it by shape
    try:
        rows = replicate_rows(array.shape[0], event_years, years)
    except ResamplingError as error:
        raise FitError(f"class {event_class!r}: {error}") from error
    return array[rows]


def refit(
    event_class: str,
    statistics: Sequence[str],
    table: np.ndarray,
    fit_setting: FitSetting,
    generator: np.random.Generator,
    model_role: str = _artifact.EVENT_CLASS_ROLE,
    population: str | None = None,
    years: Sequence[Hashable] | None = None,
    event_years: EventYears | None = None,
) -> JointModelArtifact:
    """The vine of `table` under `fit_setting`, in the saved form of a joint model.

    `table` has one row per complete event and one column per statistic in the order of `statistics`. The generator
    is the caller's; the fit reads none of it. Two calls with equal arguments give equal artifacts.

    `model_role` is the use the fitted copula serves. A `design_storm` fit refuses a declaration holding a time-lag
    statistic, naming it, and an `auxiliary_timing` fit admits the lag; the refusal comes before any library call.
    `population` is the identifier of the eligible-event population the table was read from. When it is given, the
    artifact also records it and the conditioning sets `admissible_sets` returns for the fitted vine, which is what a
    published copula carries; without it the artifact is the saved form it always was.

    `years` is a replicate year list and `event_years` the record year of each row of `table` with every record year of
    the record; together they make the fit's input the concatenated events of the listed years, once per occurrence.
    """
    if not isinstance(generator, np.random.Generator):
        raise TypeError(
            f"refit takes the numpy.random.Generator the calling rule constructed, and was given "
            f"{type(generator).__name__}: no operation of this package takes a source of randomness that is not one"
        )
    if not isinstance(fit_setting, FitSetting):
        raise TypeError(f"refit takes a FitSetting, and was given {type(fit_setting).__name__}")
    statistics = tuple(statistics)
    refusal = _artifact.role_refusal(model_role, statistics)
    if refusal is not None:
        raise FitError(f"class {event_class!r}: {refusal}")
    unknown = [name for name in fit_setting.conditioning_set if name not in statistics]
    if unknown:
        raise FitError(
            f"class {event_class!r}: the fit setting conditions on {unknown}, which are not among {list(statistics)}"
        )
    data = _check_table(event_class, statistics, _replicate_table(event_class, table, years, event_years))
    controls = _controls(fit_setting, statistics)
    try:
        vine = pv.Vinecop.from_data(data, controls=controls)
    except RuntimeError as error:  # the library signals its own refusals untyped
        raise FitError(
            f"class {event_class!r}: the vine library cannot fit the {data.shape[0]} complete events under "
            f"{_setting_record(fit_setting)}: {error}"
        ) from error
    artifact = JointModelArtifact(
        event_class=event_class,
        statistics=statistics,
        fit_setting=_setting_record(fit_setting),
        fit_controls=_artifact.fit_controls_record(controls),
        fit_threads=FIT_THREADS,
        model=json.loads(vine.to_json()),
        model_role=model_role,
    )
    if population is None:
        return artifact
    return replace(artifact, population=population, admissible_sets=admissible_sets(artifact))


def _written_content(artifact: JointModelArtifact) -> dict[str, Any]:
    """What the artifact's writer publishes for it, read back from the text the writer produced."""
    with tempfile.TemporaryDirectory() as folder:
        path = Path(folder) / "artifact.json"
        _artifact.write(path, artifact)
        return json.loads(path.read_text(encoding="utf-8"))


def final_fit(
    fit_inputs: Mapping[str, ClassFitInput],
    event_set: str | Path,
    joint_model_path: str | Path,
    census_path: str | Path,
    generator_for_class: Callable[[str], np.random.Generator],
) -> dict[str, JointModelArtifact]:
    """Fit every class under its own setting and write the joint models and the census; return the artifacts by class.

    `joint_model_path` receives one JSON object keyed by event class whose values are the saved joint models, and
    `census_path` the census of the events each class's fit leaves out, read from `event_set`. Nothing is written
    unless every class is fitted and every check passes: a refusal for one class leaves both files as they were.
    `generator_for_class(name)` gives the generator a class's fit is handed.
    """
    census = build_census(event_set, fit_inputs)
    for name, value in census.items():
        _require_enough(name, value.n_fitted, value.n_events)
    artifacts: dict[str, JointModelArtifact] = {}
    for name, fit_input in fit_inputs.items():
        artifacts[name] = refit(
            name, fit_input.statistics, fit_input.table, fit_input.fit_setting, generator_for_class(name)
        )
    contents = {name: _written_content(artifact) for name, artifact in artifacts.items()}
    write_census(census_path, census, fit_inputs)
    Path(joint_model_path).write_bytes(_artifact.serialise(contents).encode("utf-8"))
    return artifacts


def read_joint_models(path: str | Path) -> dict[str, JointModelArtifact]:
    """The joint models of a `joint_model.json`, keyed by event class, each read as the artifact reader reads one.

    The file is one JSON object keyed by event class. Each class's value is written to a file of its own in a
    temporary folder and read by `artifact.read`, which stays the only parser of one artifact: whatever it refuses
    is refused here with the class named, and so is a value whose own `event_class` is not the key it sits under.
    An empty object gives an empty result.
    """
    try:
        content = json.loads(Path(path).read_text(encoding="utf-8"))
    except json.JSONDecodeError as error:
        raise _artifact.ArtifactError(f"{path} is not JSON: {error}") from error
    if not isinstance(content, dict):
        raise _artifact.ArtifactError(
            f"{path} holds a JSON {type(content).__name__}, and a joint-model file is one object keyed by event class"
        )
    artifacts: dict[str, JointModelArtifact] = {}
    with tempfile.TemporaryDirectory() as folder:
        for name, value in content.items():
            entry = Path(folder) / "artifact.json"
            entry.write_text(_artifact.serialise(value), encoding="utf-8")
            try:
                artifact = _artifact.read(entry)
            except _artifact.ArtifactError as error:
                raise _artifact.ArtifactError(
                    f"class {name!r} of {path}: {str(error).replace(str(entry), 'its entry')}"
                ) from error
            if artifact.event_class != name:
                raise _artifact.ArtifactError(
                    f"class {name!r} of {path} holds the joint model of the class {artifact.event_class!r}"
                )
            artifacts[name] = artifact
    return artifacts


def publish_copulas(artifacts: Mapping[str, JointModelArtifact], folder: str | Path) -> dict[str, Path]:
    """Write each copula to a JSON file of its own, `{identifier}.json` in `folder`, and return the path of each.

    The identifier is the key the artifact sits under. Each artifact must carry its record (the eligible-event
    population identifier and the admissible conditioning sets, which `refit` fills when it is given a population),
    and a copula without one is refused, as is an identifier that is not a plain file name. Every artifact is checked
    before any file is written, so a refusal for one leaves the folder as it was.
    """
    for identifier, artifact in artifacts.items():
        if not identifier or identifier in (".", "..") or Path(identifier).name != identifier or "\\" in identifier:
            raise FitError(f"the copula identifier {identifier!r} is not a plain file name")
        if artifact.population is None or artifact.admissible_sets is None:
            raise FitError(
                f"copula {identifier!r}: it carries no eligible-event population and admissible sets, so it is not "
                "published; fit it with a population"
            )
        with tempfile.TemporaryDirectory() as check:
            _artifact.write(Path(check) / "artifact.json", artifact)
    directory = Path(folder)
    directory.mkdir(parents=True, exist_ok=True)
    paths = {identifier: directory / f"{identifier}.json" for identifier in artifacts}
    for identifier, artifact in artifacts.items():
        _artifact.write(paths[identifier], artifact)
    return paths


__all__ = [
    "FIT_THREADS",
    "INDEPENDENCE_THRESHOLD",
    "MINIMUM_EVENTS",
    "FitError",
    "final_fit",
    "publish_copulas",
    "read_joint_models",
    "refit",
]
