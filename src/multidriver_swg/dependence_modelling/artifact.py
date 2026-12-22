"""The saved joint model of one event class: a writer that checks its own output and the only reader.

An artifact is one JSON object that names the class, the role the model serves, the ordered statistics its vine was
fitted to, the fit setting and the fit controls that produced it, the number of threads the fit ran on, the vine
library and its version, and the library's own JSON for the fitted vine embedded unchanged. Every consumer obtains a
fitted model through `read` and none parses the embedded `model` itself.

THE ROLE DECIDES WHAT THE STATISTICS MAY BE. `event_class` is the existing use and admits any statistic.
`design_storm` defines a return period and admits no time-lag statistic, because a lag is a timing and not a
magnitude of the storm. `auxiliary_timing` admits the lag. The writer and the reader both refuse a statistic list the
role does not admit, naming the statistic.

THE WRITER PUBLISHES ONLY WHAT RELOADS EXACTLY. After building the object it loads the embedded model into the
library, asks the library to write it again, and refuses to publish unless that text, read back, equals the
embedded model. A model the library accepts but does not reproduce is therefore never saved.

THE READER REFUSES WHAT IT DOES NOT KNOW. A schema name or version other than the one below, a library version
other than the installed one (the model text is a statement about one version's behaviour), a fit that ran on
any thread count but one, a role it does not know, and any object whose fields are not the eight required ones
(plus `model_role` when the file carries it) are all refused with the offending value named.

THE BYTES ARE THE WRITER'S. The text is `json.dumps` with sorted keys, compact separators and no ASCII escaping,
plus one trailing newline, so two artifacts of the same content are the same bytes whatever order the caller's
dictionaries were built in.
"""

from __future__ import annotations

import json
from collections.abc import Iterable
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

import numpy as np
import pyvinecopulib as pv

SCHEMA_NAME = "dependence-modelling.joint-model"
SCHEMA_VERSION = 1
LIBRARY_NAME = "pyvinecopulib"

# Every fit runs on one thread, so a file that records another count was not made by this package's fit.
REQUIRED_FIT_THREADS = 1

FIELDS = frozenset(
    {"schema", "event_class", "statistics", "library", "fit_setting", "fit_controls", "fit_threads", "model"}
)

# `model_role` is written only for a role other than `event_class`, so the bytes of every event-class artifact are
# what they were before the role existed, and a file without the field is an event-class model.
OPTIONAL_FIELDS = frozenset({"model_role", "population", "admissible_sets"})

EVENT_CLASS_ROLE = "event_class"
DESIGN_STORM_ROLE = "design_storm"
AUXILIARY_TIMING_ROLE = "auxiliary_timing"
MODEL_ROLES = (EVENT_CLASS_ROLE, DESIGN_STORM_ROLE, AUXILIARY_TIMING_ROLE)

# A statistic is a time-lag statistic when one of its underscore-separated words is `lag` or `lags`, as in `lag`,
# `peak_lag_hours` and `duration_lags`; `flag` and `lagoon` are not.
_LAG_WORDS = frozenset({"lag", "lags"})


class ArtifactError(ValueError):
    """A joint-model artifact that cannot be published or read, with the reason in its message."""


def lag_statistics(statistics: Iterable[str]) -> tuple[str, ...]:
    """The time-lag statistics among `statistics`, in their order."""
    return tuple(name for name in statistics if _LAG_WORDS.intersection(name.split("_")))


def role_refusal(model_role: str, statistics: Iterable[str]) -> str | None:
    """Why `model_role` cannot carry `statistics`, naming the role or the statistic, or `None` when it can."""
    if model_role not in MODEL_ROLES:
        return f"model_role is {model_role!r}, and the roles are {list(MODEL_ROLES)}"
    if model_role == DESIGN_STORM_ROLE:
        lags = lag_statistics(statistics)
        if lags:
            return (
                f"a {DESIGN_STORM_ROLE} model defines a return period and admits no time-lag statistic, "
                f"and the declaration holds {list(lags)}; a lag belongs to an {AUXILIARY_TIMING_ROLE} model"
            )
    return None


def _record_refusal(population: Any, admissible: Any, statistics: Iterable[str]) -> str | None:
    """Why the record of a published copula is not well formed, or `None`: both of its parts are held together."""
    if not isinstance(population, str) or not population:
        return f"population is {population!r}, and a published copula carries a non-empty eligible-event population identifier"
    if not isinstance(admissible, list | tuple) or not all(
        isinstance(names, list | tuple) and all(isinstance(name, str) for name in names) for names in admissible
    ):
        return "admissible_sets is not a list of lists of statistic names"
    known = set(statistics)
    stray = sorted({name for names in admissible for name in names} - known)
    if stray:
        return f"admissible_sets names {stray}, which are not among the statistics {list(statistics)}"
    return None


@dataclass(frozen=True)
class JointModelArtifact:
    """The content of one saved joint model, with the library's fitted vine as its own JSON object."""

    event_class: str
    statistics: tuple[str, ...]
    fit_setting: dict[str, Any]
    fit_controls: dict[str, Any]
    fit_threads: int
    model: dict[str, Any]
    model_role: str = EVENT_CLASS_ROLE
    population: str | None = None
    admissible_sets: tuple[tuple[str, ...], ...] | None = None

    def vinecop(self) -> pv.Vinecop:
        """The fitted vine, loaded through the library from the embedded JSON."""
        return _load_vine(self.model)


def fit_controls_record(controls: pv.FitControlsVinecop) -> dict[str, Any]:
    """The library's own record of `controls` as JSON values, edited in no other way.

    `FitControlsVinecop.to_dict()` holds family enumerations and a weights array, which JSON cannot carry, so an
    enumeration is written as its name and an array as its list; every key and every other value is the
    library's. At the installed version a count of one thread is reported as 0, as an unset count is, which is why
    the artifact records the fit's thread count in `fit_threads` beside this record.
    """
    record: dict[str, Any] = {}
    for key, value in controls.to_dict().items():
        if isinstance(value, np.ndarray):
            value = value.tolist()
        elif isinstance(value, list):
            value = [item.name if hasattr(item, "name") and hasattr(item, "value") else item for item in value]
        elif hasattr(value, "name") and hasattr(value, "value"):
            value = value.name
        record[key] = value
    return record


def serialise(content: dict[str, Any]) -> str:
    """The artifact's text: sorted keys, compact separators, no ASCII escaping and one trailing newline."""
    return json.dumps(content, sort_keys=True, separators=(",", ":"), ensure_ascii=False) + "\n"


def _load_vine(model: dict[str, Any]) -> pv.Vinecop:
    try:
        return pv.Vinecop.from_json(json.dumps(model))
    except Exception as error:  # the library raises its own and untyped errors for a model it cannot load
        raise ArtifactError(f"the embedded model does not load into {LIBRARY_NAME}: {error}") from error


def _require_one_thread(fit_threads: Any) -> None:
    if isinstance(fit_threads, bool) or not isinstance(fit_threads, int) or fit_threads != REQUIRED_FIT_THREADS:
        raise ArtifactError(
            f"fit_threads is {fit_threads!r}, and a fit of this package runs on exactly {REQUIRED_FIT_THREADS} thread"
        )


def write(path: Path | str, artifact: JointModelArtifact) -> None:
    """Write `artifact` to `path` after checking that its model reloads to itself; publish nothing otherwise."""
    _require_one_thread(artifact.fit_threads)
    refusal = role_refusal(artifact.model_role, artifact.statistics)
    if refusal is not None:
        raise ArtifactError(f"event class {artifact.event_class!r}: {refusal}")
    reloaded = json.loads(_load_vine(artifact.model).to_json())
    if reloaded != artifact.model:
        raise ArtifactError(
            f"the model of event class {artifact.event_class!r} does not reload to the text it was written from: "
            f"{LIBRARY_NAME} {pv.__version__} returns a different model for it, so it is not published"
        )
    content = {
        "schema": {"name": SCHEMA_NAME, "version": SCHEMA_VERSION},
        "event_class": artifact.event_class,
        "statistics": list(artifact.statistics),
        "library": {"name": LIBRARY_NAME, "version": pv.__version__},
        "fit_setting": artifact.fit_setting,
        "fit_controls": artifact.fit_controls,
        "fit_threads": artifact.fit_threads,
        "model": artifact.model,
    }
    if artifact.model_role != EVENT_CLASS_ROLE:
        content["model_role"] = artifact.model_role
    if artifact.population is not None or artifact.admissible_sets is not None:
        recorded = _record_refusal(artifact.population, artifact.admissible_sets, artifact.statistics)
        if recorded is not None:
            raise ArtifactError(f"event class {artifact.event_class!r}: {recorded}")
        content["population"] = artifact.population
        content["admissible_sets"] = [list(names) for names in artifact.admissible_sets or ()]
    Path(path).write_bytes(serialise(content).encode("utf-8"))


def read(path: Path | str) -> JointModelArtifact:
    """Read the artifact at `path`, refusing an unknown schema, another library version or a thread count not one."""
    try:
        content = json.loads(Path(path).read_text(encoding="utf-8"))
    except json.JSONDecodeError as error:
        raise ArtifactError(f"{path} is not JSON: {error}") from error
    if not isinstance(content, dict) or not FIELDS <= set(content) <= FIELDS | OPTIONAL_FIELDS:
        found = sorted(content) if isinstance(content, dict) else type(content).__name__
        raise ArtifactError(
            f"{path} does not hold exactly the fields {sorted(FIELDS)} and, optionally, {sorted(OPTIONAL_FIELDS)}: "
            f"it holds {found}"
        )
    schema = content["schema"]
    if not isinstance(schema, dict) or schema.get("name") != SCHEMA_NAME:
        raise ArtifactError(f"{path} names the schema {schema!r}, and only {SCHEMA_NAME!r} is known")
    if schema.get("version") != SCHEMA_VERSION or isinstance(schema.get("version"), bool):
        raise ArtifactError(f"{path} is schema version {schema.get('version')!r}, and only {SCHEMA_VERSION} is known")
    library = content["library"]
    if not isinstance(library, dict) or library.get("name") != LIBRARY_NAME:
        raise ArtifactError(f"{path} names the library {library!r}, and only {LIBRARY_NAME!r} is known")
    if library.get("version") != pv.__version__:
        raise ArtifactError(
            f"{path} was written under {LIBRARY_NAME} {library.get('version')!r} and {pv.__version__} is installed: "
            "a model text is read only under the version that wrote it"
        )
    _require_one_thread(content["fit_threads"])
    for name, kind in (("event_class", str), ("statistics", list), ("fit_setting", dict), ("fit_controls", dict)):
        if not isinstance(content[name], kind):
            raise ArtifactError(f"{path}: {name} is not a {kind.__name__}")
    if not all(isinstance(item, str) for item in content["statistics"]):
        raise ArtifactError(f"{path}: statistics holds a value that is not a string")
    if not isinstance(content["model"], dict):
        raise ArtifactError(f"{path}: model is not a JSON object")
    model_role = content.get("model_role", EVENT_CLASS_ROLE)
    if not isinstance(model_role, str):
        raise ArtifactError(f"{path}: model_role is not a str")
    refusal = role_refusal(model_role, content["statistics"])
    if refusal is not None:
        raise ArtifactError(f"{path}: {refusal}")
    artifact = JointModelArtifact(
        event_class=content["event_class"],
        statistics=tuple(content["statistics"]),
        fit_setting=content["fit_setting"],
        fit_controls=content["fit_controls"],
        fit_threads=content["fit_threads"],
        model=content["model"],
        model_role=model_role,
    )
    population = content.get("population")
    admissible = content.get("admissible_sets")
    if population is not None or admissible is not None:
        recorded = _record_refusal(population, admissible, content["statistics"])
        if recorded is not None:
            raise ArtifactError(f"{path}: {recorded}")
    artifact = replace(
        artifact,
        population=population,
        admissible_sets=None if admissible is None else tuple(tuple(names) for names in admissible),
    )
    artifact.vinecop()
    return artifact
