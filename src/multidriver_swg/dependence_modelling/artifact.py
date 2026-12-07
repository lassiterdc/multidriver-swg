"""The saved joint model of one event class: a writer that checks its own output and the only reader.

An artifact is one JSON object that names the class and the ordered statistics its vine was fitted to, the
fit setting and the fit controls that produced it, the number of threads the fit ran on, the vine library and
its version, and the library's own JSON for the fitted vine embedded unchanged. Every consumer obtains a fitted
model through `read` and none parses the embedded `model` itself.

THE WRITER PUBLISHES ONLY WHAT RELOADS EXACTLY. After building the object it loads the embedded model into the
library, asks the library to write it again, and refuses to publish unless that text, read back, equals the
embedded model. A model the library accepts but does not reproduce is therefore never saved.

THE READER REFUSES WHAT IT DOES NOT KNOW. A schema name or version other than the one below, a library version
other than the installed one (the model text is a statement about one version's behaviour), a fit that ran on
any thread count but one, and any object whose fields are not exactly the eight below are all refused with the
offending value named.

THE BYTES ARE THE WRITER'S. The text is `json.dumps` with sorted keys, compact separators and no ASCII escaping,
plus one trailing newline, so two artifacts of the same content are the same bytes whatever order the caller's
dictionaries were built in.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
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


class ArtifactError(ValueError):
    """A joint-model artifact that cannot be published or read, with the reason in its message."""


@dataclass(frozen=True)
class JointModelArtifact:
    """The content of one saved joint model, with the library's fitted vine as its own JSON object."""

    event_class: str
    statistics: tuple[str, ...]
    fit_setting: dict[str, Any]
    fit_controls: dict[str, Any]
    fit_threads: int
    model: dict[str, Any]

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
    Path(path).write_bytes(serialise(content).encode("utf-8"))


def read(path: Path | str) -> JointModelArtifact:
    """Read the artifact at `path`, refusing an unknown schema, another library version or a thread count not one."""
    try:
        content = json.loads(Path(path).read_text(encoding="utf-8"))
    except json.JSONDecodeError as error:
        raise ArtifactError(f"{path} is not JSON: {error}") from error
    if not isinstance(content, dict) or set(content) != FIELDS:
        found = sorted(content) if isinstance(content, dict) else type(content).__name__
        raise ArtifactError(f"{path} does not hold exactly the fields {sorted(FIELDS)}: it holds {found}")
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
    artifact = JointModelArtifact(
        event_class=content["event_class"],
        statistics=tuple(content["statistics"]),
        fit_setting=content["fit_setting"],
        fit_controls=content["fit_controls"],
        fit_threads=content["fit_threads"],
        model=content["model"],
    )
    artifact.vinecop()
    return artifact
