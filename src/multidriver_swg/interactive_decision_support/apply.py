"""The apply command: one decision fragment in, the run's documents changed together or not at all.

`apply_fragment(fragment_path, run_dir)` reads the TOML fragment a decision page emits and writes the choice it states
into the document its judgement row targets. It runs in three phases, and only the last writes anything durable.

CHECK writes nothing and refuses (`EXIT_REFUSED`) on the first failure, naming it:

1. the fragment parses (`tomllib`) and states a `header` (`judgement`, `writer`, `evidence`) and a `body` (`selected`,
   optionally `entry_type` and `justification`, and the `choice` table naming each of the row's choice-key fields);
2. the header's judgement is a row of `JUDGEMENTS`, and the header's evidence records are exactly the row's;
3. each record's sha256 under `run_dir` equals the header's, so a fragment made from another run's evidence, or from
   evidence rebuilt since the page was made, is refused naming the judgement, the record and both digests;
4. `run_dir/run_start.json` is read and the configuration it names is loaded and its path keys resolved, which gives
   the selection document's path;
5. each chosen identifier is a candidate of the row's evidence under the fragment's own choice key (`candidates`),
   composite rows member by member, and a refusal names the other key where the identifier is a candidate only there.

STAGE writes nothing durable. A selection-document row stages its address with `stage_address`; a main-configuration row
(`thresholds`, `exclusion`) stages its selection-document record (its justification when a note is given, and always its
evidence digests at `thresholds.{variable}` or `exclusion.run`) and, only when the configured value differs from the choice,
its table edit with `stage_event_definition_table`, whose validator loads the proposed configuration and reads its event
definitions, so both proposed files are valid before either is committed. A failure discards what was staged.

COMMIT renames the selection document, then the configuration. A rename that fails returns `EXIT_WRITE_FAILED` naming the
target and discards what is still staged. The one state a failed configuration commit can leave is a justification whose
`choice` differs from the value in force, which the run report shows as no note. Applying the value already in force with a
new note stages no table edit and replaces only the note.

The justification of an address is keyed `{judgement}.{choice key}` (`thresholds.rain`, `exclusion.run`), and its `choice`
is `canonical_choice` of the value written (the value already in force when it is unchanged), the spelling the report
compares with the choice in force.

Not established: that the chosen value suits the run, which only the person choosing can judge; that the evidence the
fragment names is the evidence the person saw, beyond its digest; and that two applies do not run at once, which no rename
can arbitrate.
"""

from __future__ import annotations

import argparse
import hashlib
import math
import sys
import tomllib
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Any

import tomlkit

from multidriver_swg.combined_event_identification.configuration import (
    EVENT_DEFINITION_TABLE,
    EXCLUSIONS,
    ConfigurationError,
    stage_event_definition_table,
    threshold_address,
)
from multidriver_swg.event_frequency_assessment.checkpoint import read_event_definitions
from multidriver_swg.interactive_decision_support.candidates import (
    FREQUENCY_JOIN,
    POOLING_DECISIONS,
    CandidateError,
    Domain,
    number_text,
    read_candidates,
)
from multidriver_swg.interactive_decision_support.judgements import JUDGEMENTS, Judgement
from multidriver_swg.interactive_decision_support.views import COMPOSITE_ROWS
from multidriver_swg.run_configuration.main_configuration import (
    MainConfiguration,
    MainConfigurationError,
    run_values_file,
)
from multidriver_swg.run_configuration.path_resolver import PathResolutionError, resolve_path_keys
from multidriver_swg.run_configuration.selection_artifact import SelectionArtifactError
from multidriver_swg.run_configuration.selection_update import (
    JUSTIFICATIONS,
    STAMP_INPUTS,
    StagedWrite,
    stage_address,
    stage_selection,
)
from multidriver_swg.workflow.cli import EXIT_COMPLETED, EXIT_REFUSED, EXIT_WRITE_FAILED
from multidriver_swg.workflow.run_start import RUN_START_FILE, RunStartError, read_run_start

_HEADER_KEYS = ("judgement", "writer", "evidence")
_BODY_KEYS = ("entry_type", "selected", "justification", "choice")

# The rows whose target is the main configuration's event-definition table; every other row writes the selection document.
_CONFIGURATION_ROWS = ("thresholds", "exclusion")

# The setting-key spelling the dependence diagnostics publish: `{criterion}|{method}|{tree}|truncation={bool}|conditioning={names}`.
_SETTING_FIELDS = ("selection_criterion", "parametric_method", "tree_criterion")


class _RefusalError(Exception):
    """A failure of the check or stage phase; its text is the whole report."""


@dataclass
class _Plan:
    """What the check phase decided: the row, its choice, the files and the evidence the writes are made from."""

    row: Judgement
    key: tuple[str, ...]
    selected: tuple[str, ...]
    writer: str
    justification: str | None
    evidence: tuple[tuple[str, str], ...]
    run_dir: Path
    configuration_path: Path
    selection_path: Path


def select_apply(words: Sequence[str]) -> int:
    """Run `select apply FRAGMENT RUN_DIR` for the console command and return the apply's exit band.

    A usage error is `argparse`'s own `SystemExit(2)`, which is the refusal band.
    """
    parser = argparse.ArgumentParser(
        prog="multidriver-swg select apply",
        description="Write the choice a decision page's fragment states into the run's configuration or selection document.",
    )
    parser.add_argument("fragment", help="the path of the TOML fragment the decision page emitted")
    parser.add_argument("run_dir", help="the run output directory, which holds run_start.json and the evidence records")
    arguments = parser.parse_args(words)
    return apply_fragment(arguments.fragment, arguments.run_dir)


def apply_fragment(fragment_path: str | Path, run_dir: str | Path) -> int:
    """Apply the fragment at `fragment_path` to the run in `run_dir` and return the command's exit band.

    `EXIT_COMPLETED` when the choice is written, `EXIT_REFUSED` when the check or the staging refuses (nothing is
    written and no `.partial` file is left), `EXIT_WRITE_FAILED` when a rename fails.
    """
    staged: list[StagedWrite] = []
    try:
        plan = _check(Path(fragment_path), Path(run_dir))
        staged = _stage(plan)
    except _RefusalError as refusal:
        _discard(staged)
        print(str(refusal), file=sys.stderr)
        return EXIT_REFUSED
    return _commit(plan, staged)


def _commit(plan: _Plan, staged: Sequence[StagedWrite]) -> int:
    """Rename each staged file over its target in order; stop at the first failure and discard the rest."""
    for position, write in enumerate(staged):
        try:
            write.commit()
        except Exception as error:  # a rename failing, for whatever reason, is one outcome: the target was not replaced
            _discard(staged[position:])
            print(
                f"the write of {write.target} failed, so the judgement {plan.row.key!r} was not completely applied: "
                f"{error}",
                file=sys.stderr,
            )
            return EXIT_WRITE_FAILED
    written = ", ".join(str(write.target) for write in staged) or "nothing: the choice is already in force"
    print(f"applied the judgement {plan.row.key!r} for {'/'.join(plan.key)}: {written}")
    return EXIT_COMPLETED


def _discard(staged: Sequence[StagedWrite]) -> None:
    for write in staged:
        write.discard()


# --- CHECK ---------------------------------------------------------------------------------------------------------------


def _check(fragment_path: Path, run_dir: Path) -> _Plan:
    document = _parse_fragment(fragment_path)
    header, body = document["header"], document["body"]
    row = _row(header["judgement"], fragment_path)
    evidence = _verified_evidence(row, header["evidence"], run_dir)
    configuration_path, selection_path = _run_paths(run_dir)
    key = _choice_key(row, body["choice"])
    selected = _selected(row, body["selected"])
    records = {PurePosixPath(path).name: run_dir / path for path, _ in evidence}
    try:
        domains = read_candidates(row, records)
    except CandidateError as error:
        raise _RefusalError(f"the judgement {row.key!r} cannot read its evidence: {error}") from error
    _require_candidates(row, key, selected, domains)
    return _Plan(
        row=row,
        key=key,
        selected=selected,
        writer=header["writer"],
        justification=body.get("justification"),
        evidence=evidence,
        run_dir=run_dir,
        configuration_path=configuration_path,
        selection_path=selection_path,
    )


def _parse_fragment(path: Path) -> dict[str, Any]:
    try:
        document = tomllib.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError) as error:
        raise _RefusalError(f"the fragment {path} cannot be read: {error}") from error
    except tomllib.TOMLDecodeError as error:
        raise _RefusalError(f"the fragment {path} is not TOML: {error}") from error
    where = f"the fragment {path}"
    _require_keys(document, ("header", "body"), ("header", "body"), where)
    header, body = document["header"], document["body"]
    _require_table(header, "header", where)
    _require_table(body, "body", where)
    _require_keys(header, _HEADER_KEYS, _HEADER_KEYS, f"{where} header")
    _require_keys(body, ("selected", "choice"), _BODY_KEYS, f"{where} body")
    for name in ("judgement", "writer"):
        if not isinstance(header[name], str) or not header[name].strip():
            raise _RefusalError(f"{where} header.{name} is {header[name]!r}: it is non-empty text")
    if not isinstance(header["evidence"], list) or not header["evidence"]:
        raise _RefusalError(
            f"{where} header.evidence is {header['evidence']!r}: it is a non-empty list of {{path, sha256}}"
        )
    for position, record in enumerate(header["evidence"]):
        if (
            not isinstance(record, dict)
            or set(record) != {"path", "sha256"}
            or not all(isinstance(value, str) and value for value in record.values())
        ):
            raise _RefusalError(
                f"{where} header.evidence[{position}] is {record!r}: it is a table of path and sha256 text"
            )
    if "justification" in body and not isinstance(body["justification"], str):
        raise _RefusalError(f"{where} body.justification is {body['justification']!r}: it is text")
    if not isinstance(body["selected"], list) or not all(isinstance(item, str) for item in body["selected"]):
        raise _RefusalError(f"{where} body.selected is {body['selected']!r}: it is a list of text")
    _require_table(body["choice"], "body.choice", where)
    return document


def _require_table(value: object, name: str, where: str) -> None:
    if not isinstance(value, dict):
        raise _RefusalError(f"{where} {name} is {value!r}: it is a table")


def _require_keys(table: Mapping[str, object], required: Sequence[str], allowed: Sequence[str], where: str) -> None:
    missing = [name for name in required if name not in table]
    if missing:
        raise _RefusalError(f"{where} omits {', '.join(repr(name) for name in missing)}")
    extra = sorted(set(table) - set(allowed))
    if extra:
        raise _RefusalError(f"{where} carries {', '.join(repr(name) for name in extra)}, which the form does not name")


def _row(judgement: str, fragment_path: Path) -> Judgement:
    for row in JUDGEMENTS:
        if row.key == judgement:
            return row
    known = ", ".join(repr(row.key) for row in JUDGEMENTS)
    raise _RefusalError(f"the fragment {fragment_path} names the judgement {judgement!r}, which is none of {known}")


def _verified_evidence(
    row: Judgement, recorded: Sequence[Mapping[str, str]], run_dir: Path
) -> tuple[tuple[str, str], ...]:
    """The header's evidence as `(run-relative path, sha256)`, once it names the row's records and each digest matches."""
    names = [PurePosixPath(record["path"]).name for record in recorded]
    if sorted(names) != sorted(row.evidence_records):
        raise _RefusalError(
            f"the judgement {row.key!r} is decided on the records {', '.join(sorted(row.evidence_records))}, and the "
            f"fragment's evidence names {', '.join(sorted(names))}"
        )
    verified: list[tuple[str, str]] = []
    for record in recorded:
        relative = PurePosixPath(record["path"])
        if relative.is_absolute() or ".." in relative.parts:
            raise _RefusalError(
                f"the judgement {row.key!r} names the record {record['path']!r}: an evidence path is relative to the run "
                "and stays inside it"
            )
        target = run_dir / relative
        try:
            digest = hashlib.sha256(target.read_bytes()).hexdigest()
        except OSError as error:
            raise _RefusalError(
                f"the judgement {row.key!r} record {relative.name!r} cannot be read under the run at {target}: {error}"
            ) from error
        if digest != record["sha256"]:
            raise _RefusalError(
                f"the judgement {row.key!r} record {relative.name!r} was made on other evidence: the fragment's digest is "
                f"{record['sha256']} and the run's {target} is {digest}"
            )
        verified.append((str(relative), digest))
    return tuple(verified)


def _run_paths(run_dir: Path) -> tuple[Path, Path]:
    """The main configuration's path and the selection document's, from the run-start record and its path keys."""
    record_path = run_dir / RUN_START_FILE
    try:
        record = read_run_start(record_path)
        configuration_path = Path(record.main_configuration)
        keys = resolve_path_keys(MainConfiguration.load(configuration_path))
    except (RunStartError, MainConfigurationError, PathResolutionError, OSError, UnicodeDecodeError) as error:
        raise _RefusalError(f"the run-start record {record_path} cannot be used: {error}") from error
    return configuration_path, keys["selection"]


def _choice_key(row: Judgement, choice: Mapping[str, object]) -> tuple[str, ...]:
    if sorted(choice) != sorted(row.choice_key):
        raise _RefusalError(
            f"the judgement {row.key!r} is chosen under {', '.join(repr(name) for name in row.choice_key)}, and the "
            f"fragment's choice names {', '.join(repr(name) for name in sorted(choice))}"
        )
    key: list[str] = []
    for name in row.choice_key:
        value = choice[name]
        if not isinstance(value, str) or not value:
            raise _RefusalError(f"the judgement {row.key!r} choice {dict(choice)!r} states each key as non-empty text")
        key.append(value)
    return tuple(key)


def _selected(row: Judgement, selected: Sequence[str]) -> tuple[str, ...]:
    if not selected:
        raise _RefusalError(f"the judgement {row.key!r} states no choice: body.selected is empty")
    if len(set(selected)) != len(selected):
        raise _RefusalError(
            f"the judgement {row.key!r} chooses {', '.join(map(repr, selected))}: a choice is named once"
        )
    if row.key not in COMPOSITE_ROWS and len(selected) != 1:
        raise _RefusalError(
            f"the judgement {row.key!r} chooses one value, and the fragment selects {len(selected)}: "
            f"{', '.join(map(repr, selected))}"
        )
    return tuple(selected)


def _require_candidates(
    row: Judgement,
    key: tuple[str, ...],
    selected: Sequence[str],
    domains: Mapping[tuple[str, ...], Domain],
) -> None:
    """Refuse a chosen identifier that is no candidate of the fragment's own key, naming the other key that offers it."""
    if key not in domains:
        offered = ", ".join("/".join(other) for other in sorted(domains)) or "none"
        raise _RefusalError(
            f"the judgement {row.key!r} has no candidates under {'/'.join(key)!r}; its evidence offers {offered}"
        )
    for identifier in selected:
        why = domains[key].refusal(identifier)
        if why is None:
            continue
        elsewhere = [other for other, domain in domains.items() if other != key and domain.refusal(identifier) is None]
        hint = f"; it is a candidate under {'/'.join(elsewhere[0])!r}" if elsewhere else ""
        raise _RefusalError(f"the judgement {row.key!r} under {'/'.join(key)!r}: {why}{hint}")


# --- STAGE ---------------------------------------------------------------------------------------------------------------


def _stage(plan: _Plan) -> list[StagedWrite]:
    """Stage every write of the plan, validated and uncommitted; discard what was staged when a later one refuses."""
    staged: list[StagedWrite] = []
    try:
        if plan.row.key in _CONFIGURATION_ROWS:
            _stage_configuration_row(plan, staged)
        else:
            address, entry = _selection_entry(plan)
            staged.append(_stage_selection_address(plan, address, entry))
    except (
        SelectionArtifactError,
        ConfigurationError,
        MainConfigurationError,
        PathResolutionError,
        CandidateError,
        OSError,
        UnicodeDecodeError,
        ValueError,
        tomllib.TOMLDecodeError,
    ) as error:
        _discard(staged)
        raise _RefusalError(
            f"the judgement {plan.row.key!r} cannot be applied, and nothing was written: {error}"
        ) from error
    except _RefusalError:
        _discard(staged)
        raise
    return staged


def _stage_selection_address(plan: _Plan, address: tuple[str, ...], entry: object) -> StagedWrite:
    return stage_address(
        plan.selection_path,
        address=address,
        entry=entry,
        evidence=plan.evidence,
        writer=plan.writer,
        justification=plan.justification,
    )


def _stage_configuration_row(plan: _Plan, staged: list[StagedWrite]) -> None:
    """Stage a threshold or an exclusions change and the note beside it, appending each to `staged` as it is made.

    The configuration is staged only when its value differs from the one in force. `staged` is the caller's list, so a
    refusal after the first write is staged still leaves the caller holding it to discard.
    """
    tables_path = run_values_file(plan.configuration_path)
    held = tomllib.loads(tables_path.read_text(encoding="utf-8")).get(EVENT_DEFINITION_TABLE, {})
    if plan.row.key == "thresholds":
        variable = plan.key[0]
        value = float(number_text(plan.selected[0]))
        in_force = _threshold_in_force(held, variable)
        changes = in_force is None or float(in_force) != value
        entry: object = value if changes else in_force
        edit: dict[str, Any] = {"threshold": (variable, value)}
    else:
        exclusions = _exclusions(plan.selected)
        in_force = held.get(EXCLUSIONS)
        changes = in_force != exclusions
        entry = exclusions if changes else in_force
        edit = {"exclusions": exclusions}
    address = (plan.row.key, *plan.key)
    has_note = plan.justification is not None and bool(plan.justification.strip())
    if plan.selection_path.is_file():
        if has_note:
            staged.append(_stage_selection_address(plan, address, entry))
        else:
            staged.append(_stage_selection_evidence(plan, address))
    elif has_note:
        raise _RefusalError(
            f"the judgement {plan.row.key!r} states a justification, which is recorded in the selection document, and "
            f"the run's selection document {plan.selection_path} does not exist: write the document first or leave the "
            "note out"
        )
    if changes:

        def validate(proposed: Path) -> None:
            if tables_path == plan.configuration_path:
                _validate_configuration(proposed)
            else:
                _validate_configuration(plan.configuration_path, run_definition=proposed)

        staged.append(stage_event_definition_table(tables_path, validate=validate, **edit))
    return staged


def _stage_selection_evidence(plan: _Plan, address: tuple[str, ...]) -> StagedWrite:
    """Stage a main-configuration row's evidence digests at its selection-document address and clear any old note.

    The record exists so a reader, and the decision page, can compare the evidence an applied choice was confirmed on
    with the evidence the run holds, even when the applicant wrote no note and the value did not change.
    """
    spelling = ".".join(address)
    records = tomlkit.array()
    for path, digest in plan.evidence:
        record = tomlkit.inline_table()
        record.update({"path": path, "sha256": digest})
        records.append(record)
    return stage_selection(
        plan.selection_path,
        {(*STAMP_INPUTS, spelling): records, (JUSTIFICATIONS, spelling): None},
    )


def _threshold_in_force(held: Mapping[str, Any], variable: str) -> float | None:
    """The threshold the configuration states for `variable` at its method's threshold key, or None when it states none."""
    try:
        address = threshold_address(held, variable)
    except ConfigurationError:
        return None
    value: Any = held
    for segment in address:
        value = value[segment]
    return value


def _exclusions(selected: Sequence[str]) -> dict[str, object]:
    """The whole exclusions table the choice states: one percent, or the list of excluded event identifiers."""
    numbers: list[float] = []
    for text in selected:
        try:
            numbers.append(float(text))
        except ValueError:
            continue
    if numbers and len(numbers) != len(selected):
        raise _RefusalError(
            "the exclusion choice mixes a percent missing with event identifiers: choose one percent, or a list of events"
        )
    if numbers:
        if len(numbers) != 1:
            raise _RefusalError(f"the exclusion choice names {len(numbers)} percents: it names one")
        value = float(number_text(selected[0]))
        return {"percent_missing": int(value) if math.isfinite(value) and value.is_integer() else value}
    return {"events": list(selected)}


def _validate_configuration(configuration: Path, *, run_definition: Path | None = None) -> None:
    """The proposed configuration loads and its event definitions are read, as the run reads them."""
    loaded = MainConfiguration.load(configuration, run_definition=run_definition)
    read_event_definitions(loaded.compute_system_tables())


def _selection_entry(plan: _Plan) -> tuple[tuple[str, ...], object]:
    """The selection-document address and the entry value a row writes for the choice."""
    row, key, selected = plan.row.key, plan.key, plan.selected
    if row == "pooling":
        if selected[0] not in POOLING_DECISIONS:
            raise _RefusalError(f"the pooling decision {selected[0]!r} is none of {', '.join(POOLING_DECISIONS)}")
        return ("pooling", key[0]), {"decision": selected[0]}
    if row == "statistics":
        return ("statistics", key[0]), list(selected)
    if row == "marginals":
        return ("selection", key[0], key[1]), selected[0]
    document = _selection_document(plan)
    if row == "lag-supports":
        existing = next(
            (
                item
                for item in document.get("lag_supports", [])
                if isinstance(item, dict) and item.get("class") == key[0] and item.get("statistic") == key[1]
            ),
            None,
        )
        lag_key = existing["key"] if existing is not None and "key" in existing else key[1]
        return ("lag_supports", key[0], key[1]), {
            "key": lag_key,
            "class": key[0],
            "statistic": key[1],
            "fit_identifier": selected[0],
        }
    if row == "dependence":
        return ("dependence", key[0]), {
            "event_class": key[0],
            "marginals": _dependence_marginals(document, key[0]),
            "fit_setting": _fit_setting(selected[0]),
        }
    if row == "frequency":
        method, joined, family = selected[0].partition(FREQUENCY_JOIN)
        if joined:
            return ("frequency", key[0], key[1]), {"family": family, "method": method.replace("_", "-")}
        return ("frequency", key[0], key[1]), {"family": selected[0]}
    raise _RefusalError(f"the judgement {row!r} has no apply rule")  # pragma: no cover - every row is handled above


def _selection_document(plan: _Plan) -> dict[str, Any]:
    try:
        return tomllib.loads(plan.selection_path.read_text(encoding="utf-8"))
    except OSError as error:
        raise _RefusalError(f"the run's selection document {plan.selection_path} cannot be read: {error}") from error


def _dependence_marginals(document: Mapping[str, Any], event_class: str) -> list[str]:
    """The class's marginals: the dependence entry's own when it has one, else the class's fits in the selection."""
    for entry in document.get("dependence", []):
        if isinstance(entry, dict) and entry.get("event_class") == event_class:
            return list(entry.get("marginals", []))
    marginals = [item for item in document.get("selection", []) if str(item).split(".")[0] == event_class]
    if not marginals:
        raise _RefusalError(
            f"the dependence of {event_class!r} joins the class's marginals, and the selection document holds none for "
            "it: choose the marginals first"
        )
    return marginals


def _fit_setting(spelling: str) -> dict[str, object]:
    """The `fit_setting` table a diagnostics setting key spells: `aic|mle|tau|truncation=false|conditioning=a,b`."""
    parts = spelling.split("|")
    if len(parts) != 5 or not parts[3].startswith("truncation=") or not parts[4].startswith("conditioning="):
        raise _RefusalError(
            f"the fit setting {spelling!r} is not '<criterion>|<method>|<tree>|truncation=<bool>|conditioning=<names>'"
        )
    truncation = parts[3].partition("=")[2]
    if truncation not in ("true", "false"):
        raise _RefusalError(f"the fit setting {spelling!r} states truncation {truncation!r}: it is true or false")
    setting: dict[str, object] = dict(zip(_SETTING_FIELDS, parts[:3], strict=True))
    setting["select_trunc_lvl"] = truncation == "true"
    conditioning = parts[4].partition("=")[2]
    if conditioning:
        setting["conditioning_set"] = conditioning.split(",")
    return setting


__all__ = ["apply_fragment", "select_apply"]
