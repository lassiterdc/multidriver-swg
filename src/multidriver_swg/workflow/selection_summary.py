"""The run report's account of each choice in force and the note its author wrote beside it.

A person who chooses through the apply command may state why. That note is stored in the selection document's
`justifications` table, keyed by the address the choice is written at, together with the `choice` the note was written
for. This module renders the page `selection_summary.html`: one line per choice IN FORCE, and beside it the note whose
recorded `choice` equals the value in force. A note written for another value is not shown, because it explains a choice
the run no longer makes: a configuration commit that failed after its note was written, or a hand edit of the document
or the configuration, leaves exactly that state, and the page then shows the value with no note instead of a note about
another value.

The choices in force come from the two documents the apply command writes. The main configuration's event-definition
table holds the threshold of each variable and the exclusions table; the selection document holds the pooling rulings, the
statistics of each class, the marginal fits, the lag supports, the dependence entries and the frequency choices. The
comparison text is `canonical_choice` of the value in force, the same spelling the apply command records, so a value
unchanged by an apply compares equal to the note written with it.

A run whose record names no selection document is a cold run: the page lists the configuration's choices and states that no
selection document is recorded, since no note can exist for it.

Not established: that a note is true of the value it sits beside, which only its author can judge; and that the
configuration read here is the one the run's record digested, because the page reads the file the record names at the
moment the row runs, the same file the apply command writes.
"""

from __future__ import annotations

import html
import tomllib
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from multidriver_swg.combined_event_identification.configuration import (
    EVENT_DEFINITION_TABLE,
    EXCLUSIONS,
    RAIN,
    SURGE,
    ConfigurationError,
    threshold_address,
)
from multidriver_swg.run_configuration.main_configuration import MainConfiguration
from multidriver_swg.run_configuration.path_resolver import resolve_path_keys
from multidriver_swg.run_configuration.selection_artifact import SelectionArtifact, load_selection
from multidriver_swg.run_configuration.selection_update import JUSTIFICATIONS, canonical_choice
from multidriver_swg.workflow.run_start import RunStart

# The prefix of the exclusion row's justification key: the row's one choice-key value names the run, and this module does not
# restate it, so a note is looked up by the row's prefix.
_EXCLUSION_PREFIX = "exclusion."

NO_SELECTION_DOCUMENT = "No selection document is recorded for this run, so no choice here has a note."


@dataclass(frozen=True)
class SummaryLine:
    """One choice in force: the address it is written at, its value as text, and the note that matches it, or `None`."""

    address: str
    value: str
    writer: str | None
    note: str | None


def summary_lines(run: RunStart) -> tuple[tuple[SummaryLine, ...], bool]:
    """Return every choice in force of `run` with its matching note, and whether the run records a selection document.

    The configuration is the file the record names. The selection document is the one the configuration's path keys
    resolve, read only when the record names one.
    """
    configuration_path = Path(run.main_configuration)
    held = tomllib.loads(configuration_path.read_text(encoding="utf-8")).get(EVENT_DEFINITION_TABLE, {})
    lines: list[SummaryLine] = []
    if run.selection is None:
        lines.extend(_configuration_lines(held, None, {}))
        return tuple(lines), False
    selection_path = resolve_path_keys(MainConfiguration.load(configuration_path))["selection"]
    artifact = load_selection(selection_path)
    document = tomllib.loads(Path(selection_path).read_text(encoding="utf-8"))
    lines.extend(_configuration_lines(held, artifact, document))
    lines.extend(_selection_lines(document, artifact))
    return tuple(lines), True


def render_selection_summary(run: RunStart) -> str:
    """Return the page text for `run`: a table of choices in force with their matching notes."""
    lines, has_document = summary_lines(run)
    rows = "\n".join(
        "<tr><td>{address}</td><td>{value}</td><td>{note}</td></tr>".format(
            address=html.escape(line.address),
            value=html.escape(line.value),
            note="" if line.note is None else f"{html.escape(line.note)} <em>({html.escape(line.writer or '')})</em>",
        )
        for line in lines
    )
    body = [
        "<!DOCTYPE html>",
        '<html lang="en"><head><meta charset="utf-8"><title>Selections</title></head><body>',
        "<h1>Selections</h1>",
    ]
    if not has_document:
        body.append(f"<p>{html.escape(NO_SELECTION_DOCUMENT)}</p>")
    if lines:
        body.append("<table><thead><tr><th>Choice</th><th>In force</th><th>Note</th></tr></thead>")
        body.append(f"<tbody>\n{rows}\n</tbody></table>")
    else:
        body.append("<p>The run holds no choice in force.</p>")
    body.append("</body></html>")
    return "\n".join(body) + "\n"


def write_selection_summary(output: Path, run: RunStart) -> None:
    """Write the page for `run` at `output`."""
    output.write_text(render_selection_summary(run), encoding="utf-8")


def _note(artifact: SelectionArtifact | None, address: str, in_force: object) -> tuple[str | None, str | None]:
    """The `(writer, text)` of the justification under `address` when its recorded choice is `in_force`, else `(None, None)`."""
    if artifact is None:
        return None, None
    recorded = artifact.justification(address)
    if recorded is None or recorded["choice"] != canonical_choice(in_force):
        return None, None
    return recorded["writer"], recorded["text"]


def _line(artifact: SelectionArtifact | None, address: str, in_force: object, shown: str | None = None) -> SummaryLine:
    writer, text = _note(artifact, address, in_force)
    return SummaryLine(address, canonical_choice(in_force) if shown is None else shown, writer, text)


def _configuration_lines(
    held: Mapping[str, Any], artifact: SelectionArtifact | None, document: Mapping[str, Any]
) -> list[SummaryLine]:
    """The threshold of each variable that states one and the exclusions table, from the configuration's event definitions."""
    lines: list[SummaryLine] = []
    for variable in (RAIN, SURGE):
        try:
            address = threshold_address(held, variable)
        except ConfigurationError:
            continue
        value: Any = held
        for segment in address:
            value = value[segment]
        lines.append(_line(artifact, f"thresholds.{variable}", value))
    exclusions = held.get(EXCLUSIONS)
    if exclusions is not None:
        keys = [key for key in document.get(JUSTIFICATIONS, {}) if key.startswith(_EXCLUSION_PREFIX)]
        matching = [key for key in keys if _note(artifact, key, exclusions) != (None, None)]
        lines.append(_line(artifact, (matching or keys or [_EXCLUSION_PREFIX.rstrip(".")])[0], exclusions))
    return lines


def _selection_lines(document: Mapping[str, Any], artifact: SelectionArtifact) -> list[SummaryLine]:
    """The choices the selection document itself holds, each at the address the apply command writes it."""
    lines: list[SummaryLine] = []
    for statistic, ruling in artifact.pooling.items():
        lines.append(SummaryLine(f"pooling.{statistic}", ruling.decision, ruling.writer, ruling.justification))
    for event_class, identifiers in document.get("statistics", {}).items():
        lines.append(_line(artifact, f"statistics.{event_class}", list(identifiers), ", ".join(identifiers)))
    for fit in artifact.fits:
        lines.append(_line(artifact, f"selection.{fit.event_class}.{fit.statistic}", str(fit)))
    for item in document.get("lag_supports", []):
        lines.append(
            _line(
                artifact,
                f"lag_supports.{item['class']}.{item['statistic']}",
                item,
                str(item.get("fit_identifier", canonical_choice(item))),
            )
        )
    for item in document.get("dependence", []):
        shown = ", ".join(item.get("marginals", [])) or canonical_choice(item)
        lines.append(_line(artifact, f"dependence.{item['event_class']}", item, shown))
    for statistic, durations in document.get("frequency", {}).items():
        for duration, entry in durations.items():
            family = entry.get("family", "")
            shown = family if "method" not in entry else f"{entry['method']}:{family}"
            lines.append(_line(artifact, f"frequency.{statistic}.{duration}", entry, shown))
    return lines
