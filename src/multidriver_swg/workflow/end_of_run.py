"""The end-of-run step: the run's one final rule, the record directory it writes, and the divergence report.

A run's last act is to produce one artifact that says what the run was: the end-of-run record. It is a
DIRECTORY rather than a file because the record is a place — the divergence report lives inside it when
the run used a pre-refactor side, and a later step writes more into it — and because a directory output is
what lets the rule be the last rule with no other rule waiting on it.

`END_OF_RUN_RECORD` is a path relative to the engine's working directory, and that is the whole of what
this module says about location: the command resolves the working directory through the estate, so naming
an absolute place here would be a second statement of a resolution another system owns.

The divergence report appears only when the run selected a pre-refactor side of some pair. A run whose
every pair ran its current side used no legacy function, so a report of divergences would be a report
about a comparison the run never made. The record always holds the provenance file, which names every
system whose output the run's own input list depends on (`exercised_set`): a run that finished has a
record, and the record says who produced what.

The HTML file is a rendering of the text, not a second report: the text is written first and the HTML is
escaped from the text that was written, so the two cannot disagree about what the run diverged from. The
report is not built by this step — the engine builds it after a successful run from the artifacts the
rules flag — and a failed run therefore has no report.

The record also holds `resource_use.json`, written beside the provenance file whenever the end-of-run step
runs — a run that ends at a stop included (DR-19). It lists, for every row the run left a benchmark file
for, the row's machine-file request and its engine grant (DR-12), the seconds the engine timed, the CPU
seconds it measured and the sampled peak memory. The figures come from the engine's `benchmark` file of
each row, so this step computes no timing of its own; no comparison and no fingerprint reads the benchmark
files or `resource_use.json`.

Not established: that the divergence ledger is valid (`divergence_report.write_report` refuses one that is
not), that the record directory is writable, or that a run under a scheduler reaches this rule on the
driver. The rule is declared local so it runs where the engine's metadata store is, and the cluster
measurement is what shows whether that holds.
"""

from __future__ import annotations

import html
import json
from collections.abc import Iterable
from pathlib import Path

from multidriver_swg import divergence_report
from multidriver_swg.run_configuration.main_configuration import MainConfiguration, populate_pair_registry
from multidriver_swg.side_record import SideRecord, side_record
from multidriver_swg.workflow.exercised_set import (
    PROVENANCE_FILE,
    build_provenance,
    exercised_systems,
    invocation_rules,
    mixed_systems,
    producing_rules,
    rule_identities,
    write_provenance,
)
from multidriver_swg.workflow.report_items import DIVERGENCE
from multidriver_swg.workflow.requests import read_granted, resolve_requests
from multidriver_swg.workflow.run_graph import run_graph
from multidriver_swg.workflow.run_start import RunStart

# The rule's name. The workflow file writes this rule by hand rather than rendering it from the table,
# because the table holds compute systems and this rule computes nothing: it is the run's closing step.
END_OF_RUN_RULE = "end_of_run"

# The rule's one declared output: the record directory, relative to the engine's working directory. Every
# other artifact of the run lives under its own rule's directory, and this one keeps that form so a reader
# of the run output sees one directory per step and no special case.
END_OF_RUN_RECORD = f"{END_OF_RUN_RULE}/record"

# The divergence report's two files, inside the record directory. The names are stated once here because
# the writer and every reader of the record must agree on them, and the HTML file is the one the run's
# report shows.
DIVERGENCE_TEXT = "divergence_report.txt"

DIVERGENCE_HTML = "divergence_report.html"

# The benchmark file every rendered row declares, relative to the run's working directory, and the record
# the end-of-run step writes beside the provenance file (DR-19). The workflow file imports `BENCHMARK_FILE`
# for its `benchmark:` directive so the writer and the reader state the name once.
BENCHMARK_FILE = "benchmark.tsv"

RESOURCE_USE_FILE = "resource_use.json"

# The literal `resource_use.json`'s `format` key carries, compared exactly as the provenance file's is.
RESOURCE_USE_RULE = "resource-use:1"


def read_benchmark(path: Path) -> tuple[float | None, float | None, float | None]:
    """Return `(seconds, cpu_seconds, peak_memory_mb)` from one engine benchmark file, refusing a file outside the form.

    The engine writes a header line naming its columns and one measurement line; a value it could not
    collect reads `NA` and is returned as `None` rather than invented as a number. A missing column or a
    malformed row is refused naming the file, because a record built from a misread benchmark would state
    a use the engine never measured.
    """
    lines = [line for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
    if len(lines) < 2:
        raise ValueError(f"benchmark file {path} holds no measurement row")
    header = lines[0].split("\t")
    values = lines[1].split("\t")
    if len(values) != len(header):
        raise ValueError(
            f"benchmark file {path} holds {len(values)} value(s) under {len(header)} column(s): "
            "the engine writes one value per column"
        )
    record = dict(zip(header, values, strict=True))
    missing = [name for name in ("s", "cpu_time", "max_rss") if name not in record]
    if missing:
        raise ValueError(f"benchmark file {path} lacks the column(s) {', '.join(missing)}")

    def figure(name: str) -> float | None:
        raw = record[name]
        return None if raw == "NA" else float(raw)

    return figure("s"), figure("cpu_time"), figure("max_rss")


def resource_use_document(working_directory: Path, run_start: RunStart) -> dict[str, object]:
    """Return the `resource_use.json` object: one entry per row the run left a benchmark file for.

    Each entry states the row's request from the machine file (DR-12), `None` when the configuration
    states no request for the row; the grant the row's runner recorded in `{row}/granted.json`; the
    seconds, CPU seconds and sampled peak memory the engine wrote in `{row}/benchmark.tsv`. Rows are read
    in the run's table order, and a row that left no benchmark file made no measured use to record.
    """
    rows = run_graph(run_start)
    configuration = MainConfiguration.load(Path(run_start.main_configuration))
    requests = resolve_requests(configuration, rows)
    entries: dict[str, object] = {}
    for spec in rows:
        directory = working_directory / spec.name
        benchmark = directory / BENCHMARK_FILE
        if not benchmark.is_file():
            continue
        seconds, cpu_seconds, peak_memory_mb = read_benchmark(benchmark)
        request = requests.get(spec.name)
        entries[spec.name] = {
            "request": None
            if request is None
            else {
                "cpus": request.cpus,
                "memory_mb": request.memory_mb,
                "time_minutes": request.time_minutes,
            },
            "grant": read_granted(directory).to_document(),
            "seconds": seconds,
            "cpu_seconds": cpu_seconds,
            "peak_memory_mb": peak_memory_mb,
        }
    return {"format": RESOURCE_USE_RULE, "rows": entries}


def render_divergence_html(text: str) -> str:
    """Return `text` as one HTML document: the report's title, and the text escaped inside one `pre` block.

    Escaped rather than embedded, because the text is a report of the code's departures and any `<`, `>` or
    `&` it carries is content: an unescaped one would either vanish into the page's markup or break it, and
    a reader of the page would be looking at something the run did not write.

    The document carries its charset in a `meta` element rather than in a byte-order mark, so the file's
    bytes and its declared encoding are the same fact however it is opened. The text sits in one `pre` block
    so the line structure the text report has — one statement to a line — survives into the page.
    """
    return (
        "<!DOCTYPE html>\n"
        "<html>\n"
        "<head>\n"
        '<meta charset="utf-8">\n'
        f"<title>{DIVERGENCE}</title>\n"
        "</head>\n"
        "<body>\n"
        f"<pre>{html.escape(text)}</pre>\n"
        "</body>\n"
        "</html>\n"
    )


def run_side_record(run_start: RunStart) -> SideRecord:
    """Return the record of this run's side selection, built from the run-start record's own selection.

    The selector is the one the run started with, copied into the record by the preparing step, so a job
    that runs after an edit to the configuration still states the side the run chose. The registry is
    filled first: a pair registers itself when the module carrying it is imported, and no import of this
    module reaches every one of them, so a record built without the walk would list the pairs this
    module's own import happened to reach and silently omit the rest.

    The sides are then resolved by the pair machinery, which refuses an override naming a pair that is not
    registered and a chosen side with no registered function: a side is never recorded that could not
    have been called. The preparing step already refuses an unregistered override against the
    configuration's field spelling, so this call's refusal is the backstop for a record written by hand.
    """
    populate_pair_registry()
    return side_record(run_start.side_selection)


def write_end_of_run_record(
    record_directory: Path,
    *,
    side_record: SideRecord,
    working_directory: Path | None = None,
    targets: Iterable[str] | None = None,
    run_start: RunStart | None = None,
) -> None:
    """Create `record_directory`, write the provenance file into it, and, when the run selected a pre-refactor side, the divergence report.

    The directory is created unconditionally: a run that finished has a record, and a step that produced
    nothing at all would be indistinguishable from a step that never ran.

    `working_directory`, `targets` and `run_start` are the three facts the provenance file is read from: the
    engine's working directory, the final rule's own input list, and the run-start record. They are given
    together or not at all, and a partial set is refused with `TypeError`, because a provenance file built
    from two of the three would name producers the caller never meant. The workflow file always gives all
    three, so every run the engine completes carries `provenance.json`; a caller that gives none (the checks
    of the divergence branch alone) gets the directory and the divergence files only, and no provenance
    claim is made on its behalf.

    The provenance file is written BEFORE the divergence files, so a refusal of an incomplete record leaves
    no report that describes a run the record cannot back. It is the exercised set read from the engine's
    metadata (`exercised_set`), refused when a producer's identity is missing, or when one system's rules
    persisted unequal identities and the run-start record does not carry `allow_mixed_versions`. The file
    lists every producing rule's identity and the mixed systems, the same grouping that decided the refusal.

    When `side_record.ran_pre_refactor` is false, no divergence file is written, and the true statement
    that the run used no legacy function is the file's absence.

    The text report is written through `divergence_report.write_report`, which reads the ledger and the pair
    registry and refuses a ledger of the wrong form; the HTML file is then rendered from the text that was
    written, so the page and the text cannot say different things.
    """
    given = (working_directory is not None, targets is not None, run_start is not None)
    if any(given) and not all(given):
        raise TypeError(
            "write_end_of_run_record takes working_directory, targets and run_start together or not at all: "
            "a provenance file read from some of the three would name producers the caller never meant"
        )
    record_directory.mkdir(parents=True, exist_ok=True)

    if working_directory is not None and targets is not None and run_start is not None:
        target_list = list(targets)
        producers = producing_rules(working_directory, target_list)
        persisted = rule_identities(working_directory, producers)
        write_provenance(
            record_directory / PROVENANCE_FILE,
            build_provenance(working_directory, target_list, run_start, side_record),
            exercised=exercised_systems(producers),
            invocations=invocation_rules(working_directory, producers),
            side_record=side_record,
            rule_identities=persisted,
            mixed_systems=mixed_systems(persisted),
        )
        (record_directory / RESOURCE_USE_FILE).write_text(
            json.dumps(resource_use_document(working_directory, run_start), indent=2) + "\n",
            encoding="utf-8",
        )

    if not side_record.ran_pre_refactor:
        return

    text_path = record_directory / DIVERGENCE_TEXT
    with text_path.open("w", encoding="utf-8") as stream:
        divergence_report.write_report(stream)
    (record_directory / DIVERGENCE_HTML).write_text(
        render_divergence_html(text_path.read_text(encoding="utf-8")), encoding="utf-8"
    )
