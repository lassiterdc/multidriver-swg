"""Method attribution: which published methods this package's code implements, and which works they come from.

This subpackage answers, for one run, which published methods the code that run exercised drew on, and
writes that answer as a record and as a section of the run's report. Its first component is the method
register, re-exported from `register`: `method_register.toml` ships beside its loader as package data and
states, once per published work, its bibliographic fields, the equations it concerns and whether the code
took the method from it, arrives at it independently, or carries no recorded relation to it. `load` reads
the file into frozen records, `validate` names every defect a hand edit can leave, and `entry_named` looks
one work up by its identifier. `IDENTIFIER_PATTERN` is the register's one statement of an entry's
identifier form, and the tag that records a method's use and the scan that reads the tags import it from
`register` rather than restating it.

Its second component is the method tag, re-exported from `tag`: `implements_method` tags a function as
implementing one register entry and records a successful call of it in the open recording scope, and
`recording_scope` opens that scope for the block a rule's body runs in, yielding a handle whose
`identifiers` are what the body recorded, and `record_identifiers` records the identifiers a worker
process returned into the open scope. The scope is one process-wide set, so a tagged call on a thread
the job started is recorded where a context variable would have lost it, and the handle keeps the
snapshot the block held when it closed, which is what a run writes as the rule's entry file. `TAG_NAME`
stays in `tag`, as the register's constants stay in `register`: the scan that reads tags imports the name
from the module that declares it, so the decorator and the scan cannot spell it two ways.

Its third component is the source scan, re-exported from `scanner`: `scan(root)` parses every module
under a directory without importing it and reports each tag with its position, its identifier, the kind of
function it stands on and whether it stands above a `pair_side`, every import that binds the tag under
another name, and how many modules the walk parsed. A check compares that report with the register and with
an enumeration that is not the scan's own walk, which is what makes a tag the register lacks, a tag on a
generator or a coroutine function, a renamed import, and a module the walk missed each visible.

Its fourth component is the entry file, re-exported from `entries`: `write_entries` writes the register
identifiers one job's body recorded as one small JSON document, sorted and duplicate-free, and `read_entries`
is the only reader, refusing a file that is absent, is not JSON, or is not the document its `format` names.
The file is how one rule's use of a method reaches another rule: a job's scope closes, its identifiers are
written beside its outputs, and the attribution body reads every producer's file after the run.
`ENTRY_RULE` stays in `entries`, as the register's constants stay in `register`.

Its fifth component is the resolution, re-exported from `resolution` and `status_table`: `exercised_entries`
unions the identifiers a run's producers recorded, each with the producers that recorded it; `validated_register`
refuses a register that does not have the form; `dispositions` and `tally` say what the conformance table makes
of every named entry, with the grounds of each blocking equation; and `read_status_table` is the only reader of
the published `equation_status.json`, returning `None` when the table is absent. `AttributionError` is the run's
one refusal for this step, and it lives in `status_table` because both modules that raise it import that one and
neither imports the other.

Its sixth component is the citation record and its section, re-exported from `citation_record` and
`citation_section`: `build_record` states one run's account of the methods it used, with the register's header,
the run's identity, the scan's counts, the relation mapping and the three unmeasured statements;
`write_record` and `read_record` are the persisted form's writer and its only reader, the reader accepting a
later MINOR of the same MAJOR and returning a key it does not know beside the ones it does; and `render` turns
one record into the HTML section the run's report shows. `attribute_run` in `resolution` is the body that
writes both, which is what the workflow package's body table registers for the attribution row.

The distributions this system's modules import from outside the toolkit and the standard library are declared in
`THIRD_PARTY_PACKAGES`, which is what a rule's persisted identity resolves its package versions from and which a
test holds against these modules' own import statements. The tuple is empty here: no module of this package
imports a library outside the toolkit and the standard library, and none draws from a seeded generator.

The names below are re-exported from `register`, `tag`, `scanner` and `entries` so a sibling imports them from
the package. This file carries no logic of its own, and its public names are the ones `__all__` lists.
"""

from __future__ import annotations

from multidriver_swg.method_attribution.citation_record import (
    CitationRecordError,
    build_record,
    read_record,
    write_record,
)
from multidriver_swg.method_attribution.citation_section import render
from multidriver_swg.method_attribution.entries import EntryFileError, read_entries, write_entries
from multidriver_swg.method_attribution.register import (
    Author,
    Entry,
    Register,
    entry_named,
    load,
    validate,
)
from multidriver_swg.method_attribution.resolution import (
    CITED,
    EXERCISED_BUT_BLOCKED,
    Disposition,
    Tally,
    attribute_run,
    bibliographic,
    dispositions,
    exercised_entries,
    named_entries,
    producers_of,
    tally,
    validated_register,
)
from multidriver_swg.method_attribution.scanner import RenamedImport, Tag, TagScan, scan
from multidriver_swg.method_attribution.status_table import AttributionError, read_status_table
from multidriver_swg.method_attribution.tag import (
    RecordingScope,
    RecordingScopeError,
    implements_method,
    record_identifiers,
    recording_scope,
)

# The distributions this system's modules import from outside the toolkit and the standard library, under the names
# their installed metadata carries. The tuple is EMPTY: every module here imports the toolkit and the standard
# library only, and no module draws from a seeded generator, so a rule persisting its identity records an empty
# package set — a value, not a missing one. A module importing a library would name it here in the same change, and
# a test holds the tuple against these modules' own import statements.
THIRD_PARTY_PACKAGES: tuple[str, ...] = ()

__all__ = [
    "AttributionError",
    "Author",
    "CITED",
    "CitationRecordError",
    "Disposition",
    "EXERCISED_BUT_BLOCKED",
    "Entry",
    "EntryFileError",
    "RecordingScope",
    "RecordingScopeError",
    "Register",
    "RenamedImport",
    "THIRD_PARTY_PACKAGES",
    "Tag",
    "TagScan",
    "Tally",
    "attribute_run",
    "bibliographic",
    "build_record",
    "dispositions",
    "entry_named",
    "exercised_entries",
    "implements_method",
    "load",
    "named_entries",
    "producers_of",
    "read_entries",
    "read_record",
    "read_status_table",
    "record_identifiers",
    "recording_scope",
    "render",
    "scan",
    "tally",
    "validate",
    "validated_register",
    "write_entries",
    "write_record",
]
