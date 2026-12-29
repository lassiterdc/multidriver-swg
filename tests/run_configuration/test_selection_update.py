"""Check the one writer of the selection document: its replacements, its address update and its refusals.

Every test drives the public surface through a file in `tmp_path`, and asserts on bytes: what the writer must keep
is stated as text that survives, what it must refuse is stated as a file whose sha256 does not change.
"""

from __future__ import annotations

import hashlib
import tomllib
from pathlib import Path

import pytest

from multidriver_swg.run_configuration import (
    SelectionArtifactError,
    canonical_choice,
    load_selection,
    stage_address,
    stage_selection,
    update_address,
    update_selection,
)

# A hand-written document of two event classes. Class rain holds statistics x and y, each with a marginal, a lag-support
# entry, stamp input records and a justification; class surge holds one. The comments and spacing are the person's.
_DOCUMENT = """# the person's selection
rule = "modelled-selection:4"
selection = [
  "rain.x.gamma.identity",  # x of rain
  "rain.y.gamma.identity",  # y of rain
  "surge.z.gamma.identity",
]

[copula_input]
copula_input_values = "rank"   # kept

[statistics]
rain = ["x", "y"]
surge = ["z"]

[pooling.rainfall]
decision = "pool"
writer = "alice"
justification = "same gauge"

[[lag_supports]]
key = "kx"   # lag of x
class = "rain"
statistic = "x"

[[lag_supports]]
key = "ky"
class = "rain"
statistic = "y"

[[lag_supports]]
key = "kz"
class = "surge"
statistic = "z"

[stamp.inputs]
source = "test"
"selection.rain.x" = [{ path = "marginals/x.json", sha256 = "aa" }]
"selection.rain.y" = [{ path = "marginals/y.json", sha256 = "bb" }]
"lag_supports.rain.y" = [{ path = "lags/y.json", sha256 = "cc" }]
"selection.surge.z" = [{ path = "marginals/z.json", sha256 = "dd" }]

[stamp.seeds]

[stamp.identities.swg]
system = "swg"
implementation = "vine"
code_version = "0"
package_versions = {}

[justifications."selection.rain.x"]
writer = "interactive"
text = "x is long"
choice = "rain.x.gamma.identity"

[justifications."selection.rain.y"]
writer = "interactive"
text = "y is short"
choice = "rain.y.gamma.identity"

[justifications."lag_supports.rain.y"]
writer = "interactive"
text = "y lags"
choice = "ky"

[justifications."selection.surge.z"]
writer = "interactive"
text = "z is alone"
choice = "surge.z.gamma.identity"
"""

_EVIDENCE = [("statistic_evidence.json", "e" * 64)]

_MINIMAL = (
    'rule = "modelled-selection:4"\n[stamp.inputs]\n[stamp.seeds]\n[stamp.identities.swg]\n'
    'system = "swg"\nimplementation = "v"\ncode_version = "0"\npackage_versions = {}\n'
)


@pytest.fixture
def document(tmp_path: Path) -> Path:
    path = tmp_path / "selection.toml"
    path.write_text(_DOCUMENT, encoding="utf-8", newline="")
    return path


@pytest.fixture
def minimal(tmp_path: Path) -> Path:
    path = tmp_path / "selection.toml"
    path.write_text(_MINIMAL, encoding="utf-8")
    return path


def _digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _names(path: Path) -> list[str]:
    return sorted(entry.name for entry in path.parent.iterdir())


def test_a_statistics_update_removes_the_dropped_statistic_with_its_records_and_nothing_else(document):
    """Property: applying `statistics.rain = {x}` over `{x, y}` removes rain's `y` marginal, lag-support entry, stamp input records and justifications, reports each removed address, and leaves every line of the affected-set-free part byte for byte.

    Class: the affected set of a statistics address with a dependent marginal, a dependent lag support, and records for each.
    Why it is required: a record of `y` left behind would be shown beside a choice that no longer holds `y`, and a record of `x` or of class surge removed would lose a decision nobody changed.
    Killed by: leaving dependent entries, removing by class alone, merging field by field, or rewriting the document from a parsed copy (which drops the comments).
    """
    before = document.read_text(encoding="utf-8")

    removed = update_address(
        document,
        address=("statistics", "rain"),
        entry=["x"],
        evidence=_EVIDENCE,
        writer="interactive",
        justification="x alone",
    )

    after = document.read_text(encoding="utf-8")
    artifact = load_selection(document)
    assert artifact.statistics("rain") == ("x",) and artifact.statistics("surge") == ("z",)
    assert [str(fit) for fit in artifact.fits] == ["rain.x.gamma.identity", "surge.z.gamma.identity"]
    assert sorted(removed) == sorted(
        [
            ("selection", "rain", "y"),
            ("lag_supports", "rain", "y"),
            ("stamp", "inputs", "selection.rain.y"),
            ("stamp", "inputs", "lag_supports.rain.y"),
            ("justifications", "selection.rain.y"),
            ("justifications", "lag_supports.rain.y"),
        ]
    )
    read = tomllib.loads(after)
    assert [item["class"] + item["statistic"] for item in read["lag_supports"]] == ["rainx", "surgez"]
    assert "selection.rain.y" not in read["stamp"]["inputs"] and "lag_supports.rain.y" not in read["stamp"]["inputs"]
    assert set(read["justifications"]) == {"selection.rain.x", "selection.surge.z", "statistics.rain"}
    assert read["justifications"]["statistics.rain"] == {
        "writer": "interactive",
        "text": "x alone",
        "choice": '["x"]',
    }
    assert read["stamp"]["inputs"]["statistics.rain"] == [{"path": "statistic_evidence.json", "sha256": "e" * 64}]
    # Every line the update does not name survives as written, comments and spacing included.
    dropped = {
        '  "rain.y.gamma.identity",  # y of rain',
        'rain = ["x", "y"]',
        'key = "ky"',
        'statistic = "y"',
        '"selection.rain.y" = [{ path = "marginals/y.json", sha256 = "bb" }]',
        '"lag_supports.rain.y" = [{ path = "lags/y.json", sha256 = "cc" }]',
        '[justifications."selection.rain.y"]',
        'text = "y is short"',
        'choice = "rain.y.gamma.identity"',
        '[justifications."lag_supports.rain.y"]',
        'text = "y lags"',
        'choice = "ky"',
    }
    after_lines = after.splitlines()
    for line in before.splitlines():
        if line and line not in dropped:
            assert line in after_lines, line
    for line in dropped:
        assert line not in after_lines, line
    assert "# x of rain" in after and "# lag of x" in after and "# kept" in after
    assert _names(document) == ["selection.toml"]


def test_a_marginals_update_replaces_one_identifier_in_place_and_records_its_evidence(document):
    """Property: applying a fit identifier at `("selection", class, statistic)` replaces that one identifier at its position, records its evidence under the address, and leaves the other identifiers and their comments.

    Class: the marginals address, whose affected set is the one identifier and its records.
    Why it is required: the order of `selection` is read by the dependence half, and a replaced identifier appended at the end would reorder it.
    Killed by: removing and appending, or rewriting the whole array.
    """
    update_address(
        document,
        address=("selection", "rain", "x"),
        entry="rain.x.lognormal.identity",
        evidence=_EVIDENCE,
        writer="interactive",
        justification=None,
    )

    text = document.read_text(encoding="utf-8")
    read = tomllib.loads(text)
    assert read["selection"] == ["rain.x.lognormal.identity", "rain.y.gamma.identity", "surge.z.gamma.identity"]
    assert "# y of rain" in text
    assert read["stamp"]["inputs"]["selection.rain.x"] == [{"path": "statistic_evidence.json", "sha256": "e" * 64}]
    assert "selection.rain.x" not in read["justifications"]
    assert load_selection(document).fits[0].distribution_family == "lognormal"


def test_a_selection_address_on_a_document_with_no_copula_input_is_refused_and_the_file_is_unchanged(minimal):
    """Property: a `selection` address update on a document holding no `copula_input` table raises naming the missing field, and the file's sha256 is unchanged with no staged file left.

    Class: the prerequisite of every selection entry.
    Why it is required: a marginal selection with no copula input is a document the loader refuses, so the refusal is owed with no write at all.
    Killed by: writing then validating, or naming no field.
    """
    before = _digest(minimal)

    with pytest.raises(SelectionArtifactError, match="copula_input"):
        update_address(
            minimal,
            address=("selection", "rain", "x"),
            entry="rain.x.gamma.identity",
            evidence=[],
            writer="interactive",
            justification=None,
        )

    assert _digest(minimal) == before
    assert _names(minimal) == ["selection.toml"]


def test_a_failed_validation_leaves_the_bytes_unchanged_and_no_staged_file(document):
    """Property: a replacement the selection reader refuses raises `SelectionArtifactError` naming the key path, leaves the original bytes unchanged, and removes the staged file.

    Class: an induced validation failure (a justification with a blank writer) after the text edit succeeded.
    Why it is required: the validation is the guarantee that a document the reader could read is never replaced by one it could not.
    Killed by: replacing before validating, or leaving the `.partial` file.
    """
    before = _digest(document)

    with pytest.raises(SelectionArtifactError, match="justifications"):
        update_selection(document, {("justifications", "thresholds.rain"): {"writer": "", "text": "t", "choice": "1"}})

    assert _digest(document) == before
    assert _names(document) == ["selection.toml"]


def test_dropping_a_marginal_a_dependence_entry_still_names_is_refused_whole(document):
    """Property: dropping a statistic whose marginal a `dependence` entry still names is refused whole: the bytes are unchanged.

    Class: the validation of the selection reader across two addresses of one write.
    Why it is required: the dependence half references the marginals, and a write that removed one and kept the reference would leave a document no consumer can read.
    Killed by: removing the marginal without validating the staged document.
    """
    text = document.read_text(encoding="utf-8") + (
        '\n[[dependence]]\nevent_class = "rain"\nmarginals = ["rain.x.gamma.identity", "rain.y.gamma.identity"]\n\n'
        '[dependence.fit_setting]\nselection_criterion = "aic"\nparametric_method = "mle"\n'
        'tree_criterion = "tau"\nselect_trunc_lvl = false\n'
    )
    document.write_text(text, encoding="utf-8")
    before = _digest(document)

    with pytest.raises(SelectionArtifactError):
        update_address(
            document,
            address=("statistics", "rain"),
            entry=["x"],
            evidence=[],
            writer="interactive",
            justification=None,
        )

    assert _digest(document) == before
    assert _names(document) == ["selection.toml"]


def test_a_pooling_address_writes_the_justification_into_the_ruling_and_clearing_removes_it(document):
    """Property: the pooling address replaces the whole ruling with the writer and justification given, a blank justification removes the ruling's justification, and no `justifications` entry is made.

    Class: the one target whose entry type carries its own justification field.
    Why it is required: a note in the `justifications` table beside a ruling that holds one would be two notes for one decision.
    Killed by: merging the old ruling's fields, or writing the note to the table.
    """
    update_address(
        document,
        address=("pooling", "rainfall"),
        entry={"decision": "do-not-pool"},
        evidence=[],
        writer="interactive",
        justification="gauges differ",
    )
    ruling = load_selection(document).pooling_ruling("rainfall")
    assert (ruling.decision, ruling.writer, ruling.justification) == ("do-not-pool", "interactive", "gauges differ")
    assert "pooling.rainfall" not in tomllib.loads(document.read_text(encoding="utf-8"))["justifications"]

    update_address(
        document,
        address=("pooling", "rainfall"),
        entry={"decision": "do-not-pool"},
        evidence=[],
        writer="interactive",
        justification="  ",
    )
    assert load_selection(document).pooling_ruling("rainfall").justification is None


def test_an_address_of_another_target_writes_only_its_justification_and_no_text_clears_it(minimal):
    """Property: an address whose first segment is no table of the document (a main-configuration row) writes `justifications.{address joined}` holding writer, text and the canonical choice, replaces it on the next write, and removes it, with the now-empty table, when the text is absent.

    Class: the thresholds row, of which the document holds nothing except its note.
    Why it is required: the report shows a note only beside the choice it was written for, so `choice` must be the canonical spelling of the value in force and an old note must never survive a write with no text.
    Killed by: writing the note under another key, recording the choice as a Python repr, or leaving a stale note.
    """
    update_address(
        minimal, address=("thresholds", "rain"), entry=10, evidence=[], writer="interactive", justification="A"
    )
    assert load_selection(minimal).justification("thresholds.rain") == {
        "writer": "interactive",
        "text": "A",
        "choice": "10",
    }
    update_address(
        minimal, address=("thresholds", "rain"), entry=20, evidence=[], writer="interactive", justification="B"
    )
    assert load_selection(minimal).justification("thresholds.rain")["choice"] == "20"

    update_address(
        minimal, address=("thresholds", "rain"), entry=20, evidence=[], writer="interactive", justification=None
    )

    assert load_selection(minimal).justification("thresholds.rain") is None
    assert "justifications" not in tomllib.loads(minimal.read_text(encoding="utf-8"))
    assert canonical_choice("rain.x.gamma.identity") == "rain.x.gamma.identity"
    assert canonical_choice(17.125) == "17.125"
    assert canonical_choice(["b", "a"]) == '["b", "a"]'


def test_a_key_path_is_a_tuple_so_a_dotted_key_is_one_segment_and_none_deletes(document):
    """Property: a key containing a dot is one segment, a value is set at its key path creating missing tables, and `None` deletes a key path and is a no-op for an absent one.

    Class: the replacements form of `update_selection`.
    Why it is required: the justification key `"thresholds.rain"` is one key, and a writer that split on dots would write a table `thresholds` holding `rain`.
    Killed by: splitting keys on dots, or raising on deleting an absent key path.
    """
    update_selection(
        document,
        {
            ("justifications", "thresholds.rain"): {"writer": "w", "text": "t", "choice": "1"},
            ("stamp", "inputs", "extra"): {"path": "p", "sha256": "s"},
            ("stamp", "inputs", "selection.surge.z"): None,
            ("frequency", "rainfall", "1h"): {"family": "gev"},
            ("nothing", "here"): None,
        },
    )

    read = tomllib.loads(document.read_text(encoding="utf-8"))
    assert read["justifications"]["thresholds.rain"] == {"writer": "w", "text": "t", "choice": "1"}
    assert read["stamp"]["inputs"]["extra"] == {"path": "p", "sha256": "s"}
    assert "selection.surge.z" not in read["stamp"]["inputs"] and "selection.rain.x" in read["stamp"]["inputs"]
    assert read["frequency"] == {"rainfall": {"1h": {"family": "gev"}}}
    assert "nothing" not in read


def test_staging_validates_without_touching_the_target_and_commit_or_discard_finishes(document):
    """Property: `stage_selection` leaves the target's bytes unchanged and a `.partial` file beside it, `discard()` removes that file, and `commit()` renames the staged address update so the target holds the new bytes and no staging file remains.

    Class: the two-phase handle that a caller owing two writes validates both with before it commits either.
    Why it is required: the apply command stages the selection document and the configuration, and commits only when both validated.
    Killed by: writing the target when staging, or leaving the staged file after commit or discard.
    """
    before = _digest(document)
    replacements = {("justifications", "thresholds.rain"): {"writer": "w", "text": "t", "choice": "1"}}

    discarded = stage_selection(document, replacements)
    assert _digest(document) == before and _names(document) == ["selection.toml", "selection.toml.partial"]
    discarded.discard()
    assert _names(document) == ["selection.toml"] and _digest(document) == before

    committed = stage_address(
        document,
        address=("statistics", "surge"),
        entry=["z"],
        evidence=[],
        writer="interactive",
        justification="same",
    )
    assert _digest(document) == before
    committed.commit()
    assert _names(document) == ["selection.toml"]
    assert load_selection(document).justification("statistics.surge") is not None


_HARD_STRINGS = [
    "x",
    "a\u2028b",
    "a\u0085b",
    "\ufeffstart",
    "mid\ufeffdle",
    "x" * 200_000 + '"' + "y" * 1000,
    "".join(chr(code) for code in range(0x20)) + "\x7f",
    "\U0001f327\U0010ffff\U00010000",
    "ends with \\",
    '"""',
    "a\r\nb",
    'say "hi" \\ there',
    "caf\u00e9 \u0394 \u6c34",
]
_HARD_KEYS = ["a.b", "has space", "ünïcode", 'quo"te', "back\\slash", "a=b", "[x]", "new\nline", "\U0001f327"]


@pytest.mark.parametrize("text", _HARD_STRINGS, ids=range(len(_HARD_STRINGS)))
def test_text_the_reader_treats_specially_is_written_and_read_back_unchanged(document, text):
    """Property: a justification text holding separators, controls, a byte order mark, a very long run or characters at the top of the range is written as a file the reader loads with that text unchanged.

    Class: the characters a person's free text can hold beyond ordinary prose.
    Why it is required: the writer escapes through the TOML library, and a character it passes through or escapes wrongly is a document the reader refuses or reads differently; the read-back check refuses the write instead of replacing the file.
    Killed by: escaping too little (a raw control character) or too much (a changed value).
    """
    update_selection(document, {("justifications", "thresholds.rain"): {"writer": "w", "text": text, "choice": "1"}})

    assert tomllib.loads(document.read_text(encoding="utf-8"))["justifications"]["thresholds.rain"]["text"] == text


@pytest.mark.parametrize("key", _HARD_KEYS, ids=range(len(_HARD_KEYS)))
def test_a_key_that_is_not_bare_is_written_as_one_key_and_read_back(document, key):
    """Property: a table key with a dot, a space, a quote, a bracket, an equals sign, a newline, an accent or a character outside the basic plane reads back as the same single key.

    Class: the keys of the document's own tables (a justification is keyed by a dotted address).
    Why it is required: a key written bare or escaped wrongly changes the table's path or is refused.
    Killed by: writing such a key bare, or splitting it into segments.
    """
    update_selection(document, {("stamp", "inputs", key): {"path": "p", "sha256": "s"}})

    assert tomllib.loads(document.read_text(encoding="utf-8"))["stamp"]["inputs"][key] == {"path": "p", "sha256": "s"}


def test_a_lone_surrogate_is_refused_and_the_file_is_left_as_it_was(document):
    """Property: a text holding a lone surrogate, which no UTF-8 file can carry, is refused with the selection error naming that cause, the file keeps its bytes and no staged file is left.

    Class: a value the reader could never hold.
    Why it is required: writing it would replace the document with an encoding error half way.
    Killed by: passing the character through to the file.
    """
    before = _digest(document)

    with pytest.raises(SelectionArtifactError, match="lone surrogate"):
        update_selection(
            document, {("justifications", "thresholds.rain"): {"writer": "w", "text": "a\ud800b", "choice": "1"}}
        )

    assert _digest(document) == before and _names(document) == ["selection.toml"]


def test_crlf_line_endings_are_kept(tmp_path):
    """Property: a document written with CRLF line endings keeps them on the lines the update does not name.

    Class: a hand-written document from a Windows editor.
    Why it is required: reading the file as text would convert every line ending, changing bytes the update never named.
    Killed by: `read_text` and `write_text` with default newline translation.
    """
    path = tmp_path / "selection.toml"
    path.write_bytes(_DOCUMENT.replace("\n", "\r\n").encode("utf-8"))

    update_selection(path, {("justifications", "thresholds.rain"): {"writer": "w", "text": "t", "choice": "1"}})

    raw = path.read_bytes()
    assert b"# x of rain\r\n" in raw and b'key = "kx"   # lag of x\r\n' in raw


def test_an_address_of_another_target_records_its_evidence_with_its_note_and_drops_both_together(minimal):
    """Property: a foreign-row address with a note writes its evidence record under the address in `stamp.inputs`, and a write with no note removes the record with the note, returning the document to the bytes it began with.

    Class: the thresholds row, written with evidence, then cleared.
    Why it is required: the record ties the note to the evidence digest it was written against, and a record left after the note is gone would bind nothing; the blank line the insertion made must go with the table.
    Killed by: accepting evidence and writing none, keeping the record after the clear, or leaving the separator line behind.
    """
    before = minimal.read_bytes()

    update_address(
        minimal, address=("thresholds", "rain"), entry=3, evidence=_EVIDENCE, writer="w", justification="why"
    )
    read = tomllib.loads(minimal.read_text(encoding="utf-8"))
    assert read["stamp"]["inputs"]["thresholds.rain"] == [{"path": "statistic_evidence.json", "sha256": "e" * 64}]

    update_address(minimal, address=("thresholds", "rain"), entry=3, evidence=_EVIDENCE, writer="w", justification=None)
    assert minimal.read_bytes() == before


def test_a_crlf_document_keeps_one_line_ending_after_an_update(tmp_path):
    """Property: an address update of a CRLF document leaves no bare LF, in the lines it inserted or any other.

    Class: a hand-written CRLF document with a note and an evidence record inserted.
    Why it is required: the text is read with its endings as they are, and a mixed file shows as wholly changed in an editor.
    Killed by: inserting the library's LF-ended lines unconverted.
    """
    path = tmp_path / "selection.toml"
    path.write_bytes(_MINIMAL.replace("\n", "\r\n").encode("utf-8"))

    update_address(path, address=("thresholds", "rain"), entry=3, evidence=_EVIDENCE, writer="w", justification="why")

    data = path.read_bytes()
    assert data.count(b"\n") == data.count(b"\r\n") > 0
    assert load_selection(path).justification("thresholds.rain")["text"] == "why"
