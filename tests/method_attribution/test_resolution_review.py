"""Independent tests of the use resolution and the status table's reader, written against the design.

The arms ask what the resolution's own tests leave open: the refusal of an unknown identifier in the
two-argument form the design states, the shape of each ground, a mixed entry's order and counts, what each
malformed table value does, the producers' path handling, and which modules of the subpackage may import the
conformance vocabulary.
"""

from __future__ import annotations

import ast
import json
from pathlib import Path

import pytest

import multidriver_swg
from multidriver_swg.conformance.status import Status, is_blocking
from multidriver_swg.conformance.taxonomy import Binding, DivergenceClass, Verdict
from multidriver_swg.method_attribution import (
    CITED,
    EXERCISED_BUT_BLOCKED,
    AttributionError,
    Disposition,
    Tally,
    dispositions,
    exercised_entries,
    load,
    named_entries,
    producers_of,
    read_status_table,
    tally,
    validated_register,
    write_entries,
)

SRC = Path(multidriver_swg.__file__).parent / "method_attribution"
ENTRY_FILE = "method_entries.json"
HEADER = 'rule = "method-register"\nschema = "1.0"\ncontent_revision = 1\n'


def _entry_text(identifier: str, equations: tuple[str, ...] = (), policy: str = "on-exercise") -> str:
    """One well-formed `[[entry]]` table."""
    listed = ", ".join(f'"{equation}"' for equation in equations)
    return (
        "\n[[entry]]\n"
        f'id = "{identifier}"\ntype = "book"\ntitle = "T"\nauthor = [{{ family = "A" }}]\n'
        f'issued = {{ date-parts = [[1958]] }}\nURL = "https://example.org/x"\n'
        f'policy = "{policy}"\nequations = [{listed}]\n'
    )


def _register(tmp_path: Path, *entries: str):
    """A register holding `entries` (already in identifier order), loaded from a file."""
    path = tmp_path / "method_register.toml"
    path.write_text(HEADER + "".join(entries), encoding="utf-8")
    return load(path)


def _status(equation: str, verdict: Verdict, binding: Binding, defects: tuple[DivergenceClass, ...] = ()) -> Status:
    """One status."""
    return Status(equation, verdict, binding, defects)


def test_an_identifier_the_register_lacks_is_refused_in_the_two_argument_form(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """Property: `exercised_entries(inputs, entry_file)` refuses an identifier no register entry holds, naming it and its producers.

    Class: the signature the design states, which takes the inputs and the entry file's name and nothing else.
    Why: the refusal is part of that function's contract, and a default that looks no identifier up lets a
    caller that omits the optional register pass a run that cites a method no entry states. Killed by: a
    register parameter that defaults to `None` and skips the lookup.
    """
    monkeypatch.chdir(tmp_path)
    (tmp_path / "a_rule").mkdir()
    write_entries(tmp_path / "a_rule" / ENTRY_FILE, ["not-in-the-register"])

    with pytest.raises(AttributionError) as raised:
        exercised_entries(["a_rule/out.json"], ENTRY_FILE)

    assert "not-in-the-register" in str(raised.value)
    assert "a_rule" in str(raised.value)


def test_the_union_names_every_producer_sorted_and_orders_identifiers(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Property: identifiers come back sorted, each with its producers sorted, over repeated inputs of one producer."""
    monkeypatch.chdir(tmp_path)
    register = _register(tmp_path, _entry_text("a-work"), _entry_text("b-work"), _entry_text("c-work"))
    for producer, names in {"zz_rule": ["c-work", "a-work"], "aa_rule": ["b-work", "a-work"], "mm_rule": []}.items():
        (tmp_path / producer).mkdir()
        write_entries(tmp_path / producer / ENTRY_FILE, names)

    inputs = ["zz_rule/1.json", "aa_rule/1.json", "aa_rule/2.json", "mm_rule/x.json"]
    result = exercised_entries(inputs, ENTRY_FILE, register)

    assert list(result) == ["a-work", "b-work", "c-work"]
    assert result == {"a-work": ("aa_rule", "zz_rule"), "b-work": ("aa_rule",), "c-work": ("zz_rule",)}


def test_a_run_with_no_input_exercises_nothing():
    """Property: no inputs name no producer and no identifier."""
    assert exercised_entries([], ENTRY_FILE) == {}
    assert producers_of([]) == ()


def test_the_producer_is_the_first_component_however_the_path_is_written():
    """Property: `a/b`, `./a/c` and `a//d` all name producer `a`; an empty input is refused."""
    assert producers_of(["a/b", "./a/c", "a//d", "b/x"]) == ("a", "b")
    with pytest.raises(AttributionError):
        producers_of([""])


def test_a_refused_producer_is_named_even_when_another_is_fine(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Property: the message names the producer whose file cannot be read, whichever order the inputs come in."""
    monkeypatch.chdir(tmp_path)
    (tmp_path / "good_rule").mkdir()
    write_entries(tmp_path / "good_rule" / ENTRY_FILE, [])
    (tmp_path / "bad_rule").mkdir()
    (tmp_path / "bad_rule" / ENTRY_FILE).write_text("not json", encoding="utf-8")

    with pytest.raises(AttributionError, match="bad_rule"):
        exercised_entries(["good_rule/x", "bad_rule/x"], ENTRY_FILE)
    with pytest.raises(AttributionError, match="missing_rule"):
        exercised_entries(["good_rule/x", "missing_rule/x"], ENTRY_FILE)


def test_a_register_with_two_findings_carries_both_and_their_count(tmp_path: Path):
    """Property: the refusal of a register with several findings names every one in one message."""
    register = _register(tmp_path, _entry_text("b-work"), _entry_text("a-work", policy="always"))

    with pytest.raises(AttributionError) as raised:
        validated_register(register)

    message = str(raised.value)
    assert "sorted" in message and "always" in message


def test_a_mixed_entry_grounds_each_equation_in_order_and_counts_only_the_conforming(tmp_path: Path):
    """Property: conforming, blocked and unreadable equations give grounds in equation order and the right counts."""
    register = _register(tmp_path, _entry_text("a-work", ("E-03", "E-01", "E-02", "E-04")))
    table = {
        "E-03": _status("E-03", Verdict.CONFORMING, Binding.BOUND),
        "E-01": _status("E-01", Verdict.DIVERGENT, Binding.BOUND, (DivergenceClass.D3,)),
        "E-04": _status("E-04", Verdict.UNREACHABLE, Binding.NO_MANUSCRIPT_TEXT),
    }

    (resolved,) = dispositions(register, {"a-work": ("p",)}, table)

    assert resolved.grounds == (
        f"blocking set: E-01 {table['E-01'].verdict.value} {table['E-01'].binding.value}",
        "status not readable",
        f"blocking set: E-04 {table['E-04'].verdict.value} {table['E-04'].binding.value}",
    )
    assert (resolved.bound, resolved.conforming) == (4, 1)
    assert resolved.disposition == EXERCISED_BUT_BLOCKED
    assert resolved.producers == ("p",)


def test_every_verdict_and_binding_combination_decides_as_the_vocabulary_does(tmp_path: Path):
    """Property: an equation conforms exactly when `is_blocking` of its status is false, over every combination."""
    for verdict in Verdict:
        for binding in Binding:
            defects = (DivergenceClass.D3,) if verdict is Verdict.DIVERGENT else ()
            try:
                status = _status("E-01", verdict, binding, defects)
            except Exception:  # a combination the vocabulary itself refuses
                continue
            register = _register(tmp_path, _entry_text("a-work", ("E-01",)))
            (resolved,) = dispositions(register, {"a-work": ("p",)}, {"E-01": status})
            assert (resolved.conforming == 1) is (not is_blocking(status)), (verdict, binding)
            assert (resolved.disposition == CITED) is (not is_blocking(status))


def test_an_unconditional_entry_the_run_did_not_exercise_is_named_with_no_producers(tmp_path: Path):
    """Property: an unconditional entry is named with an empty producer tuple, an unexercised on-exercise one is not."""
    register = _register(
        tmp_path,
        _entry_text("a-work", policy="on-exercise"),
        _entry_text("b-work", policy="unconditional"),
    )

    named = named_entries(register, {})

    assert [(entry.id, producers) for entry, producers in named] == [("b-work", ())]
    (resolved,) = dispositions(register, {}, None)
    assert resolved.producers == () and resolved.disposition == CITED


def test_the_tally_of_nothing_is_zero_and_the_types_are_frozen(tmp_path: Path):
    """Property: no dispositions tally to zero everywhere, and the result types refuse assignment."""
    assert tally([]) == Tally(0, 0, 0, 0, 0)
    register = _register(tmp_path, _entry_text("a-work", ("E-01",), "unconditional"))
    (resolved,) = dispositions(register, {}, None)
    assert isinstance(resolved, Disposition)
    with pytest.raises(AttributeError):
        resolved.bound = 9  # type: ignore[misc]
    with pytest.raises(AttributeError):
        tally([resolved]).named = 9  # type: ignore[misc]
    assert tally([resolved]) == Tally(named=1, cited=0, blocked=1, bound=1, conforming=0)


def _table(tmp_path: Path, document: object) -> Path:
    """Write `document` as the status table."""
    path = tmp_path / "equation_status.json"
    path.write_text(json.dumps(document), encoding="utf-8")
    return path


@pytest.mark.parametrize(
    "value",
    [
        None,
        "CONFORMING",
        [],
        {},
        {"verdict": "CONFORMING", "binding": "BOUND"},
        {"verdict": "CONFORMING", "binding": "BOUND", "defect_list": [], "extra": 1},
        {"verdict": "PASSING", "binding": "BOUND", "defect_list": []},
        {"verdict": "CONFORMING", "binding": "OPEN", "defect_list": []},
        {"verdict": 1, "binding": "BOUND", "defect_list": []},
        {"verdict": None, "binding": "BOUND", "defect_list": []},
        {"verdict": ["CONFORMING"], "binding": "BOUND", "defect_list": []},
        {"verdict": "CONFORMING", "binding": "BOUND", "defect_list": None},
        {"verdict": "CONFORMING", "binding": "BOUND", "defect_list": "D3"},
        {"verdict": "CONFORMING", "binding": "BOUND", "defect_list": 3},
        {"verdict": "CONFORMING", "binding": "BOUND", "defect_list": {"D3": 1}},
        {"verdict": "CONFORMING", "binding": "BOUND", "defect_list": [["D3"]]},
        {"verdict": "CONFORMING", "binding": "BOUND", "defect_list": ["D3"]},
        {"verdict": "CONFORMING", "binding": "BOUND", "defect_list": ["Z1"]},
        {"verdict": "DIVERGENT", "binding": "BOUND", "defect_list": []},
    ],
)
def test_each_malformed_value_is_one_attribution_error_naming_the_equation(tmp_path: Path, value: object):
    """Property: every value that is not the form, or that the vocabulary refuses, raises `AttributionError` naming the equation."""
    path = _table(tmp_path, {"E-01": {"verdict": "CONFORMING", "binding": "BOUND", "defect_list": []}, "E-77": value})

    with pytest.raises(AttributionError, match="E-77"):
        read_status_table(path)


def test_a_refused_value_is_shown_in_the_message(tmp_path: Path):
    """Property: the message carries the value that was refused, not only its equation."""
    path = _table(tmp_path, {"E-05": {"verdict": "PASSING", "binding": "BOUND", "defect_list": []}})

    with pytest.raises(AttributionError) as raised:
        read_status_table(path)

    assert "PASSING" in str(raised.value) and str(path.name) in str(raised.value)


@pytest.mark.parametrize("document", [[], "x", 3, None, [{"E-01": {}}]])
def test_a_document_that_is_not_an_object_refuses_naming_the_file(tmp_path: Path, document: object):
    """Property: a JSON document that is not one object is refused naming the file."""
    path = _table(tmp_path, document)

    with pytest.raises(AttributionError, match="equation_status.json"):
        read_status_table(path)


def test_the_shipped_default_path_is_read_and_a_str_path_is_taken(tmp_path: Path):
    """Property: the default path holds no table at this chunk, and a `str` path reads like a `Path`."""
    assert read_status_table() is None
    path = _table(tmp_path, {"E-01": {"verdict": "CONFORMING", "binding": "BOUND", "defect_list": []}})
    assert read_status_table(str(path)) == {"E-01": Status("E-01", Verdict.CONFORMING, Binding.BOUND)}


def test_only_the_two_named_modules_import_the_conformance_vocabulary_and_none_imports_workflow():
    """Property: `resolution.py` and `status_table.py` are the subpackage's only importers of `multidriver_swg.conformance`.

    Class: decision 1 as the developer amended it at gate G7. Why: the amendment names two modules, and the
    register test's allow-list admits the conformance package for every module, so a third module could
    take the import unseen. Killed by: a convenience import of the conformance package from the register,
    the tag, the scanner or the entry file.
    """
    allowed = {"resolution.py", "status_table.py"}
    for path in SRC.glob("*.py"):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            modules = (
                [alias.name for alias in node.names]
                if isinstance(node, ast.Import)
                else [node.module or ""]
                if isinstance(node, ast.ImportFrom) and node.level == 0
                else []
            )
            for module in modules:
                assert not module.startswith("multidriver_swg.workflow"), (path.name, module)
                if module.startswith("multidriver_swg.conformance"):
                    assert path.name in allowed, (path.name, module)
