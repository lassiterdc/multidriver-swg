"""Independent tests of the method register's reader, written against the design's criteria and not the loader's code.

Every arm writes a register into `tmp_path` holding one well-formed entry and breaks one thing. The arms
the loader's own tests already carry are not repeated; these ask the questions that file leaves open: a
required key that is absent, a value of the wrong type that must not be read as an absent key, a date that
is shaped like an ISO date and is not one, the finding's own naming of the entry it concerns, the form of
the shipped constants, and the import rule of DR-1.
"""

from __future__ import annotations

import ast
import dataclasses
import re
import sys
from pathlib import Path

import pytest

import multidriver_swg
from multidriver_swg.method_attribution import Entry, Register, entry_named, load, register, validate

HEADER = 'rule = "method-register"\nschema = "1.0"\ncontent_revision = 1\n'
ENTRY = {
    "id": '"gumbel-19-58"',
    "type": '"article-journal"',
    "title": '"Statistics of Extremes"',
    "author": '[{ family = "Gumbel", given = "E. J." }]',
    "issued": "{ date-parts = [[1958]] }",
    "DOI": '"10.1214/aoms/1177705677"',
    "container-title": '"The Annals of Mathematical Statistics"',
    "policy": '"unconditional"',
    "equations": '["E-01"]',
}
SRC = Path(multidriver_swg.__file__).parent / "method_attribution"


def _findings(tmp_path: Path, *entries: dict[str, str], header: str = HEADER) -> list[str]:
    """Validate a register of `entries` (the well-formed one when none is given) under `header`."""
    path = tmp_path / "method_register.toml"
    tables = "".join("\n[[entry]]\n" + "".join(f"{k} = {v}\n" for k, v in e.items()) for e in entries or (ENTRY,))
    path.write_text(header + tables, encoding="utf-8")
    return validate(load(path))


def _without(key: str) -> dict[str, str]:
    """The well-formed entry with `key` removed."""
    return {k: v for k, v in ENTRY.items() if k != key}


@pytest.mark.parametrize("key", ["id", "type", "title", "author", "issued", "policy", "equations"])
def test_each_required_key_missing_is_one_finding_naming_the_entry(tmp_path: Path, key: str):
    """Property: removing any required key (T2-entry-keys, `Required = yes`) draws exactly one finding.

    Class: DR-4's "a missing required key", over every key T2 marks required without condition. Why: the
    loader coerces a missing value to its empty form, and `equations` has an empty form (`()`) that is also
    a legal value, so an absent `equations` can read as "possibly empty" and pass. Killed by: a loader
    that cannot tell an absent list from an empty one.
    """
    findings = _findings(tmp_path, _without(key))

    assert len(findings) == 1, findings
    assert findings[0].startswith("entry 1:")


def test_an_empty_equation_list_is_admitted(tmp_path: Path):
    """Property: `equations = []` is the legal empty list and draws no finding (the control of the arm above)."""
    assert _findings(tmp_path, {**ENTRY, "equations": "[]"}) == []


def test_neither_doi_nor_url_is_one_finding(tmp_path: Path):
    """Property: an entry with neither DOI nor URL draws exactly one finding."""
    findings = _findings(tmp_path, _without("DOI"))

    assert len(findings) == 1, findings


def test_a_url_alone_satisfies_the_locator_and_a_book_needs_no_container_title(tmp_path: Path):
    """Property: URL without DOI, and a `book` without `container-title`, draw no finding.

    Class: the conditional requirements. Why: `container-title` is required only with `article-journal`,
    and DOI and URL are 'at least one'. Killed by: a validator that requires both locators or the container
    title for every type.
    """
    entry = {k: v for k, v in ENTRY.items() if k not in ("DOI", "container-title")}

    assert _findings(tmp_path, {**entry, "URL": '"https://example.org/x"', "type": '"book"'}) == []
    assert _findings(tmp_path, {**entry, "URL": '"https://example.org/x"', "type": '"report"'}) == []


def test_an_article_without_a_container_title_is_one_finding(tmp_path: Path):
    """Property: `article-journal` with no `container-title` draws exactly one finding naming it."""
    findings = _findings(tmp_path, _without("container-title"))

    assert len(findings) == 1
    assert "container-title" in findings[0]


def test_a_type_outside_its_domain_is_one_finding(tmp_path: Path):
    """Property: `type = "webpage"` draws exactly one finding naming the value."""
    findings = _findings(tmp_path, {**ENTRY, "type": '"webpage"'})

    assert len(findings) == 1
    assert "webpage" in findings[0]


def test_a_converges_with_entry_needs_no_basis(tmp_path: Path):
    """Property: `basis` is optional with `converges-with`, so its absence draws no finding."""
    assert _findings(tmp_path, {**ENTRY, "relation": '"converges-with"'}) == []


def test_first_implementation_alone_on_an_entry_with_no_relation_is_one_finding(tmp_path: Path):
    """Property: `first_implementation` on an entry that records no relation draws exactly one finding."""
    findings = _findings(tmp_path, {**ENTRY, "first_implementation": '"a note"'})

    assert len(findings) == 1
    assert "first_implementation" in findings[0]


def test_a_first_implemented_that_is_not_a_date_is_one_finding(tmp_path: Path):
    """Property: `first_implemented` must be an ISO date; a value shaped like one that is not a date is refused.

    Class: the value domain 'an ISO date' (T2-entry-keys). Why: a month 13 or a day 45 is no ISO date, and a
    check of the digit shape alone admits it. Killed by: a validator that matches the shape and parses
    nothing.
    """
    entry = {**ENTRY, "relation": '"converges-with"', "first_implementation": '"a note"'}

    assert _findings(tmp_path, {**entry, "first_implemented": '"1954-01-31"'}) == []
    assert len(_findings(tmp_path, {**entry, "first_implemented": '"1954-13-45"'})) == 1
    assert len(_findings(tmp_path, {**entry, "first_implemented": '"yesterday"'})) == 1


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("volume", "12"),
        ("issue", "3"),
        ("page", "5"),
        ("edition", "2"),
        ("relation", "7"),
        ("DOI", "5"),
        ("URL", "5"),
    ],
)
def test_a_value_of_the_wrong_type_is_a_finding_and_is_not_read_as_an_absent_key(tmp_path: Path, key: str, value: str):
    """Property: a present key whose value is not text draws a finding; it is never treated as the key absent.

    Class: every optional text key and `relation`, stated as a TOML integer, which is how a hand edit writes
    `volume = 12`. Why: the form's domain for each is 'non-empty text', and a loader that maps a non-text
    value to `None` makes the stated value vanish with no finding. Killed by: `_optional_string` returning
    None for a value that is present and wrong, with `validate` testing only for None.
    """
    findings = _findings(tmp_path, {**ENTRY, key: value, "URL": '"https://example.org/x"', **{key: value}})

    assert findings, f"{key} = {value} was read as an absent key"
    assert any(key in finding for finding in findings)


def test_an_empty_doi_beside_a_url_is_a_finding(tmp_path: Path):
    """Property: `DOI = ""` is outside the domain 'non-empty text' even when a URL is present."""
    assert _findings(tmp_path, {**ENTRY, "DOI": '""', "URL": '"https://example.org/x"'})


def test_a_non_table_author_among_tables_is_a_finding(tmp_path: Path):
    """Property: an author list holding a string beside a valid table draws a finding; the string does not vanish.

    Class: a list element outside its form. Why: `author = [{ family = "A" }, "B"]` silently reads as one
    author if non-table elements are filtered out. Killed by: a loader that drops what it cannot read and a
    validator that sees only what was kept.
    """
    assert _findings(tmp_path, {**ENTRY, "author": '[{ family = "Gumbel" }, "Someone"]'})


def test_a_non_string_equation_among_strings_is_a_finding(tmp_path: Path):
    """Property: `equations = ["E-01", 5]` draws a finding; the integer does not vanish."""
    assert _findings(tmp_path, {**ENTRY, "equations": '["E-01", 5]'})


def test_a_given_name_that_is_not_text_is_a_finding(tmp_path: Path):
    """Property: `given = 5` on an author is not read as an author with no given name."""
    assert _findings(tmp_path, {**ENTRY, "author": '[{ family = "Gumbel", given = 5 }]'})


def test_an_entry_table_that_is_not_an_array_of_tables_is_a_finding(tmp_path: Path):
    """Property: `entry = "x"` (a string where the array of entry tables belongs) is not read as no entries."""
    path = tmp_path / "method_register.toml"
    path.write_text(HEADER + 'entry = "x"\n', encoding="utf-8")

    assert validate(load(path))


def test_a_finding_names_the_entry_it_concerns_and_a_header_finding_names_the_header(tmp_path: Path):
    """Property: the second entry's defect is reported as `entry 2`, and a header defect as `header`.

    Class: DR-4's "each naming the entry index or the header". Killed by: an index that is not advanced
    per entry, or a header finding that carries no label.
    """
    findings = _findings(
        tmp_path,
        {**ENTRY, "id": '"a-work"'},
        {**ENTRY, "id": '"b-work"', "policy": '"always"'},
        header='rule = "method-register"\nschema = "1.0"\ncontent_revision = 0\n',
    )

    assert sorted(f.split(":")[0] for f in findings) == ["entry 2", "header"]


def test_one_defect_in_each_of_two_entries_is_two_findings(tmp_path: Path):
    """Property: findings are one per defect, so two entries with one defect each draw two."""
    findings = _findings(
        tmp_path,
        {**ENTRY, "id": '"a-work"', "policy": '"always"'},
        {**ENTRY, "id": '"b-work"', "policy": '"sometimes"'},
    )

    assert len(findings) == 2


def test_a_missing_or_empty_identifier_is_a_finding(tmp_path: Path):
    """Property: an entry with no `id`, and one with `id = ""`, each draw a finding naming the entry."""
    assert _findings(tmp_path, _without("id"))
    assert _findings(tmp_path, {**ENTRY, "id": '""'})


@pytest.mark.parametrize(
    "identifier", ["gumbel-", "-gumbel", "gumbel--x", "1gumbel", "gumbel_x", "gumbel x", "gumbel\\n"]
)
def test_an_identifier_outside_the_pattern_is_refused_at_its_edges(tmp_path: Path, identifier: str):
    """Property: each malformed identifier draws a finding, trailing newline included.

    Class: the pattern's anchors. Killed by: a `$` anchor read through `re.match`, which admits `gumbel\\n`.
    """
    assert _findings(tmp_path, {**ENTRY, "id": f'"{identifier}"'})


def test_a_digit_run_inside_a_word_is_a_whole_year(tmp_path: Path):
    """Property: `gumbel1958` and `a-19581` each hold four digits in a row and draw a finding."""
    assert _findings(tmp_path, {**ENTRY, "id": '"gumbel1958"'})
    assert _findings(tmp_path, {**ENTRY, "id": '"a-19581"'})


def test_three_entries_in_order_draw_no_finding_and_one_displaced_entry_draws_one(tmp_path: Path):
    """Property: sorted entries are clean; one entry out of place is one finding."""
    named = [{**ENTRY, "id": f'"{name}"'} for name in ("a-work", "b-work", "c-work")]

    assert _findings(tmp_path, *named) == []
    assert len(_findings(tmp_path, named[0], named[2], named[1])) == 1


def test_a_header_with_each_key_missing_is_one_finding(tmp_path: Path):
    """Property: removing `rule`, `schema` or `content_revision` from the header draws exactly one finding."""
    for line in HEADER.splitlines(keepends=True):
        findings = _findings(tmp_path, header=HEADER.replace(line, ""))

        assert len(findings) == 1, (line, findings)
        assert findings[0].startswith("header")


@pytest.mark.parametrize("revision", ["1.0", '"1"', "-3", "[1]"])
def test_a_content_revision_that_is_not_a_whole_number_is_one_finding(tmp_path: Path, revision: str):
    """Property: a float, a string, a negative and a list each draw exactly one finding."""
    findings = _findings(tmp_path, header=f'rule = "method-register"\nschema = "1.0"\ncontent_revision = {revision}\n')

    assert len(findings) == 1, findings


@pytest.mark.parametrize("schema", ['"1.0.0"', '"v1.0"', '" 1.0"', '"1.0\\n"', '"1."', "1.0"])
def test_a_schema_outside_major_dot_minor_is_one_finding(tmp_path: Path, schema: str):
    """Property: each schema value that is not `{MAJOR}.{MINOR}` draws exactly one finding."""
    findings = _findings(tmp_path, header=f'rule = "method-register"\nschema = {schema}\ncontent_revision = 1\n')

    assert len(findings) == 1, findings


def test_a_schema_with_a_higher_minor_is_admitted(tmp_path: Path):
    """Property: `schema = "1.10"` and `"2.0"` match the pattern and draw no finding."""
    for schema in ("1.10", "2.0"):
        assert (
            _findings(tmp_path, header=f'rule = "method-register"\nschema = "{schema}"\ncontent_revision = 7\n') == []
        )


def test_the_shipped_file_is_the_header_alone():
    """Property: the shipped register states exactly its three header keys and no `[[entry]]` (DR-17)."""
    text = register.REGISTER_PATH.read_text(encoding="utf-8")
    active = [line for line in text.splitlines() if line.strip() and not line.lstrip().startswith("#")]

    assert active == ['rule = "method-register"', 'schema = "1.0"', "content_revision = 1"]
    assert register.REGISTER_PATH == SRC / "method_register.toml"
    assert load(register.REGISTER_PATH) == load()


def test_the_records_are_frozen_and_entries_are_a_tuple(tmp_path: Path):
    """Property: `Register` and `Entry` refuse assignment, and `Register.entries` is a tuple (DR-4)."""
    path = tmp_path / "method_register.toml"
    path.write_text(HEADER + "\n[[entry]]\n" + "".join(f"{k} = {v}\n" for k, v in ENTRY.items()), encoding="utf-8")
    loaded = load(path)

    assert isinstance(loaded, Register)
    assert isinstance(loaded.entries, tuple)
    assert isinstance(loaded.entries[0], Entry)
    with pytest.raises(dataclasses.FrozenInstanceError):
        loaded.content_revision = 2  # type: ignore[misc]
    with pytest.raises(dataclasses.FrozenInstanceError):
        loaded.entries[0].title = "x"  # type: ignore[misc]
    assert dataclasses.is_dataclass(Entry) and Entry.__dataclass_params__.frozen  # type: ignore[attr-defined]


def test_entry_fields_are_the_t2_keys():
    """Property: every T2 entry key has a field of `Entry`, the hyphen written as an underscore."""
    fields = {f.name for f in dataclasses.fields(Entry)}
    keys = {k.replace("-", "_") for k in register.ENTRY_KEYS}

    assert keys <= fields
    assert fields - keys <= {"unknown_keys"}


def test_entry_named_on_an_empty_register_and_the_loaded_values(tmp_path: Path):
    """Property: `entry_named` is None on the shipped empty register, and a loaded entry carries its values."""
    assert entry_named(load(), "gumbel-19-58") is None
    path = tmp_path / "method_register.toml"
    path.write_text(HEADER + "\n[[entry]]\n" + "".join(f"{k} = {v}\n" for k, v in ENTRY.items()), encoding="utf-8")
    entry = entry_named(load(path), "gumbel-19-58")

    assert entry is not None
    assert entry.container_title == "The Annals of Mathematical Statistics"
    assert entry.issued == (1958,)
    assert entry.author[0].family == "Gumbel"
    assert entry.equations == ("E-01",)
    assert entry.policy == "unconditional"


def test_the_identifier_pattern_is_the_one_constant_and_it_is_exported():
    """Property: `IDENTIFIER_PATTERN` is the design's literal string, and `register.py` is its only statement."""
    assert register.IDENTIFIER_PATTERN == r"^[a-z][a-z0-9]*(-[a-z0-9]+)*$"
    for path in SRC.glob("*.py"):
        if path.name != "register.py":
            assert "a-z0-9" not in path.read_text(encoding="utf-8"), path


def test_the_subpackage_has_a_literal_all_and_the_root_lists_it():
    """Property: `__all__` of the subpackage is a literal list of names that exist, and the root lists the package."""
    tree = ast.parse((SRC / "__init__.py").read_text(encoding="utf-8"))
    literal = [
        node.value
        for node in tree.body
        if isinstance(node, ast.Assign) and any(getattr(t, "id", "") == "__all__" for t in node.targets)
    ]

    assert len(literal) == 1 and isinstance(literal[0], ast.List)
    names = [element.value for element in literal[0].elts]  # type: ignore[attr-defined]
    import multidriver_swg.method_attribution as package

    assert all(hasattr(package, name) for name in names)
    assert {"load", "validate", "entry_named", "Entry", "Register"} <= set(names)
    assert "method_attribution" in multidriver_swg.__all__
    assert multidriver_swg.__all__ == sorted(multidriver_swg.__all__)


CONFORMANCE_IMPORTERS = {"resolution.py", "status_table.py"}


def test_no_module_of_the_subpackage_imports_beyond_the_standard_library_and_itself():
    """Property: every import of the subpackage is the standard library, the subpackage itself, or — from `resolution.py` and `status_table.py` alone — the status vocabulary of `multidriver_swg.conformance`.

    Class: DR-1 as the developer amended it at gate G7. The one exception beyond the standard library and the
    subpackage is that vocabulary, and the amendment names the two modules that may take it: both build the
    run's values through `Status`, `Verdict`, `Binding` and `DivergenceClass`, so they read the published
    conformance interface rather than restating it. No module may import `multidriver_swg.workflow`. Killed by:
    a convenience import of a sibling package, or a third module taking the vocabulary unseen.
    """
    stdlib = set(sys.stdlib_module_names)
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
                top = module.split(".")[0]
                assert not module.startswith("multidriver_swg.workflow"), (path.name, module)
                if module.startswith("multidriver_swg.conformance"):
                    assert path.name in CONFORMANCE_IMPORTERS, (path.name, module)
                    continue
                assert top in stdlib or module.startswith("multidriver_swg.method_attribution"), (path.name, module)


def test_the_register_module_imports_nothing_from_its_own_package():
    """Property: `register.py` imports nothing from `multidriver_swg`, so the register reads with the package's dependencies absent."""
    source = (SRC / "register.py").read_text(encoding="utf-8")

    assert re.search(r"^\s*(from|import)\s+multidriver_swg", source, re.M) is None


def test_the_register_ships_as_package_data():
    """Property: `pyproject.toml`'s package-data for `multidriver_swg` names the register file (DR-1)."""
    import tomllib

    root = Path(multidriver_swg.__file__).parents[2]
    data = tomllib.loads((root / "pyproject.toml").read_text(encoding="utf-8"))
    shipped = data["tool"]["setuptools"]["package-data"]["multidriver_swg"]

    assert "method_attribution/method_register.toml" in shipped
    assert "divergence_ledger.toml" in shipped
    assert "workflow/Snakefile" in shipped
