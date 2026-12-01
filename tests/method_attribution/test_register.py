"""Tests of the method register's reader: the shipped register is clean, and each refusal fires once.

Every refusal arm writes a register into `tmp_path` holding one well-formed entry, then breaks exactly
one thing, and asserts that exactly one finding comes back naming that thing. So the well-formed entry is
every arm's satisfying input, and a refusal that fires on it reds the arm. The header arms replace the
shipped header, and the order and duplicate arms carry two entries, because those defects are facts about
the entry list rather than about one entry.

The limbs the design names one at a time are here one at a time: an identifier outside the pattern, an
identifier holding a year written whole, a split year admitted, a duplicate identifier, a policy and a
relation outside their domains, a derived work with no basis, a first implementation on a work of another
kind, a missing title, entries out of identifier order, and a header whose rule, schema or content
revision is wrong — including `content_revision = true`, which is a boolean and not the whole number the
form asks for.
"""

from __future__ import annotations

from pathlib import Path

from multidriver_swg.method_attribution import entry_named, load, validate

HEADER = 'rule = "method-register"\nschema = "1.0"\ncontent_revision = 1\n'
AUTHOR = '[{ family = "Gumbel", given = "E. J." }]'
ISSUED = "{ date-parts = [[1958]] }"
ENTRY = {
    "id": '"gumbel-19-58"',
    "type": '"article-journal"',
    "title": '"Statistics of Extremes"',
    "author": AUTHOR,
    "issued": ISSUED,
    "DOI": '"10.1214/aoms/1177705677"',
    "container-title": '"The Annals of Mathematical Statistics"',
    "policy": '"unconditional"',
    "equations": '["E-01"]',
}
DERIVED = {**ENTRY, "relation": '"derived-from"', "basis": '"the annual-maximum fit is his"'}


def _text(entries: tuple[dict[str, str], ...], header: str = HEADER, extra_header: str = "") -> str:
    """A register file holding `header`, the extra header keys, and one `[[entry]]` table per entry."""
    tables = "".join(
        "\n[[entry]]\n" + "".join(f"{key} = {value}\n" for key, value in entry.items()) for entry in entries
    )
    return header + extra_header + tables


def _findings(
    tmp_path: Path,
    entries: tuple[dict[str, str], ...] = (ENTRY,),
    header: str = HEADER,
    extra_header: str = "",
) -> list[str]:
    """Validate a register of `entries` under `header`, each the well-formed one unless replaced."""
    path = tmp_path / "method_register.toml"
    path.write_text(_text(entries, header, extra_header), encoding="utf-8")
    return validate(load(path))


def _without(entry: dict[str, str], key: str) -> dict[str, str]:
    """`entry` with `key` removed."""
    return {name: value for name, value in entry.items() if name != key}


def test_the_shipped_register_is_clean():
    """Property: the register the package ships loads as its header states and validates with no finding.

    Class: the shipped register at every stage — header only at landing, entries added as compute systems
    adopt them. Why: the register ships with its header alone, so any finding here would refuse every
    real run at the register step. Killed by: a validator that refuses an empty entry list, or a header
    the loader reads under another name.
    """
    register = load()

    assert register.rule == "method-register"
    assert register.schema == "1.0"
    assert register.content_revision == 1
    assert register.entries == ()
    assert validate(register) == []


def test_a_well_formed_entry_draws_no_finding(tmp_path: Path):
    """Property: one entry of every required key and a split year in its identifier validates with no finding.

    Class: every refusal arm's satisfying input. Why: a refusal that fires on a well-formed entry would
    make the other arms' single-finding assertions pass for the wrong reason. Killed by: a validator that
    requires a key the form makes optional, or that reads `issued` as something other than one date.
    """
    assert _findings(tmp_path) == []


def test_a_split_year_in_an_identifier_draws_no_finding(tmp_path: Path):
    """Property: `gumbel-19-58`, a year split across two words, is an admitted identifier.

    Class: the four-digit refusal's boundary. Why: the refusal exists to stop a year written whole, and a
    refusal that also stopped the split form would refuse the entry form the design names as its example.
    Killed by: an identifier test that counts digits anywhere in the identifier rather than four in a row.
    """
    assert _findings(tmp_path, entries=({**ENTRY, "id": '"gumbel-19-58"'},)) == []


def test_an_unknown_key_is_refused(tmp_path: Path):
    """Property: a key the closed key set does not name draws exactly one finding naming the key."""
    findings = _findings(tmp_path, entries=({**ENTRY, "note": '"seen at a conference"'},))

    assert len(findings) == 1
    assert "note" in findings[0]


def test_an_identifier_outside_the_pattern_is_refused(tmp_path: Path):
    """Property: an identifier with a capital letter draws exactly one finding naming the identifier."""
    findings = _findings(tmp_path, entries=({**ENTRY, "id": '"Gumbel"'},))

    assert len(findings) == 1
    assert "Gumbel" in findings[0]


def test_an_identifier_holding_a_whole_year_is_refused(tmp_path: Path):
    """Property: an identifier holding four digits in a row draws exactly one finding naming it."""
    findings = _findings(tmp_path, entries=({**ENTRY, "id": '"gumbel-1958"'},))

    assert len(findings) == 1
    assert "gumbel-1958" in findings[0]


def test_a_duplicate_identifier_is_refused(tmp_path: Path):
    """Property: two entries carrying one identifier draw exactly one finding naming it."""
    findings = _findings(tmp_path, entries=(ENTRY, ENTRY))

    assert len(findings) == 1
    assert "gumbel-19-58" in findings[0]
    assert "more than one entry" in findings[0]


def test_a_policy_outside_its_domain_is_refused(tmp_path: Path):
    """Property: `policy = "always"` draws exactly one finding naming the value."""
    findings = _findings(tmp_path, entries=({**ENTRY, "policy": '"always"'},))

    assert len(findings) == 1
    assert "always" in findings[0]


def test_a_relation_outside_its_domain_is_refused(tmp_path: Path):
    """Property: `relation = "extends"` draws exactly one finding naming the value."""
    findings = _findings(tmp_path, entries=({**ENTRY, "relation": '"extends"'},))

    assert len(findings) == 1
    assert "extends" in findings[0]


def test_a_derived_work_without_a_basis_is_refused(tmp_path: Path):
    """Property: a `derived-from` entry carrying no basis draws exactly one finding naming the basis."""
    findings = _findings(tmp_path, entries=({**ENTRY, "relation": '"derived-from"'},))

    assert len(findings) == 1
    assert "basis" in findings[0]


def test_a_first_implementation_on_a_derived_work_is_refused(tmp_path: Path):
    """Property: `first_implemented` on a `derived-from` entry draws exactly one finding naming the field.

    Class: the closed set of `converges-with`'s own fields. Why: a first implementation states that the
    code reached the method independently, which contradicts a work the code derived the method from.
    Killed by: a validator that admits the two fields on every entry.
    """
    findings = _findings(tmp_path, entries=({**DERIVED, "first_implemented": '"1954-01-31"'},))

    assert len(findings) == 1
    assert "first_implemented" in findings[0]


def test_a_converges_with_work_carries_its_first_implementation(tmp_path: Path):
    """Property: a `converges-with` entry with a basis, a first date and an artifact draws no finding."""
    entry = {
        **ENTRY,
        "relation": '"converges-with"',
        "basis": '"the estimator agrees term for term"',
        "first_implemented": '"1954-01-31"',
        "first_implementation": '"the 1954 technical note"',
    }

    assert _findings(tmp_path, entries=(entry,)) == []


def test_a_missing_title_is_refused(tmp_path: Path):
    """Property: an entry with no title draws exactly one finding naming the title."""
    findings = _findings(tmp_path, entries=(_without(ENTRY, "title"),))

    assert len(findings) == 1
    assert "title" in findings[0]


def test_entries_out_of_identifier_order_are_refused(tmp_path: Path):
    """Property: entries whose identifiers descend draw exactly one finding naming the order.

    Class: the file's stored order. Why: the register is read by a person, and a list sorted by identifier
    is how they find the one entry they came for. Killed by: a validator that reads entries in file order
    and never compares their identifiers.
    """
    findings = _findings(tmp_path, entries=({**ENTRY, "id": '"b-work"'}, {**ENTRY, "id": '"a-work"'}))

    assert len(findings) == 1
    assert "sorted" in findings[0]


def test_a_rule_that_is_not_the_registers_is_refused(tmp_path: Path):
    """Property: a header naming another rule draws exactly one finding naming the rule."""
    findings = _findings(tmp_path, header='rule = "register"\nschema = "1.0"\ncontent_revision = 1\n')

    assert len(findings) == 1
    assert "register" in findings[0]


def test_a_schema_without_a_minor_number_is_refused(tmp_path: Path):
    """Property: `schema = "1"` draws exactly one finding naming the schema."""
    findings = _findings(tmp_path, header='rule = "method-register"\nschema = "1"\ncontent_revision = 1\n')

    assert len(findings) == 1
    assert "schema" in findings[0]


def test_a_content_revision_below_one_is_refused(tmp_path: Path):
    """Property: `content_revision = 0` draws exactly one finding naming the revision."""
    findings = _findings(tmp_path, header='rule = "method-register"\nschema = "1.0"\ncontent_revision = 0\n')

    assert len(findings) == 1
    assert "content_revision" in findings[0]


def test_a_boolean_content_revision_is_refused(tmp_path: Path):
    """Property: `content_revision = true` draws exactly one finding naming the revision.

    Class: a boolean where a whole number belongs. Why: `bool` is an `int` subclass, so a reader that only
    asks `isinstance(value, int)` reads `true` as the revision 1 and admits the file. Killed by: that
    reader. Second correct implementation: compare the type exactly rather than excluding `bool`.
    """
    findings = _findings(tmp_path, header='rule = "method-register"\nschema = "1.0"\ncontent_revision = true\n')

    assert len(findings) == 1
    assert "content_revision" in findings[0]


def test_an_unknown_header_key_is_refused(tmp_path: Path):
    """Property: a fourth header key draws exactly one finding naming the key.

    Class: the header's three-key form. Why: the header states the file's rule and its revision, and a key
    outside those three stated something no reader of this file looks for. Killed by: a loader that keeps
    every top-level key and a validator that checks only the three it knows.
    """
    findings = _findings(tmp_path, extra_header='statement = "what this file is"\n')

    assert len(findings) == 1
    assert "statement" in findings[0]


def test_entry_named_returns_the_entry_and_none_for_a_missing_one(tmp_path: Path):
    """Property: `entry_named` returns the entry of the identifier it is given, and None for another."""
    path = tmp_path / "method_register.toml"
    path.write_text(_text((ENTRY, DERIVED)), encoding="utf-8")
    register = load(path)

    found = entry_named(register, "gumbel-19-58")

    assert found is not None
    assert found.id == "gumbel-19-58"
    assert found.title == "Statistics of Extremes"
    assert entry_named(register, "someone-else") is None
