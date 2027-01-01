"""Mutation review of the generated configuration reference and the generated-surface list.

The two checks under review read one tree: the real repository, resolved from their own file's
location. A check that only ever runs green on the real tree has not shown it can fail, so each test
here loads the two check modules, breaks exactly one fact the checks read (a page copy in a scratch
directory, or the already-loaded source tree in memory), and requires at least one check function to
fail by an assertion. A control run with nothing broken must be green, so a red mutant run is red
because of its mutation.

The scratch API page is generated from the root's own export list, so the mutants of that page start
from a page that agrees with the root and are not hidden by whatever the real page currently lacks.
The real page's own agreement with the root is held by the check modules themselves.

The checks are loaded under private names from their files, which leaves the collected copies alone;
each mutation is applied with `monkeypatch`, so it is undone when its test ends.
"""

from __future__ import annotations

import ast
import importlib.util
import re
import tomllib
from collections.abc import Callable
from pathlib import Path
from types import ModuleType

import griffe
import pytest

REPOSITORY = Path(__file__).resolve().parents[2]
HERE = Path(__file__).resolve().parent
RETIRED_TEST = "def test_the_documented_field_table_names_exactly_the_fields_the_loader_reads"
CLASSES = (
    "MainConfiguration",
    "JudgementConfiguration",
    "LocalConfiguration",
    "SlurmConfiguration",
    "MarginalDistributionFittingConfiguration",
    "VersionStackingConfiguration",
    "DependenceModellingConfiguration",
)


def _load_checks(name: str) -> ModuleType:
    """Load one check module from its file under a private name."""
    spec = importlib.util.spec_from_file_location(f"_review_{name}", HERE / f"{name}.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


FIELDS = _load_checks("test_field_descriptions")
SURFACES = _load_checks("test_generated_surfaces")
API_CHECK = "test_the_api_page_renders_one_directive_per_name_the_root_exports"


def _checks(module: ModuleType, *, api: bool = True) -> list[Callable[[], None]]:
    """Return a check module's test functions, leaving out the API comparison unless `api` is set."""
    return [
        function
        for name, function in vars(module).items()
        if name.startswith("test_") and callable(function) and (api or name != API_CHECK)
    ]


def _red(module: ModuleType = FIELDS, *, api: bool = True) -> bool:
    """Whether at least one of `module`'s check functions fails by an assertion in the current state."""
    for check in _checks(module, api=api):
        try:
            check()
        except AssertionError:
            return True
    return False


def _page(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, old: str, new: str) -> None:
    """Point the checks at a copy of the configuration page with the one occurrence of `old` replaced."""
    text = FIELDS.PAGE.read_text(encoding="utf-8")
    assert text.count(old) == 1, f"mutation anchor occurs {text.count(old)} times: {old!r}"
    copy = tmp_path / "main-configuration.md"
    copy.write_text(text.replace(old, new), encoding="utf-8")
    monkeypatch.setattr(FIELDS, "PAGE", copy)


def _api(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, names: list[str], exported: list[str] | None = None) -> None:
    """Point the checks at an API page of `names` and a root `__init__` exporting `exported` (default the real names)."""
    real = SURFACES._exported_names()
    root = tmp_path / "__init__.py"
    root.write_text(f"__all__ = {(real if exported is None else exported)!r}\n", encoding="utf-8")
    page = tmp_path / "api.md"
    page.write_text("# API Reference\n\n" + "".join(f"::: {name}\n\n" for name in names), encoding="utf-8")
    monkeypatch.setattr(SURFACES, "PACKAGE_INIT", root)
    monkeypatch.setattr(SURFACES, "API_PAGE", page)


def _surfaces(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, text: str) -> None:
    rows = tmp_path / "generated_surfaces.toml"
    rows.write_text(text, encoding="utf-8")
    monkeypatch.setattr(SURFACES, "SURFACES", rows)


def _real_names() -> list[str]:
    return [f"multidriver_swg.{name}" for name in SURFACES._exported_names()]


def test_the_checks_are_green_on_the_untouched_state_and_print_the_field_count(capsys: pytest.CaptureFixture[str]):
    """Property: with nothing broken, the config-page checks are green and print the derived field count.

    Class: HARNESS CONTROL — every mutant test below depends on a green start.
    Why it is required: a start that is already red makes every mutant look refused.
    Killed by: nothing in the code under review; it kills a broken harness, and it reds when the page
    or the surface list has drifted from the code.
    Second correct implementation: the same walk over the five classes' annotated fields.
    """
    for check in _checks(FIELDS):
        check()
    declared = sum(
        isinstance(node, ast.AnnAssign)
        for class_name in CLASSES
        for node in next(
            c
            for c in ast.parse(Path(FIELDS.TREE.filepath).read_text(encoding="utf-8")).body
            if isinstance(c, ast.ClassDef) and c.name == class_name
        ).body
    )
    printed = re.search(r"(\d+) field", capsys.readouterr().out)
    assert printed is not None, "the completeness walk prints no field count"
    assert int(printed.group(1)) == declared


def test_the_api_checks_are_green_on_a_page_that_agrees_with_the_root(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Property: a page of exactly the exported names, once each, is accepted.

    Class: HARNESS CONTROL — the base every API mutant below departs from.
    Why it is required: a base the check already refuses makes each mutant look refused.
    Killed by: a check that refuses a correct page.
    Second correct implementation: the same directives in any order.
    """
    _api(tmp_path, monkeypatch, _real_names())
    SURFACES.test_the_api_page_renders_one_directive_per_name_the_root_exports()


def test_a_flow_form_members_list_is_the_same_fact(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Property: a members list in flow form is read as the same list as the block form.

    Class: HARNESS CONTROL — mkdocstrings documents both spellings of one YAML list.
    Why it is required: a reader of one spelling refuses a correct page.
    Killed by: a reader that only understands the block form.
    Second correct implementation: any reader of the YAML option.
    """
    block = "        - partition\n        - account\n        - jobs\n        - default\n        - rows\n        - allocation\n        - engine\n"
    _page(
        tmp_path,
        monkeypatch,
        "      members:\n" + block,
        "      members: [partition, account, jobs, default, rows, allocation, engine]\n",
    )
    FIELDS.test_each_rendered_class_lists_exactly_the_fields_it_declares()


@pytest.mark.parametrize(
    "old,new",
    [
        ("        - seed\n", ""),
        ("      members:\n        - cores\n", "      members: []\n"),
        ("        - seed\n", "        - seed\n        - not_a_field\n"),
        ("        - seed\n", "        - mode\n"),
        (
            "::: multidriver_swg.run_configuration.main_configuration.LocalConfiguration\n"
            "    options:\n      members:\n        - cores\n\n",
            "",
        ),
    ],
    ids=[
        "members omits a field",
        "members omits the only field of a class",
        "members names an absent field",
        "members repeats a field and omits another",
        "page drops one class directive",
    ],
)
def test_a_members_list_or_class_list_off_the_code_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, old: str, new: str
):
    """Property: a members list that differs from its class's fields, or a missing class, reddens a check.

    Class: MUTATION — one broken page fact per case.
    Why it is required: the directive renders only what it lists, so an unlisted field is silently
    dropped from the reference and an unknown name renders nothing while reading as documented.
    Killed by: a comparison of counts only, or of sets that ignores a repeat.
    Second correct implementation: any check that reds each case.
    """
    _page(tmp_path, monkeypatch, old, new)
    assert _red()


def test_a_page_listing_no_class_is_refused(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Property: a configuration page with no class directive reddens a check.

    Class: MUTATION — the empty list.
    Why it is required: a loop over zero classes passes whatever it was meant to check.
    Killed by: a walk with no guard against an empty list.
    Second correct implementation: any check that reds the empty page.
    """
    text = FIELDS.PAGE.read_text(encoding="utf-8")
    kept = re.sub(
        r"^::: multidriver_swg\.run_configuration\.main_configuration\.\w+\n(?:[ \t]+.*\n|\n)*", "", text, flags=re.M
    )
    assert kept != text
    page = tmp_path / "main-configuration.md"
    page.write_text(kept, encoding="utf-8")
    monkeypatch.setattr(FIELDS, "PAGE", page)
    assert _red()


@pytest.mark.parametrize(
    "class_name,field_name", [("MainConfiguration", "seed"), ("VersionStackingConfiguration", "allow_mixed_versions")]
)
def test_a_field_without_its_description_is_refused(monkeypatch: pytest.MonkeyPatch, class_name: str, field_name: str):
    """Property: removing one field's attribute docstring reddens a check.

    Class: MUTATION — applied to the loaded source tree in memory.
    Why it is required: the directive renders the docstring, so a field without one is a row that
    states nothing.
    Killed by: a check that reads the class docstring or only the field names.
    Second correct implementation: any check that reds a missing description.
    """
    monkeypatch.setattr(FIELDS.TREE[class_name][field_name], "docstring", None)
    assert _red()


def test_a_documented_listed_field_the_loader_does_not_read_is_refused(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Property: a documented, listed field with no entry in the loader's key tuple reddens a check.

    Class: MUTATION — the retired table's strongest property kept.
    Why it is required: the loader refuses a key outside its tuple, so the page would document a value
    the loader rejects.
    Killed by: checks that compare the page to the class and never the class to the tuple.
    Second correct implementation: any check that pairs each class with its tuple.
    """
    cls = FIELDS.TREE["SlurmConfiguration"]
    extra = griffe.Attribute("extra_key", docstring=griffe.Docstring("A documented field the loader does not read."))
    monkeypatch.setitem(cls.members, "extra_key", extra)
    _page(tmp_path, monkeypatch, "        - engine\n", "        - engine\n        - extra_key\n")
    assert _red()


def test_a_loader_key_with_no_field_is_refused(monkeypatch: pytest.MonkeyPatch):
    """Property: a key in the loader's tuple that no field declares reddens a check.

    Class: MUTATION — the other direction of the pairing.
    Why it is required: the loader would accept a key and never read it.
    Killed by: a check of fields against keys only.
    Second correct implementation: any check that names each side alone.
    """
    keys = FIELDS.LOADER_KEY_SETS["SlurmConfiguration"]
    monkeypatch.setitem(FIELDS.LOADER_KEY_SETS, "SlurmConfiguration", (*keys, "ghost_key"))
    assert _red()


def test_a_listed_source_that_is_absent_is_refused(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Property: a surface row whose source is not a file reddens a check.

    Class: MUTATION — a moved or renamed source.
    Why it is required: the directive reads that path, so the region renders nothing.
    Killed by: a check that reads only the row's keys.
    Second correct implementation: any check that resolves each source.
    """
    _surfaces(tmp_path, monkeypatch, '[[surface]]\npage = "docs/api.md"\nsource = "src/multidriver_swg/missing.py"\n')
    assert _red(SURFACES, api=False)


@pytest.mark.parametrize(
    "text", ["# no rows\n", '[[surface]]\npage = "docs/api.md"\n'], ids=["no row", "row without source"]
)
def test_an_empty_or_sourceless_surface_list_is_refused(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, text: str):
    """Property: a list with no row, or a row with no source, reddens a check.

    Class: MUTATION — the empty list and the half-written row.
    Why it is required: the row is the only statement of what generates a page.
    Killed by: a loop over zero rows, or a row read without its source.
    Second correct implementation: any check that reds both.
    """
    _surfaces(tmp_path, monkeypatch, text)
    assert _red(SURFACES, api=False)


def test_an_api_page_off_the_root_is_refused(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Property: a page missing one exported name, or rendering one not exported, reddens a check.

    Class: MUTATION — the page lags the root by one name; the other direction is the next test.
    Why it is required: an unlisted export has no reference entry; an unexported directive renders nothing.
    Killed by: a one-sided comparison.
    Second correct implementation: any check naming each side alone.
    """
    names = _real_names()
    _api(tmp_path, monkeypatch, names[:-1])
    assert _red(SURFACES)


def test_an_api_page_rendering_an_unexported_name_is_refused(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Property: a directive for a name the root does not export reddens a check.

    Class: MUTATION — the page lists something no caller can import.
    Why it is required: it renders nothing while reading as documentation.
    Killed by: a comparison that only counts missing names.
    Second correct implementation: any check naming the extra directive.
    """
    _api(tmp_path, monkeypatch, [*_real_names(), "multidriver_swg.not_exported"])
    assert _red(SURFACES)


def test_an_api_page_rendering_a_submodule_for_an_exported_name_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """Property: a submodule directive in place of the exported name reddens a check.

    Class: MUTATION — same count, wrong target.
    Why it is required: a length comparison passes it.
    Killed by: a check of the number of directives.
    Second correct implementation: any set comparison.
    """
    names = _real_names()
    _api(tmp_path, monkeypatch, [*names[:-1], f"{names[-1]}.cli"])
    assert _red(SURFACES)


def test_a_root_export_without_a_directive_is_refused(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Property: a name added to the root's `__all__` and not to the page reddens a check.

    Class: MUTATION — the page lags the declaration.
    Why it is required: the exported surface has an entry no reader can find.
    Killed by: a check that reads the page alone.
    Second correct implementation: any comparison against the root's declaration.
    """
    names = _real_names()
    _api(tmp_path, monkeypatch, names, exported=[*SURFACES._exported_names(), "newly_exported"])
    assert _red(SURFACES)


def test_a_name_rendered_twice_on_the_api_page_is_refused(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Property: a second directive for one exported name reddens a check.

    Class: MUTATION — the page's own statement is one directive per name.
    Why it is required: a repeated directive renders the entry twice and the copies drift.
    Killed by: a comparison of sets that forgets multiplicity.
    Second correct implementation: any check that counts each name.
    """
    names = _real_names()
    _api(tmp_path, monkeypatch, [*names, names[0]])
    assert _red(SURFACES)


def test_the_retired_field_table_test_is_gone_and_its_helper_stays():
    """Property: the hand-table test is absent from the review module, whose revision-table test keeps its helper.

    Class: REGRESSION — the pre-change module carries the retired test.
    Why it is required: the generated page replaces the table, so the test comparing it is a second,
    stale statement; the helper is what the revision-table test still calls.
    Killed by: leaving the test in place, or deleting the helper the revision test uses.
    Second correct implementation: the module with the revision-table test unchanged.
    """
    text = (REPOSITORY / "tests" / "test_main_configuration_review.py").read_text(encoding="utf-8")
    assert RETIRED_TEST not in text
    assert "def _documented_field_labels" in text
    assert text.count("_documented_field_labels(") >= 2, "no test calls the helper any more"


def test_every_listed_page_exists_and_carries_a_directive():
    """Property: each surface row names a page that exists and renders at least one directive.

    Class: NEW CAPABILITY — the list says which pages are generated; a row whose page carries no
    directive claims generation that does not happen.
    Why it is required: the list is the one statement of what is generated.
    Killed by: a row for a Python-sourced page with no `:::` line, or for a page that does not exist (a page the site hook renders from a data file carries a token, not a directive).
    Second correct implementation: any list whose every page carries a directive.
    """
    rows = tomllib.loads((REPOSITORY / "docs" / "generated_surfaces.toml").read_text(encoding="utf-8"))["surface"]
    pages = {row["page"] for row in rows}
    assert {"docs/api.md", "docs/main-configuration.md"} <= pages
    for row in rows:
        text = (REPOSITORY / row["page"]).read_text(encoding="utf-8")
        if row["source"].endswith(".py"):
            assert re.search(r"^:::\s+\S+", text, flags=re.MULTILINE), f"{row['page']} carries no directive"
