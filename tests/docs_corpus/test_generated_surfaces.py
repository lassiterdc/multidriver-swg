"""The generated pages declare what renders them, and each declared source is a file in the tree.

A page region is GENERATED when a directive or a hook writes it from a named source instead of an author
typing it, and `docs/generated_surfaces.toml` is the one statement of which pages those are: one row per
page, carrying the page and the file it is rendered from. The list is what makes the generation
checkable at all — a page whose region is rendered has no hand-written copy to compare, so a source that
has moved or been renamed leaves the page rendering nothing while every other check still passes.

The API page is the one generated region whose content is a closed list rather than a page body: it
carries one directive per name the package root exports, so a name added to `__all__` and not to the
page is an exported surface no reader of the reference can find, and a directive naming a name the root
does not export renders nothing while reading as documentation.

The method register is the single source this list admits as absent: the register is written by another
computing system and the page renders one sentence until its file exists.
"""

from __future__ import annotations

import ast
import re
import tomllib
from pathlib import Path

REPOSITORY = Path(__file__).resolve().parents[2]
SURFACES = REPOSITORY / "docs" / "generated_surfaces.toml"
API_PAGE = REPOSITORY / "docs" / "api.md"
PACKAGE_INIT = REPOSITORY / "src" / "multidriver_swg" / "__init__.py"

DIRECTIVE = re.compile(r"^:::\s+(?P<target>\S+)\s*$")

# The one page whose rendered source may be absent, because the file it renders arrives from a system
# that is not in this tree yet. The row still names the path it will read, so the check turns its
# absence from a pass into a failure the moment the page stops being the register's.
ABSENT_SOURCE_ADMITTED = frozenset({"docs/method-register.md"})


def _rows() -> list[dict[str, object]]:
    """Return every `[[surface]]` table the list declares, refusing a list that carries none."""
    document = tomllib.loads(SURFACES.read_text(encoding="utf-8"))
    rows = document.get("surface")
    assert isinstance(rows, list), "docs/generated_surfaces.toml declares no [[surface]] array"
    assert rows, "docs/generated_surfaces.toml lists no generated surface"
    return rows


def _api_directives() -> list[str]:
    """Return the target of every mkdocstrings directive the API page carries, in page order."""
    return [
        matched.group("target")
        for matched in map(DIRECTIVE.match, API_PAGE.read_text(encoding="utf-8").splitlines())
        if matched is not None
    ]


def _exported_names() -> list[str]:
    """Return the names the package root declares in `__all__`, read from the source rather than imported.

    The reference is checked against the tree the test runs in, so the page's own source file is read:
    importing the package would read whichever copy the interpreter resolved, which is a different tree
    whenever the test runs from a checkout whose install points elsewhere.
    """
    tree = ast.parse(PACKAGE_INIT.read_text(encoding="utf-8"))
    for node in tree.body:
        if not isinstance(node, ast.Assign):
            continue
        if not any(isinstance(target, ast.Name) and target.id == "__all__" for target in node.targets):
            continue
        assert isinstance(node.value, ast.List | ast.Tuple), "`__all__` is not a list or tuple literal"
        return [
            element.value
            for element in node.value.elts
            if isinstance(element, ast.Constant) and isinstance(element.value, str)
        ]
    raise AssertionError("src/multidriver_swg/__init__.py declares no `__all__`")


def test_every_listed_surface_names_the_page_and_the_source_it_renders():
    """Property: every row carries a non-empty page path and a non-empty source path.

    Class: REGRESSION — the list does not exist before this change, so every assertion here reds on the
    pre-change tree. The plausible wrong form is a row that names only the page a reader sees and no
    source, which records that a page is generated and not what generates it.
    Why it is required: a row is the only place the page-and-source pairing is stated, so a row missing
    either side is a generated region whose source is nowhere written down.
    Killed by: dropping `source` from a row, or writing a page or a source as empty text.
    Second correct implementation: the same pairs in any order and any comment style; only the presence
    of both keys as non-empty text is asserted.
    """
    for row in _rows():
        page = row.get("page")
        source = row.get("source")
        assert isinstance(page, str) and page, f"a surface row names no page: {row!r}"
        assert isinstance(source, str) and source, f"the {page} row names no source: {row!r}"


def test_every_listed_source_is_a_file_in_the_tree():
    """Property: each row's source resolves to a file, except the register page's admitted absence.

    Class: REGRESSION — ...
    Why it is required: the directive that renders the region reads that path, so a source that has
    moved renders nothing and the page reads as documentation of a form nothing checks.
    Killed by: renaming or deleting a listed source.
    Second correct implementation: any path that resolves to a file; the check reads the row, never a
    constant, so a moved file follows its row.
    """
    absent = [
        str(row["source"])
        for row in _rows()
        if row["page"] not in ABSENT_SOURCE_ADMITTED and not (REPOSITORY / str(row["source"])).is_file()
    ]
    assert absent == [], f"a listed generated source is not in the tree: {', '.join(absent)}"


def test_the_api_page_renders_one_directive_per_name_the_root_exports():
    """Property: the API page's directive targets are exactly the root's exported names, once each.

    Class: REGRESSION — the page carried one directive over the whole package before this change, so
    the pre-change page names five fewer targets than the root exports. The plausible wrong form is a
    page that lists a module nobody exports or omits one whose export was added later.
    Why it is required: the page is the reference for the surface the package declares, so a name one
    side carries alone is either a documented name a caller cannot import or an exported name no
    reference page lists.
    Killed by: adding a name to `__all__` without a directive, or adding a directive for a name the
    root does not export.
    Second correct implementation: the same directives in another order; each side is compared as a
    set, with each side alone named in the failure message.
    """
    directives = _api_directives()
    rendered = set(directives)
    declared = {f"multidriver_swg.{name}" for name in _exported_names()}

    rendered_alone = sorted(rendered - declared)
    declared_alone = sorted(declared - rendered)
    repeated = sorted({target for target in directives if directives.count(target) > 1})
    assert not rendered_alone and not declared_alone and not repeated, (
        f"the API page renders names the package does not export: {rendered_alone}; "
        f"the package exports names the page does not render: {declared_alone}; "
        f"the page renders a name more than once: {repeated}"
    )
