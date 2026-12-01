"""Tests of the tag scan: what a tag is, what it records, and how much of a tree the walk read.

Every arm writes a small tree under `tmp_path` and scans it, so the module file names are the test's own and
the expectations can be read against the sources beside them. Two arms are about what the scan must NOT see:
a tag applied inside a factory-built function, and a tag rebound to another name by plain assignment — both
are the scan's stated residual, and a scan that reported them would be reading more than it claims.

The module count is asserted against the number of files the test wrote, because that is the one figure a
caller compares with an enumeration that is not this walk's.
"""

from __future__ import annotations

import textwrap
from pathlib import Path

from multidriver_swg.method_attribution import TagScan, scan

TAGGED = """
from multidriver_swg.method_attribution import implements_method


@implements_method("gumbel-19-58")
def estimate(values):
    return max(values)
"""


def _tree(tmp_path: Path, modules: dict[str, str]) -> Path:
    """Write `modules` as `{relative path: source}` under `tmp_path` and return `tmp_path`."""
    for relative, source in modules.items():
        path = tmp_path / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(textwrap.dedent(source), encoding="utf-8")
    return tmp_path


def test_a_call_spelling_is_read_with_its_position_and_argument(tmp_path: Path):
    """Property: `@implements_method("x")` on a module-level function is reported with its module, function, line and identifier.

    Class: the spelling every tag in this package is written in. Why: the scan is the only reader of the tags
    that does not import the code, so its position and identifier are what a check has to work from. Killed
    by: a scan that reports the function's line rather than the decorator's, or the path from the process's
    working directory rather than from the scanned root.
    """
    root = _tree(tmp_path, {"pkg/mod.py": TAGGED})
    found = scan(root).tags

    assert len(found) == 1
    assert (found[0].module, found[0].function, found[0].line) == ("pkg/mod.py", "estimate", 5)
    assert found[0].argument == "gumbel-19-58"
    assert found[0].kind == "plain"
    assert found[0].above_pair_side is False


def test_a_bare_and_an_attribute_spelling_are_each_read(tmp_path: Path):
    """Property: `@implements_method` with no call and `@tags.implements_method("x")` are both the tag.

    Class: the two spellings besides the call on a bare name. Why: all three apply the same decorator, and a
    scan that read only the call on a bare name would let an aliased or attribute spelling through the check
    unnoticed. Killed by: a reader that requires `ast.Call` with a `Name` func. Second correct implementation:
    comparing the unparsed decorator against the tag's name.
    """
    root = _tree(
        tmp_path,
        {
            "pkg/attribute.py": """
                import multidriver_swg.method_attribution as tags


                @tags.implements_method("gumbel-19-58")
                def through_attribute(values):
                    return max(values)
                """,
            "pkg/bare.py": """
                from multidriver_swg.method_attribution import implements_method


                @implements_method
                def bare(values):
                    return max(values)
                """,
        },
    )
    found = {tag.function: tag for tag in scan(root).tags}

    assert sorted(found) == ["bare", "through_attribute"]
    assert found["through_attribute"].argument == "gumbel-19-58"
    assert found["bare"].argument is None


def test_a_method_of_a_module_level_class_is_read_with_its_qualified_name(tmp_path: Path):
    """Property: a tag on a method is reported as `Class.method`, and a tag on a function inside a function is not.

    Class: the definitions a decorator can stand on, and the one it cannot be seen on. Why: a method
    implements a method as a module-level function does, while a nested definition is not reachable from the
    module and its tag is applied only when its factory runs. Killed by: a walk that reads every `FunctionDef`
    in the tree, or that names a method by its bare name.
    """
    root = _tree(
        tmp_path,
        {
            "pkg/modelled.py": """
                from multidriver_swg.method_attribution import implements_method


                class Model:
                    @implements_method("gumbel-19-58")
                    def estimate(self, values):
                        return max(values)


                def factory():
                    @implements_method("gumbel-19-58")
                    def built(values):
                        return max(values)

                    return built
                """,
        },
    )
    found = scan(root).tags

    assert [tag.function for tag in found] == ["Model.estimate"]


def test_the_kind_names_a_generator_and_a_coroutine_and_leaves_a_plain_def_alone(tmp_path: Path):
    """Property: a `def` holding `yield` is `generator`, an `async def` is `coroutine`, and everything else is `plain`.

    Class: the three function kinds, including the two the check refuses a tag on. Why: the decorator records a
    call, and a generator or coroutine function returns an object before its body runs, so the kind is what
    lets the check refuse the tag; a scan that reported every tag as plain would make that refusal unreachable.
    Killed by: a kind taken from the module rather than the definition, or a `yield` search that counts a
    nested generator's.
    """
    root = _tree(
        tmp_path,
        {
            "pkg/kinds.py": """
                from multidriver_swg.method_attribution import implements_method


                @implements_method("gumbel-19-58")
                def rows(values):
                    for value in values:
                        yield value


                @implements_method("gumbel-19-58")
                async def fetch(values):
                    return max(values)


                @implements_method("gumbel-19-58")
                def plain(values):
                    return [value for value in values]
                """,
        },
    )
    found = {tag.function: tag.kind for tag in scan(root).tags}

    assert found == {"rows": "generator", "fetch": "coroutine", "plain": "plain"}


def test_a_yield_in_a_nested_function_does_not_make_the_outer_def_a_generator(tmp_path: Path):
    """Property: a `def` whose only `yield` sits inside a nested function is `plain`.

    Class: the boundary of the kind test. Why: a plain function that defines a generator is not one, and
    calling it does run its body, so refusing its tag as a generator's would refuse a correct tag. Killed by:
    an `ast.walk` over the whole definition.
    """
    root = _tree(
        tmp_path,
        {
            "pkg/nested.py": """
                from multidriver_swg.method_attribution import implements_method


                @implements_method("gumbel-19-58")
                def outer(values):
                    def inner():
                        yield 1

                    return inner
                """,
        },
    )

    assert [tag.kind for tag in scan(root).tags] == ["plain"]


def test_the_order_against_pair_side_is_recorded_for_the_higher_and_the_lower_tag(tmp_path: Path):
    """Property: a tag above `pair_side` is `above_pair_side`, and a tag below it is not.

    Class: both orders of the two recording decorators. Why: the check refuses the order the package does not
    write, so the scan has to report which order it read; a reader that always answered false would make the
    refusal unreachable, and one that always answered true would refuse every paired tag. Killed by: a scan
    that tests the tag against itself rather than the decorators below it.
    """
    root = _tree(
        tmp_path,
        {
            "pkg/ordered.py": """
                from multidriver_swg.method_attribution import implements_method
                from multidriver_swg.pairs import pair_side


                @implements_method("gumbel-19-58")
                @pair_side(pair="p", side="current")
                def above(values):
                    return max(values)


                @pair_side(pair="q", side="current")
                @implements_method("gumbel-19-58")
                def below(values):
                    return max(values)
                """,
        },
    )
    found = {tag.function: tag.above_pair_side for tag in scan(root).tags}

    assert found == {"above": True, "below": False}


def test_a_renamed_import_of_the_tag_is_reported_with_its_module_and_line(tmp_path: Path):
    """Property: `from … import implements_method as im` is reported with the file, the line and the bound name.

    Class: the alias the check refuses, written at module level and inside a function. Why: a tag written
    `@im_` still tags, and a reader of the decorator list cannot tell it from another decorator, so the import
    is the only place the alias can be caught. Killed by: reading only module-level imports, or reporting the
    import's module rather than the file that holds it.
    """
    root = _tree(
        tmp_path,
        {
            "pkg/aliased.py": """
                from multidriver_swg.method_attribution import implements_method as im


                @im("gumbel-19-58")
                def tagged(values):
                    return max(values)


                def local():
                    from multidriver_swg.method_attribution.tag import implements_method as local_im

                    return local_im
                """,
            "pkg/plain.py": """
                from multidriver_swg.method_attribution import implements_method


                @implements_method("gumbel-19-58")
                def direct(values):
                    return max(values)
                """,
        },
    )
    found = scan(root).renamed_imports

    assert [(entry.module, entry.line, entry.alias) for entry in found] == [
        ("pkg/aliased.py", 2, "im"),
        ("pkg/aliased.py", 11, "local_im"),
    ]


def test_the_module_count_is_the_files_written_and_a_cache_directory_is_skipped(tmp_path: Path):
    """Property: `modules_parsed` equals the `*.py` files written outside `__pycache__`.

    Class: the tree the walk reads, with a cache directory the interpreter would also create. Why: the count
    is what a caller compares with an enumeration that is not this walk's, so a walk that parsed a byte-code
    directory or missed a module would report a figure that could not be compared. Killed by: a count taken
    from the tags rather than the modules, or a walk that does not skip `__pycache__`.
    """
    root = _tree(
        tmp_path,
        {
            "pkg/one.py": "VALUE = 1\n",
            "pkg/two.py": "VALUE = 2\n",
            "pkg/__pycache__/stale.py": "VALUE = 3\n",
            "top.py": "VALUE = 4\n",
        },
    )

    assert scan(root).modules_parsed == 3


def test_a_tag_rebound_by_assignment_and_one_applied_inside_a_factory_are_not_seen(tmp_path: Path):
    """Property: `other = implements_method` and a tag applied by a factory build no decorator, so the scan reports neither.

    Class: the residual the module docstring names. Why: the scan reads definitions, and these two write no
    decorator list; a scan that resolved the alias would claim a reading it does not perform, and one that
    walked inside factory bodies would report a tag whose application the run may never reach. Killed by: a
    name-resolution pass over assignments.
    """
    root = _tree(
        tmp_path,
        {
            "pkg/rebound.py": """
                from multidriver_swg.method_attribution import implements_method

                other = implements_method


                @other("gumbel-19-58")
                def rebound(values):
                    return max(values)


                def factory():
                    def built(function):
                        return implements_method("gumbel-19-58")(function)

                    return built
                """,
        },
    )
    result = scan(root)

    assert result.tags == ()
    assert result.renamed_imports == ()
    assert result.modules_parsed == 1


def test_an_empty_tree_scans_to_nothing(tmp_path: Path):
    """Property: a root with no module reports no tag, no renamed import and a count of zero."""
    assert scan(tmp_path) == TagScan()
    assert scan(tmp_path).modules_parsed == 0
    assert scan(tmp_path).tags == ()
