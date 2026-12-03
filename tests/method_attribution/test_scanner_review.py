"""Independent tests of the tag scanner, written against the design's account of what it reads.

Every arm writes a small tree under `tmp_path` and scans it. The arms ask what the scanner's own tests leave
open: where in a module a definition may sit and still be read, how a tag's argument, kind and position are
told apart, which imports are renamings, what the walk skips and counts, how a module that does not parse is
reported, and that nothing is imported.
"""

from __future__ import annotations

import ast
import sys
from pathlib import Path

import pytest

import multidriver_swg.method_attribution as package
from multidriver_swg.method_attribution import RenamedImport, Tag, TagScan, scan
from multidriver_swg.method_attribution import scanner as scanner_module

IMPORT = "from multidriver_swg.method_attribution import implements_method\n"


def _tree(root: Path, modules: dict[str, str]) -> Path:
    """Write `modules` as `{relative path: source}` under `root` and return the root."""
    for relative, source in modules.items():
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(source, encoding="utf-8")
    return root


def _one(tmp_path: Path, source: str) -> TagScan:
    """Scan a tree of the one module `m.py` holding `source`."""
    return scan(_tree(tmp_path, {"m.py": source}))


@pytest.mark.parametrize(
    "source",
    [
        'try:\n    @implements_method("a-work")\n    def f():\n        return 1\nexcept ImportError:\n    pass\n',
        'if True:\n    @implements_method("a-work")\n    def f():\n        return 1\n',
        'if False:\n    pass\nelse:\n    @implements_method("a-work")\n    def f():\n        return 1\n',
        'with open(__file__):\n    @implements_method("a-work")\n    def f():\n        return 1\n',
        'class Outer:\n    class Inner:\n        @implements_method("a-work")\n        def f(self):\n            return 1\n',
        'class Holder:\n    if True:\n        @implements_method("a-work")\n        def f(self):\n            return 1\n',
    ],
)
def test_a_tag_on_a_definition_that_is_not_directly_at_module_or_class_level_is_read(tmp_path: Path, source: str):
    """Property: a tag written inside a module-level `try`, `if` or `with`, or on a nested class's method, is reported.

    Class: where a definition sits. Why: the design's account of what the scan does not see names a tag applied
    in a function a factory builds, and nothing else; a tag a conditional import block or a nested class holds
    is a tag the scan could see and a precision check that never reads it passes a tree that carries it.
    Killed by: a walk of `tree.body` and the bodies of top-level classes only.
    """
    result = _one(tmp_path, IMPORT + source)

    assert [tag.argument for tag in result.tags] == ["a-work"]


def test_a_root_whose_own_path_holds_a_cache_directory_is_still_walked(tmp_path: Path):
    """Property: the `__pycache__` skip applies to the path below the root, not to the root's own location."""
    root = _tree(
        tmp_path / "__pycache__" / "project",
        {"m.py": IMPORT + '@implements_method("a-work")\ndef f():\n    return 1\n'},
    )

    result = scan(root)

    assert result.modules_parsed == 1
    assert len(result.tags) == 1


def test_a_cache_directory_at_any_depth_is_skipped_and_not_counted(tmp_path: Path):
    """Property: a module inside `__pycache__` at any depth is neither parsed nor counted."""
    root = _tree(
        tmp_path,
        {
            "a.py": "x = 1\n",
            "pkg/b.py": "x = 1\n",
            "__pycache__/c.py": "this is not python (\n",
            "pkg/__pycache__/d.py": "this is not python (\n",
        },
    )

    assert scan(root).modules_parsed == 2


def test_the_module_path_is_relative_to_the_root_in_posix_form_and_the_report_is_sorted(tmp_path: Path):
    """Property: tags carry `pkg/sub/mod.py` style paths and come back ordered by module and line."""
    tagged = IMPORT + '@implements_method("{name}")\ndef f():\n    return 1\n'
    root = _tree(
        tmp_path,
        {
            "z.py": tagged.format(name="z-work"),
            "pkg/sub/mod.py": tagged.format(name="m-work"),
            "a.py": tagged.format(name="a-work"),
        },
    )

    result = scan(root)

    assert [tag.module for tag in result.tags] == ["a.py", "pkg/sub/mod.py", "z.py"]
    assert [tag.argument for tag in result.tags] == ["a-work", "m-work", "z-work"]
    assert result.modules_parsed == 3


def test_a_bare_an_attribute_and_a_call_spelling_are_each_read_with_their_arguments(tmp_path: Path):
    """Property: `@implements_method`, `@m.implements_method("x")` and `@a.b.implements_method("y")` are tags."""
    result = _one(
        tmp_path,
        "@implements_method\ndef bare():\n    return 1\n\n"
        '@m.implements_method("x-work")\ndef attribute():\n    return 1\n\n'
        '@a.b.implements_method("y-work")\ndef deep():\n    return 1\n',
    )

    assert [(tag.function, tag.argument) for tag in result.tags] == [
        ("bare", None),
        ("attribute", "x-work"),
        ("deep", "y-work"),
    ]


@pytest.mark.parametrize(
    ("decorator", "expected"),
    [
        ('@implements_method("a-work")', "a-work"),
        ('@implements_method("a-" "work")', "a-work"),
        ('@implements_method(identifier="a-work")', None),
        ('@implements_method("a-work", "b-work")', None),
        ("@implements_method()", None),
        ("@implements_method(3)", None),
        ('@implements_method(b"a-work")', None),
        ('@implements_method(f"a-{x}")', None),
        ("@implements_method(NAME)", None),
        ('@implements_method(*["a-work"])', None),
        ("@implements_method(None)", None),
    ],
)
def test_the_argument_is_the_one_string_literal_and_otherwise_none(
    tmp_path: Path, decorator: str, expected: str | None
):
    """Property: `argument` is the single positional string literal, and `None` for every other form."""
    result = _one(tmp_path, f"{decorator}\ndef f():\n    return 1\n")

    assert len(result.tags) == 1
    assert result.tags[0].argument == expected


def test_the_kind_is_read_from_the_functions_own_body(tmp_path: Path):
    """Property: `yield` and `yield from` give a generator; a nested function's or lambda's yield does not."""
    result = _one(
        tmp_path,
        '@implements_method("a-work")\ndef plain():\n    return 1\n\n'
        '@implements_method("b-work")\ndef generator():\n    yield 1\n\n'
        '@implements_method("c-work")\ndef delegating():\n    yield from range(3)\n\n'
        '@implements_method("d-work")\ndef conditional():\n    if False:\n        for _ in range(2):\n            yield 1\n\n'
        '@implements_method("e-work")\ndef nested():\n    def inner():\n        yield 1\n    return inner\n\n'
        '@implements_method("f-work")\ndef lambda_inside():\n    return lambda: (yield)\n\n'
        '@implements_method("g-work")\nasync def coroutine():\n    return 1\n\n'
        '@implements_method("h-work")\nasync def async_generator():\n    yield 1\n',
    )

    assert {tag.function: tag.kind for tag in result.tags} == {
        "plain": "plain",
        "generator": "generator",
        "delegating": "generator",
        "conditional": "generator",
        "nested": "plain",
        "lambda_inside": "plain",
        "coroutine": "coroutine",
        "async_generator": "coroutine",
    }


def test_a_method_is_named_by_its_class_and_a_static_method_is_read(tmp_path: Path):
    """Property: a method's qualified name is `Class.method`, whatever kind of method it is."""
    result = _one(
        tmp_path,
        "class Model:\n"
        '    @implements_method("a-work")\n    def estimate(self):\n        return 1\n\n'
        '    @staticmethod\n    @implements_method("b-work")\n    def static():\n        return 1\n\n'
        '    @implements_method("c-work")\n    async def wait(self):\n        return 1\n',
    )

    assert [(tag.function, tag.kind) for tag in result.tags] == [
        ("Model.estimate", "plain"),
        ("Model.static", "plain"),
        ("Model.wait", "coroutine"),
    ]


def test_the_position_is_the_decorators_own_line(tmp_path: Path):
    """Property: `line` is the line of the decorator, not of the `def`, including a call spread over lines."""
    result = _one(tmp_path, 'x = 1\n\n@implements_method(\n    "a-work",\n)\ndef f():\n    return 1\n')

    assert [tag.line for tag in result.tags] == [3]


def test_above_pair_side_is_read_for_each_spelling_and_each_tag_of_a_stack(tmp_path: Path):
    """Property: a tag listed before `pair_side` is above it; one listed after is not; each tag of a stack is judged alone."""
    result = _one(
        tmp_path,
        '@implements_method("a-work")\n@pair_side(pair="p", side="current")\ndef above():\n    return 1\n\n'
        '@pair_side(pair="p", side="current")\n@implements_method("b-work")\ndef below():\n    return 1\n\n'
        '@implements_method("c-work")\n@pairs.pair_side(pair="p", side="current")\ndef attribute():\n    return 1\n\n'
        '@implements_method("d-work")\n@pair_side(pair="p", side="current")\n@implements_method("e-work")\ndef both():\n    return 1\n\n'
        '@implements_method("f-work")\ndef alone():\n    return 1\n',
    )

    assert {tag.argument: tag.above_pair_side for tag in result.tags} == {
        "a-work": True,
        "b-work": False,
        "c-work": True,
        "d-work": True,
        "e-work": False,
        "f-work": False,
    }


def test_a_tag_two_decorators_above_pair_side_is_still_above_it(tmp_path: Path):
    """Property: another decorator between the tag and `pair_side` does not hide the order."""
    result = _one(
        tmp_path,
        '@implements_method("a-work")\n@cache\n@pair_side(pair="p", side="current")\ndef f():\n    return 1\n',
    )

    assert result.tags[0].above_pair_side is True


@pytest.mark.parametrize(
    "line",
    [
        "from multidriver_swg.method_attribution import implements_method as im",
        "from multidriver_swg.method_attribution.tag import implements_method as im",
        "from .tag import implements_method as im",
        "from multidriver_swg.method_attribution import (implements_method as im)",
        "from multidriver_swg.method_attribution import recording_scope, implements_method as im",
    ],
)
def test_each_form_of_a_renamed_import_is_read_with_its_alias_and_line(tmp_path: Path, line: str):
    """Property: any `from … import implements_method as {other}` is reported with its module, line and alias."""
    result = _one(tmp_path, f"x = 1\n{line}\n")

    assert result.renamed_imports == (RenamedImport(module="m.py", line=2, alias="im"),)


def test_a_renamed_import_is_read_wherever_it_is_written(tmp_path: Path):
    """Property: an import inside a function, a class body, a `try` or an `if` is reported like a top-level one."""
    result = _one(
        tmp_path,
        "def f():\n    from a import implements_method as one\n\n"
        "class Holder:\n    from a import implements_method as two\n\n"
        "try:\n    from a import implements_method as three\nexcept ImportError:\n    pass\n"
        "if True:\n    from a import implements_method as four\n",
    )

    assert [(entry.line, entry.alias) for entry in result.renamed_imports] == [
        (2, "one"),
        (5, "two"),
        (8, "three"),
        (12, "four"),
    ]


def test_two_renamings_in_one_statement_are_two_reports(tmp_path: Path):
    """Property: one `from` statement binding the tag twice under other names reports both aliases."""
    result = _one(tmp_path, "from a import implements_method as one, implements_method as two\n")

    assert [entry.alias for entry in result.renamed_imports] == ["one", "two"]


@pytest.mark.parametrize(
    "line",
    [
        "from a import implements_method",
        "from a import implements_method as implements_method",
        "from a import recording_scope as other",
        "from a import other as implements_method",
        "import a as implements_method",
        "import a.b as other",
    ],
)
def test_an_import_that_does_not_rename_the_tag_is_not_reported(tmp_path: Path, line: str):
    """Property: the tag imported under its own name, and imports of other names, draw no renaming."""
    assert _one(tmp_path, line + "\n").renamed_imports == ()


def test_a_module_that_does_not_parse_raises_a_syntax_error_naming_the_file(tmp_path: Path):
    """Property: a tree holding a module that does not parse is refused with `SyntaxError`, not read as clean."""
    root = _tree(tmp_path, {"good.py": "x = 1\n", "bad.py": "def (:\n"})

    with pytest.raises(SyntaxError) as raised:
        scan(root)
    assert "bad.py" in str(raised.value.filename)


def test_nothing_is_imported(tmp_path: Path):
    """Property: a module whose import would raise or leave a trace is parsed and not run."""
    root = _tree(
        tmp_path,
        {
            "boom.py": "import sys\nsys.modules['scanner_review_sentinel'] = object()\nraise RuntimeError('imported')\n",
            "pkg/__init__.py": "raise RuntimeError('imported')\n",
            "pkg/inner.py": IMPORT + '@implements_method("a-work")\ndef f():\n    return 1\n',
        },
    )
    before = set(sys.modules)

    result = scan(root)

    assert "scanner_review_sentinel" not in sys.modules
    assert not {name for name in set(sys.modules) - before if name.startswith(("boom", "pkg"))}
    assert [tag.module for tag in result.tags] == ["pkg/inner.py"]
    assert result.modules_parsed == 3


def test_an_empty_tree_reads_nothing_and_a_package_marker_counts_as_a_module(tmp_path: Path):
    """Property: an empty root gives the empty report; each `__init__.py` is a parsed module."""
    assert scan(tmp_path) == TagScan((), (), 0)
    assert scan(_tree(tmp_path / "t", {"pkg/__init__.py": "", "pkg/m.py": ""})).modules_parsed == 2


def test_a_non_python_file_is_not_a_module(tmp_path: Path):
    """Property: only `*.py` files are parsed and counted."""
    root = _tree(tmp_path, {"a.py": "x = 1\n", "a.txt": "def (:\n", "b.pyi": "def (:\n", "c.toml": "x = 1\n"})

    assert scan(root).modules_parsed == 1


def test_the_report_types_are_frozen_with_tuple_members(tmp_path: Path):
    """Property: `TagScan`, `Tag` and `RenamedImport` are frozen, and the report's collections are tuples."""
    result = _one(tmp_path, IMPORT + '@implements_method("a-work")\ndef f():\n    return 1\n')

    assert isinstance(result.tags, tuple) and isinstance(result.renamed_imports, tuple)
    with pytest.raises(AttributeError):
        result.modules_parsed = 9  # type: ignore[misc]
    with pytest.raises(AttributeError):
        result.tags[0].argument = "x"  # type: ignore[misc]
    assert Tag.__dataclass_params__.frozen and RenamedImport.__dataclass_params__.frozen  # type: ignore[attr-defined]
    assert list(Tag.__dataclass_fields__) == [
        "module",
        "function",
        "line",
        "argument",
        "kind",
        "above_pair_side",
    ]


def test_the_scanner_states_the_tags_name_once_and_imports_only_the_standard_library_and_the_tag_module():
    """Property: the name `implements_method` is imported from `tag`, never restated; imports are standard library or `tag`."""
    source = Path(scanner_module.__file__).read_text(encoding="utf-8")
    tree = ast.parse(source)
    strings = [
        node.value
        for node in ast.walk(tree)
        if isinstance(node, ast.Constant) and isinstance(node.value, str) and node.value == "implements_method"
    ]
    stdlib = set(sys.stdlib_module_names)
    modules = [
        name
        for node in ast.walk(tree)
        for name in (
            [alias.name for alias in node.names]
            if isinstance(node, ast.Import)
            else [node.module or ""]
            if isinstance(node, ast.ImportFrom)
            else []
        )
    ]

    assert strings == []
    assert all(name.split(".")[0] in stdlib or name == "multidriver_swg.method_attribution.tag" for name in modules), (
        modules
    )


def test_the_package_exports_the_scan_names_in_a_sorted_literal_all():
    """Property: `scan`, `Tag`, `TagScan` and `RenamedImport` are exported, every name exists, and the list is sorted."""
    assert {"scan", "Tag", "TagScan", "RenamedImport"} <= set(package.__all__)
    assert all(hasattr(package, name) for name in package.__all__)
    assert package.__all__ == sorted(package.__all__)
    assert package.scan is scanner_module.scan


@pytest.mark.parametrize(
    "source",
    [
        "match 1:\n    case 1:\n        @implements_method('a-work')\n        def f():\n            return 1\n",
        "for _ in range(1):\n    pass\nelse:\n    @implements_method('a-work')\n    def f():\n        return 1\n",
        "while False:\n    pass\nelse:\n    @implements_method('a-work')\n    def f():\n        return 1\n",
        "try:\n    pass\nexcept ImportError:\n    @implements_method('a-work')\n    def f():\n        return 1\n",
        "try:\n    pass\nfinally:\n    @implements_method('a-work')\n    def f():\n        return 1\n",
        "try:\n    pass\nexcept* ImportError:\n    @implements_method('a-work')\n    def f():\n        return 1\n",
        "async def outer():\n    pass\n\nclass Holder:\n    try:\n        pass\n    except ImportError:\n        @implements_method('a-work')\n        def f(self):\n            return 1\n",
    ],
)
def test_every_block_a_module_or_class_can_hold_is_walked(tmp_path: Path, source: str):
    """Property: `match` cases, loop `else`, handlers, `finally` and `except*` blocks are read like a plain body."""
    assert [tag.argument for tag in _one(tmp_path, IMPORT + source).tags] == ["a-work"]


def test_a_nested_class_method_is_named_by_every_enclosing_class(tmp_path: Path):
    """Property: the qualified name joins every enclosing class, and a definition in a function body stays unread."""
    result = _one(
        tmp_path,
        "class Outer:\n    class Inner:\n        @implements_method('a-work')\n        def f(self):\n            return 1\n\n"
        "def factory():\n    @implements_method('b-work')\n    def built():\n        return 1\n    return built\n",
    )

    assert [(tag.function, tag.argument) for tag in result.tags] == [("Outer.Inner.f", "a-work")]
