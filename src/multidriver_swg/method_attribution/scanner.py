"""Read the method tags from a tree's source, and say how much of the tree was read.

A function states which published method it implements by carrying the `implements_method` tag, and a
reader needs that statement without running anything: a check that imported the package to ask would
import every module the tag sits in, and would read the tags of the modules this interpreter happens to
import rather than of the tree. So `scan` parses the source under a given root with `ast` and reports
three things.

The TAGS: every function definition a module reaches WITHOUT entering a function body — a definition at
module level, one written inside a module-level `if`, `try`, `with`, `for`, `while` or `match`, a method of
a class at any of those levels, and a method or definition of a class nested in a class — each decorator
whose final name is the tag's. A decorator is the tag when it is written `@implements_method("...")`, as an
attribute (`@tag.implements_method("...")`) or bare (`@implements_method`), because all three apply the same
decorator. Each tag records where it is written, the identifier it names (`None` when the argument is not
one string literal, which no register lookup can use), the qualified name of the definition it stands on —
every enclosing class's name, joined by dots — the kind of function it stands on, and whether it stands
above a `pair_side` in the decorator list.

The KIND is the reason the check can refuse what the tag itself allows: the decorator records a call, and a
generator or a coroutine function returns an object before its body runs, so a tag on one of those records
a use the run may never perform. `plain` is neither, `generator` is a `def` whose own body holds a `yield`
or a `yield from` — not one of its nested functions' — and `coroutine` is an `async def`.

The RENAMED IMPORTS: every `from {module} import implements_method as {other}` in the tree whose bound name
is not the tag's own, wherever it is written. A tag imported under another name still tags, but a reader of
the decorator list cannot see that `@im_` is `@implements_method`, so the check is the one place that can
refuse the alias.

The MODULE COUNT: how many modules the walk parsed. It is reported rather than inferred, because a walk
that skipped a directory would report fewer tags and look cleaner for it; a caller compares the count with
an enumeration that is not this walk's, which is the only way the skip becomes visible.

This module imports only the standard library and reads source without importing any of it, so it runs
wherever the package's dependencies are absent. `tests/correspondence/pair_scan.py` is left alone: it reads
declared pairs for the pre-refactor record, and this module answers a different question over the same file
population rather than sharing that module's index.

Not established here: that an identifier names a register entry, that a tagged function is the one that
implements the method, and that every function implementing a tagged method carries the tag. Four things
are not seen at all, and they are named so that a clean scan is read as a statement about them rather than
about the tree: a tag rebound by plain assignment (`other = implements_method`), one built through
`functools.partial` or `getattr`, one applied inside a function that a factory builds, and a DEFINITION
written inside a function's body — the walk stops at a function definition, because what it holds is built
when that function runs and not when the module is imported. The first three write no decorator list; the
fourth writes one this module never reaches.
"""

from __future__ import annotations

import ast
from dataclasses import dataclass
from pathlib import Path

from multidriver_swg.method_attribution.tag import TAG_NAME

PAIR_SIDE_NAME = "pair_side"
KIND_PLAIN = "plain"
KIND_GENERATOR = "generator"
KIND_COROUTINE = "coroutine"
KINDS = (KIND_PLAIN, KIND_GENERATOR, KIND_COROUTINE)
CACHE_DIRECTORY = "__pycache__"

Function = ast.FunctionDef | ast.AsyncFunctionDef


@dataclass(frozen=True)
class Tag:
    """One `implements_method` decorator as the source writes it.

    `module` is the file's path relative to the scanned root, in its posix form, so a report reads the same
    on every host; `function` is the qualified name (`estimate`, or `Model.estimate` for a method); `line` is
    the decorator's own line, not the function's.
    """

    module: str
    function: str
    line: int
    argument: str | None
    kind: str
    above_pair_side: bool


@dataclass(frozen=True)
class RenamedImport:
    """One `from … import implements_method as {alias}` whose bound name is not the tag's own.

    `module` is the file holding the import and `line` its line; `alias` is the name it binds, which is what
    makes the tag unreadable in a decorator list.
    """

    module: str
    line: int
    alias: str


@dataclass(frozen=True)
class TagScan:
    """What one scan read: its tags, the renamed imports of the tag, and how many modules it parsed."""

    tags: tuple[Tag, ...] = ()
    renamed_imports: tuple[RenamedImport, ...] = ()
    modules_parsed: int = 0


def scan(root: Path) -> TagScan:
    """Read every `*.py` module under `root`, skipping `__pycache__`, and report the tags `root` holds.

    The walk is `rglob("*.py")` over `root` in sorted order, so the report is the same on every run and on
    every host. Nothing is imported: a module that does not parse raises its own `SyntaxError`, which is
    the honest outcome for a tree whose tags cannot be read.
    """
    root = Path(root)
    tags: list[Tag] = []
    renamed: list[RenamedImport] = []
    modules = 0
    for path in sorted(root.rglob("*.py")):
        relative = path.relative_to(root)
        if CACHE_DIRECTORY in relative.parts:
            continue
        modules += 1
        module = relative.as_posix()
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        tags += _tags(tree, module)
        renamed += _renamed_imports(tree, module)
    return TagScan(
        tuple(sorted(tags, key=lambda tag: (tag.module, tag.line))),
        tuple(sorted(renamed, key=lambda entry: (entry.module, entry.line))),
        modules,
    )


def _tags(tree: ast.Module, module: str) -> list[Tag]:
    """Every tag on a definition `tree` reaches without entering a function body."""
    found: list[Tag] = []
    for qualname, function in _definitions([tree]):
        decorators = function.decorator_list
        for index, decorator in enumerate(decorators):
            if not _written_as(decorator, TAG_NAME):
                continue
            found.append(
                Tag(
                    module=module,
                    function=qualname,
                    line=decorator.lineno,
                    argument=_argument(decorator),
                    kind=_kind(function),
                    above_pair_side=any(_written_as(later, PAIR_SIDE_NAME) for later in decorators[index + 1 :]),
                )
            )
    return found


def _renamed_imports(tree: ast.Module, module: str) -> list[RenamedImport]:
    """Every import in `tree` that binds the tag under a name of its own, wherever the import is written."""
    return [
        RenamedImport(module=module, line=node.lineno, alias=alias.asname)
        for node in ast.walk(tree)
        if isinstance(node, ast.ImportFrom)
        for alias in node.names
        if alias.name == TAG_NAME and alias.asname is not None and alias.asname != TAG_NAME
    ]


def _argument(decorator: ast.expr) -> str | None:
    """The identifier a tag names, or `None` when the tag is written bare or its argument is not one string literal."""
    if not isinstance(decorator, ast.Call) or len(decorator.args) != 1 or decorator.keywords:
        return None
    value = decorator.args[0]
    return value.value if isinstance(value, ast.Constant) and isinstance(value.value, str) else None


def _kind(function: Function) -> str:
    """The kind of function a tag stands on: `coroutine` for an `async def`, `generator` for a `def` that yields."""
    if isinstance(function, ast.AsyncFunctionDef):
        return KIND_COROUTINE
    return KIND_GENERATOR if _yields(function) else KIND_PLAIN


def _yields(function: Function) -> bool:
    """Whether `function`'s own body holds a `yield` or a `yield from`, a nested function's body excluded."""
    stack = list(function.body)
    while stack:
        node = stack.pop()
        if isinstance(node, Function | ast.ClassDef | ast.Lambda):
            continue
        if isinstance(node, ast.Yield | ast.YieldFrom):
            return True
        stack.extend(ast.iter_child_nodes(node))
    return False


def _definitions(statements: list[ast.stmt], scope: tuple[str, ...] = ()) -> list[tuple[str, Function]]:
    """Every function definition `statements` holds outside a function body, with its qualified name.

    The walk descends into every block a module or a class can hold — the body of a statement that holds other
    statements, an `else`, a `finally`, a handler's body, a `match` case's body, and a class's body — and stops at a
    function definition, because a definition in a function's body is built when that function runs, which
    is the one placement this module does not read. `scope` carries the enclosing classes' names, so a
    method of a nested class is named by both.
    """
    found: list[tuple[str, Function]] = []
    for node in statements:
        if isinstance(node, Function):
            found.append((".".join((*scope, node.name)), node))
            continue
        if isinstance(node, ast.ClassDef):
            found += _definitions(node.body, (*scope, node.name))
            continue
        for block in _blocks(node):
            found += _definitions(block, scope)
    return found


def _blocks(node: ast.stmt) -> list[list[ast.stmt]]:
    """Every block of statements a statement that holds other statements holds: body, `orelse`, `finalbody`, handlers,
    cases."""
    blocks = [
        getattr(node, name) for name in ("body", "orelse", "finalbody") if isinstance(getattr(node, name, None), list)
    ]
    blocks += [handler.body for handler in getattr(node, "handlers", None) or []]
    blocks += [case.body for case in getattr(node, "cases", None) or []]
    return blocks


def _written_as(node: ast.expr, name: str) -> bool:
    """Whether a decorator is written with `name`: bare, as an attribute, or called, all three give its final name."""
    func = node.func if isinstance(node, ast.Call) else node
    if isinstance(func, ast.Attribute):
        return func.attr == name
    return getattr(func, "id", None) == name
