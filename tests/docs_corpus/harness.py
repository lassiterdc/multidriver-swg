"""The documentation page harness: run a page's marked commands and check its marked numbers.

A page states commands a reader types and numbers a reader trusts, and a test carrying a pasted copy
of either cannot see the page drift away from it. This module reads the page itself. Every fenced
`bash` block directly preceded by the line `<!-- corpus-run -->` runs, in page order and in one
shell, so a directory a command changes or a variable it sets is still there for the command after
it; a number the page quotes is marked `<!-- corpus-number: name -->` and is checked against the
output of the page's `<!-- corpus-value: name = command -->` line, which runs after the blocks.

What runs is what a reader is shown. The version tokens a page carries are replaced by the site's own
`substitute_version`, loaded from `mkdocs_hooks.py` by path, so the page and the bytes its commands
run out of are one rendering. A page that carries no token needs no hook, which is what keeps this
module usable before the hook exists.
"""

from __future__ import annotations

import html.parser
import importlib.util
import os
import re
import subprocess
import tempfile
import tomllib
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path

REPOSITORY = Path(__file__).resolve().parents[2]
HOOK_FILE = "mkdocs_hooks.py"
RUN_MARKER = "<!-- corpus-run -->"
VERSION_TOKENS = ("{toolkit_version}", "{toolkit_version_notice}")

_NUMBER_MARKER = re.compile(r"<!--\s*corpus-number:\s*(?P<name>[A-Za-z0-9][A-Za-z0-9_.-]*)\s*-->")
_VALUE_MARKER = re.compile(r"<!--\s*corpus-value:\s*(?P<name>[A-Za-z0-9][A-Za-z0-9_.-]*)\s*=\s*(?P<command>.*?)\s*-->")
_FENCE_OPEN = re.compile(r"^(?P<indent> {0,3})(?P<fence>`{3,})(?P<info>[^`]*)$")
_FENCE_CLOSE = re.compile(r"^ {0,3}(?P<fence>`{3,})\s*$")
# One separator is printed before each block, so each block's own output is the text between two of
# them and the last separator printed names the block the shell stopped in. The bytes are a record
# separator and a fixed word, which a page's command does not print by accident.
_SEPARATOR = re.compile("\x1eCORPUS-BLOCK (\\d+)\x1e\n")


class HarnessError(RuntimeError):
    """A page the harness cannot read or run: an unclosed fence, two value lines for one name, a missing hook."""


@dataclass(frozen=True)
class BlockRun:
    """One marked block: its text, its exit status, and its output.

    `exit_code` is `None` for a block that never ran, which is every block after the one the shell
    stopped in: with `-e` the shell ends the page at the first command that exits non-zero.
    """

    index: int
    command: str
    exit_code: int | None
    output: str

    @property
    def passed(self) -> bool:
        """Whether the block ran and exited 0."""
        return self.exit_code == 0


@dataclass(frozen=True)
class NumberRun:
    """One marked number: the text the page quotes, the page's command for it, and what it printed.

    `command` is `None` when the page marks a number and states no value line for it, and `exit_code`
    is `None` in that case too: the page broke the contract before any command could run.
    """

    name: str
    expected: str
    command: str | None
    exit_code: int | None
    actual: str

    @property
    def passed(self) -> bool:
        """Whether the command ran, exited 0, and printed exactly the text the page quotes."""
        return self.exit_code == 0 and self.actual == self.expected


@dataclass(frozen=True)
class PageRun:
    """What running a page produced: every block in page order, every marked number, and the shell's status."""

    blocks: tuple[BlockRun, ...]
    numbers: tuple[NumberRun, ...]
    shell_exit: int = 0

    @property
    def ok(self) -> bool:
        """Whether every block ran and exited 0 and every marked number matched its command."""
        return all(block.passed for block in self.blocks) and all(number.passed for number in self.numbers)

    def failures(self) -> tuple[str, ...]:
        """One sentence per failure, in page order, so a red run names what broke and where."""
        lines: list[str] = []
        for block in self.blocks:
            if block.exit_code == 0:
                continue
            if block.exit_code is None:
                lines.append(f"block {block.index + 1} did not run: the shell ended before reaching it")
            else:
                lines.append(f"block {block.index + 1} exited {block.exit_code}: {_first_line(block.command)}")
        for number in self.numbers:
            if number.passed:
                continue
            if number.command is None:
                lines.append(f"number `{number.name}` is marked and the page states no value line for it")
            elif number.exit_code != 0:
                lines.append(f"number `{number.name}`: its command exited {number.exit_code}: {number.command}")
            else:
                lines.append(
                    f"number `{number.name}` is quoted as {number.expected!r} and its command printed {number.actual!r}"
                )
        if self.shell_exit != 0 and not self.blocks:
            lines.append(f"the shell exited {self.shell_exit} before running any block")
        return tuple(lines)


def _first_line(text: str) -> str:
    """The first non-blank line of `text`, for a failure message that stays on one line."""
    for line in text.splitlines():
        if line.strip():
            return line.strip()
    return ""


def load_substitute_version(hook_path: Path) -> Callable[[str, str], str]:
    """The site hook's `substitute_version`, loaded from `hook_path` by path.

    Loading by path rather than importing the repository root is what makes the page a reader sees
    and the bytes a page's commands run one rendering: there is one implementation, and the harness
    calls the site's own.
    """
    if not hook_path.is_file():
        raise HarnessError(f"the site's build hook is absent at {hook_path}")
    spec = importlib.util.spec_from_file_location("multidriver_swg_docs_hook", hook_path)
    if spec is None or spec.loader is None:
        raise HarnessError(f"the site's build hook cannot be loaded from {hook_path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    function = getattr(module, "substitute_version", None)
    if not callable(function):
        raise HarnessError(f"the site's build hook at {hook_path} defines no substitute_version")
    return function


def toolkit_version(repo_root: Path = REPOSITORY) -> str:
    """`[project] version` from the repository's `pyproject.toml`, the one statement of the version."""
    with (repo_root / "pyproject.toml").open("rb") as handle:
        return str(tomllib.load(handle)["project"]["version"])


def substitute_version(text: str, *, repo_root: Path | None = None, hook_path: Path | None = None) -> str:
    """Replace `text`'s version tokens through the site's own `substitute_version`.

    A page that carries neither token renders identically under any substitution, so the hook is
    read only for a page that carries one. That is what lets this module run a page before the hook
    exists, while a page carrying a token fails naming the hook it needs instead of running a token.
    """
    if not any(token in text for token in VERSION_TOKENS):
        return text
    root = REPOSITORY if repo_root is None else repo_root
    hook = root / HOOK_FILE if hook_path is None else hook_path
    return load_substitute_version(hook)(text, toolkit_version(root))


@dataclass(frozen=True)
class _Fence:
    """A fenced block of a page: where it opens, its info string, its body, and whether it is marked."""

    line: int
    indent: int
    info: str
    body: tuple[str, ...]
    marked: bool


def _dedent(line: str, indent: int) -> str:
    """`line` with up to `indent` leading spaces removed, which is what a fence's indentation strips."""
    removed = 0
    while removed < indent and removed < len(line) and line[removed] == " ":
        removed += 1
    return line[removed:]


def _scan(text: str) -> tuple[tuple[_Fence, ...], tuple[str, ...]]:
    """Every fenced block of `text`, and every line outside one.

    The prose lines are returned separately because a marker written inside a code sample is sample
    text and not a marker: a page may show a reader how to mark a block without having it run.
    """
    lines = text.splitlines()
    fences: list[_Fence] = []
    prose: list[str] = []
    index = 0
    while index < len(lines):
        opening = _FENCE_OPEN.match(lines[index])
        if opening is None:
            prose.append(lines[index])
            index += 1
            continue
        start = index
        indent = len(opening.group("indent"))
        ticks = len(opening.group("fence"))
        info = opening.group("info").strip()
        marked = start > 0 and lines[start - 1].strip() == RUN_MARKER
        body: list[str] = []
        index += 1
        while index < len(lines):
            closing = _FENCE_CLOSE.match(lines[index])
            if closing is not None and len(closing.group("fence")) >= ticks:
                break
            body.append(_dedent(lines[index], indent))
            index += 1
        else:
            raise HarnessError(f"the fenced block opened on line {start + 1} is never closed")
        fences.append(_Fence(line=start + 1, indent=indent, info=info, body=tuple(body), marked=marked))
        index += 1
    return tuple(fences), tuple(prose)


def _marked_bash(fences: Iterable[_Fence]) -> tuple[_Fence, ...]:
    """The fences that are both marked and `bash`, in page order."""
    return tuple(fence for fence in fences if fence.marked and fence.info.split()[:1] == ["bash"])


def _number_marks(prose: Sequence[str]) -> tuple[tuple[str, str], ...]:
    """Every `(name, quoted text)` a prose line marks, in page order.

    The quoted text is the last whitespace-separated word before the marker, because the marker sits
    directly after the number: `The runner is 3.11<!-- corpus-number: python -->` quotes `3.11`.
    """
    marks: list[tuple[str, str]] = []
    for line in prose:
        for match in _NUMBER_MARKER.finditer(line):
            quoted = line[: match.start()].split()
            marks.append((match.group("name"), quoted[-1] if quoted else ""))
    return tuple(marks)


def _value_commands(prose: Sequence[str]) -> tuple[tuple[str, str], ...]:
    """Every `(name, command)` a prose line states, refusing a second line for one name."""
    commands: dict[str, str] = {}
    for line in prose:
        for match in _VALUE_MARKER.finditer(line):
            name = match.group("name")
            if name in commands:
                raise HarnessError(f"the page states two value lines for {name!r}")
            commands[name] = match.group("command")
    return tuple(commands.items())


def marked_blocks(text: str) -> tuple[str, ...]:
    """Every fenced `bash` block directly preceded by the run marker, in page order."""
    fences, _ = _scan(text)
    return tuple("\n".join(fence.body) for fence in _marked_bash(fences))


def marked_numbers(text: str) -> tuple[tuple[str, str], ...]:
    """Every `(name, quoted text)` the page marks, in page order."""
    _, prose = _scan(text)
    return _number_marks(prose)


def value_commands(text: str) -> dict[str, str]:
    """Every name the page states a shell command for, and that command."""
    _, prose = _scan(text)
    return dict(_value_commands(prose))


def _run_blocks(
    commands: Sequence[str], *, cwd: Path, env: Mapping[str, str], bash: str
) -> tuple[tuple[BlockRun, ...], int]:
    """Run `commands` in order in one `bash -e` process, and read each block's status and output."""
    script = "".join(
        f"printf '\\036CORPUS-BLOCK {index}\\036\\n'\n{command}\n" for index, command in enumerate(commands)
    )
    with tempfile.TemporaryDirectory() as directory:
        script_path = Path(directory) / "page.sh"
        script_path.write_text(script, encoding="utf-8")
        try:
            completed = subprocess.run(
                [bash, "-e", str(script_path)],
                cwd=cwd,
                env=dict(env),
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
            )
        except OSError as failure:
            raise HarnessError(f"the page's blocks could not start {bash}: {failure}") from failure
    output = completed.stdout
    separators = list(_SEPARATOR.finditer(output))
    segments: dict[int, str] = {}
    for position, match in enumerate(separators):
        end = separators[position + 1].start() if position + 1 < len(separators) else len(output)
        segments[int(match.group(1))] = output[match.end() : end]
    stopped = int(separators[-1].group(1)) if completed.returncode != 0 and separators else None
    blocks: list[BlockRun] = []
    for index, command in enumerate(commands):
        # A block counts as run only when its own separator was printed. The shell's status alone
        # cannot say that: a block whose last command is `exit 0` ends the shell successfully and
        # leaves every later marker unprinted, so a status derived from `returncode` would report
        # those blocks as passed although none of their commands ran.
        if index not in segments:
            status: int | None = None
        elif completed.returncode == 0 or (stopped is not None and index < stopped):
            status = 0
        elif stopped is not None and index == stopped:
            status = completed.returncode
        else:
            status = None
        blocks.append(BlockRun(index=index, command=command, exit_code=status, output=segments.get(index, "")))
    return tuple(blocks), completed.returncode


def _run_number(
    name: str,
    expected: str,
    command: str | None,
    *,
    cwd: Path,
    env: Mapping[str, str],
    bash: str,
) -> NumberRun:
    """Run one marked number's command after the blocks and compare its stripped output."""
    if command is None:
        return NumberRun(name=name, expected=expected, command=None, exit_code=None, actual="")
    try:
        completed = subprocess.run(
            [bash, "-e", "-c", command],
            cwd=cwd,
            env=dict(env),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            text=True,
        )
    except OSError as failure:
        raise HarnessError(f"a marked number's command could not start {bash}: {failure}") from failure
    return NumberRun(
        name=name,
        expected=expected,
        command=command,
        exit_code=completed.returncode,
        actual=completed.stdout.strip(),
    )


def run_page(
    page: str | Path,
    *,
    cwd: str | Path,
    env: Mapping[str, str] | None = None,
    repo_root: Path | None = None,
    hook_path: Path | None = None,
    substitute: Callable[[str], str] | None = None,
    bash: str = "bash",
) -> PageRun:
    """Run `page`'s marked blocks and check its marked numbers, in `cwd` and under `env`.

    `substitute` replaces the site's version substitution when a caller needs another one; the
    default reads the site hook, which is what a page's own check uses.
    """
    text = Path(page).read_text(encoding="utf-8") if isinstance(page, Path) else page
    text = (
        substitute(text)
        if substitute is not None
        else substitute_version(text, repo_root=repo_root, hook_path=hook_path)
    )
    fences, prose = _scan(text)
    commands = tuple("\n".join(fence.body) for fence in _marked_bash(fences))
    values = dict(_value_commands(prose))
    environment = dict(os.environ if env is None else env)
    directory = Path(cwd)
    blocks, shell_exit = _run_blocks(commands, cwd=directory, env=environment, bash=bash)
    numbers = tuple(
        _run_number(name, quoted, values.get(name), cwd=directory, env=environment, bash=bash)
        for name, quoted in _number_marks(prose)
    )
    return PageRun(blocks=blocks, numbers=numbers, shell_exit=shell_exit)


def check_page(
    page: str | Path,
    *,
    cwd: str | Path,
    env: Mapping[str, str] | None = None,
    repo_root: Path | None = None,
    hook_path: Path | None = None,
    substitute: Callable[[str], str] | None = None,
    bash: str = "bash",
) -> PageRun:
    """`run_page`, with every failure raised as an assertion naming what broke and where."""
    result = run_page(
        page,
        cwd=cwd,
        env=env,
        repo_root=repo_root,
        hook_path=hook_path,
        substitute=substitute,
        bash=bash,
    )
    if not result.ok:
        raise AssertionError("the page failed its own commands:\n" + "\n".join(result.failures()))
    return result


class _PreReader(html.parser.HTMLParser):
    """Collects the text of every `<pre>` element of a document, tags and character references resolved."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.blocks: list[str] = []
        self._depth = 0
        self._text: list[str] = []

    def handle_starttag(self, tag: str, attrs: Sequence[tuple[str, str | None]]) -> None:
        """Enter a `<pre>`, or a tag nested inside one."""
        if tag == "pre":
            if self._depth == 0:
                self._text = []
            self._depth += 1

    def handle_endtag(self, tag: str) -> None:
        """Leave a `<pre>`, keeping the text collected inside it."""
        if tag == "pre" and self._depth:
            self._depth -= 1
            if self._depth == 0:
                self.blocks.append("".join(self._text))

    def handle_data(self, data: str) -> None:
        """Keep text that is inside a `<pre>`; the rest of the page is not a block."""
        if self._depth:
            self._text.append(data)


def rendered_blocks(page_html: str) -> tuple[str, ...]:
    """The text of every `<pre>` element of a built page, in document order.

    Markdown renders a fenced block as `<pre><code>` and a highlighter wraps its tokens in spans, so
    the text is collected across nested tags and compared unescaped: a page whose block a reader
    sees as code is a page whose text occurs here.
    """
    reader = _PreReader()
    reader.feed(page_html)
    reader.close()
    return tuple(reader.blocks)
