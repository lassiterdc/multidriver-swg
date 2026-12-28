"""The secret class: a credential, a key, a token or an assigned password, by its public shape.

Every pattern here is PUBLIC and every one is a SHAPE, never a value: a PEM private-key header
(including the PGP form, whose algorithm word the header carries), a GitHub or PyPI token prefix,
a cloud access-key identifier, and an assignment whose identifier ENDS in `token`, `secret`,
`password`, `passwd` or `api_key` -- `access_token`, `GITHUB_TOKEN`, `db_password` and
`client_secret` are the shapes a repository actually holds -- carrying either a quoted literal or
an unquoted one -- except in the code of a `.py` file, where only a quoted literal is a credential: an unquoted
value there is a variable, a type or a call. Inside a string or a comment of that file the
unquoted arm still applies. That is what lets the clone-carried test load this module and run it in the
toolkit's own suite: it needs no private list, because the shapes are the contract.

Every other file keeps both arms: an unquoted value is how a configuration or environment file
spells a credential.

The unquoted arm deliberately stops at a character that ends a value: a dotted expression such as
a call to `re.compile` after a dictionary key is two characters, not a credential, and a rule that
called it one would report this module's own pattern table on every run.

This class has NO skip marker, deliberately. A marker the core honoured here would let a real
secret through, which is the one class where a single miss is not recoverable: a token pushed to a
public branch is disclosed whether or not the commit is reverted afterwards. The class therefore
also has no allowlist and no self-exclusion: a file that legitimately holds a secret is a file
that should not be tracked.

Nothing here refuses anything. The push run reports this class's count and refuses nothing, and
the pre-release scan is the only caller that refuses on it -- a secret in the bytes of a release
is what blocks the upload.
"""

from __future__ import annotations

import io
import re
import tokenize

try:  # imported as part of the scanner's package (the test suite, and `python3 -m`)
    from . import core
except ImportError:  # run as a directory: `python3 scripts/content_scan` puts this directory on sys.path
    import core  # type: ignore[no-redef]

NAME = "secret"

SKIP_MARKER = None

ASSIGNED_LABEL = "assigned credential"
_ASSIGNMENT = r"(?i:\b\w*(?:api[_-]?key|passwd|password|secret|token)\s*[:=]\s*"
_QUOTED_VALUE = r"[\"'][^\"'\s]{8,}[\"']"
_QUOTED_ASSIGNMENT = re.compile(rf"{_ASSIGNMENT}{_QUOTED_VALUE})")

PATTERNS = {
    "PEM private-key header": re.compile(
        r"-----BEGIN (?:RSA |EC |DSA |OPENSSH |ENCRYPTED |PGP )?PRIVATE KEY(?: BLOCK)?-----"
    ),
    "GitHub token": re.compile(r"\b(?:gh[pousr]_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,})\b"),
    "PyPI token": re.compile(r"\bpypi-[A-Za-z0-9_-]{40,}\b"),
    "cloud access-key id": re.compile(r"\b(?:AKIA|ASIA|AGPA|AIDA|AROA)[0-9A-Z]{16}\b"),
    ASSIGNED_LABEL: re.compile(rf"{_ASSIGNMENT}(?:{_QUOTED_VALUE}|[A-Za-z0-9_+/=-]{{8,}}))"),
}

LABEL_SHAPES: tuple[str, ...] = tuple(PATTERNS)


def labels() -> tuple[core.Label, ...]:
    """The class's labels, in the table's declaration order."""
    return tuple(core.Label(name, pattern) for name, pattern in PATTERNS.items())


def unquoted_in_python_code(rel: str, text: str) -> frozenset[tuple[int, str]]:
    """The lines of a `.py` file whose only assigned values are unquoted ones in code, which assign no credential.

    An assignment written inside a string or a comment is not code: there the value is the text
    itself, so it stays a finding. A file the tokenizer cannot read accepts nothing.
    """
    if not rel.endswith(".py"):
        return frozenset()
    try:
        names = {
            token.start for token in tokenize.generate_tokens(io.StringIO(text).readline) if token.type == tokenize.NAME
        }
    except (tokenize.TokenError, SyntaxError):
        return frozenset()
    pattern = PATTERNS[ASSIGNED_LABEL]
    accepted = set()
    for lineno, line in enumerate(text.splitlines(), start=1):
        matches = list(pattern.finditer(line))
        if matches and _QUOTED_ASSIGNMENT.search(line) is None and all((lineno, m.start()) in names for m in matches):
            accepted.add((lineno, ASSIGNED_LABEL))
    return frozenset(accepted)


def load() -> core.Matcher:
    """Return the secret class's matcher."""
    line_labels = labels()
    return core.Matcher(
        name=NAME,
        labels=line_labels,
        predicate=core.line_predicate(line_labels),
        accepts_in_file=unquoted_in_python_code,
        loaded="the public label shapes of this module",
    )
