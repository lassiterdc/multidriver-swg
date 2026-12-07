"""Public entry check against the independently pinned upstream digests."""

import hashlib
import subprocess
import tomllib
from pathlib import Path

import pytest

pytestmark = pytest.mark.state_check

ROOT = Path(__file__).resolve().parents[2]
PINNED_DIGESTS = {
    "LICENSE": "9f1eda924ff8b980d92c833f0a7d3e0d318fa39022124ad83e77460b851f9c99",
    "__inputs.py": "8d0d066ed6e991a634eab326fcadb294207423ade5f589968089cfa401876ed5",
    "__utils.py": "1e36487aac314c3ad74d7689dfc620ba07601d677f17df8462a844e57dccfedd",
    "d0_computing_event_statistic_probabilities.py": "6f7e7555d869ac6b54789237bb88c860979379c4dcce248333fe8f85f0d4d058",
}


def test_the_late_corpus_enters_with_its_pinned_bytes_and_removal_rule():
    """Rewriting the manifest cannot make changed upstream bytes an approved copy.

    The check follows the published manifest and the Git-tracked paths, not the
    corpus verifier's implementation. Direct blob copying and archive extraction
    are both valid ways to produce the same corpus.
    """
    with (ROOT / "legacy_corpus_record.toml").open("rb") as record:
        sections = tomllib.load(record)["section"]
    late = [section for section in sections if section["name"] == "flood-frequency-toolkit"]
    assert len(late) == 1, "expected exactly one flood-frequency-toolkit corpus section"
    (section,) = late
    assert section["directory"] == "_old_code_to_refactor_flood_frequency"
    assert section["revision"] == "a53adf20910bbe6e0fc0e686cf8fe2592071548d"
    assert section["lifetime"] == "removed in the same change that removes _old_code_to_refactor/"
    sources = {entry["path"]: entry["sha256"] for entry in section["file"] if entry["upstream_sourced"]}
    assert sources == PINNED_DIGESTS

    directory = Path(section["directory"])
    tracked = set(
        subprocess.check_output(["git", "ls-files", "-z", "--", str(directory)], cwd=ROOT).decode().split("\0")
    )
    for name, pinned in PINNED_DIGESTS.items():
        path = directory / name
        assert path.as_posix() in tracked, f"{path} is not tracked"
        assert hashlib.sha256((ROOT / path).read_bytes()).hexdigest() == pinned, f"{path} differs from the upstream pin"
