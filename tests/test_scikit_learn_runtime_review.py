"""Review checks: scikit-learn==1.9.1 is a runtime dependency wherever the runtime set is stated."""

import re
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PIN = "scikit-learn==1.9.1"
NEW_TRANSITIVES = ("scikit-learn", "joblib", "threadpoolctl")


def _text(rel):
    return (ROOT / rel).read_text(encoding="utf-8")


def test_pyproject_runtime_dependencies_pin_scikit_learn():
    project = tomllib.loads(_text("pyproject.toml"))
    assert PIN in project["project"]["dependencies"]


def test_requirements_txt_pins_scikit_learn_with_hashes():
    assert re.search(r"^scikit-learn==1\.9\.1 \\\n\s+--hash=sha256:", _text("requirements.txt"), re.M)


def test_pylock_carries_scikit_learn_with_its_transitives_and_matching_hashes():
    lock = tomllib.loads(_text("pylock.toml"))
    req = _text("requirements.txt")
    by_name = {p["name"]: p for p in lock["packages"]}
    assert by_name["scikit-learn"]["version"] == "1.9.1"
    for name in NEW_TRANSITIVES:
        pkg = by_name[name]
        hashes = {w["hashes"]["sha256"] for w in pkg.get("wheels", [])}
        if "sdist" in pkg:
            hashes.add(pkg["sdist"]["hashes"]["sha256"])
        m = re.search(rf"^{re.escape(name)}==(\S+) \\\n((?:\s+--hash=\S+(?: \\)?\n?)+)", req, re.M)
        assert m, name
        assert m.group(1) == pkg["version"], name
        # `pylock.toml` drops the wheels of interpreters below its `requires-python` floor, while the requirement
        # list keeps every file's hash, so the lock's hashes are held to be among the list's.
        assert hashes and hashes <= set(re.findall(r"sha256:(\w+)", m.group(2))), name


def test_environment_yaml_lists_scikit_learn():
    assert re.search(r"^\s*-\s*scikit-learn\s*$", _text("environment.yaml"), re.M)


def test_documented_runtime_lists_name_scikit_learn():
    for rel in (
        "docs/installation.md",
        "openwiki/quickstart.md",
        "openwiki/operations/release-verification.md",
        "openwiki/testing/verification-map.md",
    ):
        assert "scikit-learn" in _text(rel), rel
