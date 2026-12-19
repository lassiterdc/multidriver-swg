"""Check the vendored Tabulator manifest: version, upstream URL, recorded digests and MIT licence text."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from urllib.parse import urlparse

REPO_ROOT = Path(__file__).resolve().parents[2]
VENDOR = REPO_ROOT / "src" / "multidriver_swg" / "interactive_decision_support" / "vendor" / "tabulator"
MANIFEST = VENDOR / "manifest.json"


def _manifest() -> dict[str, object]:
    return json.loads(MANIFEST.read_text(encoding="utf-8"))


def _recorded_digest(entry: object) -> str:
    if isinstance(entry, str):
        return entry
    assert isinstance(entry, dict), entry
    return str(entry["sha256"])


def test_manifest_names_version_and_upstream_url() -> None:
    manifest = _manifest()
    assert isinstance(manifest["version"], str) and manifest["version"] == "6.7.1"
    upstream = manifest["upstream_url"]
    assert isinstance(upstream, str) and upstream
    parsed = urlparse(upstream)
    assert parsed.scheme in {"https", "http"} and parsed.netloc, upstream
    assert manifest["license"] == "MIT"


def test_every_named_vendor_file_hashes_to_its_recorded_sha256() -> None:
    manifest = _manifest()
    files = manifest["files"]
    assert isinstance(files, dict), files
    assert set(files) == {"tabulator.min.js", "tabulator.min.css", "LICENSE"}
    for name, entry in files.items():
        path = VENDOR / name
        assert path.is_file(), path
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        assert digest == _recorded_digest(entry), (name, digest, entry)


def test_every_vendor_file_besides_the_manifest_is_named_by_it() -> None:
    manifest = _manifest()
    files = set(manifest["files"])  # type: ignore[arg-type]
    present = {path.name for path in VENDOR.iterdir() if path.is_file() and path.name != "manifest.json"}
    assert present == files


def test_the_vendored_licence_is_mit_text() -> None:
    text = (VENDOR / "LICENSE").read_text(encoding="utf-8")
    assert "MIT License" in text
    assert "Permission is hereby granted, free of charge" in text
    assert 'THE SOFTWARE IS PROVIDED "AS IS"' in text
