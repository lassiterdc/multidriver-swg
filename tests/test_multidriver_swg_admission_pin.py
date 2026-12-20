"""The environment specification pins pytest-admission at the vetted version (DR-16)."""

from pathlib import Path

import yaml

ENVIRONMENT = Path(__file__).resolve().parents[1] / "environment.yaml"
VETTED_VERSION = "0.7.0"


def _pip_requirements() -> list[str]:
    spec = yaml.safe_load(ENVIRONMENT.read_text())
    return [req for dep in spec["dependencies"] if isinstance(dep, dict) and "pip" in dep for req in dep["pip"]]


def test_pytest_admission_is_pinned_exactly_in_the_pip_block():
    pins = [r for r in _pip_requirements() if r.replace("_", "-").startswith("pytest-admission")]
    assert pins == [f"pytest-admission=={VETTED_VERSION}"]
