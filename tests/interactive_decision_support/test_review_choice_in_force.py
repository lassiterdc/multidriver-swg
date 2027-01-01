"""The choice in force on a decision page names the choice and its maker as the run's documents hold them."""

from __future__ import annotations

import json
import re
from pathlib import Path
from types import SimpleNamespace

import pytest

from multidriver_swg.interactive_decision_support import views
from tests.interactive_decision_support.test_apply import make_run


def _page_data(directory: Path) -> dict:
    page = (directory / "index.html").read_text(encoding="utf-8")
    island = re.search(r'<script type="application/json" id="ids-data">(.*?)</script>', page, re.DOTALL)
    assert island is not None
    return json.loads(island.group(1))


def _view(run, rule: str, evidence: Path, display: dict | None = None) -> dict:
    directory = run.directory / f"{rule}_view"
    views.run_view(
        SimpleNamespace(
            rule_name=rule,
            system="interactive-decision-support",
            inputs=(evidence,),
            outputs=(directory,),
            display=display or {},
        )
    )
    return _page_data(directory)


def test_an_applied_frequency_fit_is_the_candidate_the_page_shows_in_force(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Two methods fitted, spelled as the fit row publishes them: the applied candidate must be the one in force."""
    monkeypatch.setattr(views, "resolve_renderer", lambda judgement: None)
    run = make_run(tmp_path)
    fits = [
        {
            "statistic": "trailing_mean@24h",
            "method": method,
            "family": family,
            "estimator": "mle",
            "fit": {"parameters": {}},
            "fitted_sample": [1.0, 2.0],
            "measures": {},
            "return_levels": [],
        }
        for method, family in (("annual_maxima", "genextreme"), ("peaks_over_threshold", "genpareto"))
    ]
    evidence = run.evidence("exceedance_fits.json", {"fits": fits})
    fragment = run.fragment(
        "frequency",
        {"exceedance_fits.json": "evidence/exceedance_fits.json"},
        {"statistic": "trailing_mean", "duration": "24h"},
        ["annual_maxima:genextreme"],
    )
    from multidriver_swg.interactive_decision_support.apply import apply_fragment

    assert apply_fragment(fragment, run.directory) == 0

    data = _view(run, "ids_frequency", evidence)

    (entry,) = data["choice_in_force"]
    assert entry["confirmed"] is True
    assert entry["identifier"] in {candidate["identifier"] for candidate in data["candidates"]}
    assert entry["identifier"] == "annual_maxima:genextreme"


def test_a_procedure_chosen_dependence_setting_is_attributed_to_the_dependence_procedure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A stamp holds one identity per system; only the dependence system's one made the dependence choice."""
    monkeypatch.setattr(views, "resolve_adapter", lambda judgement: None)
    monkeypatch.setattr(views, "resolve_renderer", lambda judgement: None)
    run = make_run(tmp_path)
    identity = (
        '\n[stamp.identities.dependence-modelling]\nsystem = "dependence-modelling"\n'
        'implementation = "lowest-bic-calibrated"\ncode_version = "0"\npackage_versions = { numpy = "2.4.6" }\n'
    )
    # The fixture's own `swg` identity stands first, as an earlier system's identity does in a real stamp.
    run.selection.write_text(run.selection.read_text(encoding="utf-8") + identity, encoding="utf-8")
    evidence = run.evidence("dependence_diagnostics.json", {})

    data = _view(run, "ids_dependence", evidence, {"dependence": "called"})

    (entry,) = data["choice_in_force"]
    assert entry["writer"] == "lowest-bic-calibrated"
