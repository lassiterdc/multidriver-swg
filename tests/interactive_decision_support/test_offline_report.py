"""Build a stock Snakemake ZIP report with one view directory item and drive it offline in Chromium.

The report is produced by the installed Snakemake engine from a minimal workflow whose one rule writes a directory
with `report(directory(...), htmlindex="index.html", ...)`. The ZIP is extracted and its `report.html` opened from
`file://` with Chromium offline. Following the view link must let the test filter candidates, choose one, compare
two, and read a fragment `tomllib` parses. Replacing `controller.js` with an inert file or loading it as a module
must each make that interaction fail.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import tomllib
import zipfile
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
REPO_SRC = REPO_ROOT / "src"

_SNAKEFILE = """\
import sys
from pathlib import Path

sys.path.insert(0, __REPO_SRC__)

from multidriver_swg.interactive_decision_support.judgements import JUDGEMENTS, Candidate, ComparisonUnit
from multidriver_swg.interactive_decision_support.views import write_view


rule all:
    input:
        "ids_dependence_view"


rule ids_dependence:
    output:
        report(directory("ids_dependence_view"), htmlindex="index.html", category="Decision views")
    run:
        judgement = next(row for row in JUDGEMENTS if row.key == "dependence")
        candidates = [
            Candidate(key=("rain",), identifier="alpha", metrics={"aic": 1.0}, figure_inputs={"observed": "a"}),
            Candidate(key=("rain",), identifier="beta", metrics={"aic": 2.0}, figure_inputs={"observed": "b"}),
            Candidate(key=("rain",), identifier="gamma", metrics={"aic": 3.0}, figure_inputs={"observed": "c"}),
        ]
        units = [
            ComparisonUnit(members=("alpha",), figure_inputs={"observed": "a"}),
            ComparisonUnit(members=("beta",), figure_inputs={"observed": "b"}),
            ComparisonUnit(members=("gamma",), figure_inputs={"observed": "c"}),
        ]
        evidence = [{"path": "dependence_modelling/dependence_diagnostics.json", "sha256": "0" * 64}]
        write_view(Path(output[0]), judgement, candidates, units, evidence, {"outcome": "interactive"})
"""


def _build_stock_zip(tmp_path: Path) -> Path:
    work = tmp_path / "snakemake-work"
    work.mkdir()
    snakefile = tmp_path / "Snakefile"
    snakefile.write_text(_SNAKEFILE.replace("__REPO_SRC__", json.dumps(str(REPO_SRC))), encoding="utf-8")
    report = tmp_path / "report.zip"
    environment = dict(os.environ)
    environment["XDG_CACHE_HOME"] = str(tmp_path / "cache")
    completed = subprocess.run(
        [
            sys.executable,
            "-m",
            "snakemake",
            "--snakefile",
            str(snakefile),
            "--directory",
            str(work),
            "--cores",
            "1",
            "--profile",
            "none",
            "--workflow-profile",
            "none",
            "--report",
            str(report),
            "--report-after-run",
        ],
        cwd=work,
        env=environment,
        capture_output=True,
        text=True,
        timeout=240,
    )
    assert completed.returncode == 0, completed.stdout + completed.stderr
    assert report.is_file(), completed.stdout + completed.stderr
    return report


def _extract(report: Path, target: Path) -> Path:
    target.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(report) as archive:
        archive.extractall(target)
    reports = sorted(target.rglob("report.html"))
    assert len(reports) == 1, reports
    return reports[0]


def _enter_view(browser, report: Path):
    context = browser.new_context(offline=True)
    page = context.new_page()
    page.set_default_timeout(6000)
    page.goto(report.as_uri())
    page.wait_for_selector("#app")
    page.locator("a", has_text="Results").first.click()
    page.wait_for_selector("table tbody tr")
    page.locator("table tbody tr a").first.click()
    page.wait_for_selector("iframe")
    return context, page, page.frame_locator("iframe")


def _interaction(root: Path, report: Path) -> bool:
    from playwright.sync_api import expect, sync_playwright

    with sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        context = None
        try:
            context, page, frame = _enter_view(browser, report)
            expect(frame.locator(".tabulator-row")).to_have_count(3)
            frame.locator("#ids-filter").fill("beta")
            expect(frame.locator(".tabulator-row")).to_have_count(1)
            expect(frame.locator(".tabulator-row").first).to_contain_text("beta")
            frame.locator('.ids-choose[data-identifier="beta"]').check()
            fragment = frame.locator("#ids-fragment")
            expect(fragment).not_to_have_value("")
            fragment_value = fragment.input_value()
            parsed = tomllib.loads(fragment_value)
            assert parsed["body"]["selected"] == ["beta"]
            frame.locator("#ids-filter").fill("")
            expect(frame.locator(".tabulator-row")).to_have_count(3)
            frame.locator('.ids-compare[data-identifier="alpha"]').uncheck()
            frame.locator('.ids-compare[data-identifier="gamma"]').check()
            expect(frame.locator(".ids-figure-slot")).to_have_count(2)
            assert frame.locator("#ids-fragment").input_value() == fragment_value
            frame.locator("#ids-copy").click()
            assert frame.locator("#ids-fragment").input_value() == fragment_value
            page.close()
            return True
        except Exception:
            return False
        finally:
            if context is not None:
                context.close()
            browser.close()


def test_a_stock_snakemake_zip_report_drives_the_view_offline_and_refuses_broken_controllers(
    tmp_path: Path,
) -> None:
    report_zip = _build_stock_zip(tmp_path)
    extracted = tmp_path / "extracted"
    report = _extract(report_zip, extracted)
    with zipfile.ZipFile(report_zip) as archive:
        names = archive.namelist()
    assert any(name.endswith("/controller.js") for name in names), names
    assert any(name.endswith("/tabulator.min.js") for name in names), names

    assert _interaction(extracted, report) is True

    inert = tmp_path / "inert"
    shutil.copytree(extracted, inert)
    inert_report = inert / report.relative_to(extracted)
    controllers = list(inert.rglob("controller.js"))
    assert controllers
    for controller in controllers:
        controller.write_text("// inert controller\n", encoding="utf-8")
    assert _interaction(inert, inert_report) is False

    module = tmp_path / "module"
    shutil.copytree(extracted, module)
    module_report = module / report.relative_to(extracted)
    indexes = [
        path
        for path in module.rglob("index.html")
        if '<script defer src="controller.js"></script>' in path.read_text(encoding="utf-8")
    ]
    assert indexes
    for index in indexes:
        text = index.read_text(encoding="utf-8")
        assert text.count('<script defer src="controller.js"></script>') == 1
        index.write_text(
            text.replace(
                '<script defer src="controller.js"></script>',
                '<script defer type="module" src="controller.js"></script>',
            ),
            encoding="utf-8",
        )
    assert _interaction(module, module_report) is False
