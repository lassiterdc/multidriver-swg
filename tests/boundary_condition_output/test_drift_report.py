"""The drift report: one row per field and read-site invariant, in two tiers, each with a status, each cite checked at the pin.

Class: NEW CAPABILITY. `generate_report` and the register it reads do not exist on the pre-change tree, so each test names the
wrong implementation it is red under.

The scratch-repository tests build a small hhemt-shaped repository in `tmp_path` and run everywhere. The live tests read the
estate's hhemt clone at the pinned commit: `MULTIDRIVER_SWG_PATH_BINDINGS` and `MULTIDRIVER_SWG_HHEMT_CLONE_KEY` name the binding
document and the key, they skip with the reason when the clone is absent, and under `MULTIDRIVER_SWG_REQUIRE_ESTATE=1` the same
absence is a failure.
"""

from __future__ import annotations

import os
import re
import subprocess
from pathlib import Path

import pytest

from multidriver_swg.boundary_condition_output import drift_report as drift
from multidriver_swg.boundary_condition_output.drift_report import (
    COLUMNS,
    MARKER,
    STATUSES,
    TIER_1,
    TIER_2,
    CloneAbsentError,
    DriftReportError,
    Pin,
    Register,
    RegisterRow,
    SnapshotStatus,
    census,
    census_digest,
    generate_report,
    load_pin,
    load_register,
    render_markdown,
    resolve_clone,
    tier1_digest,
    tier1_fields,
)

ANALYSIS = "src/hhemt/config/analysis.py"
SCENARIO = "src/hhemt/scenario.py"
VALIDATION = "src/hhemt/validation.py"

BASE_ANALYSIS = (
    "class analysis_config:\n"
    "    weather_timeseries: str = ''\n"
    "    rainfall_units: str = 'mm'\n"
    "    water_level_boundary_variable_units: str = 'm'\n"
    "    adapter_keys: list = []\n"
)
BASE_SCENARIO = "def write():\n    # FORCING-READ: choke-point\n    return 1\n"
BASE_VALIDATION = (
    "def preflight():\n    # FORCING-READ: preflight\n    first = 1\n    # FORCING-READ: preflight\n    return first\n"
)


def _git(path: Path, *args: str) -> str:
    completed = subprocess.run(
        [
            "git",
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@example.com",
            "-c",
            "commit.gpgsign=false",
            "-C",
            str(path),
            *args,
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    return completed.stdout.strip()


def _commit(repo: Path, files: dict[str, str], message: str) -> str:
    for name, text in files.items():
        target = repo / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text, encoding="utf-8")
    _git(repo, "add", "-A")
    _git(repo, "commit", "-q", "-m", message)
    return _git(repo, "rev-parse", "HEAD")


def _pin_at(repo: Path, commit: str) -> Pin:
    return Pin(
        commit=commit,
        tier1_sha256=tier1_digest(tier1_fields(repo, commit)),
        census_sha256=census_digest(census(repo, commit)),
        reference_analysis="a.yaml",
        reference_system="s.yaml",
    )


def _tier1(name: str, status: str = "conforms", published: str | None = None) -> RegisterRow:
    return RegisterRow(key=name, artifact="generated_series", published=published or f"published {name}", status=status)


def _tier2(key: str, site: str, status: str = "conforms") -> RegisterRow:
    return RegisterRow(
        key=key,
        artifact="generated_series",
        published=f"published {key}",
        status=status,
        requirement=f"requirement {key}",
        site=site,
    )


def _register(**overrides: dict[str, RegisterRow]) -> Register:
    """A register that curates every field and marker line of the scratch repository's first commit."""
    tables = {
        "tier1": {
            row.key: row
            for row in (
                _tier1("weather_timeseries"),
                _tier1("rainfall_units", "declared-not-read"),
                _tier1("water_level_boundary_variable_units", "departs"),
            )
        },
        "containers": {"netcdf4": _tier2("netcdf4", f"{SCENARIO}:2")},
        "tier2": {
            "selection": _tier2("selection", f"{SCENARIO}:2", "departs"),
            "first_check": _tier2("first_check", f"{VALIDATION}:2"),
            "second_check": _tier2("second_check", f"{VALIDATION}:4", "declared-not-read"),
        },
    }
    tables.update(overrides)
    return Register(**tables)


@pytest.fixture
def scratch(tmp_path):
    """A repository with an analysis configuration and three marker lines: the repository, the pin and its commit."""
    repo = tmp_path / "hhemt"
    repo.mkdir()
    _git(repo, "init", "-q", "-b", "main")
    first = _commit(
        repo,
        {
            ANALYSIS: BASE_ANALYSIS,
            SCENARIO: BASE_SCENARIO,
            VALIDATION: BASE_VALIDATION,
            "a.yaml": "a: 1\n",
            "s.yaml": "s: 1\n",
        },
        "first",
    )
    return repo, _pin_at(repo, first), first


# ---- the report's shape -----------------------------------------------------------------------------------------------


def test_the_report_holds_tier_1_in_field_order_then_the_containers_then_tier_2_in_register_order(scratch):
    repo, pin, _ = scratch
    rows = generate_report(repo, pin, _register())
    assert [(row.tier, row.item) for row in rows] == [
        (TIER_1, "rainfall_units"),
        (TIER_1, "water_level_boundary_variable_units"),
        (TIER_1, "weather_timeseries"),
        (TIER_2, "container netcdf4: requirement netcdf4"),
        (TIER_2, "requirement selection"),
        (TIER_2, "requirement first_check"),
        (TIER_2, "requirement second_check"),
    ]


def test_every_row_carries_the_status_its_register_row_curated(scratch):
    repo, pin, _ = scratch
    rows = generate_report(repo, pin, _register())
    by_item = {row.item: row.status for row in rows}
    assert by_item["rainfall_units"] == "declared-not-read"
    assert by_item["water_level_boundary_variable_units"] == "departs"
    assert by_item["weather_timeseries"] == "conforms"
    assert by_item["requirement selection"] == "departs"
    assert by_item["requirement second_check"] == "declared-not-read"
    assert {row.status for row in rows} <= set(STATUSES)


def test_a_tier_1_row_cites_the_fields_own_line_at_the_pin_not_at_a_later_commit(scratch):
    repo, pin, first = scratch
    _commit(repo, {ANALYSIS: "# a comment\n# another\n" + BASE_ANALYSIS}, "shifted")
    rows = {row.item: row for row in generate_report(repo, pin, _register())}
    assert rows["weather_timeseries"].hhemt_site == f"{ANALYSIS}:2"
    assert rows["rainfall_units"].hhemt_site == f"{ANALYSIS}:3"
    assert tier1_fields(repo, "HEAD")["weather_timeseries"] == 4
    assert tier1_fields(repo, first)["weather_timeseries"] == 2


def test_a_tier_2_row_cites_its_site_and_shows_the_marker_label(scratch):
    repo, pin, _ = scratch
    rows = {row.item: row for row in generate_report(repo, pin, _register())}
    assert rows["requirement selection"].hhemt_site == f"{SCENARIO}:2 (choke-point)"
    assert rows["requirement first_check"].hhemt_site == f"{VALIDATION}:2 (preflight)"
    assert rows["requirement second_check"].hhemt_site == f"{VALIDATION}:4 (preflight)"


def test_the_report_is_read_from_the_pin_and_not_from_a_later_commit_or_the_working_tree(scratch):
    repo, pin, _ = scratch
    expected = generate_report(repo, pin, _register())
    _commit(
        repo, {ANALYSIS: BASE_ANALYSIS + "    weather_added: str = ''\n", SCENARIO: "# x\n" + BASE_SCENARIO}, "later"
    )
    (repo / ANALYSIS).write_text(BASE_ANALYSIS + "    weather_dirty: str = ''\n", encoding="utf-8")
    assert generate_report(repo, pin, _register()) == expected


# ---- the register is checked against what the pin reads --------------------------------------------------------------


def test_a_field_with_no_register_row_is_refused_naming_the_field(scratch):
    repo, pin, _ = scratch
    tier1 = {key: row for key, row in _register().tier1.items() if key != "rainfall_units"}
    with pytest.raises(DriftReportError, match="rainfall_units"):
        generate_report(repo, pin, _register(tier1=tier1))


def test_a_register_row_for_no_field_is_refused_naming_the_row(scratch):
    repo, pin, _ = scratch
    tier1 = {**_register().tier1, "weather_gone": _tier1("weather_gone")}
    with pytest.raises(DriftReportError, match="weather_gone"):
        generate_report(repo, pin, _register(tier1=tier1))


def test_a_cited_line_that_carries_no_marker_at_the_pin_is_refused_naming_it(scratch):
    repo, pin, _ = scratch
    tier2 = {**_register().tier2, "selection": _tier2("selection", f"{SCENARIO}:3")}
    with pytest.raises(DriftReportError, match=re.escape(f"{SCENARIO}:3")):
        generate_report(repo, pin, _register(tier2=tier2))


def test_a_cited_file_with_no_marker_is_refused_naming_it(scratch):
    repo, pin, _ = scratch
    tier2 = {**_register().tier2, "selection": _tier2("selection", f"{ANALYSIS}:2")}
    with pytest.raises(DriftReportError, match=re.escape(f"{ANALYSIS}:2")):
        generate_report(repo, pin, _register(tier2=tier2))


def test_a_marker_line_no_row_cites_is_refused_naming_it(scratch):
    repo, pin, _ = scratch
    tier2 = {key: row for key, row in _register().tier2.items() if key != "second_check"}
    with pytest.raises(DriftReportError, match=re.escape(f"{VALIDATION}:4")):
        generate_report(repo, pin, _register(tier2=tier2))


def test_a_container_row_is_checked_against_the_markers_the_way_a_tier_2_row_is(scratch):
    repo, pin, _ = scratch
    containers = {"netcdf4": _tier2("netcdf4", f"{VALIDATION}:3")}
    with pytest.raises(DriftReportError, match=re.escape(f"{VALIDATION}:3")):
        generate_report(repo, pin, _register(containers=containers))


def test_a_pin_whose_tier_1_digest_the_commit_no_longer_reproduces_is_refused(scratch):
    repo, pin, _ = scratch
    stale = Pin(pin.commit, "0" * 64, pin.census_sha256, pin.reference_analysis, pin.reference_system)
    with pytest.raises(DriftReportError, match="tier-1"):
        generate_report(repo, stale, _register())


def test_a_pin_whose_census_digest_the_commit_no_longer_reproduces_is_refused(scratch):
    repo, pin, _ = scratch
    stale = Pin(pin.commit, pin.tier1_sha256, "0" * 64, pin.reference_analysis, pin.reference_system)
    with pytest.raises(DriftReportError, match="census"):
        generate_report(repo, stale, _register())


def test_a_pin_naming_a_reference_configuration_the_commit_lacks_is_refused(scratch):
    repo, pin, _ = scratch
    missing = Pin(pin.commit, pin.tier1_sha256, pin.census_sha256, "gone.yaml", pin.reference_system)
    with pytest.raises(DriftReportError, match="gone.yaml"):
        generate_report(repo, missing, _register())


def test_an_analysis_configuration_defined_twice_is_refused(tmp_path):
    repo = tmp_path / "hhemt"
    repo.mkdir()
    _git(repo, "init", "-q", "-b", "main")
    commit = _commit(repo, {ANALYSIS: BASE_ANALYSIS + "\n" + BASE_ANALYSIS}, "two classes")
    with pytest.raises(DriftReportError, match="2 classes"):
        tier1_fields(repo, commit)


def test_only_top_level_annotated_fields_of_the_reflected_name_families_are_tier_1(tmp_path):
    repo = tmp_path / "hhemt"
    repo.mkdir()
    _git(repo, "init", "-q", "-b", "main")
    source = (
        "class analysis_config:\n"
        "    weather_a: str = ''\n"
        "    weather_unannotated = 1\n"
        "    rainfall_units: str = 'mm'\n"
        "    rainfall_other: str = ''\n"
        "    water_level_boundary_b: int = 0\n"
        "    other: int = 0\n"
        "    class Inner:\n"
        "        weather_nested: int = 0\n"
        "\n"
        "class other_config:\n"
        "    weather_elsewhere: int = 0\n"
    )
    commit = _commit(repo, {ANALYSIS: source}, "fields")
    assert tier1_fields(repo, commit) == {"rainfall_units": 4, "water_level_boundary_b": 6, "weather_a": 2}


# ---- the checked-in pin and register ----------------------------------------------------------------------------------


def test_the_checked_in_pin_names_a_full_commit_and_two_sha256_digests():
    pin = load_pin()
    assert re.fullmatch(r"[0-9a-f]{40}", pin.commit)
    assert re.fullmatch(r"[0-9a-f]{64}", pin.tier1_sha256)
    assert re.fullmatch(r"[0-9a-f]{64}", pin.census_sha256)


def test_the_checked_in_register_loads_with_every_row_in_a_known_status_and_every_tier_2_site_well_formed():
    register = load_register()
    sited = (*register.tier2.values(), *register.containers.values())
    for table in (register.tier1, register.tier2, register.containers):
        assert table
        assert {row.status for row in table.values()} <= set(STATUSES)
    assert all(row.requirement and re.fullmatch(r"[\w./-]+:[0-9]+", row.site) for row in sited)


def test_the_two_hhemt_input_tables_are_departs_rows_in_the_checked_in_register():
    register = load_register()
    assert register.tier1["weather_events_to_simulate"].status == "departs"
    assert register.tier1["weather_event_windows_csv"].status == "departs"
    assert register.tier2["events_to_simulate_table"].status == "departs"
    assert register.tier2["windows_table"].status == "departs"


def _toml(tmp_path: Path, text: str) -> Path:
    path = tmp_path / "register.toml"
    path.write_text(text, encoding="utf-8")
    return path


_ROW = 'artifact = "generated_series"\npublished = "p"\nstatus = "conforms"\n'
_SITED = _ROW + 'requirement = "r"\nsite = "src/a.py:1"\n'
_VALID = f"[tier1.weather_x]\n{_ROW}\n[tier2.t]\n{_SITED}\n[containers.c]\n{_SITED}"


def test_a_well_formed_register_loads(tmp_path):
    register = load_register(_toml(tmp_path, _VALID))
    assert set(register.tier1) == {"weather_x"} and set(register.tier2) == {"t"} and set(register.containers) == {"c"}
    assert register.tier2["t"].site == "src/a.py:1"


@pytest.mark.parametrize(
    ("text", "match"),
    [
        (_VALID.replace('status = "conforms"', 'status = "mostly"', 1), "mostly"),
        (_VALID.replace('artifact = "generated_series"', 'artifact = "no_such_artifact"', 1), "no_such_artifact"),
        (_VALID + "\n[extra.x]\n" + _ROW, "extra"),
        (_VALID.replace('published = "p"\n', 'published = "p"\nunexpected = "x"\n', 1), "unexpected"),
        (_VALID.replace('published = "p"\n', "", 1), "published"),
        (_VALID.replace('published = "p"', 'published = ""', 1), "published"),
        (_VALID.replace('site = "src/a.py:1"\n', "", 1), "site"),
        ("[tier2.t]\n" + _SITED + "\n[containers.c]\n" + _SITED, "tier1"),
    ],
)
def test_a_register_with_an_unknown_value_key_or_table_or_a_missing_one_is_refused(tmp_path, text, match):
    with pytest.raises(DriftReportError, match=match):
        load_register(_toml(tmp_path, text))


def test_a_pin_with_an_unknown_or_missing_key_is_refused(tmp_path):
    body = 'commit = "c"\ntier1_sha256 = "t"\ncensus_sha256 = "s"\nreference_analysis = "a"\nreference_system = "s"\n'
    path = tmp_path / "pin.toml"
    path.write_text(f"[pin]\n{body}", encoding="utf-8")
    assert load_pin(path).commit == "c"
    path.write_text(f"[pin]\n{body}extra = 1\n", encoding="utf-8")
    with pytest.raises(DriftReportError, match="extra"):
        load_pin(path)
    path.write_text("[pin]\n" + body.replace('commit = "c"\n', ""), encoding="utf-8")
    with pytest.raises(DriftReportError, match="commit"):
        load_pin(path)


# ---- the rendered table -----------------------------------------------------------------------------------------------


def test_the_markdown_is_one_table_with_the_six_columns_and_a_cell_pipe_escaped(scratch):
    repo, pin, _ = scratch
    tier1 = {**_register().tier1, "weather_timeseries": _tier1("weather_timeseries", published="a | b")}
    rows = generate_report(repo, pin, _register(tier1=tier1))
    lines = render_markdown(rows).splitlines()
    assert lines[0] == "| " + " | ".join(COLUMNS) + " |"
    assert lines[1] == "|---|---|---|---|---|---|"
    assert len(lines) == 2 + len(rows)
    (piped,) = [line for line in lines if "| weather_timeseries |" in line]
    assert "a \\| b" in piped
    assert piped.replace("\\|", "").count("|") == len(COLUMNS) + 1


def test_the_markdown_states_the_gate_verdict_above_the_table_when_given_one(scratch):
    repo, pin, _ = scratch
    status = SnapshotStatus("stale-census", "h" * 40, pin.commit, "the census moved")
    lines = render_markdown(generate_report(repo, pin, _register()), status).splitlines()
    assert lines[0] == "Gate state: stale-census. the census moved"
    assert lines[1] == ""
    assert lines[2].startswith("| artifact |")


# ---- the live arm: the estate clone at the pinned commit -------------------------------------------------------------


def _clone_or_skip():
    """`resolve_clone`, with the estate tests' convention: a skip with the reason, or a failure when the estate is required."""
    try:
        return resolve_clone()
    except CloneAbsentError as error:
        if os.environ.get(drift.REQUIRE_ESTATE_VARIABLE) == "1":
            pytest.fail(f"{drift.REQUIRE_ESTATE_VARIABLE} is 1 and {error}", pytrace=False)
        pytest.skip(str(error))


def _show_line(clone: Path, commit: str, site: str) -> str:
    path, number = site.rsplit(":", 1)
    text = subprocess.run(
        ["git", "-C", str(clone), "show", f"{commit}:{path}"], capture_output=True, text=True, check=True
    ).stdout
    return text.splitlines()[int(number) - 1]


def test_the_report_at_the_pin_has_one_row_per_reflected_field_and_per_register_row():
    clone = _clone_or_skip()
    pin, register = load_pin(), load_register()
    rows = generate_report(clone, pin, register)
    fields = tier1_fields(clone, pin.commit)
    tier1_rows = [row for row in rows if row.tier == TIER_1]
    tier2_rows = [row for row in rows if row.tier == TIER_2]
    assert [row.item for row in tier1_rows] == list(fields)
    assert len(tier2_rows) == len(register.containers) + len(register.tier2)
    assert len(rows) == len(tier1_rows) + len(tier2_rows)
    assert {row.status for row in rows} <= set(STATUSES)
    assert all(row.artifact and row.published and row.hhemt_site for row in rows)


def test_the_two_hhemt_input_tables_are_departs_rows_in_the_report_at_the_pin():
    clone = _clone_or_skip()
    register = load_register()
    by_item = {row.item: row.status for row in generate_report(clone) if row.artifact == "hhemt_input_tables"}
    assert by_item["weather_events_to_simulate"] == "departs"
    assert by_item["weather_event_windows_csv"] == "departs"
    assert by_item[register.tier2["events_to_simulate_table"].requirement] == "departs"
    assert by_item[register.tier2["windows_table"].requirement] == "departs"


def test_each_tier_2_row_cites_a_file_and_line_that_git_show_finds_at_the_pin_carrying_the_marker():
    clone = _clone_or_skip()
    pin, register = load_pin(), load_register()
    commit = drift.resolve_commit(clone, pin.commit)
    rows = generate_report(clone, pin, register)
    sited = [*register.containers.values(), *register.tier2.values()]
    assert sited
    for row in sited:
        assert MARKER in _show_line(clone, commit, row.site), f"{row.key} cites {row.site}, which carries no {MARKER}"
    assert [row.hhemt_site.split(" ", 1)[0] for row in rows if row.tier == TIER_2] == [row.site for row in sited]


def test_every_marker_line_of_the_census_at_the_pin_is_cited_by_a_register_row():
    clone = _clone_or_skip()
    pin, register = load_pin(), load_register()
    commit = drift.resolve_commit(clone, pin.commit)
    cited = {row.site for row in (*register.containers.values(), *register.tier2.values())}
    assert {entry.site for entry in census(clone, commit)} == cited
