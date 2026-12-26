"""Review check: the nine sibling-reported register entries, their departure entries and the year-count binding departure.

EXPECTED lists, per entry the approved design names (the sibling-records table): the unit key, the line,
the register kind, and a regular expression the legacy source line at that line must match, so that a cited line is
the statement the entry is about. The register and the ledger are read with the project's own readers and are never
used to build EXPECTED; no entry text is restated here.
"""

import ast
import re
from collections import Counter

import pytest

from tests.correspondence import corpus_record, divergence_ledger_load, extent, inventory, known_defects
from tests.equivalence import test_recorded_rulings as rulings_check

pytestmark = pytest.mark.state_check

ROOT = known_defects.REPO_ROOT
FIRST = "_old_code_to_refactor"
LATE = "_old_code_to_refactor_flood_frequency"
BINDING_NEW_CODE = (
    "The pre-refactor multivariate assignment side binds `n_years` to the simulated record's year count and "
    "passes the same bound count to the second call of `empirical_multivariate_return_periods` in "
    "`compute_all_multivariate_return_period_combinations`."
)

# (unit key, line, register kind, legacy directory, pattern the legacy line must match)
EXPECTED = [
    (
        "__ref_ams_functions.py:111-214",
        185,
        "found by reading",
        FIRST,
        r"aic\s*=\s*2 \* n_params - 2 \* log_likelihood",
    ),
    (
        "__ref_ams_functions.py:111-214",
        201,
        "found by reading",
        FIRST,
        r"cramervonmises\(.*args\s*=\s*\(shape, loc, scale\)",
    ),
    ("_utils.py:1065-1197", 1137, "found by reading", FIRST, r"^\s*break\s*$"),
    ("_utils.py:1198-1238", 1225, "found by reading", FIRST, r"if identified_marginal in fname_of_interest"),
    ("_utils.py:1198-1238", 1233, "found by reading", FIRST, r"if len\(lst_vars_not_accounted_for\) > 0"),
    ("_utils.py:1239-1256", 1250, "found by reading", FIRST, r"if var in fname_of_interest"),
    ("__utils.py:2023-2126", 2034, "unseeded draw", LATE, r"np\.random\.choice\(ar_sim_years"),
    (
        "__utils.py:2127-2211",
        2166,
        "found by reading",
        LATE,
        r"empirical_multivariate_return_periods\(df_multivar, n_years\)",
    ),
    ("__utils.py:2212-2339", 2226, "unseeded draw", LATE, r"np\.random\.choice\(ar_sim_years"),
]
# The year-count binding departure: the multivariate pre-refactor side binds `n_years` where the legacy function reads the unbound
# name at its second call; it has no register entry of its own and is grounded in the NameError entry.
BINDING = {"unit": "__utils.py:2127-2211", "site": 2199, "grounds": ("__utils.py:2127-2211", 2166)}


@pytest.fixture(scope="module")
def register_entries():
    register, findings = known_defects.load(ROOT)
    assert findings == []
    return register["entry"]


@pytest.fixture(scope="module")
def departures():
    ledger = divergence_ledger_load.reader().load(ROOT / "src" / "multidriver_swg" / "divergence_ledger.toml")
    return ledger.departures


def _line(directory: str, key: str, line: int) -> str:
    section = next(section for section in extent.sections(ROOT) if section["directory"] == directory)
    data = corpus_record.section_files(ROOT, section)[key.split(":", 1)[0]]
    return data.decode("utf-8").splitlines()[line - 1]


@pytest.mark.parametrize("key,line,kind,directory,pattern", EXPECTED)
def test_each_entry_is_in_the_register_once_with_its_kind_and_a_licensed_ruling(
    register_entries, key, line, kind, directory, pattern
):
    matches = [e for e in register_entries if e["key"] == key and e["line"] == line]
    assert len(matches) == 1
    assert matches[0]["kind"] == kind
    assert matches[0]["ruling"] == "LICENSED"


@pytest.mark.parametrize("key,line,kind,directory,pattern", EXPECTED)
def test_each_cited_line_lies_in_its_unit_and_is_the_statement_the_entry_is_about(key, line, kind, directory, pattern):
    lines = extent.resolve(key, ROOT)
    assert lines is not None and line in lines
    assert re.search(pattern, _line(directory, key, line)), _line(directory, key, line)


def test_no_entry_of_the_register_repeats_a_key_and_line(register_entries):
    counts = Counter((e["key"], e["line"]) for e in register_entries)
    assert [pair for pair, n in counts.items() if n > 1] == []


@pytest.mark.parametrize("key,line,kind,directory,pattern", EXPECTED)
def test_each_licensed_entry_has_a_departure_stating_its_new_code_or_marking_it_not_yet_written(
    departures, key, line, kind, directory, pattern
):
    matches = [d for d in departures if d["unit"] == key and d["site"] == line]
    assert len(matches) == 1
    departure = matches[0]
    assert departure["kind"] == "licensed"
    assert departure["grounds"] == {"register": {"key": key, "line": line}}
    new_code = departure["new_code"]
    assert isinstance(new_code, str) and new_code.strip()


def test_the_year_count_binding_departure_binds_the_multivariate_pre_refactor_side_and_is_new_code_not_yet_written(
    register_entries, departures
):
    matches = [d for d in departures if d["unit"] == BINDING["unit"] and d["site"] == BINDING["site"]]
    assert len(matches) == 1
    departure = matches[0]
    key, line = BINDING["grounds"]
    assert departure["grounds"] == {"register": {"key": key, "line": line}}
    assert any(e["key"] == key and e["line"] == line and e["ruling"] == "LICENSED" for e in register_entries)
    assert departure["new_code"] == BINDING_NEW_CODE
    assert BINDING["site"] in extent.resolve(BINDING["unit"], ROOT)
    assert re.search(
        r"empirical_multivariate_return_periods\(df_multivar, n_years\)", _line(LATE, BINDING["unit"], BINDING["site"])
    )


def test_no_departure_site_repeats_within_a_unit(departures):
    counts = Counter((d["unit"], d["site"]) for d in departures)
    assert [pair for pair, n in counts.items() if n > 1] == []


def _recorded_rulings(relative_path: str) -> dict:
    """The module-level RULINGS literal of a test file, read from its syntax tree and never imported."""
    tree = ast.parse((ROOT / relative_path).read_text(encoding="utf-8"))
    for node in tree.body:
        if isinstance(node, ast.Assign) and any(isinstance(t, ast.Name) and t.id == "RULINGS" for t in node.targets):
            return ast.literal_eval(node.value)
    return {}


def test_every_equivalence_test_file_covering_an_entry_records_the_ruling_word_the_register_carries(register_entries):
    tests, unreadable = inventory.listing(ROOT)
    assert unreadable == []
    units_by_file: dict[str, set[str]] = {}
    for test in tests:
        if test["family"] == "equivalence":
            units_by_file.setdefault(test["file"], set()).add(test["unit"])
    reached = {
        (file, unit): rulings_check.reached_definitions(unit, ROOT)
        for file, units in units_by_file.items()
        for unit in units
    }
    wrong = []
    for key, line, _kind, directory, _pattern in EXPECTED:
        register_ruling = next(e["ruling"] for e in register_entries if e["key"] == key and e["line"] == line)
        name = key.split(":")[0]
        covering = set()
        for file, units in units_by_file.items():
            for unit in units:
                inside_unit = unit == key
                inside_callee = any(
                    where == name and first <= line <= last for where, first, last in reached[(file, unit)]
                )
                if inside_unit or inside_callee:
                    covering.add(file)
        for file in sorted(covering):
            recorded = _recorded_rulings(file).get(key, {}).get(line)
            if recorded != register_ruling:
                wrong.append((file, key, line, recorded, register_ruling))
        if directory == FIRST:
            assert covering, f"no equivalence test file covers {key} line {line}"
    assert wrong == []
