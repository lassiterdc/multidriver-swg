"""Review check: exactly the approved late-section reminders, one each, owned by event-frequency-assessment.

EXPECTED is a copy of the scoped-in rows of the approved unit-rulings table, one entry per row: the unit key and the
text after the word "Replacement:" in the row's reason. The approved tables part has sha256
8176c694e63a82faa0f5d27db58fc3c635c11c66496526d32a8afc242498ed6a. The tests under test are compared against this
copy and never used to build it.
"""

import ast
import subprocess
import sys
from collections import Counter
from pathlib import Path

from tests.correspondence import inventory

OWNER = "event-frequency-assessment"
LATE_LEGACY = ("d0_computing_event_statistic_probabilities.py", "__utils.py", "__inputs.py")
ROOT = Path(__file__).resolve().parents[2]

EXPECTED = {
    "__utils.py:1412-1512": "exact plotting positions on a fixed array with explicit alpha and beta; a separate missing-value fixture if that arm is claimed.",
    "__utils.py:1513-1525": "exact conversion with fixed positions, event and year counts and clipping inputs.",
    "__utils.py:1904-1915": "exact normalisation of a named rainfall key.",
    "__utils.py:1916-1939": "exact series result on a fixed series with explicit n_years, alpha, beta and tie switch, observing remapped indices and ties.",
    "__utils.py:1940-1998": "exact assignment on a synthetic event time series with a pinned synthetic-year count and configured durations, or a declared precomputed-statistics seam that does not claim the rolling derivation.",
    "__utils.py:2023-2126": "same-seed exact recompute with numpy's global state restored and a generator-switch negative control; target input and original tables frozen.",
    "__utils.py:2127-2211": "NameError for the name n_years at the first combination call, on aligned NA-free inputs with a valid rainfall statistic and max_waterlevel_m (the NA guard at 2138-2141 exits first otherwise).",
    "__utils.py:2212-2339": "legacy draw seam only: three calls, each preceded immediately by its own np.random.seed, with seeds s1, s2, s1 in that order; the frames captured at the call on line 2243 equal the expected post-selection subsets E1, E2 and E1 on a stated fixture (E1 different from E2), so the repeated s1 observation equals the first exactly and a call-history-dependent seam fails; numpy's global state is restored after the test, and a generator-switch negative control fails; not a sampler-output or modern draw-law test.",
    "__utils.py:2340-2387": "exact value lookup for the interval's associated-value output, with a distinguishable rain and water-level lookup.",
    "__utils.py:2432-2496": "exact legacy interval aggregation on fixed inputs exercising de-duplication and linear quantiles over bs_id.",
    "__utils.py:2497-2508": "exact AND rank term on fixed samples and alpha, beta, with rows that distinguish any from all; an isolated legacy oracle only, bound apart from the modern-port integration pair and not equated to the current fitted AND probability.",
    "__utils.py:2509-2519": "exact OR rank term on a mixed exceedance fixture with fixed alpha, beta; an isolated legacy oracle only, bound apart from the modern-port integration pair and the current joint query.",
    "__utils.py:2520-2573": "exact isolated AND/OR arithmetic on fixed samples with explicit n_years and settings; this isolated legacy oracle is bound apart from the modern-port integration that ADR-9 registers as the pre-refactor side, and its result is neither modern sampler output nor its draw law.",  # planning-ref-ok: approved replacement text, verbatim
    "__utils.py:2574-2592": "exact frame including the original index, with explicit settings.",
}


def _late_entries():
    entries, problems = inventory.listing(ROOT)
    assert problems == []
    return [e for e in entries if e["unit"].split(":", 1)[0] in LATE_LEGACY]


def _message(entry):
    tree = ast.parse((ROOT / entry["file"]).read_text(encoding="utf-8"))
    (function,) = [n for n in ast.walk(tree) if isinstance(n, ast.FunctionDef) and n.name == entry["function"]]
    (call,) = [n for n in ast.walk(function) if isinstance(n, ast.Call) and ast.unparse(n.func) == "pytest.fail"]
    (arg,) = call.args
    assert isinstance(arg, ast.Constant)
    return arg.value


def test_expected_set_is_non_empty_and_every_replacement_is_text():
    assert EXPECTED
    assert all(EXPECTED.values())


def test_late_tests_are_exactly_the_approved_reminders_one_each_with_owner_and_no_part():
    late = Counter((e["family"], e["unit"], e["part"], e["system"]) for e in _late_entries())
    want = Counter(("refactor_reminder", key, None, OWNER) for key in EXPECTED)
    assert late == want


def test_each_reminder_message_carries_its_rows_replacement_text():
    for entry in _late_entries():
        message = _message(entry)
        assert message.partition("Replacement:")[2].strip() == EXPECTED[entry["unit"]], entry["unit"]


def test_every_late_reminder_fails_when_run():
    files = sorted({e["file"] for e in _late_entries()})
    result = subprocess.run(
        [sys.executable, "-m", "pytest", *files, "-q", "-p", "no:cacheprovider", "-m", "refactor_reminder"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    last = result.stdout.strip().splitlines()[-1]
    assert f"{len(EXPECTED)} failed" in last and "passed" not in last, result.stdout[-2000:]
