"""Review checks of the event-frequency member's widened covers statement (AM-5, DR-16).

The statement must name the three computations the late section's 14 functions perform, keep the
fitting clause it widens, sit under an identifier computed from its text, and leave the retired
identifier nowhere in the scope file, so no ledger row can cite the statement it replaced.
"""

import hashlib
import re

import pytest

from tests.correspondence import system_scope

pytestmark = pytest.mark.state_check

SLUG = "event-frequency-assessment"
RETIRED_ID = "event-frequency-assessment/48fc4239"
FITTING_CLAUSE = "Fitting annual-maximum and threshold-exceedance distributions so that event statistics get"


def _covers() -> dict:
    """The one covers statement of the event-frequency member."""
    systems, _ = system_scope.load()
    (system,) = [s for s in systems if s["slug"] == SLUG]
    (entry,) = [e for e in system["statement"] if e["mark"] == "covers"]
    return entry


def test_the_covers_statement_names_all_three_computations_in_one_line():
    """Property: fitting, empirical assignment from ranks or plotting positions, and whole-year resampling are all named.

    Class: a widening that drops one of the three, or that splits into several lines.
    Why: the 14 scoped-in functions are cited against this statement, and a missing computation
    leaves some of them with no covering statement. Killed by: reverting to the old text, or
    keeping only one added clause. Second correct implementation: any wording that keeps the
    three computations as phrases.
    """
    text = _covers()["text"]
    assert text.startswith(FITTING_CLAUSE)
    assert "exceedance probabilities and return periods" in text
    assert re.search(r"empirical return periods from ranks or plotting positions", text)
    assert re.search(r"intervals by resampling whole years", text)
    assert len(text.splitlines()) == 1


def test_the_identifier_follows_from_the_text_and_the_retired_one_occurs_nowhere():
    """Property: the covers id is slug/8-hex of the sha256 of the text, and the retired id is absent from the file.

    Class: a text edit with a stale id, and a replacement that keeps the old statement beside the new one.
    Why: a stale or kept identifier lets a ledger row cite wording the list no longer holds.
    Killed by: leaving the old id in any statement or comment. Second correct implementation:
    a hash computed with hashlib over the encoded text.
    """
    entry = _covers()
    digest = hashlib.sha256(entry["text"].encode("utf-8")).hexdigest()[:8]
    assert entry["id"] == f"{SLUG}/{digest}"
    assert system_scope.statement(RETIRED_ID) is None
    raw = (system_scope.REPO_ROOT / system_scope.SCOPE_PATH).read_text(encoding="utf-8")
    assert RETIRED_ID not in raw
    assert raw.count(entry["id"]) == 1


def test_the_list_is_clean_and_a_text_edit_without_a_new_id_is_caught(tmp_path):
    """Property: the committed list has no finding, and changing the covers text alone earns an identifier finding.

    Class: the satisfying list, and the same list with the text changed and the id left.
    Why: the second half shows the first half's silence comes from an id that matches the text,
    not from a check that cannot fire. Killed by: a load that skips the recomputation.
    Second correct implementation: comparing the id's digits with a recomputed digest per statement.
    """
    assert system_scope.load()[1] == []
    entry = _covers()
    path = tmp_path / system_scope.SCOPE_PATH
    path.parent.mkdir(parents=True)
    raw = (system_scope.REPO_ROOT / system_scope.SCOPE_PATH).read_text(encoding="utf-8")
    assert raw.count(entry["text"]) == 1
    path.write_text(raw.replace(entry["text"], entry["text"] + " Extra."), encoding="utf-8")
    findings = system_scope.load(tmp_path)[1]
    assert any(entry["id"] in f for f in findings), findings
