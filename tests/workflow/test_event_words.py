"""Acceptance tests of DR-1: one event-type list, the combined word through the readers, and the closed selection.

The three event classes are the values of `EventType` in `combined_event_identification.pairing`, stated once.
The observed occurrence record, the marginal vocabulary and the validation reader all give `combined`, and a
selection naming the old class is refused naming the entry and the three allowed words.
"""

from __future__ import annotations

import ast
from pathlib import Path

import pandas as pd
import pytest

from multidriver_swg.boundary_condition_output.output_sisters import EVENT_TYPE_ORDER
from multidriver_swg.combined_event_identification.pairing import EventType
from multidriver_swg.event_occurrence_modelling import observed_record
from multidriver_swg.event_occurrence_modelling.occurrence_record import EVENT_TYPES
from multidriver_swg.generator_validation.inputs import EVENT_CLASSES, OCCURRENCE_COLUMNS, read_inputs
from multidriver_swg.marginal_distribution_fitting.vocabulary import LEGACY_EVENT_KEY_CLASS, legacy_fit_identifier
from multidriver_swg.run_configuration.selection_artifact import SelectionArtifactError, load_selection
from tests.generator_validation.fixtures import write_complete_run

SRC = Path(__file__).resolve().parents[2] / "src" / "multidriver_swg"
WORDS = tuple(member.value for member in EventType)
EXPECTED_WORDS = ("rain", "surge", "combined")


def _literal_event_type_collections(path: Path) -> list[ast.AST]:
    """Every literal tuple, list or set, and every class body (an enum's), in `path` that states all three event words."""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    found = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Tuple | ast.List | ast.Set | ast.ClassDef):
            elements = (
                [item.value for item in node.body if isinstance(item, ast.Assign)]
                if isinstance(node, ast.ClassDef)
                else node.elts
            )
            members = {
                element.value.lower()
                for element in elements
                if isinstance(element, ast.Constant) and isinstance(element.value, str)
            }
            if set(WORDS) <= members:
                found.append(node)
    return found


def test_one_list_exactly_one_src_module_states_the_event_type_literals():
    """Exactly one module of src states the list of event types, and every reader takes EventType's values."""
    stating = sorted(
        path.relative_to(SRC).as_posix() for path in SRC.rglob("*.py") if _literal_event_type_collections(path)
    )
    assert stating == ["combined_event_identification/pairing.py"], stating
    assert WORDS == EXPECTED_WORDS
    assert EVENT_TYPES == WORDS
    assert EVENT_CLASSES == WORDS
    assert (*WORDS, "any") == OCCURRENCE_COLUMNS
    assert len(EVENT_TYPE_ORDER) == len(WORDS) and EVENT_TYPE_ORDER[:2] == list(WORDS[:2])
    assert set(LEGACY_EVENT_KEY_CLASS.values()) == set(WORDS)


def test_an_event_set_with_a_combined_event_is_read_as_combined_by_the_three_readers(tmp_path):
    """An event set with a combined event is read as `combined` by the observed record, vocabulary and validation reader."""
    calendar = pd.DataFrame(
        {"covered": True, "rainfall": True, "water_level": True}, index=pd.date_range("2001-01-01", "2001-12-31")
    )
    events = pd.DataFrame({"event_type": ["combined"], "event_start": [pd.Timestamp("2001-06-01")]})
    record = observed_record(calendar, events, "01-01", 5)
    assert list(record.counts.columns[:4]) == ["rain", "surge", "combined", "any"]
    assert record.counts[["rain", "surge", "combined", "any"]].values.tolist() == [[0, 0, 1, 1]]

    identifier = legacy_fit_identifier("peak_cvm-0.5_notrns_dist-norm", LEGACY_EVENT_KEY_CLASS["compound_events"])
    assert identifier.event_class == "combined"

    write_complete_run(tmp_path)
    loaded = read_inputs(tmp_path)
    assert "combined" in loaded.classes
    assert loaded.observed_occurrence.values("combined") == (1, 1, 2, 1)
    assert loaded.simulated_occurrence.values("combined") == (1, 2, 1, 1)
    assert {event.event_class for event in loaded.observed_events} == {"rain", "surge", "combined"}
    assert {event.event_class for event in loaded.simulated_events} <= {"rain", "surge", "combined"}


_SELECTION_WITH_OLD_CLASS = """rule = "modelled-selection:4"
selection = ["compound.rainfall_depth.gamma.identity"]

[copula_input]
copula_input_values = "rank"

[stamp.inputs]
mrms = "mrms-2020"

[stamp.seeds]

[stamp.identities.swg]
system = "swg"
implementation = "vine-copula"
code_version = "0.2.0.dev0"
package_versions = { numpy = "2.4.6" }
"""


def test_a_selection_naming_the_old_event_class_is_refused_with_the_three_allowed_words(tmp_path):
    """A selection naming the old class is refused at load, naming the entry and the three words."""
    path = tmp_path / "old_selection.toml"
    path.write_text(_SELECTION_WITH_OLD_CLASS, encoding="utf-8")
    with pytest.raises(SelectionArtifactError) as refused:
        load_selection(path)
    message = str(refused.value)
    assert "compound.rainfall_depth.gamma.identity" in message
    for word in ("rain", "surge", "combined"):
        assert repr(word) in message, message
