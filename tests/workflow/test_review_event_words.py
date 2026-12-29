"""Review tests of DR-1: the one event-type list, and the refusal of the old class at every entry that names a class."""

from __future__ import annotations

import ast
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from multidriver_swg.combined_event_identification.pairing import EventType
from multidriver_swg.combined_event_identification.predicates import CURRENT_LABEL_COLUMNS, LABEL_COLUMNS
from multidriver_swg.dependence_modelling.source_comparison import compare_sources
from multidriver_swg.run_configuration.selection_artifact import SelectionArtifactError, load_selection

SRC = Path(__file__).resolve().parents[2] / "src" / "multidriver_swg"
# The module that states the list, as the values of `EventType`.
STATING_MODULE = "combined_event_identification/pairing.py"
WORDS = {member.value for member in EventType}


def _restates_the_words(path: Path) -> bool:
    """Whether `path` holds a literal tuple, list or set whose string members include all three event words."""
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if isinstance(node, ast.Tuple | ast.List | ast.Set):
            members = {e.value for e in node.elts if isinstance(e, ast.Constant) and isinstance(e.value, str)}
            if members >= WORDS:
                return True
    return False


def test_no_module_besides_the_event_type_enum_restates_the_three_words():
    """`EventType` is the one statement of the list, so no module of src writes the three words out again."""
    restating = sorted(
        path.relative_to(SRC).as_posix()
        for path in SRC.rglob("*.py")
        if path.relative_to(SRC).as_posix() != STATING_MODULE and _restates_the_words(path)
    )
    assert restating == []


_HEAD = """rule = "modelled-selection:4"
selection = ["combined.rainfall_depth.gamma.identity"]
"""
_TAIL = """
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


@pytest.mark.parametrize(
    "entry",
    [
        '[statistics]\ncompound = ["rainfall_depth"]\n',
        '[[lag_supports]]\nkey = "rain"\nclass = "compound"\nstatistic = "rainfall_depth"\n',
        '[[dependence]]\nevent_class = "compound"\nmarginals = []\nfit_setting = {}\n',
    ],
    ids=["statistics", "lag_supports", "dependence"],
)
def test_each_selection_entry_naming_the_old_class_is_refused_with_the_three_words(tmp_path, entry):
    """A class named outside the fit identifiers is refused at load too, naming the class and the three words."""
    path = tmp_path / "selection.toml"
    path.write_text(_HEAD + entry + _TAIL, encoding="utf-8")
    with pytest.raises(SelectionArtifactError) as refused:
        load_selection(path)
    message = str(refused.value)
    assert "'compound'" in message, message
    for word in WORDS:
        assert repr(word) in message, message


@pytest.mark.parametrize("label_columns", [LABEL_COLUMNS, CURRENT_LABEL_COLUMNS], ids=["legacy", "current"])
def test_source_comparison_compares_no_label_column_of_either_typing_side(label_columns):
    """The typing side is chosen apart from the comparison side, so neither side's labels are statistics to compare."""
    rows = 12
    simulated = pd.DataFrame(
        {"peak": np.arange(rows, dtype=float), "copula_source": "rain", **dict.fromkeys(label_columns, True)}
    )
    observed = {"rain": pd.DataFrame({"peak": np.arange(rows, dtype=float) + 0.5})}
    (comparison,) = compare_sources(simulated, observed, 0.05, 1, np.random.default_rng(1))
    assert list(comparison.table.columns) == ["peak"]
