"""Tests of the closed judgement table, the candidate records and the adapter resolver.

The expected rows are written out here from the § 8 judgement table and view-recipe table of the
interactive-decision-support master, so a drifted row in `judgements.py` fails against the seed and not against itself.
"""

from __future__ import annotations

import ast
import dataclasses
import pkgutil
import re
import sys
import types
from pathlib import Path

import pytest

from multidriver_swg import interactive_decision_support as ids
from multidriver_swg.interactive_decision_support import judgements
from multidriver_swg.interactive_decision_support.judgements import (
    JUDGEMENTS,
    Candidate,
    CandidateAdapter,
    ComparisonUnit,
    Judgement,
    resolve_adapter,
    resolve_renderer,
)

ROW_KEYS = (
    "thresholds",
    "pooling",
    "exclusion",
    "statistics",
    "marginals",
    "lag-supports",
    "dependence",
    "frequency",
)

# key -> (evidence records, target, entry type, writer, loader, choice key, address)
SEED_ROWS = {
    "thresholds": (
        ("threshold_sweep.json",),
        "main configuration, that system's selection table",
        "that system's per-variable threshold field",
        "that system's table update",
        "combined_event_identification.configuration",
        ("variable",),
        "the variable's threshold field",
    ),
    "pooling": (
        ("licence.json", "licence_pairs.json"),
        "selection document pooling",
        "PoolingRuling",
        "run-configuration-and-provenance write interface",
        "load_selection",
        ("statistic",),
        "pooling.{statistic}",
    ),
    "exclusion": (
        ("event_set.json",),
        "main configuration exclusions",
        "exclusions.percent_missing, exclusions.events",
        "that system's table update",
        "combined_event_identification.configuration",
        ("run",),
        "the whole exclusions table",
    ),
    "statistics": (
        ("statistic_evidence.json",),
        "selection document selection, statistic segment",
        (
            "the statistic set per event class; each member checked under its own class, the set's constraints "
            "left to load_selection"
        ),
        "run-configuration-and-provenance write interface",
        "load_selection",
        ("event class",),
        "statistics.{event class}, a table owed by run-configuration-and-provenance",
    ),
    "marginals": (
        ("candidate_marginals.json", "event_set.json"),
        "selection document selection",
        "FitIdentifier list",
        "run-configuration-and-provenance write interface",
        "load_selection",
        ("event class", "statistic"),
        "the selection identifier whose event class and statistic components equal the choice key",
    ),
    "lag-supports": (
        ("candidate_marginals.json", "event_set.json"),
        "selection document lag_supports",
        "LagSupportRequest",
        "run-configuration-and-provenance write interface",
        "load_selection",
        ("event class", "lag statistic"),
        "lag_supports entry keyed by event class and lag statistic",
    ),
    "dependence": (
        ("dependence_diagnostics.json",),
        "selection document dependence",
        "DependenceSelection",
        "run-configuration-and-provenance write interface",
        "load_selection",
        ("event class",),
        "dependence entry of the event class",
    ),
    "frequency": (
        ("exceedance_fits.json",),
        "selection document frequency",
        "FrequencySelection",
        "run-configuration-and-provenance write interface",
        "load_selection",
        ("statistic", "duration"),
        "frequency.{statistic}.{duration}",
    ),
}

# key -> figure inputs, from the figure-input table of the seed
SEED_FIGURE_INPUTS = {
    "thresholds": ("source", "threshold", "events", "events_per_year"),
    "pooling": ("source", "hourly_rain_rate", "event_rain_rate"),
    "exclusion": ("event", "variable", "missing_fraction"),
    "statistics": ("plotting_positions", "values"),
    "marginals": ("observations", "family", "chain", "parameters", "bound"),
    "lag-supports": ("observations", "family", "chain", "parameters", "bound"),
    "dependence": ("simulated_sample", "observed_pseudo_observations"),
    "frequency": ("family", "parameters", "fitted_sample"),
}


def test_the_table_holds_exactly_the_eight_rows_in_seed_order() -> None:
    assert tuple(row.key for row in JUDGEMENTS) == ROW_KEYS


@pytest.mark.parametrize("key", ROW_KEYS)
def test_each_row_equals_the_seed_table(key: str) -> None:
    row = next(row for row in JUDGEMENTS if row.key == key)
    assert (
        row.evidence_records,
        row.target,
        row.entry_type,
        row.writer,
        row.loader,
        row.choice_key,
        row.address,
    ) == SEED_ROWS[key]
    assert row.figure_inputs == SEED_FIGURE_INPUTS[key]


@pytest.mark.parametrize("row", JUDGEMENTS, ids=lambda row: row.key)
def test_the_rule_is_ids_plus_the_key_with_hyphens_as_underscores(row: Judgement) -> None:
    assert row.rule == "ids_" + row.key.replace("-", "_")


def test_the_hyphenated_key_is_kept_and_its_rule_is_not() -> None:
    row = next(row for row in JUDGEMENTS if row.key == "lag-supports")
    assert row.rule == "ids_lag_supports"
    assert "-" in row.key


def test_every_adapter_and_renderer_is_none_or_a_module_object_path() -> None:
    for row in JUDGEMENTS:
        for path in (row.adapter, row.renderer):
            assert path is None or re.fullmatch(r"[\w.]+:[\w.]+", path), row.key


def test_the_table_rows_are_frozen() -> None:
    with pytest.raises(dataclasses.FrozenInstanceError):
        JUDGEMENTS[0].key = "other"  # type: ignore[misc]


def test_the_judgements_module_imports_only_the_standard_library() -> None:
    tree = ast.parse(Path(judgements.__file__).read_text(encoding="utf-8"))
    imported: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported.update(alias.name.split(".")[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            assert node.level == 0 and node.module is not None
            imported.add(node.module.split(".")[0])
    assert imported <= set(sys.stdlib_module_names)


def test_the_package_exports_only_the_designed_names() -> None:
    assert set(ids.__all__) == {
        "JUDGEMENTS",
        "Candidate",
        "CandidateAdapter",
        "ComparisonUnit",
        "Judgement",
        "THIRD_PARTY_PACKAGES",
        "resolve_adapter",
    }
    assert ids.THIRD_PARTY_PACKAGES == ("matplotlib", "numpy", "scipy", "tomlkit")


def test_candidate_and_comparison_unit_are_frozen() -> None:
    candidate = Candidate(key=("a",), identifier="x", metrics={}, figure_inputs={})
    unit = ComparisonUnit(members=("x",), figure_inputs={})
    with pytest.raises(dataclasses.FrozenInstanceError):
        candidate.identifier = "y"  # type: ignore[misc]
    with pytest.raises(dataclasses.FrozenInstanceError):
        unit.members = ("y",)  # type: ignore[misc]


@pytest.mark.parametrize("members", [(), ("a", "b", "c")])
def test_a_comparison_unit_refuses_zero_or_three_members(members: tuple[str, ...]) -> None:
    with pytest.raises(ValueError, match="one or two"):
        ComparisonUnit(members=members, figure_inputs={})


@pytest.mark.parametrize("members", [("a",), ("a", "b")])
def test_a_comparison_unit_accepts_one_or_two_members(members: tuple[str, ...]) -> None:
    assert ComparisonUnit(members=members, figure_inputs={}).members == members


def test_each_row_resolves_to_the_adapter_it_names_and_to_none_when_it_names_none() -> None:
    for row in JUDGEMENTS:
        expected = None if row.adapter is None else pkgutil.resolve_name(row.adapter)
        assert resolve_adapter(row) is expected, row.key


def test_resolve_adapter_imports_the_named_object_on_call(monkeypatch: pytest.MonkeyPatch) -> None:
    module = types.ModuleType("fake_ids_adapter_module")
    module.Outer = types.SimpleNamespace(inner="the-adapter")  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "fake_ids_adapter_module", module)
    row = dataclasses.replace(JUDGEMENTS[0], adapter="fake_ids_adapter_module:Outer.inner")
    assert resolve_adapter(row) == "the-adapter"


@pytest.mark.parametrize("path", ["no_colon", ":obj", "module:"])
def test_resolve_adapter_refuses_a_path_not_in_module_object_form(path: str) -> None:
    row = dataclasses.replace(JUDGEMENTS[0], adapter=path)
    with pytest.raises(ValueError, match="module:object"):
        resolve_adapter(row)


def test_resolve_adapter_does_not_import_until_called() -> None:
    row = dataclasses.replace(JUDGEMENTS[0], adapter="fake_ids_never_imported_module:thing")
    assert "fake_ids_never_imported_module" not in sys.modules
    with pytest.raises(ModuleNotFoundError):
        resolve_adapter(row)


def test_each_row_resolves_to_the_renderer_it_names_and_to_none_when_it_names_none() -> None:
    for row in JUDGEMENTS:
        expected = None if row.renderer is None else pkgutil.resolve_name(row.renderer)
        assert resolve_renderer(row) is expected, row.key


def test_resolve_renderer_imports_the_named_object_on_call(monkeypatch: pytest.MonkeyPatch) -> None:
    module = types.ModuleType("fake_ids_renderer_module")
    module.draw = lambda records: {"one.svg": "<svg/>"}  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "fake_ids_renderer_module", module)
    row = dataclasses.replace(JUDGEMENTS[0], renderer="fake_ids_renderer_module:draw")
    renderer = resolve_renderer(row)
    assert renderer is not None
    assert renderer({}) == {"one.svg": "<svg/>"}


@pytest.mark.parametrize("path", ["no_colon", ":obj", "module:"])
def test_resolve_renderer_refuses_a_path_not_in_module_object_form_and_names_the_field(path: str) -> None:
    row = dataclasses.replace(JUDGEMENTS[0], renderer=path)
    with pytest.raises(ValueError, match=r"names renderer .*module:object"):
        resolve_renderer(row)


def test_a_row_resolves_its_renderer_only_when_asked() -> None:
    row = dataclasses.replace(JUDGEMENTS[0], renderer="fake_ids_never_imported_renderer:draw")
    assert "fake_ids_never_imported_renderer" not in sys.modules
    with pytest.raises(ModuleNotFoundError):
        resolve_renderer(row)


def test_the_adapter_protocol_separates_candidates_from_comparison_units() -> None:
    class Good:
        def candidates(self, records):  # noqa: ANN001, ANN202
            return []

        def comparison_units(self, records):  # noqa: ANN001, ANN202
            return []

    class OnlyCandidates:
        def candidates(self, records):  # noqa: ANN001, ANN202
            return []

    assert isinstance(Good(), CandidateAdapter)
    assert not isinstance(OnlyCandidates(), CandidateAdapter)
