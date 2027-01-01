"""Review tests for the run configuration's field descriptions, which sit beside their fields.

A description of a field is read from the code that owns the field, so these checks cross the boundary
the unit tests cannot see: the source text of `main_configuration.py` against the dataclass the loader
builds, the loader's closed key tuples, the modes' engine bindings and the changelog. They read the
module as TEXT through the `ast` module, because the defect they guard against is a description that
exists in the class docstring but not beside the field, which no import can reveal.
"""

from __future__ import annotations

import ast
import dataclasses
import inspect
import re
from pathlib import Path

import pytest

import multidriver_swg.run_configuration.main_configuration as main_configuration
from multidriver_swg.run_configuration.main_configuration import (
    MAIN_CONFIGURATION_RULE,
    MODES,
    DependenceModellingConfiguration,
    EventOccurrenceModellingConfiguration,
    JudgementConfiguration,
    LocalConfiguration,
    MainConfiguration,
    MarginalDistributionFittingConfiguration,
    SlurmConfiguration,
    VersionStackingConfiguration,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
SOURCE = Path(main_configuration.__file__)
HISTORY = REPO_ROOT / "HISTORY.md"
MODES_SOURCE = REPO_ROOT / "src" / "multidriver_swg" / "workflow" / "modes.py"

# Each class beside the loader's closed key tuple that names its fields, in order. The tuple is the
# loader's own statement of what the file may carry, so a field described and not read, or read and not
# described, shows as a disagreement between the two.
CLASSES = {
    "MainConfiguration": (MainConfiguration, main_configuration._TOP_LEVEL_KEYS),
    "JudgementConfiguration": (JudgementConfiguration, main_configuration._JUDGEMENT_KEYS),
    "LocalConfiguration": (LocalConfiguration, main_configuration._LOCAL_KEYS),
    "SlurmConfiguration": (SlurmConfiguration, main_configuration._SLURM_KEYS),
    "MarginalDistributionFittingConfiguration": (
        MarginalDistributionFittingConfiguration,
        main_configuration._MARGINAL_DISTRIBUTION_FITTING_KEYS,
    ),
    "EventOccurrenceModellingConfiguration": (
        EventOccurrenceModellingConfiguration,
        main_configuration._EVENT_OCCURRENCE_MODELLING_KEYS,
    ),
    "VersionStackingConfiguration": (VersionStackingConfiguration, main_configuration._VERSION_STACKING_KEYS),
    "DependenceModellingConfiguration": (
        DependenceModellingConfiguration,
        main_configuration._DEPENDENCE_MODELLING_KEYS,
    ),
}


def _class_nodes() -> dict[str, ast.ClassDef]:
    tree = ast.parse(SOURCE.read_text(encoding="utf-8"))
    return {node.name: node for node in tree.body if isinstance(node, ast.ClassDef) and node.name in CLASSES}


def _attribute_docstrings() -> dict[tuple[str, str], str | None]:
    """Map (class, field) to the string literal directly after the field, or None when it has none."""
    found: dict[tuple[str, str], str | None] = {}
    for class_name, node in _class_nodes().items():
        body = node.body
        for index, statement in enumerate(body):
            if not isinstance(statement, ast.AnnAssign):
                continue
            assert isinstance(statement.target, ast.Name)
            follower = body[index + 1] if index + 1 < len(body) else None
            literal = (
                isinstance(follower, ast.Expr)
                and isinstance(follower.value, ast.Constant)
                and isinstance(follower.value.value, str)
            )
            found[(class_name, statement.target.id)] = follower.value.value if literal else None  # type: ignore[union-attr]
    return found


def _doc(class_name: str, field_name: str) -> str:
    text = _attribute_docstrings()[(class_name, field_name)]
    assert text is not None, f"{class_name}.{field_name} has no attribute docstring"
    return text


def _declared_field_count() -> int:
    """The number of fields the five classes declare, counted from the dataclasses the loader builds."""
    return sum(len(dataclasses.fields(cls)) for cls, _ in CLASSES.values())


def test_the_ast_walk_finds_a_description_beside_every_declared_field() -> None:
    """The chunk's acceptance walk: every annotated field of the five classes carries a literal after it."""
    docs = _attribute_docstrings()
    described = sum(text is not None for text in docs.values())
    declared = _declared_field_count()
    assert declared >= 21
    assert (len(docs), described) == (declared, declared)


@pytest.mark.parametrize("class_name", sorted(CLASSES))
def test_each_class_describes_exactly_the_fields_the_loader_reads(class_name: str) -> None:
    """A field documented and not read, or read and not documented, is a disagreement with the loader."""
    cls, keys = CLASSES[class_name]
    described = [name for (owner, name) in _attribute_docstrings() if owner == class_name]
    assert tuple(described) == tuple(keys)
    assert tuple(field.name for field in dataclasses.fields(cls)) == tuple(keys)


@pytest.mark.parametrize(("class_name", "field_name"), sorted(_attribute_docstrings()))
def test_each_description_is_a_sentence_that_is_not_a_placeholder(class_name: str, field_name: str) -> None:
    """A description states something: a summary line of real length that ends as a sentence."""
    text = _doc(class_name, field_name)
    summary = text.strip().splitlines()[0]
    assert len(summary.split()) >= 5, f"{class_name}.{field_name} summary is too short to describe a field: {summary!r}"
    assert not re.search(r"\b(TODO|FIXME|XXX|TBD)\b", text)
    # Griffe renders the docstring's first line as the entry's summary, so it must read as a sentence
    # and not trail off; a class docstring's ending is the same rule.
    assert text.strip().endswith((".", "`", ")")), f"{class_name}.{field_name} does not end as a sentence"


@pytest.mark.parametrize("class_name", sorted(CLASSES))
def test_each_class_keeps_a_docstring_about_its_own_table(class_name: str) -> None:
    node = _class_nodes()[class_name]
    class_doc = ast.get_docstring(node)
    assert class_doc, f"{class_name} lost its class docstring"
    # The class docstring is its first body statement, so it is not mistaken for a field's description.
    first = node.body[0]
    assert isinstance(first, ast.Expr) and isinstance(first.value, ast.Constant)
    if class_name != "MainConfiguration":
        assert re.match(r"The `\[[a-z_]+\]` table:", class_doc)


@pytest.mark.parametrize(
    "class_name",
    ["JudgementConfiguration", "LocalConfiguration", "SlurmConfiguration", "VersionStackingConfiguration"],
)
def test_a_table_class_docstring_no_longer_restates_a_field_description(class_name: str) -> None:
    """The prose moved beside the field; the class docstring must not carry the same statement again."""
    _, keys = CLASSES[class_name]
    class_doc = ast.get_docstring(_class_nodes()[class_name]) or ""
    restated = [key for key in keys if f"`{key}`" in class_doc]
    assert restated == []


def test_the_fields_keep_their_declared_defaults() -> None:
    """Moving the prose changes no default: a field's default is what a configuration omitting it has."""
    defaults = {
        (cls.__name__, field.name): field.default if field.default is not dataclasses.MISSING else field.default_factory
        for cls, _ in CLASSES.values()
        for field in dataclasses.fields(cls)
    }
    required = {key for key, value in defaults.items() if value is dataclasses.MISSING}
    assert required == {
        ("MainConfiguration", "rule"),
        ("MainConfiguration", "estate_root"),
        ("MainConfiguration", "bindings"),
        ("MainConfiguration", "project"),
        ("MainConfiguration", "mode"),
        ("MainConfiguration", "seed"),
        ("MainConfiguration", "marginal_distribution_fitting"),
        ("MainConfiguration", "event_occurrence_modelling"),
        ("EventOccurrenceModellingConfiguration", "year_start"),
        ("EventOccurrenceModellingConfiguration", "missing_day_limit"),
        ("EventOccurrenceModellingConfiguration", "synthetic_years"),
        ("EventOccurrenceModellingConfiguration", "reserve"),
        ("EventOccurrenceModellingConfiguration", "draw_limit"),
        ("MarginalDistributionFittingConfiguration", "fit_metric_set"),
        ("MarginalDistributionFittingConfiguration", "gof_pvalue_calibration"),
        ("MarginalDistributionFittingConfiguration", "pvalue_thresholds"),
        ("LocalConfiguration", "cores"),
        ("SlurmConfiguration", "partition"),
        ("SlurmConfiguration", "account"),
    }
    assert defaults[("MainConfiguration", "pre_refactor_method")] is False
    assert defaults[("MainConfiguration", "pre_refactor_pairs")] is dict
    assert defaults[("JudgementConfiguration", "automatic_selection")] is None
    assert defaults[("SlurmConfiguration", "jobs")] is None
    assert defaults[("SlurmConfiguration", "default")] is None
    assert defaults[("SlurmConfiguration", "rows")] is dict
    assert defaults[("SlurmConfiguration", "allocation")] is None
    assert defaults[("SlurmConfiguration", "engine")] is None
    assert defaults[("VersionStackingConfiguration", "rerun_rules")] == ()
    assert defaults[("VersionStackingConfiguration", "allow_mixed_versions")] is False
    assert defaults[("MainConfiguration", "local")] is None
    assert defaults[("MainConfiguration", "slurm")] is None


@pytest.mark.parametrize(
    ("class_name", "field_name"),
    [
        ("LocalConfiguration", "cores"),
        ("MainConfiguration", "seed"),
        ("SlurmConfiguration", "partition"),
        ("SlurmConfiguration", "account"),
    ],
)
def test_a_required_table_field_says_it_is_required(class_name: str, field_name: str) -> None:
    assert re.search(r"\brequired\b", _doc(class_name, field_name), re.IGNORECASE)


@pytest.mark.parametrize(
    ("class_name", "field_name"),
    [
        ("JudgementConfiguration", "automatic_selection"),
        ("MainConfiguration", "pre_refactor_method"),
        ("MainConfiguration", "pre_refactor_pairs"),
        ("SlurmConfiguration", "jobs"),
        ("SlurmConfiguration", "default"),
        ("SlurmConfiguration", "allocation"),
        ("SlurmConfiguration", "engine"),
    ],
)
def test_an_optional_field_says_it_is_optional(class_name: str, field_name: str) -> None:
    assert "OPTIONAL" in _doc(class_name, field_name)


@pytest.mark.parametrize(
    ("class_name", "field_name", "phrase"),
    [
        ("VersionStackingConfiguration", "rerun_rules", "Empty by default"),
        ("VersionStackingConfiguration", "allow_mixed_versions", "`False` by default"),
        ("MainConfiguration", "pre_refactor_method", "`False` by default"),
        ("MainConfiguration", "pre_refactor_pairs", "empty by default"),
        ("MainConfiguration", "judgement", "empty table"),
        ("MainConfiguration", "local", "absent"),
        ("MainConfiguration", "slurm", "absent"),
        ("MainConfiguration", "version_stacking", "default table"),
    ],
)
def test_a_defaulted_field_states_its_default(class_name: str, field_name: str, phrase: str) -> None:
    assert phrase in _doc(class_name, field_name)


@pytest.mark.parametrize(
    ("class_name", "field_name"),
    [
        ("LocalConfiguration", "cores"),
        ("VersionStackingConfiguration", "rerun_rules"),
        ("JudgementConfiguration", "automatic_selection"),
        ("MainConfiguration", "estate_root"),
        ("MainConfiguration", "bindings"),
        ("MainConfiguration", "project"),
        ("MainConfiguration", "seed"),
        ("MainConfiguration", "pre_refactor_method"),
        ("MainConfiguration", "pre_refactor_pairs"),
    ],
)
def test_a_field_whose_value_the_type_cannot_establish_names_what_it_leaves_open(
    class_name: str, field_name: str
) -> None:
    assert "Not established" in _doc(class_name, field_name)


@pytest.mark.parametrize(
    ("class_name", "needle"), [("SlurmConfiguration", "Not established"), ("MainConfiguration", "Not established")]
)
def test_a_class_keeps_the_open_question_that_belongs_to_the_whole_table(class_name: str, needle: str) -> None:
    assert needle in (ast.get_docstring(_class_nodes()[class_name]) or "")


def test_the_descriptions_state_the_constraints_the_validators_enforce() -> None:
    """Each statement is one the type's own refusal makes true, so the reference cannot promise less or more."""
    assert MAIN_CONFIGURATION_RULE in _doc("MainConfiguration", "rule")
    assert "absolute" in _doc("MainConfiguration", "estate_root")
    assert "relative to `estate_root`" in _doc("MainConfiguration", "bindings")
    assert "domain.project" in _doc("MainConfiguration", "project")
    assert "`MODES`" in _doc("MainConfiguration", "mode")
    assert "positive integer" in _doc("LocalConfiguration", "cores")
    assert "non-empty text" in _doc("SlurmConfiguration", "partition")
    assert "non-empty text" in _doc("SlurmConfiguration", "account")
    assert "minutes" in _doc("SlurmConfiguration", "engine")
    assert "positive integer" in _doc("SlurmConfiguration", "engine")


def test_the_mode_a_description_names_is_a_mode_the_form_names() -> None:
    """A description that names a mode names one of MODES, and the optional slurm fields name their own."""
    assert "`batch_job`" in _doc("SlurmConfiguration", "jobs")
    assert "`1_job_many_srun_tasks`" in _doc("SlurmConfiguration", "allocation")
    assert "`local`" in _doc("MainConfiguration", "local")
    named = set()
    for text in _attribute_docstrings().values():
        named |= {mode for mode in MODES if f"`{mode}`" in (text or "")}
    assert named == set(MODES)


def test_the_cores_description_names_the_engine_option_the_local_mode_binds() -> None:
    """The statement that `cores` is the engine's `--cores` value is true of the mode binding."""
    assert "`--cores`" in _doc("LocalConfiguration", "cores")
    assert 'return ("--cores", str(configuration.local.cores)' in MODES_SOURCE.read_text(encoding="utf-8")


def test_the_hpc_request_tables_say_that_the_mode_and_not_the_table_requires_them() -> None:
    for field_name in ("jobs", "engine", "allocation"):
        text = _doc("SlurmConfiguration", field_name)
        assert "required by that mode in `MainConfiguration`" in text


def test_no_field_description_carries_a_planning_reference() -> None:
    """The module names behaviours and files, never a decision, outcome or plan identifier."""
    text = SOURCE.read_text(encoding="utf-8")
    assert re.findall(r"\b(?:DR|ADR|OC|AC|SH|DQ|OI)-\d+\b|\bchunk\s+\d+[a-z]\.\d\b", text) == []


def test_the_static_loader_reads_the_same_descriptions_for_every_declared_field() -> None:
    """Griffe reads the source without importing it, which is how the generated reference sees the fields."""
    griffe = pytest.importorskip("griffe")
    package = griffe.load("multidriver_swg", search_paths=[str(REPO_ROOT / "src")], docstring_parser=None)
    module = package["run_configuration.main_configuration"]
    count = 0
    for class_name, (_, keys) in CLASSES.items():
        for key in keys:
            attribute = module[class_name][key]
            assert attribute.docstring is not None, f"{class_name}.{key}"
            assert inspect.cleandoc(attribute.docstring.value) == inspect.cleandoc(_doc(class_name, key))
            count += 1
    assert count == _declared_field_count()


_UNITS = (
    "zero",
    "one",
    "two",
    "three",
    "four",
    "five",
    "six",
    "seven",
    "eight",
    "nine",
    "ten",
    "eleven",
    "twelve",
    "thirteen",
    "fourteen",
    "fifteen",
    "sixteen",
    "seventeen",
    "eighteen",
    "nineteen",
)
_TENS = ("twenty", "thirty", "forty", "fifty", "sixty", "seventy", "eighty", "ninety")


def _number_word(number: int) -> str:
    """Spell 0..99 the way the changelog does, with a hyphen between tens and units."""
    if number < 20:
        return _UNITS[number]
    tens, units = divmod(number, 10)
    return _TENS[tens - 2] + (f"-{_UNITS[units]}" if units else "")
