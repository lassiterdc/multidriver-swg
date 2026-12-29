"""The two censuses this package's independence rule is held to, and the double-peak comparison of the surge pair.

The first is a property over the package's syntax trees: the independence rule is `independent_events`, so every module
that decides which stretch of a record is one event calls it, and no module other than `independence.py` asks whether a
quantity read from the record *reaches* the separation. That second half is what keeps a second independence rule from
being written by accident: a module that compares a gap with the separation has decided an event boundary outside the one
function that decides them, and the census names the module and the line.

The comparison is stated over the comparisons a module holds, and one form of comparison is excluded by name: a
validation that the separation is positive compares it against a zero duration (`configuration.py` refuses a
`VariableDefinition` whose separation is not a `pandas.Timedelta` or is not positive, and `missing_data.py` refuses a
negative separation the same way). That comparison asks about the value's sign and not about a gap in the record, so the
census excludes a comparison whose other operand is a zero duration and reports every other one. The test below names
both exclusions, so the narrowing is checked rather than assumed.

The second is the pair's own long-event departure, compared on one record: an hour-by-hour surge record holding one
60-hour event with two peaks, cut to 48 hours. The current side keeps the 48-hour window of the largest mean inside the
event, and the pre-refactor side grows a window outward from the peak until it is 48 hours long, so the two sides keep
different spans of the same event.
"""

from __future__ import annotations

import ast
import shutil
from pathlib import Path

import pandas as pd
import pytest

import multidriver_swg.combined_event_identification as package
from multidriver_swg.combined_event_identification import (
    LongEventTreatment,
    MissingStepTreatment,
    PeakKernelParameters,
    PeakThreshold,
    VariableDefinition,
    legacy_peak_selection,
    peak_kernel,
)

PACKAGE_DIRECTORY = Path(package.__file__).parent

# The one module that decides an event boundary, which every other module's decision is measured against.
INDEPENDENCE_MODULE = "independence.py"
INDEPENDENCE_FUNCTION = "independent_events"

# The suffix a module that decides which stretch of a variable's record is one event is named with.
SELECTION_SUFFIX = "_selection.py"

# A comparison a module outside `independence.py` must not make: the mutant this census is proved on.
MUTANT = "if gap >= definition.separation: oh_no = gap"
MUTANT_MODULE = "surge_selection.py"

# A validation that the separation is positive, which is the form the census excludes and which the package holds twice.
VALIDATION = "if definition.separation < pd.Timedelta(0): raise ValueError(definition.separation)"

# A module named as a selection module that never calls the independence function.
UNRULED_MODULE = '''"""A module of this copy that decides events by a rule of its own."""


def events(values):
    """The events of `values`, decided here rather than by the independence rule."""
    return tuple(values)
'''

HOUR = pd.Timedelta(hours=1)


def _modules(directory: Path) -> tuple[Path, ...]:
    """Every module of the package `directory` holds, in path order."""
    return tuple(sorted(directory.glob("*.py")))


def _tree(module: Path) -> ast.Module:
    """The syntax tree of `module`, parsed as the module file it is."""
    return ast.parse(module.read_text(encoding="utf-8"), filename=str(module))


def _is_independence_call(node: ast.AST) -> bool:
    """Whether `node` calls the independence function, spelled as a name or as an attribute of a module."""
    if not isinstance(node, ast.Call):
        return False
    called = node.func
    return (isinstance(called, ast.Name) and called.id == INDEPENDENCE_FUNCTION) or (
        isinstance(called, ast.Attribute) and called.attr == INDEPENDENCE_FUNCTION
    )


def _is_spelled_separation(node: ast.AST) -> bool:
    """Whether `node` reads a value spelled `separation`, as a local name or as an attribute of something."""
    return (isinstance(node, ast.Name) and node.id == "separation") or (
        isinstance(node, ast.Attribute) and node.attr == "separation"
    )


def _is_zero_duration(node: ast.AST) -> bool:
    """Whether `node` spells a duration of zero, as the literal or as the constructor of one.

    This is the form a validation that a separation is positive compares it against; it states a sign and no record, so
    it is the one comparison form the census excludes.
    """
    if isinstance(node, ast.Constant) and not isinstance(node.value, bool):
        return node.value == 0
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == "Timedelta":
        return len(node.args) == 1 and _is_zero_duration(node.args[0])
    return False


def _compares_the_separation(node: ast.Compare) -> bool:
    """Whether `node` asks a question about the separation against something no zero duration states."""
    operands = [node.left, *node.comparators]
    named = [operand for operand in operands if _is_spelled_separation(operand)]
    if not named:
        return False
    others = [operand for operand in operands if operand is not named[0]]
    return not others or not all(_is_zero_duration(other) for other in others)


def _findings(directory: Path) -> tuple[str, ...]:
    """One finding per boundary decision a module makes outside the independence rule, and one per silent module.

    A `{path}:{line}` finding names a comparison the separation is the subject of; a `{path}:no independent_events call`
    finding names a selection module that decides events without the one function that decides them. The tree is walked
    once per module, and each node is dispatched on its type before its own predicate is asked, because this census reads
    every module of the package and a check of every node against every predicate costs several times as much.
    """
    findings: list[str] = []
    for module in _modules(directory):
        tree = _tree(module)
        decides = module.name == INDEPENDENCE_MODULE
        calls = False
        lines: list[int] = []
        for node in ast.walk(tree):
            if type(node) is ast.Call:
                calls = calls or _is_independence_call(node)
            elif type(node) is ast.Compare and not decides and _compares_the_separation(node):
                lines.append(node.lineno)
        if module.name.endswith(SELECTION_SUFFIX) and not calls:
            findings.append(f"{module.name}:no {INDEPENDENCE_FUNCTION} call")
        findings.extend(f"{module.name}:{line}" for line in sorted(lines))
    return tuple(findings)


def _copy_of_the_package(directory: Path) -> Path:
    """A copy of this package inside `directory`, without its byte cache, so a module can be changed in the copy."""
    copy = directory / "combined_event_identification"
    shutil.copytree(PACKAGE_DIRECTORY, copy, ignore=shutil.ignore_patterns("__pycache__"))
    return copy


def _appended(module: Path, line: str) -> int:
    """Append `line` to `module` and return the line number it holds."""
    lines = module.read_text(encoding="utf-8").splitlines()
    lines.append(line)
    module.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return len(lines)


def _double_peaked() -> pd.Series:
    """A 100-step hourly surge record whose one 60-hour event holds a 6 ft peak and a 42-hour 4 ft plateau.

    The event's two peaks are an isolated 6.0 ft hour and the plateau's own 4.0 ft, which makes the largest 48-hour mean
    fall at the plateau while the pre-refactor side's growth starts at the single largest reading.
    """
    values: list[float | None] = [0.0] * 100
    for hour in range(2, 62):
        values[hour] = 2.2
    values[12] = 6.0
    for hour in range(30, 62):
        values[hour] = 4.0
    index = pd.date_range("2020-01-01", periods=len(values), freq=HOUR, name="date_time")
    return pd.Series(values, index=index, name="surge_ft")


def _cut_definition() -> VariableDefinition:
    """The surge definition the double-peaked record is read under: a 60-hour event cut to its largest-mean 48 hours."""
    return VariableDefinition(
        variable="surge",
        separation=pd.Timedelta("12h"),
        inactive_level=0.0,
        long_event=LongEventTreatment.CUT,
        long_event_length=pd.Timedelta("48h"),
        missing_step=MissingStepTreatment.INACTIVE,
    )


def _threshold_parameters() -> PeakKernelParameters:
    """The surge parameters both sides are handed: a peak threshold the two peaks of the event reach."""
    return PeakKernelParameters(stop_rule=PeakThreshold(3.5))


def test_the_census_reports_no_finding_over_the_package():
    """The package this test runs against decides every event boundary in `independence.py` and nowhere else."""
    assert _findings(PACKAGE_DIRECTORY) == ()


def test_the_census_reads_every_module_the_package_holds():
    """The zero above is a census over a real population: every module of the package, its two selections included."""
    read = {module.name for module in _modules(PACKAGE_DIRECTORY)}
    assert read == {
        "__init__.py",
        "commensurability.py",
        "configuration.py",
        "criterion.py",
        "event_set.py",
        "independence.py",
        "missing_data.py",
        "pairing.py",
        "predicates.py",
        "rain_selection.py",
        "rules.py",
        "simulated_labels.py",
        "source_documents.py",
        "statistics.py",
        "surge_selection.py",
        "threshold_sweep.py",
    }
    assert read == {path.name for path in PACKAGE_DIRECTORY.glob("*.py")}


def test_the_census_finds_a_call_of_the_independence_function_in_each_selection_module():
    """Each selection module reaches the independence rule, so the rule's own module is the only one that decides events.

    Class: NEW CAPABILITY — killed by a selection module that reads the separation itself and bounds its events without
    calling `independent_events`; a second correct implementation that calls it through the module rather than the name
    passes, because the finding reads a name or an attribute of that spelling.
    """
    selection_modules = sorted(path for path in _modules(PACKAGE_DIRECTORY) if path.name.endswith(SELECTION_SUFFIX))
    assert [module.name for module in selection_modules] == ["rain_selection.py", "surge_selection.py"]
    for module in selection_modules:
        assert any(_is_independence_call(node) for node in ast.walk(_tree(module))), module.name


def test_the_census_names_a_comparison_the_separation_makes_in_a_copy(tmp_path):
    """A module that asks whether a gap reaches the separation is named, with the line it asks it on.

    Class: NEW CAPABILITY — killed by a census that only looks for the function's absence, or that reads a module's text
    rather than its tree and misses a comparison written in a nested branch; a second correct implementation that walks
    every comparison node passes.
    """
    copy = _copy_of_the_package(tmp_path)
    line = _appended(copy / MUTANT_MODULE, MUTANT)
    assert _findings(copy) == (f"{MUTANT_MODULE}:{line}",)


def test_the_census_reads_a_positive_separation_validation_as_no_boundary_decision(tmp_path):
    """A comparison against a zero duration validates the value's sign and asks nothing about the record.

    Class: NEW CAPABILITY — killed by a census that reports every comparison the separation is an operand of, which
    reports this validation as a boundary decision and so reports the package itself as dirty; a second correct
    implementation that excludes a comparison against a zero duration passes.
    """
    copy = _copy_of_the_package(tmp_path)
    _appended(copy / MUTANT_MODULE, VALIDATION)
    assert _findings(copy) == ()


def test_the_census_names_a_selection_module_that_never_calls_the_independence_function(tmp_path):
    """A module named as a selection module that decides events by its own rule is named, so the property cannot lapse.

    Class: NEW CAPABILITY — killed by a census that reads only the comparisons and never asks whether the rule's own
    function is reached; a second correct implementation that keys on the module's suffix passes.
    """
    copy = _copy_of_the_package(tmp_path)
    (copy / "unruled_selection.py").write_text(UNRULED_MODULE, encoding="utf-8")
    assert _findings(copy) == (f"unruled_selection.py:no {INDEPENDENCE_FUNCTION} call",)


def test_the_current_side_keeps_the_largest_mean_window_where_the_legacy_side_grows_one_from_the_peak():
    """On a 60-hour double-peaked event cut to 48 hours the two sides keep different spans of it.

    Class: NEW CAPABILITY — killed by a build whose cut keeps a window anchored on the peak, or whose pre-refactor side
    keeps the configured length instead of the peak-grown window, either of which makes the two spans equal; a second
    correct implementation that reads every legal 48-hour window and keeps the largest mean passes, because the largest
    mean of this record is unique and lies where the assertion places the event.
    """
    series = _double_peaked()
    definition = _cut_definition()
    parameters = _threshold_parameters()

    current = peak_kernel(series, definition, parameters, product="gauge")
    legacy = legacy_peak_selection(series, definition, parameters, product="gauge")

    assert current.event_count == 1
    assert legacy.event_count == 1
    start, end = current.events[0][1], current.events[0][2]
    assert end - start == pd.Timedelta("48h")
    kept = series.loc[start : end - HOUR]
    assert kept.mean() == pytest.approx(float(series.rolling(48).mean().max()))
    assert legacy.events[0][1:] != current.events[0][1:]
    assert legacy.events[0][1] < current.events[0][1]
