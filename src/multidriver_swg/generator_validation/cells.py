"""The comparison cells of one validation run, their per-cell generators and the rows they contribute.

A cell is one comparison of the record: one event class with one modelled statistic, one event class with a pair of
statistics, one event class's yearly counts, or one series statistic (the last contributed by the series
contributor). The cell list is built from the modelled-statistic artifact and the published event classes, in a
fixed order, and its cell identifiers and generator object keys are deterministic so two runs on the same inputs and
seed produce the same rows and the same bytes.

Each cell constructs two generators under the run's seed keyring, keyed apart: `cell:{cell id}:inputs` draws the
cell's replicate samples and resamples, and `cell:{cell id}:test` is the test generator passed to
`two_sample_tests` for a randomized battery route. A caller may not pass the input generator as the test generator;
`CellGenerators` refuses it. The tests are the current shared tests of this package, selected by the caller's
`ValidationRoutes` record; a cell's test rows carry the battery's method identity and evidence, while a descriptive
reuse qualification strips p-values, levels and decisions from the record and keeps the statistic, the sample sizes
and, for the tau test, the percentile. The simulation labels are read from the published label input and never
assigned here. An event the labels mark `none` belongs to no class's sample: `build_cells` builds a cell only for a
class the modelled-statistic artifact holds, and `simulated_frame` returns an empty frame for any other class.
"""

from __future__ import annotations

import copy
import itertools
import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any

import numpy as np
import pandas as pd

from multidriver_swg.generator_validation.inputs import ValidationInputs
from multidriver_swg.generator_validation.qualification import (
    PAIR_DISTRIBUTION,
    STATISTIC_DISTRIBUTION,
    YEARLY_COUNTS,
)
from multidriver_swg.generator_validation.replication import (
    DESCRIPTIVE,
    ReplicateDesign,
    ReplicateOutcome,
    outcome_from_tau_result,
    summarize_replicates,
)
from multidriver_swg.generator_validation.routes import ValidationRoutes, resolve_routes
from multidriver_swg.generator_validation.shared_tests import (
    bootstrap_draw,
    pairwise_tau_test,
    two_sample_tests,
)

ALPHA = 0.05
TAU_SAMPLES = 199
CELL_REPLICATES = 2
TEST_GENERATOR_ERROR = (
    "the test generator is the cell's input generator: a randomized battery route draws from the test generator "
    "keyed `cell:{cell id}:test`, distinct from the input generator keyed `cell:{cell id}:inputs`"
)

DECISION_RULE = (
    "No run verdict: each cell publishes its evidence for a reader's judgement at the selected level; no field of "
    "the record reads as a pass or a fail of the run."
)

_BATTERY_REPLICATE_DESIGN = ReplicateDesign(
    description=(
        "one replicate draws a sample of the observed length with replacement from the pooled simulated sample "
        "using the cell's input generator and runs the selected two-sample battery with the cell's test generator"
    ),
    conditional_independence=False,
    one_rejection_probability=False,
)
_TAU_REPLICATE_DESIGN = ReplicateDesign(
    description=(
        "one replicate draws a simulated pair table of the observed length with replacement from the pooled "
        "simulated events using the cell's input generator and tests the observed pair against it"
    ),
    conditional_independence=False,
    one_rejection_probability=False,
)
_REPLICATE_TARGET = "conditional rejection rate given the observed record"
_REPLICATE_PRECISION = (
    "no interval: the replicate design states neither conditional independence nor one rejection probability"
)


class CellError(ValueError):
    """A cell, its generator or its row this module refuses."""


class CellGeneratorError(ValueError):
    """A cell's two generators are missing, malformed or the same stream."""


@dataclass(frozen=True)
class Cell:
    """One comparison cell: its identifier, kind, event class and statistic or statistic pair."""

    cell_id: str
    comparison_kind: str
    event_class: str
    statistic: str
    paired_statistic: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.cell_id, str) or not self.cell_id.strip():
            raise CellError(f"cell_id is {self.cell_id!r}: non-empty text")
        if self.comparison_kind not in (STATISTIC_DISTRIBUTION, PAIR_DISTRIBUTION, YEARLY_COUNTS):
            raise CellError(
                f"cell {self.cell_id!r} has comparison kind {self.comparison_kind!r}: one of "
                f"{STATISTIC_DISTRIBUTION!r}, {PAIR_DISTRIBUTION!r}, {YEARLY_COUNTS!r}"
            )
        if not isinstance(self.event_class, str) or not self.event_class.strip():
            raise CellError(f"cell {self.cell_id!r} has event_class {self.event_class!r}: non-empty text")
        if not isinstance(self.statistic, str) or not self.statistic.strip():
            raise CellError(f"cell {self.cell_id!r} has statistic {self.statistic!r}: non-empty text")
        if self.comparison_kind == PAIR_DISTRIBUTION:
            if not isinstance(self.paired_statistic, str) or not self.paired_statistic.strip():
                raise CellError(f"pair cell {self.cell_id!r} states no paired_statistic")
        elif self.paired_statistic is not None:
            raise CellError(f"cell {self.cell_id!r} is not a pair cell and states paired_statistic")
        if self.comparison_kind == STATISTIC_DISTRIBUTION and self.statistic == YEARLY_COUNTS:
            raise CellError(f"statistic cell {self.cell_id!r} names the reserved statistic {YEARLY_COUNTS!r}")


@dataclass(frozen=True)
class CellGenerators:
    """The two generators one cell constructs under the run's seed: its input stream and its test stream."""

    inputs: np.random.Generator
    test: np.random.Generator

    def __post_init__(self) -> None:
        if not isinstance(self.inputs, np.random.Generator):
            raise CellGeneratorError(f"a cell's input generator is {self.inputs!r}: a numpy.random.Generator")
        if not isinstance(self.test, np.random.Generator):
            raise CellGeneratorError(f"a cell's test generator is {self.test!r}: a numpy.random.Generator")
        if self.test is self.inputs:
            raise CellGeneratorError(TEST_GENERATOR_ERROR)


def _cell_id(value: Cell | str) -> str:
    cell_id = value.cell_id if isinstance(value, Cell) else value
    if not isinstance(cell_id, str) or not cell_id.strip():
        raise CellGeneratorError(f"cell id is {cell_id!r}: non-empty text")
    return cell_id


def cell_generators(keyring: object, cell: Cell | str) -> CellGenerators:
    """Construct `cell`'s two generators under `keyring`, keyed `cell:{id}:inputs` and `cell:{id}:test`."""
    object_generator = getattr(keyring, "object_generator", None)
    if not callable(object_generator):
        raise CellGeneratorError(
            f"keyring {keyring!r} has no object_generator(identifier): the run's SeedKeyring constructs cell streams"
        )
    identifier = _cell_id(cell)
    try:
        inputs = object_generator(f"cell:{identifier}:inputs")
        test = object_generator(f"cell:{identifier}:test")
    except Exception as error:  # noqa: BLE001 -- relay the keyring's refusal with the cell named
        raise CellGeneratorError(f"cell {identifier!r}: the keyring refused its generator: {error}") from error
    return CellGenerators(inputs, test)


def build_cell_generators(keyring: object, cells: Sequence[Cell]) -> Mapping[str, CellGenerators]:
    """Construct every cell's two generators once, in cell order, and return them by cell identifier."""
    built: dict[str, CellGenerators] = {}
    for cell in cells:
        if cell.cell_id in built:
            raise CellGeneratorError(f"the cell identifier {cell.cell_id!r} appears more than once")
        built[cell.cell_id] = cell_generators(keyring, cell)
    return MappingProxyType(built)


def build_cells(inputs: ValidationInputs) -> tuple[Cell, ...]:
    """Return the deterministic comparison cells the modelled-statistic artifact and published classes determine."""
    cells: list[Cell] = []
    for event_class, statistics in inputs.modelled_statistics.items():
        for statistic in statistics:
            cells.append(
                Cell(
                    f"{STATISTIC_DISTRIBUTION}:{event_class}:{statistic}",
                    STATISTIC_DISTRIBUTION,
                    event_class,
                    statistic,
                )
            )
        for first, second in itertools.combinations(statistics, 2):
            cells.append(
                Cell(
                    f"{PAIR_DISTRIBUTION}:{event_class}:{first}_vs_{second}",
                    PAIR_DISTRIBUTION,
                    event_class,
                    first,
                    second,
                )
            )
        cells.append(Cell(f"{YEARLY_COUNTS}:{event_class}", YEARLY_COUNTS, event_class, YEARLY_COUNTS))
    return tuple(cells)


def _statistic_columns(inputs: ValidationInputs, event_class: str) -> tuple[str, ...]:
    return tuple(inputs.modelled_statistics.get(event_class, ()))


def observed_frame(inputs: ValidationInputs, event_class: str) -> pd.DataFrame:
    """The observed events of `event_class` as one row per event over the class's modelled statistics."""
    columns = _statistic_columns(inputs, event_class)
    rows = [
        [event.statistics.get(statistic) for statistic in columns]
        for event in inputs.observed_events
        if event.event_class == event_class
    ]
    frame = pd.DataFrame(rows, columns=list(columns), dtype=float)
    return frame


def simulated_frame(inputs: ValidationInputs, event_class: str) -> pd.DataFrame:
    """The simulated events labelled `event_class`, over the class's modelled statistics.

    A class the modelled-statistic artifact does not hold has no simulated sample, so an event the labels mark `none`
    never reaches a frame and enters no type's sample.
    """
    columns = _statistic_columns(inputs, event_class)
    if event_class not in inputs.modelled_statistics:
        return pd.DataFrame(columns=list(columns), dtype=float)
    rows = [
        [event.statistics.get(statistic) for statistic in columns]
        for event in inputs.simulated_events
        if event.event_class == event_class
    ]
    frame = pd.DataFrame(rows, columns=list(columns), dtype=float)
    return frame


def _finite_values(series: pd.Series) -> np.ndarray:
    values = pd.to_numeric(series, errors="coerce").to_numpy(dtype=float)
    return values[np.isfinite(values)]


def _observed_values(inputs: ValidationInputs, event_class: str, statistic: str) -> np.ndarray:
    frame = observed_frame(inputs, event_class)
    if statistic not in frame.columns:
        return np.empty(0, dtype=float)
    return _finite_values(frame[statistic])


def _simulated_values(inputs: ValidationInputs, event_class: str, statistic: str) -> np.ndarray:
    frame = simulated_frame(inputs, event_class)
    if statistic not in frame.columns:
        return np.empty(0, dtype=float)
    return _finite_values(frame[statistic])


def _counts_values(inputs: ValidationInputs, event_class: str, simulated: bool) -> np.ndarray:
    record = inputs.simulated_occurrence if simulated else inputs.observed_occurrence
    return np.asarray(record.values(event_class), dtype=float)


def _bootstrap(values: np.ndarray, size: int, generator: np.random.Generator) -> np.ndarray:
    if size <= 0 or values.size == 0:
        return np.empty(0, dtype=float)
    indices = generator.integers(0, values.size, size=size)
    return values[indices]


def _route_test_spec(routes: ValidationRoutes, name: str) -> tuple[str, bool, Any]:
    battery = routes.two_sample_battery
    tests = battery.interface
    if not isinstance(tests, tuple):
        raise CellError(
            f"route {battery.name!r} of decision {battery.decision!r} carries interface {tests!r}: an ordered tuple"
        )
    for spec in tests:
        if spec[0] == name:
            return spec
    raise CellError(f"the selected battery route {battery.name!r} holds no test named {name!r}")


def _battery_statistic(
    routes: ValidationRoutes,
    name: str,
    first: np.ndarray,
    second: np.ndarray,
    generator: np.random.Generator,
) -> float | None:
    """Call the selected test's own callable once on the same samples to read its statistic value."""
    _test_name, randomized, test = _route_test_spec(routes, name)
    passed: np.random.Generator | None = copy.deepcopy(generator) if randomized else None
    try:
        statistic, _p_value, _bound = test(first, second, passed, routes.two_sample_battery.settings)
    except (ValueError, IndexError, ZeroDivisionError, FloatingPointError):
        return None
    if statistic is None:
        return None
    value = float(statistic)
    return value if math.isfinite(value) else None


def _reuse_qualification(
    routes: ValidationRoutes,
    cell: Cell,
    inputs: ValidationInputs,
    generator: np.random.Generator,
) -> tuple[str, bool]:
    """Return the reuse qualification name and whether the cell is descriptive."""
    qualify = routes.reuse_qualification.interface
    if not callable(qualify):
        raise CellError(
            f"reuse-qualification route {routes.reuse_qualification.name!r} carries a non-callable interface"
        )
    reference = qualify(cell.comparison_kind, cell, inputs, generator)
    name = routes.reuse_qualification.name
    descriptive = name == DESCRIPTIVE or reference is None
    return name, descriptive


def _replication_summary(
    outcomes: Sequence[ReplicateOutcome],
    *,
    reuse_qualification: str,
    design: ReplicateDesign = _BATTERY_REPLICATE_DESIGN,
) -> dict[str, object]:
    return summarize_replicates(
        outcomes,
        replicate_design=design,
        reuse_qualification=reuse_qualification,
        target=_REPLICATE_TARGET,
        precision=_REPLICATE_PRECISION,
    )


def _battery_cell_rows(
    cell: Cell,
    inputs: ValidationInputs,
    routes: ValidationRoutes,
    generators: CellGenerators,
    alpha: float,
) -> list[dict[str, object]]:
    if cell.comparison_kind == STATISTIC_DISTRIBUTION:
        observed = _observed_values(inputs, cell.event_class, cell.statistic)
        simulated = _simulated_values(inputs, cell.event_class, cell.statistic)
        statistic_label = cell.statistic
        null = (
            f"the observed and simulated values of {cell.statistic!r} in event class {cell.event_class!r} share "
            "one distribution"
        )
    else:
        observed = _counts_values(inputs, cell.event_class, simulated=False)
        simulated = _counts_values(inputs, cell.event_class, simulated=True)
        statistic_label = YEARLY_COUNTS
        null = f"the observed and simulated yearly counts of event class {cell.event_class!r} share one distribution"
    qualification, descriptive = _reuse_qualification(routes, cell, inputs, generators.inputs)
    statistic_generator = copy.deepcopy(generators.test)
    primary = two_sample_tests(observed, simulated, alpha, routes=routes, generator=generators.test)
    replicates: list[pd.DataFrame] = []
    for _ in range(CELL_REPLICATES):
        sample = _bootstrap(simulated, int(observed.size), generators.inputs)
        replicates.append(two_sample_tests(observed, sample, alpha, routes=routes, generator=generators.test))
    by_test: list[dict[str, pd.Series]] = []
    for frame in replicates:
        by_test.append({str(row["Test"]): row for _, row in frame.iterrows()})
    rows: list[dict[str, object]] = []
    for _, battery_row in primary.iterrows():
        test_name = str(battery_row["Test"])
        status = str(battery_row["status"])
        statistic_value = (
            _battery_statistic(routes, test_name, observed, simulated, statistic_generator)
            if status == "tested"
            else None
        )
        if status == "tested" and statistic_value is None:
            raise CellError(f"cell {cell.cell_id!r} test {test_name!r} is tested but its statistic value is undefined")
        outcomes: list[ReplicateOutcome] = []
        for lookup in by_test:
            replicate_row = lookup.get(test_name)
            if replicate_row is None:
                raise CellError(f"replicate battery lacks test {test_name!r}")
            replicate_status = str(replicate_row["status"])
            rejected = None
            if replicate_status == "tested":
                rejected = str(replicate_row["Conclusion"]) == "reject"
            outcomes.append(ReplicateOutcome(status=replicate_status, rejected=rejected))
        summary = _replication_summary(
            outcomes,
            reuse_qualification=DESCRIPTIVE if descriptive else qualification,
        )
        row: dict[str, object] = {
            "row_kind": "test",
            "comparison_kind": cell.comparison_kind,
            "event_class": cell.event_class,
            "statistic": statistic_label,
            "cell_id": cell.cell_id,
            "method_identity": {
                "side": str(battery_row["method"]),
                "divergences": [str(entry) for entry in battery_row["divergences"]],
            },
            "test": test_name,
            "null_hypothesis": null,
            "decision_rule": DECISION_RULE,
            "reuse_qualification": qualification,
            "status": status,
            "statistic_value": None if statistic_value is None else float(statistic_value),
            "sample_sizes": {
                "n_1": int(battery_row["n_1"]),
                "n_2": int(battery_row["n_2"]),
            },
            "replicate_count": int(summary["attempted"]),
            "replication_summary": summary,
        }
        if status == "not tested":
            row["reason"] = str(battery_row["reason"] or "not tested")
        elif not descriptive:
            p_value = float(battery_row["p-value"])
            if math.isfinite(p_value):
                row["p_value"] = p_value
            bound = battery_row["p_value_bound"]
            if bound is not None and isinstance(bound, tuple | list) and len(bound) == 2:
                row["p_value_bound"] = [float(bound[0]), float(bound[1])]
            row["level"] = float(alpha)
            row["decision"] = str(battery_row["Conclusion"])
        rows.append(row)
    return rows


def _tau_cell_row(
    cell: Cell,
    inputs: ValidationInputs,
    routes: ValidationRoutes,
    generators: CellGenerators,
    alpha: float,
) -> dict[str, object]:
    observed = observed_frame(inputs, cell.event_class)[[cell.statistic, cell.paired_statistic]]
    simulated = simulated_frame(inputs, cell.event_class)[[cell.statistic, cell.paired_statistic]]
    qualification, descriptive = _reuse_qualification(routes, cell, inputs, generators.inputs)
    results = pairwise_tau_test(
        observed,
        bootstrap_draw(simulated),
        TAU_SAMPLES,
        alpha,
        generators.inputs,
        routes=routes,
    )
    if len(results) != 1:
        raise CellError(f"pair cell {cell.cell_id!r} produced {len(results)} tau results, not one")
    result = results[0]
    outcomes: list[ReplicateOutcome] = []
    for _ in range(CELL_REPLICATES):
        if len(simulated) == 0 or len(observed) == 0:
            replicate_pairs = simulated.iloc[0:0]
        else:
            indices = generators.inputs.integers(0, len(simulated), size=len(observed))
            replicate_pairs = simulated.iloc[indices].reset_index(drop=True)
        replicate_result = pairwise_tau_test(
            observed,
            bootstrap_draw(replicate_pairs),
            TAU_SAMPLES,
            alpha,
            generators.inputs,
            routes=routes,
        )[0]
        outcomes.append(outcome_from_tau_result(replicate_result))
    summary = _replication_summary(
        outcomes,
        reuse_qualification=DESCRIPTIVE if descriptive else qualification,
        design=_TAU_REPLICATE_DESIGN,
    )
    status = str(result.status)
    statistic_value: float | None
    if status == "tested" and math.isfinite(float(result.observed_tau)):
        statistic_value = float(result.observed_tau)
    else:
        statistic_value = None
    sample_sizes: dict[str, int] = {"observed_size": int(result.observed_size)}
    if result.reference_size is not None:
        sample_sizes["reference_size"] = int(result.reference_size)
    row: dict[str, object] = {
        "row_kind": "test",
        "comparison_kind": PAIR_DISTRIBUTION,
        "event_class": cell.event_class,
        "statistic": cell.statistic,
        "paired_statistic": cell.paired_statistic,
        "cell_id": cell.cell_id,
        "method_identity": {
            "side": str(result.method),
            "divergences": [str(entry) for entry in result.divergences],
        },
        "test": "pairwise_tau_test",
        "null_hypothesis": (
            f"the observed rank correlation of {cell.statistic!r} and {cell.paired_statistic!r} in event class "
            f"{cell.event_class!r} is exchangeable with the drawn reference under the null"
        ),
        "decision_rule": DECISION_RULE,
        "reuse_qualification": qualification,
        "status": status,
        "statistic_value": statistic_value,
        "calibration": str(result.calibration),
        "sample_sizes": sample_sizes,
        "replicate_count": int(result.replicate_count),
        "replication_summary": summary,
    }
    if status == "not tested":
        row["reason"] = str(result.reason or "not tested")
    if result.percentile is not None and math.isfinite(float(result.percentile)):
        row["percentile"] = float(result.percentile)
    if status == "tested" and not descriptive:
        if result.p_value is not None and math.isfinite(float(result.p_value)):
            row["p_value"] = float(result.p_value)
        if result.level is not None:
            row["level"] = float(result.level)
        if result.result is not None:
            row["decision"] = str(result.result)
    return row


def rows_for_cells(
    inputs: ValidationInputs,
    routes: ValidationRoutes,
    generators: Mapping[str, CellGenerators],
    *,
    alpha: float = ALPHA,
) -> list[dict[str, object]]:
    """Build the test rows of every comparison cell, in deterministic cell order."""
    if not isinstance(routes, ValidationRoutes):
        raise CellError(f"routes {routes!r} is a {type(routes).__name__}: it is a ValidationRoutes record")
    if not 0.0 <= alpha <= 1.0:
        raise CellError(f"alpha is {alpha!r}: a significance level lies between 0 and 1")
    rows: list[dict[str, object]] = []
    for cell in build_cells(inputs):
        try:
            cell_generator = generators[cell.cell_id]
        except KeyError as error:
            raise CellError(f"no generators were built for cell {cell.cell_id!r}") from error
        if not isinstance(cell_generator, CellGenerators):
            raise CellGeneratorError(
                f"cell {cell.cell_id!r} carries generators {cell_generator!r}: a CellGenerators value"
            )
        if cell.comparison_kind == PAIR_DISTRIBUTION:
            rows.append(_tau_cell_row(cell, inputs, routes, cell_generator, alpha))
        else:
            rows.extend(_battery_cell_rows(cell, inputs, routes, cell_generator, alpha))
    return rows


class ComparisonCellsContributor:
    """The fixed-order contributor of the comparison cells' test rows; it contributes no report items."""

    def contribute(
        self, inputs: object, generators: Mapping[str, CellGenerators]
    ) -> tuple[list[dict[str, object]], tuple[object, ...]]:
        loaded = getattr(inputs, "inputs", inputs)
        routes = getattr(inputs, "routes", None)
        alpha = getattr(inputs, "alpha", ALPHA)
        if not isinstance(loaded, ValidationInputs):
            raise CellError(f"contributor inputs {loaded!r} is {type(loaded).__name__}: it is a ValidationInputs")
        if routes is None:
            routes = resolve_routes()
        if not isinstance(routes, ValidationRoutes):
            raise CellError(f"routes {routes!r} is a {type(routes).__name__}: it is a ValidationRoutes record")
        return rows_for_cells(loaded, routes, generators, alpha=float(alpha)), ()


COMPARISON_CELLS_CONTRIBUTOR = ComparisonCellsContributor()


__all__ = [
    "ALPHA",
    "CELL_REPLICATES",
    "COMPARISON_CELLS_CONTRIBUTOR",
    "DECISION_RULE",
    "TAU_SAMPLES",
    "TEST_GENERATOR_ERROR",
    "Cell",
    "CellError",
    "CellGeneratorError",
    "CellGenerators",
    "ComparisonCellsContributor",
    "build_cell_generators",
    "build_cells",
    "cell_generators",
    "observed_frame",
    "rows_for_cells",
    "simulated_frame",
]
