"""Every change of time step the observed record makes, declared as an operation over a closed set of methods.

A product reaches the record's time step, or another product's, only through a `DeclaredOperation`: a name (`op_id`), the
product it applies to, the step it reads (`source_step`), the step it produces (`target_step`) and the ordered
`ResamplingStep`s that do it. Each step names one `Method` of the closed set `MEAN`, `FORWARD_FILL`, `AS_FREQUENCY` and
`NEAREST`, the step it produces, and, for a forward fill, how far a reading may be carried. `OPERATIONS` is the table of
the six operations the legacy code applies, `A-1` to `A-6`; every row is built from the declared steps of the legacy
products in `source_inputs.LEGACY_FORMS`, so no step here is inferred from data. `apply(operation, values)` runs an
operation over a series or table that has already been through `source_inputs.to_record_units`.

| Operation | Product | From to | Methods |
|---|---|---|---|
| `A-1` | hourly water level | 1 h to the radar step | mean, bounded forward fill, mean |
| `A-2` | 6-minute water level | 6 min to the radar step | mean, bounded forward fill, mean |
| `A-3` | gridded rainfall | 1 h to the radar step | as-frequency, forward fill within the source step |
| `A-4` | gauge rainfall | 1 h to the radar step | as-frequency, forward fill within the source step |
| `A-5` | 6-minute water level | radar step to 1 h | nearest |
| `A-6` | radar rainfall, per event | radar step to 1 h | mean |

Three steps of these operations have a legacy form that writes a value at a step where the source holds no reading. Each
is one pair of `multidriver_swg.pairs`, its legacy form the `pre_refactor` side and the behaviour a run gets by default
the `current` side, and each operation takes its pair's function as an argument whose default is the `current` side, so
this module imports nothing of `multidriver_swg.dispatch`:

- `observed-record-assembly.water-level-fill`, taken by `A-1` and `A-2` as `fill`. The legacy fill carries a reading
  forward across a gap of any length. The current fill carries a reading forward for at most one source step less one
  carry step (59 one-minute values for an hourly record, 5 for a 6-minute record) and leaves a longer gap missing.
- `observed-record-assembly.gauge-end-pad`, taken by `A-4` as `end_handler`. The legacy form writes a zero reading one
  source step after the last gauge reading so the resample does not stop short. The current form extends the series by the
  rest of the last source step holding the last reading, and writes nothing after that step.
- `observed-record-assembly.nearest-surge`, which is `A-5`, taken by `apply` as `nearest`. The legacy form takes the
  nearest reading at any distance, so it fills every hour across a gap from the gap's edge. The current form takes the
  nearest reading within half the target step and leaves the hour missing otherwise.

A forward fill's `fill_bound` is the longest distance a reading is carried: a reading at time `t` fills the steps up to and
including `t + fill_bound`, and a step further on is left missing. For the forward fill within the source step of `A-3` and
`A-4` the bound is the source step less the target step, which is what the legacy grouping of the filled series by source
step does on a product whose readings fall on the source step's boundaries, as every legacy product's do.

A mean over a table indexed by an event and a time stamp is taken within each event.
"""

from __future__ import annotations

import enum
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from types import MappingProxyType

import pandas as pd

from multidriver_swg.observed_record_assembly.source_inputs import LEGACY_FORMS, LegacyProduct
from multidriver_swg.pairs import pair_side

__all__ = [
    "CARRY_STEP",
    "OPERATIONS",
    "DeclaredOperation",
    "Method",
    "ResamplingStep",
    "apply",
    "bounded_water_level_fill",
    "extend_to_last_source_step",
    "nearest_at_any_distance",
    "nearest_within_half_step",
    "pad_with_one_zero_step",
    "unbounded_water_level_fill",
]

CARRY_STEP = pd.Timedelta(minutes=1)  # the step the legacy water-level fill carries readings across before averaging

_WATER_LEVEL_FILL_OPERATIONS = ("A-1", "A-2")
_GAUGE_OPERATION = "A-4"
_NEAREST_OPERATION = "A-5"


class Method(enum.Enum):
    """The methods by which an operation changes a time step, a closed set."""

    MEAN = "mean"
    FORWARD_FILL = "forward_fill"
    AS_FREQUENCY = "as_frequency"
    NEAREST = "nearest"


@dataclass(frozen=True)
class ResamplingStep:
    """One step of an operation: a method, the step it produces and, for a forward fill, how far it carries a reading.

    `fill_bound` is a `pandas.Timedelta`, or `None` for a fill with no bound, and only a `FORWARD_FILL` step may carry one.
    A bound is counted in `target_step`s, rounded down.
    """

    method: Method
    target_step: pd.Timedelta
    fill_bound: pd.Timedelta | None = None

    def __post_init__(self) -> None:
        """Refuse a method outside `Method`, a step that is not positive and a bound on any step but a forward fill."""
        if not isinstance(self.method, Method):
            raise ValueError(f"method {self.method!r} is not one of {[m.name for m in Method]}")
        _require_positive_step(self.target_step, "the step of a resampling step")
        if self.fill_bound is not None:
            if self.method is not Method.FORWARD_FILL:
                raise ValueError(f"only a forward fill carries a bound, not {self.method.name}")
            if not isinstance(self.fill_bound, pd.Timedelta) or self.fill_bound < pd.Timedelta(0):
                raise ValueError(f"the fill bound {self.fill_bound!r} is not a non-negative pandas.Timedelta")


@dataclass(frozen=True)
class DeclaredOperation:
    """A change of time step, declared: its name, product, the steps it reads and produces, and the steps that do it.

    The last step of `steps` produces `target_step`, so a declaration cannot name a step the operation does not reach.
    """

    op_id: str
    product: LegacyProduct
    source_step: pd.Timedelta
    target_step: pd.Timedelta
    steps: tuple[ResamplingStep, ...]

    def __post_init__(self) -> None:
        """Refuse a missing name or product, a step that is not positive, no steps and a last step that is not the target."""
        if not self.op_id:
            raise ValueError("an operation is named")
        if not isinstance(self.product, LegacyProduct):
            raise ValueError(f"product {self.product!r} is not one of {[p.name for p in LegacyProduct]}")
        _require_positive_step(self.source_step, "the source step of an operation")
        _require_positive_step(self.target_step, "the target step of an operation")
        object.__setattr__(self, "steps", tuple(self.steps))
        if not self.steps or not all(isinstance(step, ResamplingStep) for step in self.steps):
            raise ValueError(f"operation {self.op_id} holds at least one ResamplingStep and nothing else")
        if self.steps[-1].target_step != self.target_step:
            raise ValueError(
                f"operation {self.op_id} ends at {self.steps[-1].target_step} but declares the target {self.target_step}"
            )


def _require_positive_step(step: object, what: str) -> None:
    """Refuse `step` unless it is a positive `pandas.Timedelta`."""
    if not isinstance(step, pd.Timedelta) or step <= pd.Timedelta(0):
        raise ValueError(f"{what} is {step!r}, not a positive pandas.Timedelta")


def water_level_fill_steps(source_step: pd.Timedelta, target_step: pd.Timedelta) -> tuple[ResamplingStep, ...]:
    """The steps of a water-level operation on the current side: the mean over `CARRY_STEP`, the bounded fill, the mean.

    A reading is carried forward for the source step less one carry step, so it covers its own source step and no further.
    """
    return (
        ResamplingStep(Method.MEAN, CARRY_STEP),
        ResamplingStep(Method.FORWARD_FILL, CARRY_STEP, source_step - CARRY_STEP),
        ResamplingStep(Method.MEAN, target_step),
    )


def _fill_within_source_step_steps(source_step: pd.Timedelta, target_step: pd.Timedelta) -> tuple[ResamplingStep, ...]:
    """The steps of a rainfall operation: put the series on the target steps, then carry each reading across its source step."""
    return (
        ResamplingStep(Method.AS_FREQUENCY, target_step),
        ResamplingStep(Method.FORWARD_FILL, target_step, source_step - target_step),
    )


def _build_operations() -> Mapping[str, DeclaredOperation]:
    """The six operations, each built from the declared steps of its product in `LEGACY_FORMS`."""
    radar = LEGACY_FORMS[LegacyProduct.RADAR_RAINFALL].step
    gridded = LEGACY_FORMS[LegacyProduct.GRIDDED_RAINFALL].step
    gauge = LEGACY_FORMS[LegacyProduct.GAUGE_RAINFALL].step
    water_level_6min = LEGACY_FORMS[LegacyProduct.WATER_LEVEL_6MIN].step
    water_level_hourly = LEGACY_FORMS[LegacyProduct.WATER_LEVEL_HOURLY].step
    operations = (
        DeclaredOperation(
            "A-1",
            LegacyProduct.WATER_LEVEL_HOURLY,
            water_level_hourly,
            radar,
            water_level_fill_steps(water_level_hourly, radar),
        ),
        DeclaredOperation(
            "A-2",
            LegacyProduct.WATER_LEVEL_6MIN,
            water_level_6min,
            radar,
            water_level_fill_steps(water_level_6min, radar),
        ),
        DeclaredOperation(
            "A-3", LegacyProduct.GRIDDED_RAINFALL, gridded, radar, _fill_within_source_step_steps(gridded, radar)
        ),
        DeclaredOperation(
            "A-4", LegacyProduct.GAUGE_RAINFALL, gauge, radar, _fill_within_source_step_steps(gauge, radar)
        ),
        DeclaredOperation(
            "A-5",
            LegacyProduct.WATER_LEVEL_6MIN,
            radar,
            water_level_hourly,
            (ResamplingStep(Method.NEAREST, water_level_hourly),),
        ),
        DeclaredOperation("A-6", LegacyProduct.RADAR_RAINFALL, radar, gridded, (ResamplingStep(Method.MEAN, gridded),)),
    )
    return MappingProxyType({operation.op_id: operation for operation in operations})


OPERATIONS: Mapping[str, DeclaredOperation] = _build_operations()


def _mean(values: pd.Series | pd.DataFrame, target_step: pd.Timedelta) -> pd.Series | pd.DataFrame:
    """The mean of `values` in each `target_step`, within each event when the index holds an event and a time stamp."""
    if not isinstance(values.index, pd.MultiIndex):
        return values.resample(target_step).mean()
    time_levels = [
        name
        for name, level in zip(values.index.names, values.index.levels, strict=True)
        if isinstance(level, pd.DatetimeIndex)
    ]
    if len(time_levels) != 1:
        raise ValueError(f"a table indexed by several levels holds exactly one time level, not {time_levels}")
    event_levels = [name for name in values.index.names if name != time_levels[0]]
    return values.groupby(level=event_levels).resample(target_step, level=time_levels[0]).mean()


def _run_step(step: ResamplingStep, values: pd.Series | pd.DataFrame) -> pd.Series | pd.DataFrame:
    """One resampling step over `values`; a `NEAREST` step is an operation of its own and is not run here."""
    if step.method is Method.MEAN:
        return _mean(values, step.target_step)
    if step.method is Method.AS_FREQUENCY:
        return values.resample(step.target_step).asfreq()
    if step.method is Method.FORWARD_FILL:
        if step.fill_bound is None:
            return values.ffill()
        carried_steps = int(step.fill_bound // step.target_step)
        # A bound under one target step carries no reading to the next step; `ffill(limit=0)` raises instead of doing that.
        return values.ffill(limit=carried_steps) if carried_steps else values.copy()
    raise ValueError(f"a {step.method.name} step is a pair of its own and is not run among other steps")


def _run_steps(steps: Sequence[ResamplingStep], values: pd.Series | pd.DataFrame) -> pd.Series | pd.DataFrame:
    """`values` after each step of `steps` in order."""
    for step in steps:
        values = _run_step(step, values)
    return values


@pair_side(pair="observed-record-assembly.water-level-fill", side="current")
def bounded_water_level_fill(
    values: pd.DataFrame, source_step: pd.Timedelta, target_step: pd.Timedelta
) -> pd.DataFrame:
    """`values` at `target_step`, with each reading carried over at most one source step and a longer gap left missing.

    The readings are averaged into `CARRY_STEP`s, each is carried forward for the source step less one carry step, and the
    result is averaged into `target_step`s, so a target step none of whose carry steps holds a value is missing.
    """
    return _run_steps(water_level_fill_steps(source_step, target_step), values)


@pair_side(pair="observed-record-assembly.water-level-fill", side="pre_refactor")
def unbounded_water_level_fill(
    values: pd.DataFrame, source_step: pd.Timedelta, target_step: pd.Timedelta
) -> pd.DataFrame:
    """`values` at `target_step` as the legacy code makes it: a reading is carried forward across a gap of any length.

    `source_step` is not read; it is in the signature so both sides take the same arguments.
    """
    one_minute = values.resample("1min").mean().ffill()
    return one_minute.resample(target_step).mean()


@pair_side(pair="observed-record-assembly.gauge-end-pad", side="current")
def extend_to_last_source_step(values: pd.Series, source_step: pd.Timedelta, target_step: pd.Timedelta) -> pd.Series:
    """`values` with the rest of the last source step added, each target step holding the last reading; ready to resample.

    Nothing is written after the last source step. A series that is empty, or whose source step holds no further target step,
    is returned as it is.
    """
    extra_steps = int(source_step // target_step) - 1
    if values.empty or extra_steps < 1:
        return values.copy()
    last = values.index.max()
    stamps = pd.DatetimeIndex([last + target_step * k for k in range(1, extra_steps + 1)], name=values.index.name)
    return pd.concat([values, pd.Series(values.loc[last], index=stamps, name=values.name)])


@pair_side(pair="observed-record-assembly.gauge-end-pad", side="pre_refactor")
def pad_with_one_zero_step(values: pd.Series, source_step: pd.Timedelta, target_step: pd.Timedelta) -> pd.Series:
    """`values` with a reading of zero added one source step after the last, as the legacy code does; ready to resample.

    `target_step` is not read; it is in the signature so both sides take the same arguments.
    """
    padded = values.copy()
    padded[values.index.max() + source_step] = 0.0
    return padded


@pair_side(pair="observed-record-assembly.nearest-surge", side="current")
def nearest_within_half_step(values: pd.Series, target_step: pd.Timedelta) -> pd.Series:
    """`values` at the steps of `target_step`, each the reading nearest in time within half a step, otherwise missing.

    The steps are those a resample to `target_step` produces. A step whose nearest row holds a missing value is missing.
    """
    steps = values.resample(target_step).asfreq().index
    return values.reindex(steps, method="nearest", tolerance=target_step / 2)


@pair_side(pair="observed-record-assembly.nearest-surge", side="pre_refactor")
def nearest_at_any_distance(values: pd.Series, target_step: pd.Timedelta) -> pd.Series:
    """`values` at the steps of `target_step`, each the reading nearest in time at any distance, as the legacy code does."""
    return values.resample(target_step).nearest()


def apply(
    operation: DeclaredOperation,
    values: pd.Series | pd.DataFrame,
    *,
    fill: Callable[[pd.DataFrame, pd.Timedelta, pd.Timedelta], pd.DataFrame] = bounded_water_level_fill,
    end_handler: Callable[[pd.Series, pd.Timedelta, pd.Timedelta], pd.Series] = extend_to_last_source_step,
    nearest: Callable[[pd.Series, pd.Timedelta], pd.Series] = nearest_within_half_step,
    years_to_exclude: Sequence[int] = (),
) -> pd.Series | pd.DataFrame:
    """Run `operation` over `values`, which are in the record's units and zone (`source_inputs.to_record_units`).

    `fill` is taken by `A-1` and `A-2` and replaces their whole mean, fill and mean; `end_handler` is taken by `A-4`, which
    runs it first and drops every year of `years_to_exclude` from the result; `nearest` is `A-5`. An argument the operation
    does not take is not read. Each defaults to the `current` side of its pair, so the legacy behaviour is reached only by
    passing the `pre_refactor` function. Any other operation runs its own `steps` in order.
    """
    if operation.op_id in _WATER_LEVEL_FILL_OPERATIONS:
        return fill(values, operation.source_step, operation.target_step)
    if operation.op_id == _NEAREST_OPERATION:
        return nearest(values, operation.target_step)
    if operation.op_id == _GAUGE_OPERATION:
        extended = end_handler(values, operation.source_step, operation.target_step)
        aligned = _run_steps(operation.steps, extended)
        return aligned[~aligned.index.year.isin(list(years_to_exclude))]
    return _run_steps(operation.steps, values)
