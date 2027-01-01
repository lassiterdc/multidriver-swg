"""The validation rule's body: one run over the published inputs, composing the record through its one writer.

`run_validation(inputs, outputs, routes, keyring)` is the rule's body, held as library code under the integration
hold: no run-graph row names it yet. It resolves the run's `ValidationRoutes` record, reads the published inputs
through `inputs.read_inputs`, builds the comparison cells and their two per-cell generators from the run's
seed keyring, calls the fixed-order contributor list through `record.compose_contributions`, and writes
`validation_results.json` through the one writer. Every contributor returns `(rows, report items)`; the list is
ordered so the record's row order cannot depend on a set or mapping iteration: the comparison cells contribute the
test rows, the comparison figures contribute report items and no rows, and the series contributor contributes both
the series statistic rows and the series chart report items. The rule body hands every report item to the caller's
`save` as `save(figure, name)` after the writer accepts the record; a contributor that declares report items when
the caller supplied no save is refused rather than silently dropped, and two report items carrying one name are
refused before any figure reaches `save`, so a later collision fails the run instead of overwriting a figure.

The body returns the `SeedOrigin` the seed keyring holds after the cells constructed their streams, matching the
rule-body convention that a drawing body returns its origin to the runner rather than persisting it itself.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path

from multidriver_swg.generator_validation.cells import (
    ALPHA,
    COMPARISON_CELLS_CONTRIBUTOR,
    CellGeneratorError,
    build_cell_generators,
    build_cells,
)
from multidriver_swg.generator_validation.comparison_figures import COMPARISON_FIGURES_CONTRIBUTOR
from multidriver_swg.generator_validation.inputs import ValidationInputs, read_inputs
from multidriver_swg.generator_validation.record import (
    RECORD_FILENAME,
    RecordContributor,
    compose_contributions,
    write_validation_results,
)
from multidriver_swg.generator_validation.routes import ValidationRoutes, resolve_routes
from multidriver_swg.generator_validation.series_figures import SERIES_CONTRIBUTOR
from multidriver_swg.run_configuration.seed_propagation import SeedKeyring, SeedOrigin

#: The fixed-order contributor list. The comparison cells contribute the test rows, the comparison figures
#: contribute report items and no rows, and the series contributor contributes both the series statistic rows and
#: the series chart report items.
CONTRIBUTORS: tuple[RecordContributor, ...] = (
    COMPARISON_CELLS_CONTRIBUTOR,
    COMPARISON_FIGURES_CONTRIBUTOR,
    SERIES_CONTRIBUTOR,
)


class ValidationRuleError(ValueError):
    """A validation run, its routes, its keyring or its outputs this module refuses."""


@dataclass(frozen=True)
class ValidationJob:
    """The value a contributor receives as its `inputs`: the loaded artifacts, routes and significance level."""

    inputs: ValidationInputs
    routes: ValidationRoutes
    alpha: float = ALPHA
    legacy_tau: Callable[..., tuple] | None = None
    legacy_battery: Callable[..., object] | None = None


def _output_path(outputs: object) -> Path:
    """Return the path `outputs` names for `validation_results.json`."""
    if isinstance(outputs, Mapping):
        for key, value in outputs.items():
            if isinstance(key, str) and Path(key).name == RECORD_FILENAME:
                if isinstance(value, Mapping):
                    raise ValidationRuleError(f"output {key!r} holds {value!r}: it is a path for {RECORD_FILENAME!r}")
                return Path(value)
        raise ValidationRuleError(
            f"outputs {dict(outputs)!r} names no key {RECORD_FILENAME!r}: the rule writes that one record"
        )
    if isinstance(outputs, str | Path):
        return Path(outputs)
    raise ValidationRuleError(
        f"outputs {outputs!r} is {type(outputs).__name__}: it is a path or a mapping naming {RECORD_FILENAME!r}"
    )


def _routes(value: object) -> ValidationRoutes:
    if isinstance(value, ValidationRoutes):
        return value
    try:
        return resolve_routes(value)
    except Exception as error:  # noqa: BLE001 -- keep the resolver's refusal and naming intact
        if isinstance(error, TypeError | ValueError):
            raise ValidationRuleError(f"the run's routes cannot be resolved: {error}") from error
        raise


def _keyring(value: object) -> SeedKeyring:
    if not isinstance(value, SeedKeyring):
        raise ValidationRuleError(f"keyring {value!r} is {type(value).__name__}: the rule takes the run's SeedKeyring")
    return value


def _report_figures(report_items: tuple[object, ...], save: object) -> tuple[tuple[object, str], ...]:
    """Validate `save`, every report item and a unique bare name per item, returning each `(figure, name)` pair."""
    if not report_items:
        return ()
    if save is None:
        raise ValidationRuleError(
            f"contributors declared {len(report_items)} report item(s) but the caller supplied no save for them"
        )
    if not callable(save):
        raise ValidationRuleError(f"save {save!r} is {type(save).__name__}: it is a callable taking (figure, name)")
    figures: list[tuple[object, str]] = []
    seen: set[str] = set()
    for item in report_items:
        if not isinstance(item, tuple) or len(item) != 2:
            raise ValidationRuleError(
                f"report item {item!r} is not a (figure, name) pair: each figure is handed to save with its bare name"
            )
        figure, name = item
        if not isinstance(name, str) or not name or "/" in name or "\\" in name:
            raise ValidationRuleError(f"report item name {name!r}: a bare report name with no directory")
        if name in seen:
            raise ValidationRuleError(
                f"report item name {name!r} is declared more than once: each report item reaches save under its own name"
            )
        seen.add(name)
        figures.append((figure, name))
    return tuple(figures)


def run_validation(
    inputs: object,
    outputs: object,
    routes: object,
    keyring: SeedKeyring,
    *,
    save: Callable[[object, str], None] | None = None,
    legacy_tau: Callable[..., tuple] | None = None,
    legacy_battery: Callable[..., object] | None = None,
) -> SeedOrigin:
    """Run one validation job over `inputs`, write `outputs`' validation record, and return the keyring's origin.

    `inputs` is a mapping of the published input file names to their paths (or an already loaded `ValidationInputs`);
    `outputs` is a mapping naming `validation_results.json` or its path; `routes` is the resolved `ValidationRoutes`
    record or a run table the one resolver accepts; and `keyring` is the run's `SeedKeyring`. `save` is the
    caller-supplied `save(figure, name)` every report item a contributor declares reaches; a run whose contributors
    declare report items with no save supplied is refused. `legacy_tau` and `legacy_battery` are the pre-refactor
    functions of the two method pairs when the run selects them. The record is written through
    `record.write_validation_results`, the one writer, and nothing is written when validation refuses it; an absent
    output directory is created only after the writer admits the record.
    """
    path = _output_path(outputs)
    resolved_routes = _routes(routes)
    seed_keyring = _keyring(keyring)
    loaded = inputs if isinstance(inputs, ValidationInputs) else read_inputs(inputs)
    cells = build_cells(loaded)
    try:
        generators = build_cell_generators(seed_keyring, cells)
    except CellGeneratorError as error:
        raise ValidationRuleError(str(error)) from error
    job = ValidationJob(loaded, resolved_routes, legacy_tau=legacy_tau, legacy_battery=legacy_battery)
    rows, report_items = compose_contributions(CONTRIBUTORS, job, generators)
    figures = _report_figures(report_items, save)
    try:
        write_validation_results(path, rows)
    except FileNotFoundError:
        path.parent.mkdir(parents=True, exist_ok=True)
        write_validation_results(path, rows)
    for figure, name in figures:
        assert save is not None
        save(figure, name)
    return seed_keyring.origin()


__all__ = [
    "CONTRIBUTORS",
    "ValidationJob",
    "ValidationRuleError",
    "run_validation",
]
