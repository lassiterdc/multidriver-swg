"""The `generator_validation` row's body: run the validation rule over the twelve published inputs.

The row reads the twelve files the validation design names (the graph's `reads`), the run's
`[generator_validation]` table, which names the selected route of each methodological decision the battery takes, the
run's side selection for the row's two method pairs, and the run's seed, and writes `validation_results.json` through
its one writer (DR-5). It calls `generator_validation.rule.run_validation`, the rule's body, which reads every input
through its own reader, builds the comparison cells and their generators from the seed keyring and writes the record
the schema accepts. The body returns the `SeedOrigin` `run_validation` returns, which the runner persists beside the
identity.

THE SIDE SELECTION. The row declares the pairs `generator-validation.pairwise-tau-test` and
`generator-validation.two-sample-tests`. A pair whose pre-refactor side the run selects has that function handed to
`run_validation`, which carries its results into the record under the `pre_refactor` method identity.

The row's one declared output is `validation_results.json`; `rule_spec.report_items` names none of the report figures
`run_validation`'s contributors draw, so the body supplies the save those contributors require and writes no file
for them. A figure written outside the declared outputs would be an artifact no reader resolves and no report shows,
so `_discard_report_item` drops it after the contributors have drawn it; publishing the figures needs a report item
on this row in the graph, which its declared outputs do not carry.

An upstream stub writes a zero-byte input file. The body treats a zero-byte declared input as an upstream row that
computed nothing, writes its declared output empty and returns no `SeedOrigin`, so a stub-graph run does not stop at
this row. The row draws through the cell generators the rule builds from the run's keyring, so a run that drew
returns the origin; a run with no assigned cell draws nothing and still returns the origin the rule built, which the
runner records beside the identity.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from pathlib import Path
from typing import TYPE_CHECKING

from multidriver_swg.generator_validation.record import RECORD_FILENAME
from multidriver_swg.generator_validation.routes import resolve_routes
from multidriver_swg.generator_validation.rule import run_validation
from multidriver_swg.pairs import CURRENT
from multidriver_swg.run_configuration.seed_propagation import SeedOrigin, seed_keyring
from multidriver_swg.workflow.bodies.settings import DeclaredSettings, declared_settings
from multidriver_swg.workflow.stubs import run_stub_body

if TYPE_CHECKING:
    from multidriver_swg.workflow.rule_bodies import RuleContext

GENERATOR_VALIDATION_TABLE = "generator_validation"
TAU_PAIR = "generator-validation.pairwise-tau-test"
BATTERY_PAIR = "generator-validation.two-sample-tests"


def _upstream_is_stub(inputs: Mapping[str, Path]) -> bool:
    """Whether any declared input is a zero-byte file an upstream stub left."""
    return any(Path(path).stat().st_size == 0 for path in inputs.values())


def _pre_refactor_function(settings: DeclaredSettings, pair: str) -> Callable[..., object] | None:
    """The registered pre-refactor function of `pair` when the run selects that side, else `None`."""
    # `tests/correspondence/pair_scan.py` reads any call written `pair_side(...)` as a decorator registration, so the
    # declared-settings method is bound here before it is called.
    selected_side = settings.pair_side
    return None if selected_side(pair) == CURRENT else settings.function(pair)


def _discard_report_item(figure: object, name: str) -> None:
    """The save `run_validation` hands each report figure to: this row declares no report item, so no figure is written."""
    del figure, name


def generator_validation_body(context: RuleContext) -> SeedOrigin | None:
    """Run the validation rule over the row's twelve inputs and write `validation_results.json`."""
    settings: DeclaredSettings = declared_settings(context)
    rule = settings.rule
    inputs = dict(zip(rule.reads, context.inputs, strict=True))
    outputs = dict(zip(rule.outputs, context.outputs, strict=True))
    if _upstream_is_stub(inputs):
        run_stub_body(context)
        return None
    legacy_tau = _pre_refactor_function(settings, TAU_PAIR)
    legacy_battery = _pre_refactor_function(settings, BATTERY_PAIR)

    routes = resolve_routes(settings.table(GENERATOR_VALIDATION_TABLE))
    keyring = seed_keyring(settings.seed, context.rule_name, {})
    record_path = outputs[RECORD_FILENAME]
    record_path.parent.mkdir(parents=True, exist_ok=True)
    return run_validation(
        inputs,
        record_path,
        routes,
        keyring,
        save=_discard_report_item,
        legacy_tau=legacy_tau,
        legacy_battery=legacy_battery,
    )


__all__ = ["GENERATOR_VALIDATION_TABLE", "generator_validation_body"]
