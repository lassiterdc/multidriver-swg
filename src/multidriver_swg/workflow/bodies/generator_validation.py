"""The `generator_validation` row's body: run the validation rule over the twelve published inputs.

The row reads the twelve files the validation design names (the graph's `reads`), the run's
`[generator_validation]` table, which names the selected route of each methodological decision the battery takes, the
run's side selection for the row's two method pairs, and the run's seed, and writes `validation_results.json` through
its one writer (DR-5). It calls `generator_validation.rule.run_validation`, the rule's body, which reads every input
through its own reader, builds the comparison cells and their generators from the seed keyring and writes the record
the schema accepts. The body returns the `SeedOrigin` `run_validation` returns, which the runner persists beside the
identity.

THE SIDE SELECTION. The row declares the pairs `generator-validation.pairwise-tau-test` and
`generator-validation.two-sample-tests`; `generator_validation.cells` calls the current side's `pairwise_tau_test`
and `two_sample_tests` directly, so a run that selects a pre-refactor side for either pair is refused before any
record is written, naming the pair, the selected side and the reason, as DR-5 requires of a pair whose old side the
row cannot run.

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

from collections.abc import Mapping
from pathlib import Path
from typing import TYPE_CHECKING

from multidriver_swg.generator_validation.record import RECORD_FILENAME
from multidriver_swg.generator_validation.routes import resolve_routes
from multidriver_swg.generator_validation.rule import run_validation
from multidriver_swg.pairs import CURRENT
from multidriver_swg.run_configuration.seed_propagation import SeedOrigin, seed_keyring
from multidriver_swg.workflow.bodies.settings import DeclaredSettings, declared_settings
from multidriver_swg.workflow.stubs import write_stub_outputs

if TYPE_CHECKING:
    from multidriver_swg.workflow.rule_bodies import RuleContext

GENERATOR_VALIDATION_TABLE = "generator_validation"


class GeneratorValidationRowError(ValueError):
    """A `generator_validation` row whose settings or selected pair sides it cannot honour."""


def _upstream_is_stub(inputs: Mapping[str, Path]) -> bool:
    """Whether any declared input is a zero-byte file an upstream stub left."""
    return any(Path(path).stat().st_size == 0 for path in inputs.values())


def _refuse_pre_refactor_sides(settings: DeclaredSettings) -> None:
    """Refuse a declared pair whose selected side this row cannot run, naming the pair, the side and the reason."""
    # `tests/correspondence/pair_scan.py` reads any call written `pair_side(...)` as a decorator registration, so the
    # declared-settings method is bound here before it is called.
    selected_side = settings.pair_side
    for pair in settings.rule.side_pairs:
        side = selected_side(pair)
        if side != CURRENT:
            raise GeneratorValidationRowError(
                f"pair {pair!r}: the run selects its {side!r} side, which cannot run here: the validation cells call "
                "the current sides of the pairwise tau test and of the two-sample battery directly "
                "(`generator_validation.shared_tests.pairwise_tau_test` and `two_sample_tests`), and the pre-refactor "
                "functions take another signature this rule does not call"
            )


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
        write_stub_outputs(context)
        return None
    _refuse_pre_refactor_sides(settings)

    routes = resolve_routes(settings.table(GENERATOR_VALIDATION_TABLE))
    keyring = seed_keyring(settings.seed, context.rule_name, {})
    record_path = outputs[RECORD_FILENAME]
    record_path.parent.mkdir(parents=True, exist_ok=True)
    return run_validation(inputs, record_path, routes, keyring, save=_discard_report_item)


__all__ = ["GENERATOR_VALIDATION_TABLE", "GeneratorValidationRowError", "generator_validation_body"]
