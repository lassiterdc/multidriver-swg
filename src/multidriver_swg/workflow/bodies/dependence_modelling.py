"""The `dependence_modelling` row's body: fit every modelled class's joint model and publish a design's copulas.

The row reads `accepted_marginals.json`, `copula_input.json` and `event_set.json`. It reads the modelled
statistics of each class from the accepted marginals' `classes` table (the order `marginal_distribution_fitting`
wrote them in), builds the fit input through `dependence_modelling.fit_input.read_fit_input` with the selection
document's `dependence` entries, and calls `dependence_modelling.fit.final_fit` to write `joint_model.json` and
`fit_input_census.json`.

A design that names copulas adds one `{identifier}.json` output to this row (`design_graph.build_graph`). This
row publishes a copula only for an identifier that names a fitted event class: it calls
`dependence_modelling.fit.refit` for that class under the `design_storm` role and the class's own eligible-event
population identifier (`{event_class}_events`, because the copula is fitted on the events of that class alone
and not on `all_events`), then calls `dependence_modelling.fit.publish_copulas` to write `{identifier}.json`.
`publish_copulas` refuses an artifact without its population record, and the design sampler refuses a copula
whose role is not `design_storm` or `auxiliary_timing`; the refit supplies both from the same class fit input.
A design copula identifier that no class was fitted for is refused before any output is written, naming the
identifier and the classes that were fitted. The published artifacts are fitted before the joint model and census
are written, so a refusal in the copula fit leaves no output behind.

An upstream stub writes a zero-byte input file. This row treats a zero-byte input as an upstream row that
computed nothing, writes its declared outputs empty and returns no `SeedOrigin`, so a stub-graph run does not
stop at this row.

The fit draws nothing (`dependence_modelling.fit` states it): the generators `final_fit` and `refit` require are
built from the run's seed through `dependence_modelling.seed.class_generator`, but no operation reads one. The
body therefore returns no `SeedOrigin`.
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import TYPE_CHECKING, cast

from multidriver_swg.dependence_modelling.artifact import DESIGN_STORM_ROLE, JointModelArtifact
from multidriver_swg.dependence_modelling.fit import final_fit, publish_copulas, refit
from multidriver_swg.dependence_modelling.fit_input import ClassFitInput, read_fit_input
from multidriver_swg.dependence_modelling.seed import class_generator
from multidriver_swg.run_configuration.seed_propagation import SeedOrigin
from multidriver_swg.run_configuration.selection_artifact import DependenceSelection
from multidriver_swg.workflow.bodies.settings import DeclaredSettings, declared_settings
from multidriver_swg.workflow.stubs import write_stub_outputs

if TYPE_CHECKING:
    from multidriver_swg.workflow.rule_bodies import RuleContext

JOINT_MODEL_FILE = "joint_model.json"
FIT_INPUT_CENSUS_FILE = "fit_input_census.json"
ACCEPTED_MARGINALS_FILE = "accepted_marginals.json"
COPULA_INPUT_FILE = "copula_input.json"
EVENT_SET_FILE = "event_set.json"


class DependenceRowError(ValueError):
    """A `dependence_modelling` row whose input cannot be read or whose declared outputs cannot be matched."""


def _vocabulary(accepted_marginals: Path) -> dict[str, tuple[str, ...]]:
    """Each event class's modelled statistics, in the order `accepted_marginals.json` states them.

    `read_fit_input` takes the ordered vocabulary as its argument and the row's declared inputs carry it only in
    the accepted marginals' `accepted` table, so this reads that table's keys and nothing else of the document.
    """
    try:
        document = json.loads(Path(accepted_marginals).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise DependenceRowError(
            f"accepted_marginals {str(accepted_marginals)!r} cannot be read as JSON: {error}"
        ) from error
    classes = document.get("classes") if isinstance(document, Mapping) else None
    if not isinstance(classes, Mapping):
        raise DependenceRowError(
            f"accepted_marginals {str(accepted_marginals)!r} holds no 'classes' table: it is one object of that "
            "name keyed by event class"
        )
    vocabulary: dict[str, tuple[str, ...]] = {}
    for event_class, entry in classes.items():
        accepted = entry.get("accepted") if isinstance(entry, Mapping) else None
        if not isinstance(accepted, Mapping) or not accepted:
            raise DependenceRowError(
                f"accepted_marginals {str(accepted_marginals)!r} class {event_class!r} holds no non-empty "
                "'accepted' table, so its modelled statistics cannot be ordered"
            )
        vocabulary[event_class] = tuple(accepted)
    return vocabulary


def _declared_output_paths(context: RuleContext) -> tuple[Path, Path, dict[str, Path]]:
    """The joint-model and census paths and each declared copula identifier with its path."""
    paths = {path.name: path for path in context.outputs}
    if len(paths) != len(context.outputs):
        raise DependenceRowError(
            f"rule {context.rule_name!r} was handed two outputs of one name: "
            f"{sorted(path.name for path in context.outputs)}"
        )
    for name in (JOINT_MODEL_FILE, FIT_INPUT_CENSUS_FILE):
        if name not in paths:
            raise DependenceRowError(
                f"rule {context.rule_name!r} was handed no {name!r} output: it was handed {sorted(paths)}"
            )
    copula_paths = {
        path.stem: path for name, path in paths.items() if name not in (JOINT_MODEL_FILE, FIT_INPUT_CENSUS_FILE)
    }
    return paths[JOINT_MODEL_FILE], paths[FIT_INPUT_CENSUS_FILE], copula_paths


def _upstream_is_stub(inputs: Iterable[Path]) -> bool:
    """Whether any declared input is a zero-byte file an upstream stub left."""
    return any(Path(path).stat().st_size == 0 for path in inputs)


def _check_copula_identifiers(copula_paths: Mapping[str, Path], fit_inputs: Mapping[str, ClassFitInput]) -> None:
    """Refuse a design copula identifier no fitted event class names, before any output is written."""
    for identifier in copula_paths:
        if identifier not in fit_inputs:
            raise DependenceRowError(
                f"the design names the copula {identifier!r}, and the final fit holds no joint model of that "
                f"event class: it fitted {', '.join(map(repr, fit_inputs)) or 'no class'}"
            )


def _class_population(event_class: str) -> str:
    """The eligible-event population identifier of a copula fitted on the events of one class alone."""
    return f"{event_class}_events"


def _published_copula(identifier: str, fit_input: ClassFitInput, seed: int, rule_name: str) -> JointModelArtifact:
    """The class's artifact published as a design-storm copula under `identifier`, with its population record."""
    return refit(
        identifier,
        fit_input.statistics,
        fit_input.table,
        fit_input.fit_setting,
        class_generator(seed, rule_name, identifier)[0],
        model_role=DESIGN_STORM_ROLE,
        population=_class_population(identifier),
    )


def dependence_modelling_body(context: RuleContext) -> SeedOrigin | None:
    """Fit every modelled class and, where the design names copulas, publish each named class's artifact."""
    settings: DeclaredSettings = declared_settings(context)
    rule = settings.rule
    inputs = dict(zip(rule.reads, context.inputs, strict=True))
    if _upstream_is_stub(inputs.values()):
        write_stub_outputs(context)
        return None
    joint_model_path, census_path, copula_paths = _declared_output_paths(context)
    dependence = cast("tuple[DependenceSelection, ...]", settings.selection("dependence"))
    accepted_path = inputs[ACCEPTED_MARGINALS_FILE]
    fit_inputs = read_fit_input(
        accepted_path,
        inputs[COPULA_INPUT_FILE],
        _vocabulary(accepted_path),
        dependence,
    )
    _check_copula_identifiers(copula_paths, fit_inputs)
    published = {
        identifier: _published_copula(identifier, fit_inputs[identifier], settings.seed, context.rule_name)
        for identifier in copula_paths
    }
    final_fit(
        fit_inputs,
        inputs[EVENT_SET_FILE],
        joint_model_path,
        census_path,
        lambda identifier: class_generator(settings.seed, context.rule_name, identifier)[0],
    )
    if published:
        publish_copulas(published, joint_model_path.parent)
    return None


__all__ = ["DependenceRowError", "dependence_modelling_body"]
