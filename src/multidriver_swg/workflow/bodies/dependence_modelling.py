"""The `dependence_modelling` row's body: fit every modelled class's joint model and publish a design's copulas.

The row reads `accepted_marginals.json`, `copula_input.json` and `event_set.json`. It reads the modelled
statistics of each class from the accepted marginals' `classes` table (the order `marginal_distribution_fitting`
wrote them in), builds the fit input through `dependence_modelling.fit_input.read_fit_input` with the selection
document's `dependence` entries, and calls `dependence_modelling.fit.final_fit` to write `joint_model.json` and
`fit_input_census.json`.

A design that names copulas adds one `{identifier}.json` output to this row (`design_graph.build_graph`). The
body reads those declared copula outputs from the paths the engine handed it and calls
`dependence_modelling.fit.publish_copulas` with the fitted artifact of each named class. A design copula
identifier that the final fit holds no event-class artifact for is refused naming the identifier and the classes
that were fitted, because a copula nothing fitted cannot be published.

The fit draws nothing (`dependence_modelling.fit` states it): the generators `final_fit` requires are built from
the run's seed through a keyring, as every drawing rule's generators are, but no operation reads one. The body
therefore returns no `SeedOrigin`.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from pathlib import Path
from typing import TYPE_CHECKING, cast

from multidriver_swg.dependence_modelling.artifact import JointModelArtifact
from multidriver_swg.dependence_modelling.fit import final_fit, publish_copulas
from multidriver_swg.dependence_modelling.fit_input import read_fit_input
from multidriver_swg.run_configuration.seed_propagation import SeedOrigin, seed_keyring
from multidriver_swg.run_configuration.selection_artifact import DependenceSelection
from multidriver_swg.workflow.bodies.settings import DeclaredSettings, declared_settings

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


def _copulas_to_publish(
    copula_paths: Mapping[str, Path], artifacts: Mapping[str, JointModelArtifact]
) -> dict[str, JointModelArtifact]:
    """The fitted artifact each declared design copula names, refusing an identifier no class was fitted for."""
    copulas: dict[str, JointModelArtifact] = {}
    for identifier in copula_paths:
        artifact = artifacts.get(identifier)
        if artifact is None:
            raise DependenceRowError(
                f"the design names the copula {identifier!r}, and the final fit holds no joint model of that "
                f"event class: it fitted {', '.join(map(repr, artifacts)) or 'no class'}"
            )
        copulas[identifier] = artifact
    return copulas


def dependence_modelling_body(context: RuleContext) -> SeedOrigin | None:
    """Fit every modelled class and, where the design names copulas, publish each named class's artifact."""
    settings: DeclaredSettings = declared_settings(context)
    rule = settings.rule
    inputs = dict(zip(rule.reads, context.inputs, strict=True))
    joint_model_path, census_path, copula_paths = _declared_output_paths(context)
    dependence = cast("tuple[DependenceSelection, ...]", settings.selection("dependence"))
    accepted_path = inputs[ACCEPTED_MARGINALS_FILE]
    fit_inputs = read_fit_input(
        accepted_path,
        inputs[COPULA_INPUT_FILE],
        _vocabulary(accepted_path),
        dependence,
    )
    keyring = seed_keyring(settings.seed, context.rule_name, {})
    artifacts = final_fit(
        fit_inputs,
        inputs[EVENT_SET_FILE],
        joint_model_path,
        census_path,
        keyring.object_generator,
    )
    if copula_paths:
        publish_copulas(_copulas_to_publish(copula_paths, artifacts), joint_model_path.parent)
    return None


__all__ = ["DependenceRowError", "dependence_modelling_body"]
