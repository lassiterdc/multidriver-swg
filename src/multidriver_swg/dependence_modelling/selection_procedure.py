"""The routes that choose the joint fit setting, and the one automatic procedure: `lowest-bic-calibrated`.

The fit setting of each event class is chosen one of two ways, and `ROUTES` is the one registry of both. `interactive`,
the default, is a person writing the setting into the selection document, so it maps to `None`: there is no function
to call, and the run is prepared from the document as it stands. `lowest-bic-calibrated` maps to the function below.
`PROCEDURES` is the part of `ROUTES` that has a function, computed from `ROUTES` at each read and never stored, so a
route added to `ROUTES` is a procedure the pre-run step calls with no second edit.

A ROUTE FUNCTION receives the diagnostic record (class name to the records of that class's settings, as the
pre-selection rule writes them) and the `marginals` document as the mapping its TOML file reads to, and returns the
replacements that complete the document: a mapping of key path to value, the form `update_selection` takes. It
chooses the dependence half only: the marginal fits stay as the document holds them, one `dependence` entry per
event class is set over that class's marginals, and the route's name is recorded as the `implementation` of the
stamp's `dependence-modelling` identity, so a reader of the document can tell which route chose. The keyword
arguments `accepted_marginals`, `copula_input`, `seed` and `diagnostics_evidence` name the
published inputs of the run, its seed, and the run-relative path and sha256 of the diagnostics bytes the preparing
step read; a route that needs data beyond the record reads it from them through its own code.

`lowest_bic_calibrated` ranks each class's settings by BIC, ascending, ties broken by the order the record holds them
(the grid's order). It recomputes the Cramér-von Mises test at `CALIBRATION_REPLICATES` replicates for the
first-ranked setting and selects it when the p-value is at least `CALIBRATION_THRESHOLD`; otherwise it moves to the
next, and it refuses naming every setting it tried when none qualifies. A setting whose BIC is not a finite number is
never ranked. The replicates are drawn from one generator seeded from the run's seed, classes in the document's order,
and that generator's origin is recorded in the stamp's seeds.

The route writes no file. The pre-run step passes the replacements to `update_selection`, the one writer of the
selection document, which keeps every byte of the document the replacements do not name and validates the result
with `load_selection` before it replaces the file. Not established: that the diagnostic record's settings are the
ones its run's grid held, which the record's own writer
states, and that the chosen setting fits well: the calibration is an approximate single-setting bootstrap p-value, not
a guarantee for the choice among settings.
"""

from __future__ import annotations

import math
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any

import numpy as np

import multidriver_swg
from multidriver_swg.dependence_modelling import THIRD_PARTY_PACKAGES
from multidriver_swg.dependence_modelling.cvm import RANK_ROUTE, SELECTED_REPLICATES, cvm_test, fitted_marginals
from multidriver_swg.dependence_modelling.diagnostics import ALPHA, setting_key
from multidriver_swg.dependence_modelling.fit import refit
from multidriver_swg.dependence_modelling.fit_input import read_fit_input
from multidriver_swg.run_configuration import (
    DependenceSelection,
    FitIdentifier,
    FitSetting,
    resolve_package_versions,
    seeded_generator,
)

PROCEDURE_NAME = "lowest-bic-calibrated"
INTERACTIVE = "interactive"
DEFAULT_ROUTE = INTERACTIVE

# The replicate count and threshold of the calibration. They are this procedure's settings, fixed here and identified
# by the software identity; the count is read at call time so a test can run the procedure at a small B.
CALIBRATION_REPLICATES = SELECTED_REPLICATES
CALIBRATION_THRESHOLD = ALPHA

# The system and rule names the stamp records the procedure under.
SYSTEM = "dependence-modelling"
SEED_RULE = "dependence_modelling_selection"

# A route function's answer: the key paths of the selection document it sets and the values it sets them to.
Replacements = Mapping[tuple[str, ...], object]
RouteFunction = Callable[..., Replacements]


class SelectionProcedureError(ValueError):
    """A selection that cannot be made, with the class, the setting or the input in its message."""


def lowest_bic_calibrated(
    records: Mapping[str, Sequence[Mapping[str, Any]]],
    document: Mapping[str, Any],
    *,
    accepted_marginals: str | Path,
    copula_input: str | Path,
    seed: int,
    diagnostics_evidence: tuple[str, str],
) -> dict[tuple[str, ...], object]:
    """The replacements that complete `document` when each class takes its lowest-BIC setting that calibrates.

    `records` maps each class to its settings' diagnostic records, `document` is the `marginals` document as its TOML
    reads, `accepted_marginals` and `copula_input` are the run's published inputs, `seed` is the run's seed, and
    `diagnostics_evidence` is the run-relative path and sha256 of the diagnostics bytes the preparing step read.
    `document` is not changed and nothing is written. The mapping sets a `dependence` array and the stamp's dependence
    evidence record, seed origin and identity; every other key of the document stays as it is.
    """
    fits = _fits_by_class(document)
    if not fits:
        raise SelectionProcedureError(
            "the document holds no marginal selection, so there is no event class to choose a fit setting for"
        )
    for name in fits:
        if not isinstance(records.get(name), Sequence) or not records[name]:
            raise SelectionProcedureError(
                f"the diagnostic record holds no setting for the event class {name!r}, which the document selects "
                "marginals for: the diagnostics are written for every class of the accepted input"
            )

    vocabulary = {name: [fit.statistic for fit in held] for name, held in fits.items()}
    placeholder = {name: _setting_of(records[name][0]) for name in fits}
    selections = [DependenceSelection(name, tuple(held), placeholder[name]) for name, held in fits.items()]
    inputs = read_fit_input(accepted_marginals, copula_input, vocabulary, selections)

    generator, origin = seeded_generator(seed, SEED_RULE, {})
    chosen: dict[str, FitSetting] = {}
    for name, fit_input in inputs.items():
        chosen[name] = _choose(name, records[name], fit_input, generator)

    path, digest = diagnostics_evidence
    return {
        ("dependence",): [
            {
                "event_class": name,
                "marginals": [str(fit) for fit in fits[name]],
                "fit_setting": _setting_document(chosen[name]),
            }
            for name in fits
        ],
        ("stamp", "inputs", "dependence"): {"path": path, "sha256": digest},
        ("stamp", "seeds", SYSTEM): origin.to_document(),
        ("stamp", "identities", SYSTEM): {
            "system": SYSTEM,
            "implementation": PROCEDURE_NAME,
            "code_version": multidriver_swg.__version__,
            "package_versions": dict(resolve_package_versions(THIRD_PARTY_PACKAGES)),
        },
    }


# The registry of the routes that choose the fit setting. `interactive` has no function: the person's choice is the
# document, so a run prepared under it is not delegated. Adding a route takes its function and this entry.
ROUTES: dict[str, RouteFunction | None] = {
    INTERACTIVE: None,
    PROCEDURE_NAME: lowest_bic_calibrated,
}


def __getattr__(name: str) -> dict[str, RouteFunction]:
    """`PROCEDURES`: the routes of `ROUTES` that have a function, computed from `ROUTES` at each read and never stored."""
    if name == "PROCEDURES":
        return {route_name: route for route_name, route in ROUTES.items() if route is not None}
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def _fits_by_class(document: Mapping[str, Any]) -> dict[str, list[FitIdentifier]]:
    """The document's selected marginals grouped by event class, in the order the document holds them."""
    held: dict[str, list[FitIdentifier]] = {}
    for spelling in document.get("selection", ()):
        fit = FitIdentifier.parse(spelling)
        held.setdefault(fit.event_class, []).append(fit)
    return held


def _setting_of(record: Mapping[str, Any]) -> FitSetting:
    setting = record["setting"]
    return FitSetting(
        setting["selection_criterion"],
        setting["parametric_method"],
        setting["tree_criterion"],
        setting["select_trunc_lvl"],
        tuple(setting.get("conditioning_set", ())),
    )


def _setting_document(setting: FitSetting) -> dict[str, Any]:
    document: dict[str, Any] = {
        "selection_criterion": setting.selection_criterion,
        "parametric_method": setting.parametric_method,
        "tree_criterion": setting.tree_criterion,
        "select_trunc_lvl": setting.select_trunc_lvl,
    }
    if setting.conditioning_set:
        document["conditioning_set"] = list(setting.conditioning_set)
    return document


def _choose(name: str, records: Sequence[Mapping[str, Any]], fit_input, generator: np.random.Generator) -> FitSetting:
    """The class's first setting, in BIC order, whose recomputed p-value reaches the threshold; refuse naming each tried."""
    ranked = sorted(
        (
            (position, record)
            for position, record in enumerate(records)
            if isinstance(record.get("bic"), int | float) and math.isfinite(record["bic"])
        ),
        key=lambda item: (item[1]["bic"], item[0]),
    )
    table = np.asarray(fit_input.table, dtype=float)
    tried: list[str] = []
    marginals = None
    if fit_input.route != RANK_ROUTE:
        marginals = fitted_marginals(fit_input.accepted_fits, fit_input.clipped)
    for _, record in ranked:
        setting = _setting_of(record)
        fitted = refit(name, fit_input.statistics, table, setting, generator)
        result = cvm_test(fitted, table, fit_input.route, CALIBRATION_REPLICATES, ALPHA, generator, marginals=marginals)
        if result.p_value is not None and result.p_value >= CALIBRATION_THRESHOLD:
            return setting
        outcome = f"p = {result.p_value:.4g}" if result.p_value is not None else f"{result.status}"
        tried.append(f"{setting_key(setting)} (BIC {record['bic']:.6g}, {outcome})")
    if not tried:
        raise SelectionProcedureError(
            f"the event class {name!r} has no setting with a finite BIC in the diagnostic record, so none can be ranked"
        )
    raise SelectionProcedureError(
        f"no setting of the event class {name!r} calibrates at B = {CALIBRATION_REPLICATES} with a p-value of at "
        f"least {CALIBRATION_THRESHOLD}; the settings tried, in BIC order, were {'; '.join(tried)}: choose the "
        "setting by hand in the selection document, or widen the candidate grid"
    )


__all__ = [
    "CALIBRATION_REPLICATES",
    "CALIBRATION_THRESHOLD",
    "DEFAULT_ROUTE",
    "INTERACTIVE",
    "PROCEDURE_NAME",
    "ROUTES",
    "SelectionProcedureError",
    "lowest_bic_calibrated",
]
