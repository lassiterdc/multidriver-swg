"""The pre-selection rule: one diagnostic record per candidate fit setting of each event class, for a selection to read.

The rule runs after the accepted input is published and before any selection, so it reads no dependence selection and
needs no chosen fit setting. For each class it fits every setting of the candidate grid once, through the refit that the
final fit also calls (no second fitting implementation exists), and leaves one record for it. A person at the decision
surface, or a named automatic-selection procedure, reads the records and writes the chosen setting into the selection.

THE RECORD OF ONE SETTING holds, in the order the grid gives the settings and never sorted by any fitted value:

- the setting and its key, the setting spelled as text, which is how a reader finds a record;
- the log-likelihood, the AIC and the BIC of the fitted vine on the table it was fitted to;
- the Cramér-von Mises result: its statistic, B, the count of replicates that failed, the p-value, its Monte Carlo
  standard error and the verdict, where the p-value, the standard error and the verdict exist only when all B replicates
  gave a valid statistic and the result is otherwise `failed-calibration` with the count and the first reason; beside it
  the number of integration points of the vine's distribution function, the empirical-function denominator, and the
  generator seed;
- the per-margin screen, `not applicable` under the rank route;
- the pairwise tau results, imported from the generator-validation implementation and defined nowhere here;
- the other settings of the grid whose fitted model is the same, by equal model text, because the map from a setting to a
  model is many to one and two records that look like two candidates may be one;
- a fixed sentence that the test has low power in the joint upper tail;
- the figure data: `simulated_sample`, FIGURE_SAMPLES vectors drawn from the setting's fitted model, with the seed of that
  draw, and `observed_pseudo_observations`, the rows of the table the setting was fitted to.

THE SIMULATED SAMPLES ARE DRAWN IN A SECOND PASS, after every candidate of the class has its diagnostics, from the same
class generator in grid order. A draw inside the candidate loop would move the stream and change every later candidate's
CVM, margin and tau results.

THE GENERATOR SEED IS STATED BESIDE EVERY CVM RESULT. A class draws every candidate's bootstrap from the one generator the
caller gives for it, the candidates one after another in grid order, so the stream a candidate's test starts from depends on
the candidates before it. The record therefore states two things: the seed sequence the generator was built from (its
entropy and its spawn key, which name the stream) and the generator's own state at the moment this candidate's test begins
(which names the position in the stream). Either with the grid reproduces the result.

A P-VALUE IS NOT A CALIBRATION GUARANTEE. A calibrated result is labelled an approximate single-setting parametric-bootstrap
p-value: not calibrated for arbitrary dimensions, sample sizes, margins or family-selection settings, and not for the choice
among settings.
"""

from __future__ import annotations

import json
import math
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

import multidriver_swg.dependence_modelling.artifact as _artifact
from multidriver_swg.dependence_modelling.artifact import JointModelArtifact
from multidriver_swg.dependence_modelling.cvm import (
    CANDIDATE_REPLICATES,
    CDF_POINTS,
    RANK_ROUTE,
    CvmResult,
    MarginScreen,
    cvm_test,
    fitted_marginals,
    margin_screen,
)
from multidriver_swg.dependence_modelling.fit import refit
from multidriver_swg.dependence_modelling.fit_input import ClassFitInput, read_fit_input
from multidriver_swg.dependence_modelling.sampling import sample
from multidriver_swg.generator_validation.routes import ValidationRoutes, resolve_routes
from multidriver_swg.generator_validation.shared_tests import TauTestResult, pairwise_tau_test
from multidriver_swg.run_configuration import DependenceSelection, FitIdentifier, FitSetting

# The vectors of each candidate's published simulated sample, the size of the legacy density plot.
FIGURE_SAMPLES = 1000

# The level the CVM verdict, the margin screen and the tau test are read at.
ALPHA = 0.05

# The draws of the per-margin screen (the observed rejection rate over MARGIN_SAMPLES tables, and each of MARGIN_NULL null
# rates likewise) and of the tau test, none of which the design fixes.
MARGIN_SAMPLES = 100
MARGIN_NULL = 100
TAU_SAMPLES = 1000

EMPIRICAL_DENOMINATOR = "n + 1"

LOW_POWER_STATEMENT = (
    "The Cramer-von Mises test has low power in the joint upper tail at the sample sizes measured, so a pass is weak "
    "evidence of adequacy where the design quantiles lie."
)

CALIBRATION_LABEL = (
    "approximate single-setting parametric-bootstrap p-value: not a calibration guarantee for arbitrary dimensions, "
    "sample sizes, margins or family-selection settings, and not calibrated for the choice among settings"
)

GeneratorForClass = Callable[[str], np.random.Generator]


class DiagnosticsError(ValueError):
    """A pre-selection run that is refused, with the reason in its message."""


def setting_key(setting: FitSetting) -> str:
    """The setting spelled as text, which identifies its record: the four controls, then the conditioning set."""
    return (
        f"{setting.selection_criterion}|{setting.parametric_method}|{setting.tree_criterion}"
        f"|truncation={str(setting.select_trunc_lvl).lower()}|conditioning={','.join(setting.conditioning_set)}"
    )


def _setting_record(setting: FitSetting) -> dict[str, Any]:
    return {
        "selection_criterion": setting.selection_criterion,
        "parametric_method": setting.parametric_method,
        "tree_criterion": setting.tree_criterion,
        "select_trunc_lvl": setting.select_trunc_lvl,
        "conditioning_set": list(setting.conditioning_set),
    }


def _real(value: float | None) -> float | None:
    """A number as a JSON value: `None` where it is not finite, because JSON has no spelling for one."""
    return None if value is None or not math.isfinite(value) else float(value)


def _generator_seed(generator: np.random.Generator) -> dict[str, Any]:
    """What names the stream `generator` draws from and where in it it stands: the seed sequence and the state."""
    bit_generator = generator.bit_generator
    sequence = getattr(bit_generator, "seed_seq", None)
    entropy = getattr(sequence, "entropy", None)
    return {
        "entropy": list(entropy) if isinstance(entropy, Sequence) else entropy,
        "spawn_key": [int(part) for part in getattr(sequence, "spawn_key", ())],
        "state": json.loads(json.dumps(bit_generator.state)),
    }


def _cvm_record(result: CvmResult, seed: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "status": result.status,
        "statistic": _real(result.statistic),
        "B": result.replicates,
        "n_failed": result.n_failed,
        "first_failure": result.first_failure,
        "p_value": _real(result.p_value),
        "standard_error": _real(result.standard_error),
        "verdict": result.verdict,
        "label": CALIBRATION_LABEL if result.p_value is not None else None,
        "alpha": ALPHA,
        "cdf_points": CDF_POINTS,
        "empirical_denominator": EMPIRICAL_DENOMINATOR,
        "generator_seed": dict(seed),
    }


def _screen_record(screen: MarginScreen) -> dict[str, Any]:
    return {
        "status": screen.status,
        "reason": screen.reason,
        "n_samples": MARGIN_SAMPLES,
        "n_null": MARGIN_NULL,
        "results": [
            {
                "statistic": result.statistic,
                "test": result.test,
                "attempted": result.attempted,
                "tested": result.tested,
                "reason": result.reason,
                "observed_rejection_rate": _real(result.observed_rejection_rate),
                "p_value": _real(result.p_value),
            }
            for result in screen.results
        ],
    }


def _tau_record(results: Sequence[TauTestResult]) -> dict[str, Any]:
    return {
        "n_samples": TAU_SAMPLES,
        "alpha": ALPHA,
        "pairs": [
            {
                "columns": list(result.columns),
                "observed_tau": _real(result.observed_tau),
                "p_value": _real(result.p_value),
                "result": result.result,
                "status": result.status,
                "reason": result.reason,
            }
            for result in results
        ],
    }


def _model_text(artifact: JointModelArtifact) -> str:
    return json.dumps(artifact.model, sort_keys=True)


def _candidate(
    fit_input: ClassFitInput,
    setting: FitSetting,
    replicates: int,
    generator: np.random.Generator,
    routes: ValidationRoutes,
    test_generator: np.random.Generator | None,
) -> tuple[dict[str, Any], JointModelArtifact]:
    """The record of one setting, without its same-model settings and figure data, and its fitted model."""
    table = np.asarray(fit_input.table, dtype=float)
    fitted = refit(fit_input.event_class, fit_input.statistics, table, setting, generator)
    vine = fitted.vinecop()
    seed = _generator_seed(generator)
    marginals = None
    if fit_input.route != RANK_ROUTE:
        marginals = fitted_marginals(fit_input.accepted_fits, fit_input.clipped)
    cvm = cvm_test(fitted, table, fit_input.route, replicates, ALPHA, generator, marginals=marginals)
    screen = margin_screen(
        fitted,
        table,
        fit_input.route,
        MARGIN_SAMPLES,
        MARGIN_NULL,
        ALPHA,
        generator,
        routes=routes,
        test_generator=test_generator,
    )
    observed = pd.DataFrame(table, columns=list(fit_input.statistics))

    def draw(rows: int, source: np.random.Generator) -> pd.DataFrame:
        return pd.DataFrame(sample(fitted, rows, source), columns=list(fit_input.statistics))

    tau = pairwise_tau_test(observed, draw, TAU_SAMPLES, ALPHA, generator, routes=routes)
    return (
        {
            "key": setting_key(setting),
            "setting": _setting_record(setting),
            "log_likelihood": _real(vine.loglik(table)),
            "aic": _real(vine.aic(table)),
            "bic": _real(vine.bic(table)),
            "cvm": _cvm_record(cvm, seed),
            "margin_screen": _screen_record(screen),
            "pairwise_tau": _tau_record(tau),
            "low_power": LOW_POWER_STATEMENT,
        },
        fitted,
    )


def _publish_samples(
    class_records: Sequence[dict[str, Any]],
    fitted_models: Sequence[JointModelArtifact],
    fit_input: ClassFitInput,
    generator: np.random.Generator,
) -> None:
    """Add each record's figure data: a sample of its fitted model, and the observed rows the models were fitted to."""
    observed = {
        "statistics": list(fit_input.statistics),
        "rows": np.asarray(fit_input.table, dtype=float).tolist(),
    }
    for record, fitted in zip(class_records, fitted_models, strict=True):
        seed = _generator_seed(generator)
        record["simulated_sample"] = {
            "statistics": list(fitted.statistics),
            "rows": sample(fitted, FIGURE_SAMPLES, generator).tolist(),
            "n": FIGURE_SAMPLES,
            "generator_seed": seed,
        }
        record["observed_pseudo_observations"] = observed


# The setting each placeholder dependence entry carries. It is never fitted: every candidate is fitted under its own grid
# setting, so a grid setting that the class cannot be fitted under is refused by the fit, with the class named.
_PLACEHOLDER_SETTING = FitSetting("aic", "mle", "tau", False)


def _fit_inputs(
    accepted: str | Path, copula_input: str | Path, vocabulary: Mapping[str, Sequence[str]]
) -> dict[str, ClassFitInput]:
    """The accepted input of every class of `vocabulary`, read as the final fit reads it.

    The reader takes one dependence entry per class, with a fit setting in it. The rule reads no selection, so each
    entry carries a placeholder setting and placeholder marginals: neither is used, because every candidate is fitted
    under its own grid setting and the accepted marginals are read from the accepted file.
    """
    selections = [
        DependenceSelection(
            name,
            tuple(FitIdentifier(name, statistic, "placeholder", ("identity",)) for statistic in statistics),
            _PLACEHOLDER_SETTING,
        )
        for name, statistics in vocabulary.items()
    ]
    return read_fit_input(accepted, copula_input, vocabulary, selections)


def write_diagnostics(path: str | Path, records: Mapping[str, Sequence[Mapping[str, Any]]]) -> None:
    """Write `records` as `dependence_diagnostics.json` in the serialisation the joint models are written in."""
    Path(path).write_bytes(_artifact.serialise({name: list(items) for name, items in records.items()}).encode("utf-8"))


def pre_selection(
    accepted: str | Path,
    copula_input: str | Path,
    grid: Sequence[FitSetting],
    generator_for_class: GeneratorForClass,
    *,
    vocabulary: Mapping[str, Sequence[str]],
    routes: ValidationRoutes | None = None,
    test_generator: np.random.Generator | None = None,
    replicates: int = CANDIDATE_REPLICATES,
    output: str | Path | None = None,
) -> dict[str, list[dict[str, Any]]]:
    """One diagnostic record per grid setting for each class, in the grid's order; written to `output` when it is given.

    `accepted` and `copula_input` are the published `accepted_marginals.json` and `copula_input.json`, `vocabulary` maps
    each class to its ordered modelled statistics, and `grid` is the candidate grid. `generator_for_class(name)` gives
    the generator a class's whole run draws from. `routes` is the caller's resolved `ValidationRoutes` record; since the
    tau statistic requires an explicit selection, omitting it is refused before any draw. `test_generator` is the
    run-derived test generator passed to `two_sample_tests` calls, kept apart from the input generators. B is
    `replicates`, 99 for the screen of every candidate. Nothing is written unless every class is done.
    """
    if routes is None:
        routes = resolve_routes()
    if not isinstance(routes, ValidationRoutes):
        raise TypeError(f"pre_selection takes a ValidationRoutes record and was given {type(routes).__name__}")
    settings = tuple(grid)
    if not settings:
        raise DiagnosticsError("the candidate grid holds no setting, so there is nothing to diagnose")
    for position, setting in enumerate(settings):
        if not isinstance(setting, FitSetting):
            raise DiagnosticsError(f"grid position {position} is {setting!r}, which is not a FitSetting")
    keys = [setting_key(setting) for setting in settings]
    repeated = sorted({key for key in keys if keys.count(key) > 1})
    if repeated:
        raise DiagnosticsError(f"the candidate grid names the setting {repeated[0]!r} more than once")
    inputs = _fit_inputs(accepted, copula_input, vocabulary)
    records: dict[str, list[dict[str, Any]]] = {}
    for name, fit_input in inputs.items():
        generator = generator_for_class(name)
        if not isinstance(generator, np.random.Generator):
            raise TypeError(
                f"generator_for_class({name!r}) gave {type(generator).__name__}: no operation of this package "
                "takes a source of randomness that is not a numpy.random.Generator"
            )
        if test_generator is not None and test_generator is generator:
            raise ValueError(
                "pre_selection takes a test generator distinct from the generators that draw the samples, and was "
                "given an input generator"
            )
        candidates = [
            _candidate(fit_input, setting, replicates, generator, routes, test_generator) for setting in settings
        ]
        fitted_models = [fitted for _, fitted in candidates]
        models = [_model_text(fitted) for fitted in fitted_models]
        class_records = []
        for position, (record, _) in enumerate(candidates):
            record["same_model_settings"] = [
                keys[other]
                for other, other_model in enumerate(models)
                if other != position and other_model == models[position]
            ]
            class_records.append(record)
        _publish_samples(class_records, fitted_models, fit_input, generator)
        records[name] = class_records
    if output is not None:
        write_diagnostics(output, records)
    return records


__all__ = [
    "ALPHA",
    "CALIBRATION_LABEL",
    "EMPIRICAL_DENOMINATOR",
    "FIGURE_SAMPLES",
    "LOW_POWER_STATEMENT",
    "MARGIN_NULL",
    "MARGIN_SAMPLES",
    "TAU_SAMPLES",
    "DiagnosticsError",
    "pre_selection",
    "setting_key",
    "write_diagnostics",
]
