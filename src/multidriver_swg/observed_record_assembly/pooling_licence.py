"""The pooling licence: which statistics two products disagree on, with the evidence for each, and the stop that follows.

Two products of one variable may be pooled only where their event statistics could come from one distribution. This
module computes that evidence and states it as the licence document, and it publishes the reader the workflow's stop
asks, so a statistic any test rejects stops the run until a person rules on it.

THE COMPARISON. `compare_two_samples` follows the legacy comparison of two distributions (`_utils.py:991-1055`): it
runs the battery of seven two-sample tests on the two full samples, which is the VERDICT OF RECORD, and on
`n_bootstrap` resamples of both, whose p-values it keeps whole and in draw order. The legacy function's verdict text
comes from the full samples and its resamples feed only the p-value plot, so resamples that disagree with each other
change no verdict. The resamples are two INDEPENDENT streams: the caller's generator spawns two children and sample
A's row picks come from the first, sample B's from the second, uniformly with replacement. Nothing here plots; the
figures are drawn in `figures` from this module's results.

THE DOCUMENT. `compose_licence` states four keys. `required_entries` lists `"{variable}.{pooling key}"` for every
statistic at least one full-sample test of at least one product pair rejects. `tests` has one row per variable,
pooling key, product pair and test, with the full-sample p-value and verdict. `draws` has the same row key with the
bootstrap p-values in draw order and the fraction of draws that reject. `annual_counts` has one row per variable and
product pair with the t-test of the yearly event-count differences.

THE KEY. A pooling ruling is keyed by `pooling_key(variable, key)`, `"{variable}_{key.segment}"`, because a ruling key
takes letters, digits, `_` and `-` only and a statistic's text form does not. That key is not the `frequency` table's
form, which keys a fit by a statistic segment and a separate duration, and no function here converts one into the
other.

THE READER. `licence_checkpoint_reader` returns every required entry whose pooling ruling is absent or whose decision is
not exactly `pool`, the affirmative value of the decision vocabulary. It tests the decision and not presence alone, so
a `do-not-pool` ruling keeps the run stopped.

Not established: that a rejected statistic should not be pooled. The licence reports where the samples differ; the
ruling is a person's.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast

import numpy as np
import pandas as pd
from scipy import stats

from multidriver_swg.combined_event_identification.statistics import StatisticKey
from multidriver_swg.generator_validation.shared_tests import (
    REJECT,
    TESTED,
    TWO_SAMPLE_FAIL_TO_REJECT,
    two_sample_tests,
)
from multidriver_swg.run_configuration.seed_contract import SeedGenerator
from multidriver_swg.run_configuration.selection_artifact import SelectionArtifact

__all__ = [
    "POOL",
    "AnnualCountComparison",
    "LicenceError",
    "StatisticComparison",
    "TwoSampleComparison",
    "TwoSampleOutcome",
    "annual_count_comparison",
    "annual_count_differences",
    "annual_event_counts",
    "compare_two_samples",
    "compose_licence",
    "licence_checkpoint_reader",
    "mean_is_zero_test",
    "pooling_key",
    "read_licence",
    "resample_picks",
    "two_sample_verdict",
    "write_licence",
]

# The affirmative decision of the pooling vocabulary (`pool` or `do-not-pool`); only this value releases the merge.
POOL = "pool"

# The verdict of a test the samples leave undefined, kept in place of a p-value.
UNAVAILABLE = "unavailable"

_LICENCE_KEYS = ("required_entries", "tests", "draws", "annual_counts")


class LicenceError(ValueError):
    """The licence document is not the form this module writes, or a comparison was asked of an input it cannot take."""


@dataclass(frozen=True)
class TwoSampleOutcome:
    """One test of the battery on one pair of samples: its verdict of record and its resamples' evidence.

    `p_value` and `verdict` are those of the two FULL samples, `reject` or `fail_to_reject` at the comparison's level.
    `draw_p_values` holds the test's p-value on each resample, in draw order, and `draw_rejection_fraction` the share of
    those resamples that reject at the same level.
    """

    test: str
    p_value: float
    verdict: str
    draw_p_values: tuple[float, ...]
    draw_rejection_fraction: float


@dataclass(frozen=True)
class TwoSampleComparison:
    """The battery's outcomes for one pair of samples, in the battery's order, with the settings that produced them."""

    outcomes: tuple[TwoSampleOutcome, ...]
    n_bootstrap: int
    n_per_sample: int
    alpha: float

    @property
    def rejected(self) -> bool:
        """Whether any test rejects on the full samples."""
        return any(outcome.verdict == REJECT for outcome in self.outcomes)

    def full_table(self) -> pd.DataFrame:
        """The full-sample results as the legacy table: `Test`, `p-value` and `Conclusion`, one row per test."""
        return pd.DataFrame(
            {
                "Test": [outcome.test for outcome in self.outcomes],
                "p-value": [outcome.p_value for outcome in self.outcomes],
                "Conclusion": [outcome.verdict for outcome in self.outcomes],
            }
        )

    def draw_table(self) -> pd.DataFrame:
        """The resamples' results as the legacy table: `Test`, `p-value` and `samp_id`, every test of draw 0, then of draw 1, and so on."""
        draws = len(self.outcomes[0].draw_p_values)
        return pd.DataFrame(
            {
                "Test": [outcome.test for _ in range(draws) for outcome in self.outcomes],
                "p-value": [outcome.draw_p_values[draw] for draw in range(draws) for outcome in self.outcomes],
                "samp_id": [draw for draw in range(draws) for _ in self.outcomes],
            }
        )


def resample_picks(
    rng: SeedGenerator, rows_a: int, rows_b: int, n_bootstrap: int, n_per_sample: int
) -> tuple[np.ndarray, np.ndarray]:
    """The row picks of every resample: two independent streams, each `(n_bootstrap, n_per_sample)` uniform picks with replacement.

    The caller's generator spawns two children and sample A's picks come from the first, sample B's from the second,
    so a resample's two row sets are independent of each other and each is uniform over its own sample's rows.
    """
    stream_a, stream_b = rng.spawn(2)
    return (
        stream_a.integers(0, rows_a, size=(n_bootstrap, n_per_sample)),
        stream_b.integers(0, rows_b, size=(n_bootstrap, n_per_sample)),
    )


def _battery(first: np.ndarray, second: np.ndarray, alpha: float) -> list[tuple[str, float, str]]:
    """The battery on two samples as `(test, p-value, verdict)` rows; a test the samples leave undefined is NaN and `unavailable`.

    A test is undefined on samples it cannot take, such as one observation per sample or a pair of constant samples:
    its row is kept in place with a NaN p-value and the verdict `unavailable`, and no other test is dropped.
    """
    table = two_sample_tests(first, second, alpha)
    return [
        (str(name), float(p_value), str(conclusion) if status == TESTED else UNAVAILABLE)
        for name, p_value, conclusion, status in zip(
            table["Test"], table["p-value"], table["Conclusion"], table["status"], strict=True
        )
    ]


def _rejection_fraction(p_values: np.ndarray, alpha: float) -> float:
    """The share of all draws that reject; an undefined p-value is not a rejection."""
    return float(np.mean(p_values < alpha))


def compare_two_samples(
    sample_a: Sequence[float] | np.ndarray | pd.Series,
    sample_b: Sequence[float] | np.ndarray | pd.Series,
    *,
    n_bootstrap: int,
    n_per_sample: int,
    alpha: float,
    rng: SeedGenerator,
) -> TwoSampleComparison:
    """Compare two samples by the battery of seven tests, on the full samples and on `n_bootstrap` resamples of each.

    The verdict of each test is that of the full samples at `alpha`. The resamples draw `n_per_sample` rows of each
    sample with replacement from the two streams `resample_picks` describes, and their p-values are kept whole, in draw
    order, beside the verdict: a resample that disagrees with the full samples changes no verdict.
    """
    first = np.asarray(sample_a, dtype=float)
    second = np.asarray(sample_b, dtype=float)
    if first.ndim != 1 or second.ndim != 1 or len(first) == 0 or len(second) == 0:
        raise LicenceError(
            f"a comparison takes two non-empty one-dimensional samples, and was given shapes {first.shape} and {second.shape}"
        )
    if n_bootstrap < 1 or n_per_sample < 1:
        raise LicenceError(
            f"a comparison draws at least one resample of at least one row, and was asked for n_bootstrap={n_bootstrap} and n_per_sample={n_per_sample}"
        )
    if not 0.0 < alpha < 1.0:
        raise LicenceError(f"the level of a comparison is strictly between 0 and 1, and was {alpha}")
    full = _battery(first, second, alpha)
    picks_a, picks_b = resample_picks(rng, len(first), len(second), n_bootstrap, n_per_sample)
    p_values = np.empty((n_bootstrap, len(full)))
    for draw in range(n_bootstrap):
        p_values[draw] = [p for _, p, _ in _battery(first[picks_a[draw]], second[picks_b[draw]], alpha)]
    outcomes = tuple(
        TwoSampleOutcome(
            test=name,
            p_value=p_value,
            verdict=verdict,
            draw_p_values=tuple(float(value) for value in p_values[:, position]),
            draw_rejection_fraction=_rejection_fraction(p_values[:, position], alpha),
        )
        for position, (name, p_value, verdict) in enumerate(full)
    )
    return TwoSampleComparison(outcomes, n_bootstrap, n_per_sample, alpha)


def two_sample_verdict(
    test: Callable[[np.ndarray | pd.Series, np.ndarray | pd.Series], Any],
    sample_a: np.ndarray | pd.Series,
    sample_b: np.ndarray | pd.Series,
    alpha: float,
) -> tuple[float, str]:
    """The p-value of one scipy two-sample `test` on two samples and its verdict at `alpha`: `reject` below it, `fail_to_reject` otherwise.

    This is the legacy single-test comparator (`_utils.py:2017-2025`): `test` is a callable returning an object with a
    `pvalue`, such as `scipy.stats.ranksums`.
    """
    p_value = float(test(sample_a, sample_b).pvalue)
    return p_value, (REJECT if p_value < alpha else TWO_SAMPLE_FAIL_TO_REJECT)


def annual_event_counts(starts: pd.Series, name: str) -> pd.Series:
    """The events that start in each calendar year, counted from the events' start instants and named `name`; years with no event are absent."""
    counts = starts.dt.year.value_counts().sort_index()
    counts.name = name
    return counts


def annual_count_differences(first: pd.Series, second: pd.Series) -> np.ndarray:
    """The second product's yearly event count minus the first's, over the years both hold an event, in year order."""
    return pd.concat([first, second], axis=1).dropna().diff(axis=1).iloc[:, 1].to_numpy()


def mean_is_zero_test(differences: np.ndarray, alpha: float) -> tuple[float, str]:
    """The one-sample t-test that the mean of `differences` is zero: its p-value and its verdict at `alpha`."""
    p_value = float(stats.ttest_1samp(differences, 0).pvalue)
    return p_value, (REJECT if p_value < alpha else TWO_SAMPLE_FAIL_TO_REJECT)


@dataclass(frozen=True)
class AnnualCountComparison:
    """The t-test of two products' yearly event-count differences for one variable."""

    variable: str
    products: tuple[str, str]
    p_value: float
    verdict: str


def annual_count_comparison(
    variable: str, products: tuple[str, str], starts: tuple[pd.Series, pd.Series], alpha: float
) -> AnnualCountComparison:
    """The annual-count comparison of one product pair, counting each product's event start years with no coverage filter.

    The test is the legacy one (`_b2_event_selection.py:386-411`): the yearly counts of both products, the years both
    hold an event, their differences, and the t-test that the mean difference is zero.
    """
    first, second = (annual_event_counts(series, product) for series, product in zip(starts, products, strict=True))
    p_value, verdict = mean_is_zero_test(annual_count_differences(first, second), alpha)
    return AnnualCountComparison(variable, products, p_value, verdict)


def pooling_key(variable: str, key: StatisticKey) -> str:
    """The ruling key of a statistic, `"{variable}_{key.segment}"`: `rain_trailing_mean_24h`, `surge_peak`."""
    return f"{variable}_{key.segment}"


@dataclass(frozen=True)
class StatisticComparison:
    """One statistic of one variable compared between one product pair."""

    variable: str
    key: StatisticKey
    products: tuple[str, str]
    comparison: TwoSampleComparison


def _finite_or_none(value: float) -> float | None:
    """`value`, or `None` (JSON `null`) when it is NaN or infinite, so an undefined p-value keeps its place in the document."""
    return value if np.isfinite(value) else None


def compose_licence(
    statistics: Sequence[StatisticComparison], annual_counts: Sequence[AnnualCountComparison]
) -> dict[str, object]:
    """The licence document of `statistics` and `annual_counts`: `required_entries`, `tests`, `draws` and `annual_counts`.

    A statistic is rejected when any full-sample test of any of its product pairs rejects, and each rejected statistic
    appears once in `required_entries` as `"{variable}.{pooling key}"`, in the order the statistics are given.
    """
    required: list[str] = []
    tests: list[dict[str, object]] = []
    draws: list[dict[str, object]] = []
    for entry in statistics:
        key = pooling_key(entry.variable, entry.key)
        if entry.comparison.rejected and f"{entry.variable}.{key}" not in required:
            required.append(f"{entry.variable}.{key}")
        identity = {"variable": entry.variable, "pooling_key": key, "products": list(entry.products)}
        for outcome in entry.comparison.outcomes:
            tests.append(
                {
                    **identity,
                    "test": outcome.test,
                    "p_value": _finite_or_none(outcome.p_value),
                    "verdict": outcome.verdict,
                }
            )
            draws.append(
                {
                    **identity,
                    "test": outcome.test,
                    "p_values": [_finite_or_none(value) for value in outcome.draw_p_values],
                    "rejection_fraction": _finite_or_none(outcome.draw_rejection_fraction),
                }
            )
    return {
        "required_entries": required,
        "tests": tests,
        "draws": draws,
        "annual_counts": [
            {
                "variable": count.variable,
                "products": list(count.products),
                "p_value": _finite_or_none(count.p_value),
                "verdict": count.verdict,
            }
            for count in annual_counts
        ],
    }


def write_licence(path: Path, document: Mapping[str, object]) -> None:
    """Write `document` to `path` as JSON, refusing one whose key set is not the licence's four keys."""
    _require_form(document)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(document, indent=2, allow_nan=False), encoding="utf-8")


def read_licence(path: Path) -> dict[str, object]:
    """Read the licence document at `path`, refusing a file that is not JSON or whose key set is not the licence's four keys."""
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as error:
        raise LicenceError(f"the licence document {path} is not JSON: {error}") from error
    _require_form(document)
    return document


def _require_form(document: object) -> None:
    """Refuse a document that is not a mapping of exactly the four licence keys with a text list for `required_entries`."""
    if not isinstance(document, Mapping) or set(document) != set(_LICENCE_KEYS):
        keys = sorted(map(str, document)) if isinstance(document, Mapping) else type(document).__name__
        raise LicenceError(f"the licence document's keys are {keys}: the form carries exactly {list(_LICENCE_KEYS)}")
    entries = document["required_entries"]
    if not isinstance(entries, list) or not all(isinstance(entry, str) and entry.count(".") == 1 for entry in entries):
        raise LicenceError(
            f"the licence key 'required_entries' is {entries!r}: it is a list of '{{variable}}.{{pooling key}}' strings"
        )
    for entry in entries:
        variable, _, statistic = entry.partition(".")
        if not variable.strip() or not statistic.strip():
            raise LicenceError(f"the licence entry {entry!r} is not two non-empty dot-separated parts")


def licence_checkpoint_reader(path: Path, selection: SelectionArtifact | None) -> tuple[str, ...]:
    """The licence's required entries the selection has not released: no ruling, or a decision other than exactly `pool`.

    `path` is the licence document the row wrote and `selection` is the run's selection, or `None`, in which case every
    entry is unreleased. An empty result lets the run continue past the licence. The entry's ruling key is the text
    after its first dot, the pooling key.
    """
    entries = cast("list[str]", read_licence(path)["required_entries"])
    if selection is None:
        return tuple(entries)
    unreleased = []
    for entry in entries:
        ruling = selection.pooling_ruling(entry.partition(".")[2])
        if ruling is None or ruling.decision != POOL:
            unreleased.append(entry)
    return tuple(unreleased)
