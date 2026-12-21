"""Test that the pooling licence preserves evidence and requires consent."""

import json
from pathlib import Path

import numpy as np
import pytest
from scipy import stats

from multidriver_swg.combined_event_identification.commensurability import modelled_statistics
from multidriver_swg.combined_event_identification.statistics import StatisticKey
from multidriver_swg.observed_record_assembly.pooling_licence import (
    StatisticComparison,
    compare_two_samples,
    compose_licence,
    licence_checkpoint_reader,
    write_licence,
)
from multidriver_swg.run_configuration.selection_artifact import load_selection


def test_licence_keeps_the_full_sample_verdict_and_every_draw_in_order(tmp_path: Path) -> None:
    """A rejecting draw never changes the full-sample verdict, and pair evidence stays distinct and ordered."""
    first = np.arange(8, dtype=float)
    overlapping = np.arange(8, dtype=float) + 4
    disjoint = np.arange(8, dtype=float) + 20
    alpha, n_bootstrap, n_per_sample, seed = 0.25, 24, 4, 619
    key = StatisticKey("trailing_mean", "24h")
    comparisons = []
    for name, second in (("gauge", overlapping), ("reanalysis", disjoint)):
        comparison = compare_two_samples(
            first,
            second,
            n_bootstrap=n_bootstrap,
            n_per_sample=n_per_sample,
            alpha=alpha,
            rng=np.random.default_rng(seed),
        )
        comparisons.append(StatisticComparison("rain", key, ("radar", name), comparison))

    path = tmp_path / "licence.json"
    write_licence(path, compose_licence(comparisons, ()))
    licence = json.loads(path.read_text(encoding="utf-8"))

    assert licence["required_entries"] == ["rain.rain_trailing_mean_24h"]
    tests = [row for row in licence["tests"] if row["test"] == "Kolmogorov-Smirnov"]
    draws = [row for row in licence["draws"] if row["test"] == "Kolmogorov-Smirnov"]
    assert len(tests) == len(draws) == 2
    tests_by_pair = {tuple(row["products"]): row for row in tests}
    draws_by_pair = {tuple(row["products"]): row for row in draws}
    for name, second, verdict in (("gauge", overlapping, "fail_to_reject"), ("reanalysis", disjoint, "reject")):
        identity = {
            "variable": "rain",
            "pooling_key": "rain_trailing_mean_24h",
            "products": ["radar", name],
            "test": "Kolmogorov-Smirnov",
        }
        stream_a, stream_b = np.random.default_rng(seed).spawn(2)
        picks_a = stream_a.integers(len(first), size=(n_bootstrap, n_per_sample))
        picks_b = stream_b.integers(len(second), size=(n_bootstrap, n_per_sample))
        expected_draws = [stats.ks_2samp(first[a], second[b]).pvalue for a, b in zip(picks_a, picks_b, strict=True)]
        rejection_fraction = np.mean(np.asarray(expected_draws) < alpha)
        if name == "gauge":
            assert 0 < rejection_fraction < 1
        assert tests_by_pair["radar", name] == {
            **identity,
            "p_value": pytest.approx(stats.ks_2samp(first, second).pvalue),
            "verdict": verdict,
        }
        assert draws_by_pair["radar", name] == {
            **identity,
            "p_values": pytest.approx(expected_draws),
            "rejection_fraction": pytest.approx(rejection_fraction),
        }


def test_only_affirmative_pooling_rulings_release_required_statistics(tmp_path: Path) -> None:
    """A duration-bearing pooling key and the corresponding frequency choice have independent meanings."""
    licence = tmp_path / "licence.json"
    absent, denied, approved = (
        "rain.rain_trailing_mean_1h",
        "rain.rain_trailing_mean_12h",
        "rain.rain_trailing_mean_24h",
    )
    licence.write_text(
        json.dumps({"required_entries": [absent, denied, approved], "tests": [], "draws": [], "annual_counts": []}),
        encoding="utf-8",
    )
    selection_path = tmp_path / "selection.toml"
    selection_path.write_text(
        'rule = "modelled-selection:4"\n\n'
        "[frequency.rain_trailing_mean]\n"
        '"24h" = { family = "genextreme", method = "annual-maxima" }\n\n'
        "[pooling.rain_trailing_mean_12h]\n"
        'decision = "do-not-pool"\nwriter = "test"\n\n'
        "[pooling.rain_trailing_mean_24h]\n"
        'decision = "pool"\nwriter = "test"\n\n'
        '[stamp.inputs]\nsource = "test"\n\n'
        "[stamp.seeds]\n\n"
        "[stamp.identities.swg]\n"
        'system = "swg"\nimplementation = "test"\ncode_version = "0"\n'
        'package_versions = { numpy = "2.6.0" }\n',
        encoding="utf-8",
    )
    selection = load_selection(selection_path)

    assert modelled_statistics(selection.frequency)["rain"] == {StatisticKey("trailing_mean", "24h")}
    assert licence_checkpoint_reader(licence, None) == (absent, denied, approved)
    assert licence_checkpoint_reader(licence, selection) == (absent, denied)
