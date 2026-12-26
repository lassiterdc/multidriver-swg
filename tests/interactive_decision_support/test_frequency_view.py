"""The frequency view over records the fitting system writes: its identifiers, its columns and its three panels."""

from __future__ import annotations

import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import numpy as np
import pytest
from scipy import stats

from multidriver_swg.combined_event_identification.statistics import StatisticKey
from multidriver_swg.event_frequency_assessment.artifact import write
from multidriver_swg.event_frequency_assessment.fit import AnnualMaximaFit, FittedStatistic, fit_statistic
from multidriver_swg.event_frequency_assessment.sample import AnnualMaximaSample, PeaksOverThresholdSample
from multidriver_swg.interactive_decision_support import candidates
from multidriver_swg.interactive_decision_support.adapters.frequency import ADAPTER, FrequencyViewError
from multidriver_swg.interactive_decision_support.figures import frequency as figure_module
from multidriver_swg.interactive_decision_support.figures.marginal import gringorten

RECORD = "a" * 64
INTERVAL = "record_year_bootstrap"
ONE_METHOD = StatisticKey.parse("window_mean@24h")
BOTH_METHODS = StatisticKey.parse("window_mean@1h")
YEARS = 40


def _values() -> np.ndarray:
    return np.asarray(
        stats.genextreme.rvs(0.05, loc=30.0, scale=8.0, size=YEARS, random_state=np.random.default_rng(3))
    )


def _annual(key: StatisticKey, year_rule: str) -> FittedStatistic:
    """An annual-maxima fit whose censoring level leaves half the record years censored."""
    values = _values()
    sample = AnnualMaximaSample(
        years=YEARS, maxima=tuple(float(value) for value in values), c0=float(np.median(values))
    )
    return fit_statistic(
        sample,
        record_id=RECORD,
        key=key,
        method="annual_maxima",
        year_rule=year_rule,
        interval_method=INTERVAL,
        replicates=0,
        min_valid_share=0.5,
        plotting_convention=(0.44, 0.44),
    )


def _peaks(key: StatisticKey) -> FittedStatistic:
    excesses = np.asarray(stats.genpareto.rvs(0.1, scale=5.0, size=YEARS, random_state=np.random.default_rng(4)))
    sample = PeaksOverThresholdSample(years=YEARS, threshold=20.0, by_year=tuple((float(value),) for value in excesses))
    return fit_statistic(
        sample,
        record_id=RECORD,
        key=key,
        method="peaks_over_threshold",
        interval_method=INTERVAL,
        replicates=0,
        min_valid_share=0.5,
        plotting_convention=(0.44, 0.44),
    )


def _written(tmp_path: Path, *fits: FittedStatistic) -> tuple[Path, dict[str, Any]]:
    path = tmp_path / "exceedance_fits.json"
    write(path, record=RECORD, interval_method=INTERVAL, fits=fits)
    return path, {path.name: json.loads(path.read_text(encoding="utf-8"))}


def test_the_identifiers_are_the_domain_the_apply_command_reads(tmp_path: Path) -> None:
    path, records = _written(
        tmp_path, _annual(ONE_METHOD, "censored"), _annual(BOTH_METHODS, "censored"), _peaks(BOTH_METHODS)
    )

    offered: dict[tuple[str, ...], set[str]] = {}
    for candidate in ADAPTER.candidates(records):
        offered.setdefault(candidate.key, set()).add(candidate.identifier)

    assert offered == {
        ("window_mean", "24h"): {"genextreme"},
        ("window_mean", "1h"): {"annual_maxima:genextreme", "peaks_over_threshold:genpareto"},
    }
    domains = candidates.CANDIDATE_READERS["frequency"]({path.name: path})
    assert offered == {key: set(domain.members) for key, domain in domains.items()}


def test_every_offered_candidate_has_its_columns_and_the_figure_its_unit_names(tmp_path: Path) -> None:
    _, records = _written(tmp_path, _annual(BOTH_METHODS, "censored"), _peaks(BOTH_METHODS))
    entries = records["exceedance_fits.json"]["fits"]

    offered = ADAPTER.candidates(records)
    for candidate in offered:
        method = candidate.identifier.partition(":")[0]
        (entry,) = [item for item in entries if item["method"] == method]
        assert dict(candidate.metrics) == {
            **entry["measures"],
            "estimator": entry["estimator"],
            "sample_size": len(entry["fitted_sample"]),
            **{f"return_level_{item['period']}": item["level"] for item in entry["return_levels"]},
        }
    named = set()
    for unit in ADAPTER.comparison_units(records):
        variants = unit.figure_inputs["variants"]
        assert isinstance(variants, Mapping)
        named.add(Path(variants["fit"]).name)
    figures = figure_module.render_frequency(records)
    assert set(figures) == named and len(named) == len(offered) == 2


@pytest.mark.parametrize("year_rule", ["censored", "mixture", "candidate_maxima", None])
def test_the_quantile_panel_ranks_the_sample_as_its_method_and_year_rule_estimated_it(
    tmp_path: Path, year_rule: str | None
) -> None:
    fitted = _peaks(ONE_METHOD) if year_rule is None else _annual(ONE_METHOD, year_rule)
    _, records = _written(tmp_path, fitted)
    (entry,) = records["exceedance_fits.json"]["fits"]
    record: dict = {}

    figure_module.frequency(
        entry["fitted_sample"],
        method=entry["method"],
        law=entry["fit"],
        family=entry["family"],
        return_levels=entry["return_levels"],
        title="fit",
        record=record,
    )

    count = len(fitted.observations)
    within = gringorten(np.arange(count))
    if year_rule == "censored":
        assert count < YEARS
        expected = gringorten(np.arange(YEARS))[YEARS - count :]
    elif year_rule == "mixture":
        assert isinstance(fitted.fit, AnnualMaximaFit)
        below = fitted.fit.probability(fitted.fit.c0)
        expected = below + (1.0 - below) * within
    else:
        expected = within
    np.testing.assert_allclose(record["probabilities"], expected)
    np.testing.assert_allclose(record["sample"], np.sort(fitted.observations))
    np.testing.assert_allclose(record["quantiles"], [fitted.fit.quantile(float(share)) for share in expected])
    assert record["periods"] == [item["period"] for item in entry["return_levels"]]


@pytest.mark.parametrize("year_rule", ["censored", "mixture"])
def test_the_histogram_and_the_fitted_density_are_on_one_scale(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, year_rule: str
) -> None:
    """A sample that holds only the years above `c0` covers only the density's mass above `c0`.

    The histogram's area is therefore the area the drawn curve puts above `c0`, whichever of the two is rescaled.
    """
    fitted = _annual(ONE_METHOD, year_rule)
    assert isinstance(fitted.fit, AnnualMaximaFit)
    _, records = _written(tmp_path, fitted)
    drawn: list[Any] = []
    monkeypatch.setattr(figure_module, "svg_text", lambda figure, _salt: drawn.append(figure) or "")

    figure_module.render_frequency(records)

    density = drawn[0].axes[0]
    histogram_area = sum(bar.get_width() * bar.get_height() for bar in density.patches)
    grid, curve = density.lines[0].get_data()
    peak = int(np.argmax(curve))
    scale = curve[peak] / stats.genextreme.pdf(grid[peak], *fitted.fit.parameters)
    curve_area_above_c0 = scale * (1.0 - fitted.fit.probability(fitted.fit.c0))
    assert histogram_area == pytest.approx(curve_area_above_c0, rel=0.05)


def test_a_method_and_year_rule_with_no_plotting_row_is_refused_by_name() -> None:
    with pytest.raises(FrequencyViewError, match="'peaks_over_threshold' with the year rule 'censored'"):
        figure_module.plotting_probabilities("peaks_over_threshold", {"year_rule": "censored"}, "genpareto", 3)
