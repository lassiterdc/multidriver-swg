"""The new side of the legacy units that generator-validation registers, called by the equivalence tests.

Each function below is the registered callable of one unit: `callable(part, inputs)`, where `inputs` holds the fixtures
the unit's lift reads. It produces the components of the unit's output that this system's tests compute, packed the way
the unit's lift packs them.

The seven units here are the legacy nearest-rank quantile lookup, the legacy common-density percentiles, the legacy
statistic histogram figure, the legacy Kendall-tau Monte Carlo test, the legacy per-pair copula-fit evaluation, the
legacy battery of two-sample tests and the legacy cell that tests each pair of real-space statistics of each copula
source. Their new sides are `_nearest_rank`, the shared kernel densities of `figures._pair_density`, the histogram
panel of `figures._histogram_panel`, `pairwise_tau_test`, `figures.pair_figure` and `two_sample_tests`; the dependence
model also imports the shared tests, so the equivalence tests run the shared code itself. The battery's result now
carries eleven columns, so its registration reduces the table to the legacy three columns the equivalence test
compares. The current tau result's p-value is the two-sided Monte Carlo p-value and its decision is absent on a nominal
reference, so the tau registrations read the legacy-only nearest-rank score and decision from the registered
`pre_refactor` side `legacy_monte_carlo_tau_test`; the current percentile and decision are never equated with the
legacy nearest-rank value. The tau test draws through a function the caller supplies; each callable below supplies the
draws the unit's lift stands in for, so that the results compare exactly:

- a draw from the fitted vine takes the next seed of one generator built from the committed fixture `seed`, one seed
  per draw in call order, which is the stream the lift gives each legacy `simulate` call that names no seed;
- a bootstrap draw resamples the simulated table with that generator. The legacy bootstrap names no seed, so the
  lift declares its results as depending on the draw and the equivalence test drops them by name, and compares the
  observed tau.

The histogram panel titles follow the draw the figure charts: `monte_carlo` for a fitted-copula draw and `bootstrap`
for a resample, as the legacy helper's `sim_type` does. The cell of the last unit runs
`figures.pairwise_realspace_comparison` once for each source it does not skip, composing the legacy folder and file
path here and recording the folder request and each saved figure without writing anything, and packs the last
source's pair table, the folders asked for and each saved figure's contents the way the unit's lift packs them.
"""

from __future__ import annotations

import dataclasses
import itertools

import matplotlib.colors
import matplotlib.patches
import numpy
import pandas
import pyvinecopulib
import xarray
from matplotlib.figure import Figure

from multidriver_swg.dispatch import SideSelection, function_for
from multidriver_swg.generator_validation import figures
from multidriver_swg.generator_validation.routes import resolve_routes
from multidriver_swg.generator_validation.shared_tests import (
    TauTestResult,
    _nearest_rank,
    bootstrap_draw,
    pairwise_tau_test,
    two_sample_tests,
)
from tests.correspondence.binding import registers

# The equivalence tests compare the legacy run, so the tau registration reads its legacy-only quantities from the
# registered `pre_refactor` side. The explicit fixture routes select the named defaults, since the tau statistic
# requires an explicit selection after the activation boundary.
TAU_PAIR = "generator-validation.pairwise-tau-test"
PRE_REFACTOR = SideSelection(default_side="pre_refactor")
FIXTURE_ROUTES = resolve_routes({"tau_statistic": "kendall_tau_b"})

# The vine library draws on one thread by default; naming it keeps the draw the same if a later version changes that.
DRAW_THREADS = 1
DRAW_LAW = "draw-law"

# The pairs of columns and the significance levels of the lift's three copula calls, and its bootstrap call.
COPULA_CALLS = ((0, 1, 0.6), (0, 1, 0.0), (0, 1, 1.0), (1, 2, 0.3), (0, 2, 0.3), (0, 2, 1.0))
BOOTSTRAP_CALL = (0, 2, 0.6)
SAMPLES_DRAWN = 30
TWO_SAMPLE_LEVELS = (0.05, 0.5)

# The percentiles of the common-density lookup, the histogram figure's geometry, and the per-pair evaluation's settings.
DENSITY_PERCENTILES = (98, 80)
HISTOGRAM_FIGSIZE = (8, 6)
HISTOGRAM_DPI = 300
HISTOGRAM_OBSERVATIONS = 30
HISTOGRAM_TITLE = "observed vs. stochastically simulated rain events"
EVALUATION_ALPHA = 0.05
EVALUATION_SAMPLES = 6
EVALUATION_DENSITY_SAMPLES = 200
EVALUATION_TITLE = "observed vs. stochastically simulated"
EVALUATION_DIRECTORY = "plots/"
EVALUATION_SAVE_OPTIONS = {"bbox_inches": "tight"}


def _vine_draw(fitted: pyvinecopulib.Vinecop, columns: pandas.Index):
    """A draw function over the fitted vine: the next seed of the caller's generator for each draw, named columns."""

    def draw(rows: int, generator: numpy.random.Generator) -> pandas.DataFrame:
        """`rows` rows from the vine, seeded from `generator` the way the lift seeds each simulate call."""
        seeds = [int(generator.integers(1, 2**31 - 1))]
        table = pandas.DataFrame(fitted.sample(rows, seeds=seeds, num_threads=DRAW_THREADS))
        table.columns = columns
        return table

    return draw


class _SeededVine:
    """The fitted vine as the legacy tau side reads it, each draw seeded from the generator it is given."""

    def __init__(self, fitted: pyvinecopulib.Vinecop, generator: numpy.random.Generator):
        self._fitted = fitted
        self._generator = generator

    def simulate(self, n: int, num_threads: int = DRAW_THREADS, seeds=None):
        """`n` rows from the vine, seeded from the next seed of `generator` the way the lift seeds each call."""
        if seeds is None:
            seeds = [int(self._generator.integers(1, 2**31 - 1))]
        return self._fitted.sample(n, seeds=list(seeds), num_threads=num_threads)


def _figure_record(figure) -> dict:
    """What a figure holds: its size, super title and, for each axes, titles, labels, limits, bars, lines, texts, legend and scatter points."""
    axes_records = []
    for axes in figure.axes:
        legend = axes.get_legend()
        bars = [b for b in axes.patches if isinstance(b, matplotlib.patches.Rectangle)]
        axes_records.append(
            {
                "title": axes.get_title(),
                "xlabel": axes.get_xlabel(),
                "ylabel": axes.get_ylabel(),
                "xlim": [float(v) for v in axes.get_xlim()],
                "ylim": [float(v) for v in axes.get_ylim()],
                "bars": [
                    (float(b.get_x()), float(b.get_width()), float(b.get_height()), float(b.get_alpha() or 0.0))
                    for b in bars
                ],
                "colours": [matplotlib.colors.to_hex(b.get_facecolor()) for b in bars],
                "lines": [(line.get_linestyle(), float(line.get_xdata()[0])) for line in axes.lines],
                "texts": [
                    f"{t.get_text()}|{[float(v) for v in t.get_position()]}|{float(t.get_fontsize())}"
                    for t in axes.texts
                ],
                "legend": [] if legend is None else [t.get_text() for t in legend.get_texts()],
                "scatter": [
                    float(v)
                    for c in axes.collections
                    if type(c).__name__ == "PathCollection"
                    for v in numpy.asarray(c.get_offsets(), dtype=float).ravel()
                ],
                "n_collections": len(axes.collections),
            }
        )
    return {
        "suptitle": figure._suptitle.get_text() if figure._suptitle is not None else "",
        "size": [float(v) for v in figure.get_size_inches()] + [float(figure.get_dpi())],
        "axes": axes_records,
    }


def _pack_figure(data, tag, figure, prefix=""):
    """Add one figure's record to `data` as numbered components; `prefix` names a draw-dependent group."""
    data[f"{tag}__{prefix}suptitle"] = ((), figure["suptitle"])
    data[f"{tag}__{prefix}size"] = (f"{tag}__size_field", numpy.asarray(figure["size"], dtype=float))
    for index, axes in enumerate(figure["axes"]):
        name = f"{tag}__ax{index}"
        data[f"{name}__title"] = ((), axes["title"])
        data[f"{name}__labels"] = (f"{name}__label", numpy.asarray([axes["xlabel"], axes["ylabel"]], dtype=str))
        data[f"{name}__lims"] = (
            (f"{name}__lim", "bound"),
            numpy.asarray([axes["xlim"], axes["ylim"]], dtype=float),
        )
        data[f"{name}__bars"] = (
            (f"{name}__bar", "bar_field"),
            numpy.asarray(axes["bars"], dtype=float).reshape(-1, 4),
        )
        data[f"{name}__colours"] = (f"{name}__bar", numpy.asarray(axes["colours"], dtype=str))
        data[f"{name}__lines"] = (f"{name}__line", numpy.asarray([f"{s}|{x}" for s, x in axes["lines"]], dtype=str))
        data[f"{name}__texts"] = (f"{name}__text", numpy.asarray(axes["texts"], dtype=str))
        data[f"{name}__legend"] = (f"{name}__entry", numpy.asarray(axes["legend"], dtype=str))
        data[f"{name}__scatter"] = (f"{name}__point", numpy.asarray(axes["scatter"], dtype=float))
        data[f"{name}__n_collections"] = ((), axes["n_collections"])


@registers(unit="_utils.py:597-604")
def quantile_of_nearest_value(part, inputs):
    """The quantile rank of the sample member nearest each probe: inside, on a member, beyond both ends and tied."""
    sample = inputs["gv_samples"]["sample1"]
    tied = pandas.Series([1.0, 2.0, 2.0, 3.0, 5.0])
    probes = (
        ("inside", sample, float(sample.median())),
        ("member", sample, float(sample.iloc[7])),
        ("below", sample, float(sample.min()) - 1.0),
        ("above", sample, float(sample.max()) + 1.0),
        ("tied", tied, 2.0),
        ("between_tied", tied, 3.9),
    )
    return pandas.Series({name: float(_nearest_rank(series, value)) for name, series, value in probes}, dtype=float)


@registers(unit="_utils.py:605-660")
def common_density_percentiles(part, inputs):
    """The common maximum density and the two difference percentiles over every pair, for a high and a low percentile."""
    observed, simulated = inputs["gv_copula_obs"], inputs["gv_copula_sim"]
    z_obs_values: list[numpy.ndarray] = []
    z_sim_values: list[numpy.ndarray] = []
    differences: list[numpy.ndarray] = []
    for first, second in itertools.combinations(observed.columns, 2):
        _, _, z_obs, z_sim, _, _ = figures._pair_density(observed, simulated, first, second)
        z_obs_values.append(z_obs.ravel())
        z_sim_values.append(z_sim.ravel())
        differences.append((z_obs - z_sim).ravel())
    all_z_obs = numpy.concatenate(z_obs_values)
    all_z_sim = numpy.concatenate(z_sim_values)
    all_diffs = numpy.concatenate(differences)
    values: dict[str, float] = {}
    for percentile in DENSITY_PERCENTILES:
        values[f"z_max_{percentile}"] = float(numpy.percentile(numpy.concatenate([all_z_obs, all_z_sim]), percentile))
        values[f"diff_min_{percentile}"] = float(numpy.percentile(all_diffs, 100 - percentile))
        values[f"diff_max_{percentile}"] = float(numpy.percentile(all_diffs, percentile))
    return pandas.Series(values, dtype=float)


@registers(unit="_utils.py:661-717")
def statistic_histogram_figure(part, inputs):
    """The six statistic histograms: five kept open for each percentile suffix and draw kind, one saved and cleared."""
    taus = inputs["gv_samples"]["taus"]
    data = {}
    calls = (
        ("monte_carlo", 0.21, "fail to reject"),
        ("bootstrap", 0.32, "fail to reject"),
        ("monte_carlo", 0.43, "fail to reject"),
        ("bootstrap", 0.55, "fail to reject"),
        ("monte_carlo", 0.12, "reject"),
    )
    for number, (draw_kind, pvalue, result) in enumerate(calls):
        figure = Figure(figsize=HISTOGRAM_FIGSIZE, dpi=HISTOGRAM_DPI)
        axis = figure.subplots(1, 1)
        figures._histogram_panel(
            axis,
            TauTestResult(
                columns=("a", "b"),
                observed_tau=float(taus.iloc[3]),
                simulated_taus=taus,
                p_value=pvalue,
                result=result,
            ),
            EVALUATION_ALPHA,
            HISTOGRAM_OBSERVATIONS,
            len(taus),
            HISTOGRAM_TITLE,
            draw_kind=draw_kind,
        )
        _pack_figure(data, f"open{number}", _figure_record(figure))
    saved_figure = Figure(figsize=HISTOGRAM_FIGSIZE, dpi=HISTOGRAM_DPI)
    saved_axis = saved_figure.subplots(1, 1)
    figures._histogram_panel(
        saved_axis,
        TauTestResult(
            columns=("a", "b"),
            observed_tau=float(taus.iloc[5]),
            simulated_taus=taus,
            p_value=0.5,
            result="fail to reject",
        ),
        0.1,
        HISTOGRAM_OBSERVATIONS,
        len(taus),
        "saved",
        draw_kind="monte_carlo",
    )
    saved = [("plots/tau.png", repr(sorted(EVALUATION_SAVE_OPTIONS.items())), _figure_record(saved_figure))]
    data["n_saved"] = ((), len(saved))
    for number, (path, kwargs, record) in enumerate(saved):
        data[f"saved{number}__path"] = ((), path)
        data[f"saved{number}__kwargs"] = ((), kwargs)
        _pack_figure(data, f"saved{number}", record)
    return xarray.Dataset(data)


@registers(unit="_utils.py:718-746")
def kendall_tau_monte_carlo_test(part, inputs):
    """The results of the tau test on the lift's three copula pairs and one bootstrapped pair, or the bootstrap's picks.

    Without a part, the value is the dataset of the lift: for each of six copula calls the result, p-value, simulated
    taus and observed tau, and for the bootstrap call the observed tau and the three components that depend on its
    unseeded draw. The legacy-only result and p-value are read from the registered `pre_refactor` side, because the
    current side publishes a two-sided Monte Carlo p-value and no decision on a nominal reference, and the current
    percentile and decision are never equated with the legacy nearest-rank value; the observed tau and simulated taus
    come from the current side, seeded in lockstep with the legacy side. With the draw-law part, the value is the
    positions of the rows the new bootstrap routine picks in `inputs["draws"]` resamples of one row each, as one
    array of integers below the row count of the simulated table; the position is carried as a column of the table
    so that each picked row is read back from the draw.
    """
    generator = numpy.random.default_rng(int(inputs["seed"]))
    observed, simulated = inputs["gv_copula_obs"], inputs["gv_copula_sim"]
    if part == DRAW_LAW:
        positioned = simulated.reset_index(drop=True).assign(position=numpy.arange(len(simulated)))
        picked = bootstrap_draw(positioned)(int(inputs["draws"]), generator)
        return picked["position"].to_numpy(dtype=int)
    fitted = pyvinecopulib.Vinecop.from_json(str(inputs["gv_vinecop_json"][0]))
    draw = _vine_draw(fitted, observed.columns)
    legacy_generator = numpy.random.default_rng(int(inputs["seed"]))
    legacy = function_for(TAU_PAIR, PRE_REFACTOR)
    data = {}
    for number, (first, second, alpha) in enumerate(COPULA_CALLS):
        (result,) = pairwise_tau_test(
            observed.iloc[:, [first, second]], draw, SAMPLES_DRAWN, alpha, generator, routes=FIXTURE_ROUTES
        )
        legacy_result, legacy_pvalue, _legacy_taus, _legacy_tau_obs = legacy(
            observed,
            first,
            second,
            cop_fitted=_SeededVine(fitted, legacy_generator),
            n_samples=SAMPLES_DRAWN,
            alpha=alpha,
        )
        data[f"copula{number}__result"] = ((), legacy_result)
        data[f"copula{number}__pvalue"] = ((), float(legacy_pvalue))
        data[f"copula{number}__taus"] = (f"copula{number}__sample", result.simulated_taus.to_numpy(dtype=float))
        data[f"copula{number}__tau_obs"] = ((), float(result.observed_tau))
    first, second, alpha = BOOTSTRAP_CALL
    (result,) = pairwise_tau_test(
        observed.iloc[:, [first, second]],
        bootstrap_draw(simulated),
        SAMPLES_DRAWN,
        alpha,
        generator,
        routes=FIXTURE_ROUTES,
    )
    data["bootstrap__tau_obs"] = ((), float(result.observed_tau))
    return xarray.Dataset(data)


@registers(unit="_utils.py:747-856")
def copula_fit_tau_evaluation(part, inputs):
    """The per-pair evaluation with a fitted vine copula and with a bootstrapped simulated table: the results and figures."""
    seed = int(inputs["seed"])
    observed = inputs["gv_copula_obs"]
    simulated_pool = inputs["gv_copula_sim"]
    fitted = pyvinecopulib.Vinecop.from_json(str(inputs["gv_vinecop_json"][0]))
    seed_stream = numpy.random.default_rng(seed)
    density_seed = int(seed_stream.integers(1, 2**31 - 1))
    density_simulated = pandas.DataFrame(
        fitted.sample(EVALUATION_DENSITY_SAMPLES, seeds=[density_seed], num_threads=DRAW_THREADS)
    )
    density_simulated.columns = observed.columns
    legacy_stream = numpy.random.default_rng(seed)
    int(legacy_stream.integers(1, 2**31 - 1))
    current_results = pairwise_tau_test(
        observed,
        _vine_draw(fitted, observed.columns),
        EVALUATION_SAMPLES,
        EVALUATION_ALPHA,
        seed_stream,
        routes=FIXTURE_ROUTES,
    )
    legacy = function_for(TAU_PAIR, PRE_REFACTOR)
    seeded_vine = _SeededVine(fitted, legacy_stream)
    legacy_results = [
        legacy(
            observed,
            first,
            second,
            cop_fitted=seeded_vine,
            n_samples=EVALUATION_SAMPLES,
            alpha=EVALUATION_ALPHA,
        )
        for first, second in itertools.combinations(range(len(observed.columns)), 2)
    ]
    data = {}
    data["copula__var1"] = ("copula__pair", numpy.asarray([r.columns[0] for r in current_results], dtype=str))
    data["copula__var2"] = ("copula__pair", numpy.asarray([r.columns[1] for r in current_results], dtype=str))
    data["copula__obs_kendalltau"] = (
        "copula__pair",
        numpy.asarray([r.observed_tau for r in current_results], dtype=float),
    )
    data["copula__mc_result"] = (
        "copula__pair",
        numpy.asarray([legacy_result for legacy_result, _p, _t, _o in legacy_results], dtype=str),
    )
    data["copula__mc_pvalue"] = (
        "copula__pair",
        numpy.asarray([float(legacy_pvalue) for _r, legacy_pvalue, _t, _o in legacy_results], dtype=float),
    )
    data["copula__lowerbound"] = (
        "copula__pair",
        numpy.asarray([float(r.simulated_taus.quantile(EVALUATION_ALPHA / 2)) for r in current_results], dtype=float),
    )
    data["copula__upperbound"] = (
        "copula__pair",
        numpy.asarray(
            [float(r.simulated_taus.quantile(1 - EVALUATION_ALPHA / 2)) for r in current_results], dtype=float
        ),
    )
    colour_top = figures.colour_scale_top(observed, density_simulated)
    saved = []
    for current, (legacy_result, legacy_pvalue, _legacy_taus, _legacy_tau_obs) in zip(
        current_results, legacy_results, strict=True
    ):
        charted = dataclasses.replace(current, p_value=float(legacy_pvalue), result=legacy_result)
        figure = figures.pair_figure(
            observed,
            density_simulated,
            charted,
            alpha=EVALUATION_ALPHA,
            samples=EVALUATION_SAMPLES,
            title=EVALUATION_TITLE,
            colour_top=colour_top,
            draw_kind="monte_carlo",
        )
        path = f"{EVALUATION_DIRECTORY}contours_{current.columns[0]}_vs_{current.columns[1]}.png"
        saved.append((path, repr(sorted(EVALUATION_SAVE_OPTIONS.items())), _figure_record(figure)))
    data["copula__n_figures"] = ((), len(saved))
    for number, (path, kwargs, record) in enumerate(saved):
        tag = f"copula_fig{number}"
        data[f"{tag}__path"] = ((), path)
        data[f"{tag}__kwargs"] = ((), kwargs)
        _pack_figure(data, tag, record)

    bootstrap_generator = numpy.random.default_rng(0)
    bootstrap_results = pairwise_tau_test(
        observed,
        bootstrap_draw(simulated_pool),
        EVALUATION_SAMPLES,
        EVALUATION_ALPHA,
        bootstrap_generator,
        routes=FIXTURE_ROUTES,
    )
    data["bootstrap__var1"] = ("bootstrap__pair", numpy.asarray([r.columns[0] for r in bootstrap_results], dtype=str))
    data["bootstrap__var2"] = ("bootstrap__pair", numpy.asarray([r.columns[1] for r in bootstrap_results], dtype=str))
    data["bootstrap__obs_kendalltau"] = (
        "bootstrap__pair",
        numpy.asarray([r.observed_tau for r in bootstrap_results], dtype=float),
    )
    data["bootstrap__draw_mc_result"] = (
        "bootstrap__pair",
        numpy.asarray(["" if r.result is None else r.result for r in bootstrap_results], dtype=str),
    )
    data["bootstrap__draw_mc_pvalue"] = (
        "bootstrap__pair",
        numpy.asarray([numpy.nan if r.p_value is None else float(r.p_value) for r in bootstrap_results], dtype=float),
    )
    data["bootstrap__draw_lowerbound"] = (
        "bootstrap__pair",
        numpy.asarray([float(r.simulated_taus.quantile(EVALUATION_ALPHA / 2)) for r in bootstrap_results], dtype=float),
    )
    data["bootstrap__draw_upperbound"] = (
        "bootstrap__pair",
        numpy.asarray(
            [float(r.simulated_taus.quantile(1 - EVALUATION_ALPHA / 2)) for r in bootstrap_results], dtype=float
        ),
    )
    bootstrap_colour_top = figures.colour_scale_top(observed, simulated_pool)
    bootstrap_saved = []
    for current in bootstrap_results:
        figure = figures.pair_figure(
            observed,
            simulated_pool,
            current,
            alpha=EVALUATION_ALPHA,
            samples=EVALUATION_SAMPLES,
            title=EVALUATION_TITLE,
            colour_top=bootstrap_colour_top,
            draw_kind="bootstrap",
        )
        path = f"{EVALUATION_DIRECTORY}contours_{current.columns[0]}_vs_{current.columns[1]}.png"
        bootstrap_saved.append((path, repr(sorted(EVALUATION_SAVE_OPTIONS.items())), _figure_record(figure)))
    data["bootstrap__n_figures"] = ((), len(bootstrap_saved))
    for number, (path, kwargs, record) in enumerate(bootstrap_saved):
        tag = f"bootstrap_fig{number}"
        data[f"{tag}__path"] = ((), path)
        data[f"{tag}__kwargs"] = ((), kwargs)
        panels = record["axes"]
        fixed = {"suptitle": record["suptitle"], "size": record["size"], "axes": panels[:2] + panels[3:]}
        moving = {"suptitle": "", "size": record["size"], "axes": panels[2:3]}
        _pack_figure(data, f"{tag}__fixed", fixed)
        _pack_figure(data, f"{tag}__draw", moving)
    return xarray.Dataset(data)


@registers(unit="_utils.py:857-921")
def two_sample_test_battery(part, inputs):
    """The table of the seven two-sample tests on the lift's two samples at each of its two levels, one after the other.

    Every component is this system's: the shared battery returns the eleven-column table for one level, the
    registration reduces it to the legacy columns `Test`, `p-value` and `Conclusion`, and the level is written in front
    of them as the first column, as the lift writes it.
    """
    samples = inputs["gv_samples"]
    parts = []
    for alpha in TWO_SAMPLE_LEVELS:
        table = two_sample_tests(
            samples["sample1"],
            samples["sample2"],
            alpha=alpha,
            routes=FIXTURE_ROUTES,
            generator=numpy.random.default_rng(0),
        )[["Test", "p-value", "Conclusion"]].copy()
        table.insert(0, "alpha", alpha)
        parts.append(table)
    return pandas.concat(parts, ignore_index=True)


# The copula sources the legacy cell loops over, in its order, the one it skips, and what it passes the comparison.
REALSPACE_SOURCES = ("rain", "surge", "compound")
REALSPACE_SKIPPED = ("surge",)
REALSPACE_ALPHA = 0.05
REALSPACE_SAMPLES = 1000
REALSPACE_DIRECTORY = "plots/"
REALSPACE_TITLE = "observed vs. stochastically simualted {source}"
REALSPACE_FOLDER_NAME = "pairwise_realspace_comp_{source}/"
REALSPACE_FOLDER_OPTIONS = {"parents": True, "exist_ok": True}
REALSPACE_SAVE_OPTIONS = {"bbox_inches": "tight"}


def _contents(figure) -> dict:
    """What a figure drew: axis labels, dashed observed-statistic lines, panel titles, and the histogram's bars and texts."""
    axes = figure.axes
    return {
        "xlabels": [ax.get_xlabel() for ax in axes],
        "ylabels": [ax.get_ylabel() for ax in axes],
        "observed": sorted(
            float(line.get_xdata()[0]) for ax in axes for line in ax.lines if line.get_linestyle() == "--"
        ),
        "titles": [ax.get_title() for ax in axes],
        "bars": [
            (float(b.get_x()), float(b.get_width()), float(b.get_height()))
            for ax in axes
            for b in ax.patches
            if isinstance(b, matplotlib.patches.Rectangle)
        ],
        "texts": [t.get_text() for ax in axes for t in ax.texts],
    }


@registers(unit="_b6_simulate_from_vincop.py:746-770")
def pairwise_realspace_cell(part, inputs):
    """The last source's pair table, the folders asked for and every saved figure, from the comparison of the figures module.

    For each source the cell does not skip, the observed table is the source's event summaries cut to the statistics of
    its fitted-probability table, and the simulated table is the simulated events of that source with the columns the
    source does not model dropped and the same statistics kept. The legacy folder layout is composed here: the folder
    request is recorded, and the comparison hands each figure to a saver that records the legacy file path with the
    tight-bounding-box keyword, so nothing is written. Components that depend on the resampling are packed under names
    containing `draw`, as the lift packs them, and the test drops them by name.
    """
    generator = numpy.random.default_rng(0)
    long, summaries, realspace = inputs["gv_fitted_cdf_long"], inputs["gv_obs_summaries"], inputs["gv_sim_realspace"]
    folders: list[str] = []
    saved: list[tuple[str, str, dict]] = []

    def legacy_save(folder: str):
        """A saver that records each figure under `folder` with its legacy file name and bounding-box keyword."""

        def save(figure, name):
            path = f"{folder}{name}.png"
            saved.append((path, repr(sorted(REALSPACE_SAVE_OPTIONS.items())), _contents(figure)))

        return save

    last = None
    for source in REALSPACE_SOURCES:
        if source in REALSPACE_SKIPPED:
            continue
        folder = f"{REALSPACE_DIRECTORY}{REALSPACE_FOLDER_NAME.format(source=source)}"
        folders.append(f"{folder}|{sorted(REALSPACE_FOLDER_OPTIONS.items())}")
        table = long[long["event_type"] == source][["observation_id", "data", "cdf_fit"]]
        statistics = table.pivot(index="observation_id", columns="data", values="cdf_fit").dropna().columns
        observed = summaries[summaries["event_type"] == source].drop(columns=["event_type", "event_id"])
        observed = observed.reset_index(drop=True).loc[:, statistics].astype(float)
        simulated = realspace[realspace["copula_source"] == source].dropna(axis=1).loc[:, statistics].astype(float)
        last = figures.pairwise_realspace_comparison(
            observed,
            simulated,
            generator=generator,
            alpha=REALSPACE_ALPHA,
            samples=REALSPACE_SAMPLES,
            title=REALSPACE_TITLE.format(source=source),
            routes=FIXTURE_ROUTES,
            save=legacy_save(folder),
        )
    quantile = lambda result, q: float(result.simulated_taus.quantile(q))  # noqa: E731
    data = {
        "result_var1": ("pair", numpy.asarray([r.columns[0] for r in last], dtype=str)),
        "result_var2": ("pair", numpy.asarray([r.columns[1] for r in last], dtype=str)),
        "result_obs_kendalltau": ("pair", numpy.asarray([r.observed_tau for r in last], dtype=float)),
        "result_draw_mc_result": ("pair", numpy.asarray([r.result for r in last], dtype=str)),
        "result_draw_mc_pvalue": ("pair", numpy.asarray([r.p_value for r in last], dtype=float)),
        "result_draw_lowerbound": (
            "pair",
            numpy.asarray([quantile(r, REALSPACE_ALPHA / 2) for r in last], dtype=float),
        ),
        "result_draw_upperbound": (
            "pair",
            numpy.asarray([quantile(r, 1 - REALSPACE_ALPHA / 2) for r in last], dtype=float),
        ),
        "folders": ("folder", numpy.asarray(folders, dtype=str)),
        "n_figures": ((), len(saved)),
    }
    for number, (path, options, contents) in enumerate(saved):
        tag = f"fig{number:02d}"
        data[f"{tag}__path"] = ((), path)
        data[f"{tag}__kwargs"] = ((), options)
        data[f"{tag}__xlabels"] = (f"{tag}__axis", numpy.asarray(contents["xlabels"], dtype=str))
        data[f"{tag}__ylabels"] = (f"{tag}__axis", numpy.asarray(contents["ylabels"], dtype=str))
        data[f"{tag}__observed"] = (f"{tag}__line", numpy.asarray(contents["observed"], dtype=float))
        titles = contents["titles"]
        groups = {
            "titles_observed": [t for t in titles if t.startswith("Observed Data")],
            "titles_simulated": [t for t in titles if t.startswith("Simulated Data")],
            "draw_titles_tests": [t for t in titles if not t.startswith(("Observed Data", "Simulated Data"))],
        }
        for group, members in groups.items():
            data[f"{tag}__{group}"] = (f"{tag}__{group}_axis", numpy.asarray(members, dtype=str))
        data[f"{tag}__draw_bars"] = (
            (f"{tag}__draw_bar", "bar_field"),
            numpy.asarray(contents["bars"], dtype=float).reshape(-1, 3),
        )
        data[f"{tag}__draw_texts"] = (f"{tag}__draw_text", numpy.asarray(contents["texts"], dtype=str))
    return xarray.Dataset(data)
