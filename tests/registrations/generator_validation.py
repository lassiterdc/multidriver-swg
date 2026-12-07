"""The new side of the legacy units that generator-validation registers, called by the equivalence tests.

Each function below is the registered callable of one unit: `callable(part, inputs)`, where `inputs` holds the fixtures
the unit's lift reads. It produces the components of the unit's output that this system's tests compute, packed the way
the unit's lift packs them.

The three units here are the legacy Kendall-tau Monte Carlo test, the legacy battery of two-sample tests and the legacy
cell that tests each pair of real-space statistics of each copula source. The first two units' new
sides are `pairwise_tau_test` and `two_sample_tests`, which the dependence model also imports, so the equivalence tests
run the shared code itself. The tau test draws through a function the caller supplies; each callable below supplies the
draws the unit's lift stands in for, so that the results compare exactly:

- a draw from the fitted vine takes the next seed of one generator built from the committed fixture `seed`, one seed
  per draw in call order, which is the stream the lift gives each legacy `simulate` call that names no seed;
- a bootstrap draw resamples the simulated table with that generator. The legacy bootstrap names no seed, so the
  lift declares its results as depending on the draw and the equivalence test drops them by name, and compares the
  observed tau.

The cell of the third unit runs `figures.pairwise_realspace_comparison` once for each source it does not skip, with a
folder maker and a saver that record what they are asked and write nothing, and packs the last source's pair table, the
folders asked for and each saved figure's contents the way the unit's lift packs them.
"""

from __future__ import annotations

import matplotlib.patches
import numpy
import pandas
import pyvinecopulib
import xarray

from multidriver_swg.generator_validation.figures import pairwise_realspace_comparison
from multidriver_swg.generator_validation.shared_tests import bootstrap_draw, pairwise_tau_test, two_sample_tests
from tests.correspondence.binding import registers

# The vine library draws on one thread by default; naming it keeps the draw the same if a later version changes that.
DRAW_THREADS = 1
DRAW_LAW = "draw-law"

# The pairs of columns and the significance levels of the lift's three copula calls, and its bootstrap call.
COPULA_CALLS = ((0, 1, 0.6), (0, 1, 0.0), (0, 1, 1.0), (1, 2, 0.3), (0, 2, 0.3), (0, 2, 1.0))
BOOTSTRAP_CALL = (0, 2, 0.6)
SAMPLES_DRAWN = 30
TWO_SAMPLE_LEVELS = (0.05, 0.5)


def _vine_draw(fitted: pyvinecopulib.Vinecop, columns: pandas.Index):
    """A draw function over the fitted vine: the next seed of the caller's generator for each draw, named columns."""

    def draw(rows: int, generator: numpy.random.Generator) -> pandas.DataFrame:
        """`rows` rows from the vine, seeded from `generator` the way the lift seeds each simulate call."""
        seeds = [int(generator.integers(1, 2**31 - 1))]
        table = pandas.DataFrame(fitted.sample(rows, seeds=seeds, num_threads=DRAW_THREADS))
        table.columns = columns
        return table

    return draw


@registers(unit="_utils.py:718-746")
def kendall_tau_monte_carlo_test(part, inputs):
    """The results of the tau test on the lift's three copula pairs and one bootstrapped pair, or the bootstrap's picks.

    Without a part, the value is the dataset of the lift: for each of six copula calls the result, p-value, simulated
    taus and observed tau, and for the bootstrap call the observed tau and the three components that depend on its
    unseeded draw. With the draw-law part, the value is the positions of the rows the new bootstrap routine picks
    in `inputs["draws"]` resamples of one row each, as one array of integers below the row count of the simulated
    table; the position is carried as a column of the table so that each picked row is read back from the draw.
    """
    generator = numpy.random.default_rng(int(inputs["seed"]))
    observed, simulated = inputs["gv_copula_obs"], inputs["gv_copula_sim"]
    if part == DRAW_LAW:
        positioned = simulated.reset_index(drop=True).assign(position=numpy.arange(len(simulated)))
        picked = bootstrap_draw(positioned)(int(inputs["draws"]), generator)
        return picked["position"].to_numpy(dtype=int)
    fitted = pyvinecopulib.Vinecop.from_json(str(inputs["gv_vinecop_json"][0]))
    draw = _vine_draw(fitted, observed.columns)
    data = {}
    for number, (first, second, alpha) in enumerate(COPULA_CALLS):
        (result,) = pairwise_tau_test(observed.iloc[:, [first, second]], draw, SAMPLES_DRAWN, alpha, generator)
        data[f"copula{number}__result"] = ((), result.result)
        data[f"copula{number}__pvalue"] = ((), float(result.p_value))
        data[f"copula{number}__taus"] = (f"copula{number}__sample", result.simulated_taus.to_numpy(dtype=float))
        data[f"copula{number}__tau_obs"] = ((), float(result.observed_tau))
    first, second, alpha = BOOTSTRAP_CALL
    (result,) = pairwise_tau_test(
        observed.iloc[:, [first, second]], bootstrap_draw(simulated), SAMPLES_DRAWN, alpha, generator
    )
    data["bootstrap__tau_obs"] = ((), float(result.observed_tau))
    data["bootstrap__draw_result"] = ((), result.result)
    data["bootstrap__draw_pvalue"] = ((), float(result.p_value))
    data["bootstrap__draw_taus"] = ("bootstrap__draw_sample", result.simulated_taus.to_numpy(dtype=float))
    return xarray.Dataset(data)


@registers(unit="_utils.py:857-921")
def two_sample_test_battery(part, inputs):
    """The table of the seven two-sample tests on the lift's two samples at each of its two levels, one after the other.

    Every component is this system's: the shared battery returns the table for one level and the level is written
    in front of it as the first column, as the lift writes it.
    """
    samples = inputs["gv_samples"]
    parts = []
    for alpha in TWO_SAMPLE_LEVELS:
        table = two_sample_tests(samples["sample1"], samples["sample2"], alpha=alpha)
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


class _Folders:
    """A folder maker that records the request and creates nothing, as the lift's `Path` does."""

    def __init__(self, record: list[str]):
        self.record = record

    def __call__(self, path: str):
        record = self.record

        class Handle:
            def mkdir(self, **options):
                record.append(f"{path}|{sorted(options.items())}")

        return Handle()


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
    source does not model dropped and the same statistics kept. The comparison runs on them, resampling the simulated
    table; its folder requests and figure saves are recorded and nothing is written. Components that depend on the
    resampling are packed under names containing `draw`, as the lift packs them, and the test drops them by name.
    """
    generator = numpy.random.default_rng(0)
    long, summaries, realspace = inputs["gv_fitted_cdf_long"], inputs["gv_obs_summaries"], inputs["gv_sim_realspace"]
    folders: list[str] = []
    saved: list[tuple[str, str, dict]] = []

    def save(figure, path, **options):
        saved.append((str(path), repr(sorted(options.items())), _contents(figure)))

    last = None
    for source in REALSPACE_SOURCES:
        if source in REALSPACE_SKIPPED:
            continue
        table = long[long["event_type"] == source][["observation_id", "data", "cdf_fit"]]
        statistics = table.pivot(index="observation_id", columns="data", values="cdf_fit").dropna().columns
        observed = summaries[summaries["event_type"] == source].drop(columns=["event_type", "event_id"])
        observed = observed.reset_index(drop=True).loc[:, statistics].astype(float)
        simulated = realspace[realspace["copula_source"] == source].dropna(axis=1).loc[:, statistics].astype(float)
        last = pairwise_realspace_comparison(
            observed,
            simulated,
            source=source,
            plot_directory=REALSPACE_DIRECTORY,
            generator=generator,
            alpha=REALSPACE_ALPHA,
            samples=REALSPACE_SAMPLES,
            title=REALSPACE_TITLE.format(source=source),
            make_directory=_Folders(folders),
            save=save,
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
