"""The new side of the legacy units that dependence-modelling registers, called by the equivalence tests.

Each function below is the registered callable of one unit: `callable(part, inputs)`, where `inputs` holds the fixtures
the unit's lift reads. It produces the components of the unit's output that the lift packs, in the way the lift packs
them.

The comparison cell of `_b6_simulate_from_vincop.py` lines 597-626 resamples on numpy's global state and saves its
figures as it goes, and the equivalence test compares the pre-refactor run: the callable fetches the pre-refactor side
of the pair through `multidriver_swg.dispatch.function_for` with a selection whose default side is `pre_refactor`, and
runs it with `plt` and `Path` of the legacy module replaced by recorders, as the lift replaces them, so that each saved
figure is kept with the path and keyword arguments it was saved with and no file or folder is written.

The units of `_b5_fit_vine_copulas.py` run the pre-refactor side of their pair, as the legacy fit checks are a pre-refactor
reproduction. The legacy calls name no seed, so each callable hands the legacy functions a copula that seeds the library
as the lifts do: `cdf` takes the committed fixture `seed`, and each `simulate` call that names none takes the next seed of
one generator built from it, in call order. `plt` of the legacy modules is replaced by a recorder, as the lifts replace it,
so each saved figure is kept with the path it was saved under and what it drew, and nothing is written; the two cells that
write tables work in a folder of their own that is removed afterwards.

The copula-sampling function of `_utils.py` lines 421-434 and the draw with its inverse transform of
`_b6_simulate_from_vincop.py` lines 522-548 run their pre-refactor sides the same way: the legacy draw is handed a copula
that seeds the library as the lifts do, each `simulate` call that names no seeds taking the next seed of one generator built
from the committed fixture `seed`, and the draw of the inverse transform is seeded with that fixture. The draw-law test of
the sampling function asks the current side, the sampling surface in the call shape of the legacy function, for its draws.
"""

from __future__ import annotations

import json
import pathlib
import shutil
import tempfile
from unittest import mock

import matplotlib
import numpy
import pandas
import pyvinecopulib
import xarray

matplotlib.use("agg")
import matplotlib.pyplot as pyplot  # noqa: E402  (the backend is chosen first, as the lift chooses it)

from multidriver_swg.dependence_modelling import (  # noqa: E402,F401
    legacy_comparison,
    legacy_fit_tests,
    source_comparison,
)
from multidriver_swg.dependence_modelling.artifact import JointModelArtifact  # noqa: E402
from multidriver_swg.dependence_modelling.legacy_draw import (  # noqa: E402
    real_space_over_simulation,
    sample_from_vine,
)
from multidriver_swg.dispatch import SideSelection, function_for  # noqa: E402
from tests.correspondence.binding import registers  # noqa: E402

SOURCE_COMPARISON_PAIR = "dependence-modelling.source-comparison"
PRE_REFACTOR = SideSelection(default_side="pre_refactor")  # the equivalence tests compare the pre-refactor run
PLOT_FOLDER = "plots/"  # the folder the legacy cell saves under, as the lift names it
SIMULATE_FROM_COPULA_PAIR = "dependence-modelling.simulate-from-copula"
DRAW_LAW = "draw-law"  # the `part=` value of a draw-law test
# each event type of the draw, with the short name the lift's fixtures and its occurrence table give it
EVENT_TYPES_OF_THE_DRAW = {"surge_events": "surge", "rain_events": "rain", "compound_events": "compound"}


def _figure_record(figure):
    """What a figure holds: its super title and, for each axes, its title, labels, limits, bars, lines, texts and legend."""
    suptitle = figure._suptitle.get_text() if figure._suptitle is not None else ""
    axes_records = []
    for axes in figure.axes:
        legend = axes.get_legend()
        axes_records.append(
            {
                "title": axes.get_title(),
                "xlabel": axes.get_xlabel(),
                "ylabel": axes.get_ylabel(),
                "xlim": [float(v) for v in axes.get_xlim()],
                "bars": [
                    (float(b.get_x()), float(b.get_width()), float(b.get_height()))
                    for b in axes.patches
                    if isinstance(b, matplotlib.patches.Rectangle)
                ],
                "lines": [[float(v) for v in numpy.asarray(line.get_ydata(), dtype=float)] for line in axes.lines],
                "texts": [t.get_text() for t in axes.texts],
                "legend": [] if legend is None else [t.get_text() for t in legend.get_texts()],
            }
        )
    return {"suptitle": suptitle, "axes": axes_records}


@registers(unit="_b6_simulate_from_vincop.py:597-626")
def distribution_comparison_cell(part, inputs):
    """The per-source simulated tables, the folders asked for, and the saved figures split into what does and does not depend on the draw.

    The saved figures are twelve for the lift's two sources: for each statistic a figure of bootstrapped p-values and a
    histogram of the full samples. The titles that state a rejection rate and the bars of the p-value figures depend on
    the unseeded resampling and are components of their own, named with `draw`.
    """
    saved, folders = [], []

    class Plt:
        """The `plt` the legacy functions draw with: real figures in memory, a record of each save, nothing written."""

        def subplots(self, *args, **kwargs):
            return pyplot.subplots(*args, **kwargs)

        def tight_layout(self, *args, **kwargs):
            pyplot.tight_layout(*args, **kwargs)

        def savefig(self, path, **kwargs):
            saved.append((str(path), repr(sorted(kwargs.items())), _figure_record(pyplot.gcf())))

        def clf(self):
            pyplot.clf()

        def __getattr__(self, name):
            raise AttributeError(f"the recorder does not model plt.{name}")

    class PathBinding:
        """`Path` as the legacy functions name it: a call returns a handle whose `mkdir` is recorded and creates nothing."""

        def __call__(self, path):
            class Handle:
                def mkdir(self, *args, **kwargs):
                    folders.append(f"{path}|{sorted(kwargs.items())}")

            return Handle()

    observed = inputs["gv_obs_summaries"]
    summaries = {
        event_type: group.drop(columns=["event_type", "event_id"]).reset_index(drop=True)
        for event_type, group in observed.groupby("event_type", sort=False)
    }
    legacy = function_for(SOURCE_COMPARISON_PAIR, PRE_REFACTOR)
    with (
        mock.patch.object(legacy_comparison, "plt", Plt()),
        mock.patch.object(legacy_comparison, "Path", PathBinding()),
    ):
        simulations = legacy(inputs["gv_sim_realspace"].copy(), summaries, PLOT_FOLDER)
    pyplot.close("all")

    data = {}
    for event_type, table in simulations.items():
        for column in table.columns:
            if column == "copula_source":
                data[f"sim_{event_type}__{column}"] = (f"sim_{event_type}__row", table[column].to_numpy(dtype=str))
            else:
                data[f"sim_{event_type}__{column}"] = (f"sim_{event_type}__row", table[column].to_numpy())
    data["folders"] = ("folder", numpy.asarray(folders, dtype=str))
    data["n_figures"] = ((), len(saved))
    for number, (path, kwargs, figure) in enumerate(saved):
        tag = f"fig{number:02d}"
        data[f"{tag}__path"] = ((), path)
        data[f"{tag}__kwargs"] = ((), kwargs)
        data[f"{tag}__suptitle"] = ((), figure["suptitle"])
        axes = figure["axes"]
        data[f"{tag}__n_axes"] = ((), len(axes))
        data[f"{tag}__xlabels"] = (f"{tag}__axis", numpy.asarray([a["xlabel"] for a in axes], dtype=str))
        data[f"{tag}__ylabels"] = (f"{tag}__axis", numpy.asarray([a["ylabel"] for a in axes], dtype=str))
        data[f"{tag}__xlims"] = ((f"{tag}__axis", "limit"), numpy.asarray([a["xlim"] for a in axes], dtype=float))
        if len(axes) > 1:
            data[f"{tag}__test_names"] = (
                f"{tag}__axis",
                numpy.asarray([a["title"].split("\n")[0] for a in axes], dtype=str),
            )
            data[f"{tag}__draw_titles"] = (f"{tag}__axis", numpy.asarray([a["title"] for a in axes], dtype=str))
            data[f"{tag}__draw_bars"] = (
                (f"{tag}__draw_bar", "bar_field"),
                numpy.asarray([bar for a in axes for bar in a["bars"]], dtype=float).reshape(-1, 3),
            )
        else:
            only = axes[0]
            data[f"{tag}__title"] = ((), only["title"])
            data[f"{tag}__bars"] = (
                (f"{tag}__bar", "bar_field"),
                numpy.asarray(only["bars"], dtype=float).reshape(-1, 3),
            )
            data[f"{tag}__lines"] = (
                (f"{tag}__line", f"{tag}__point"),
                numpy.asarray(only["lines"], dtype=float).reshape(len(only["lines"]), -1),
            )
            data[f"{tag}__texts"] = (f"{tag}__text", numpy.asarray(only["texts"], dtype=str))
            data[f"{tag}__legend"] = (f"{tag}__entry", numpy.asarray(only["legend"], dtype=str))
    return xarray.Dataset(data)


# ---- the units of `_b5_fit_vine_copulas.py` ----

ALPHA = 0.05
# The sizes the lifts run the figure and cell units at.
FIGURE_DENSITY_POINTS, FIGURE_MARGIN_SAMPLES, FIGURE_TAU_SAMPLES, FIGURE_CVM_SAMPLES = 60, 2, 6, 6
CVM_TEST_SAMPLES = 8
MARGIN_SAMPLES = 3
EVENT_TYPES = {"surge_events": None, "rain_events": None, "compound_events": None, "other_events": None}


class _SeededVine(legacy_fit_tests.LegacyVine):
    """A fitted vine that seeds the library as the lifts' stand-in does: `cdf` with the fixture seed, `simulate` from one stream."""

    def __init__(self, fitted, seed, stream):
        super().__init__(fitted)
        self.seed = seed
        self.stream = stream

    def cdf(self, u, **kwargs):
        return self.fitted.cdf(numpy.asfortranarray(numpy.asarray(u, dtype=float)), seeds=[self.seed], **kwargs)

    def simulate(self, n, seeds=None, **kwargs):
        if seeds is None:
            seeds = [int(self.stream.integers(1, 2**31 - 1))]
        return self.fitted.simulate(n=n, seeds=list(seeds), **kwargs)


class _Library:
    """The library as the legacy script names it, building vines that seed from one fixture seed and one stream."""

    def __init__(self, seed):
        self.seed = seed
        self.stream = numpy.random.default_rng(seed)
        self.FitControlsVinecop = pyvinecopulib.FitControlsVinecop

    def vine(self, fitted):
        return _SeededVine(fitted, self.seed, self.stream)

    def Vinecop(self, source=None, data=None, controls=None):  # noqa: N802  (the legacy script's name for it)
        if data is not None:
            fitted = pyvinecopulib.Vinecop.from_data(numpy.asfortranarray(numpy.asarray(data, dtype=float)), controls)
        else:
            fitted = pyvinecopulib.Vinecop.from_file(str(source))
        return self.vine(fitted)


class _Figures:
    """The `plt` the legacy functions draw with: real figures in memory, a record of each save, nothing written."""

    def __init__(self, folder_prefix=""):
        self.saved = []
        self.folder_prefix = folder_prefix

    @staticmethod
    def _contents(figure):
        axes = figure.axes
        return {
            "xlabels": [ax.get_xlabel() for ax in axes],
            "ylabels": [ax.get_ylabel() for ax in axes],
            "observed": sorted(
                float(line.get_xdata()[0]) for ax in axes for line in ax.lines if line.get_linestyle() == "--"
            ),
            "titles": [ax.get_title() for ax in axes],
        }

    def subplots(self, *args, **kwargs):
        return pyplot.subplots(*args, **kwargs)

    def savefig(self, path, **kwargs):
        shown = str(path).replace(self.folder_prefix, "<tmp>/") if self.folder_prefix else str(path)
        self.saved.append((shown, self._contents(pyplot.gcf())))

    def clf(self):
        pyplot.clf()

    def tight_layout(self, *args, **kwargs):
        pyplot.tight_layout(*args, **kwargs)

    def __getattr__(self, name):
        raise AttributeError(f"the recorder does not model plt.{name}")


def _pack_figures(records):
    """One variable group per saved figure: path, axis labels, dashed observed-statistic lines and the panel titles in three groups."""
    data = {}
    for i, (path, contents) in enumerate(records):
        tag = f"fig{i:02d}"
        data[f"{tag}_path"] = ((), path)
        data[f"{tag}_xlabels"] = (f"{tag}_axis", numpy.asarray(contents["xlabels"], dtype=str))
        data[f"{tag}_ylabels"] = (f"{tag}_axis", numpy.asarray(contents["ylabels"], dtype=str))
        data[f"{tag}_observed"] = (f"{tag}_line", numpy.asarray(contents["observed"], dtype=float))
        titles = contents["titles"]
        groups = {
            "titles_observed": [t for t in titles if t.startswith("Observed Data")],
            "titles_simulated": [t for t in titles if t.startswith("Simulated Data")],
            "titles_tests": [t for t in titles if not t.startswith(("Observed Data", "Simulated Data"))],
        }
        for group, members in groups.items():
            data[f"{tag}_{group}"] = (f"{tag}_{group}_axis", numpy.asarray(members, dtype=str))
    return data


def _vine(inputs, library):
    return library.vine(pyvinecopulib.Vinecop.from_json(str(inputs["vinecop_json"][0])))


def _pre_refactor(pair):
    return function_for(pair, PRE_REFACTOR)


class _Pandas:
    """pandas as the legacy cells name it, except that `read_csv` returns the fixture the named file stands for."""

    def __init__(self, tables):
        self._tables = tables

    def __getattr__(self, name):
        return getattr(pandas, name)

    def read_csv(self, path, **kwargs):
        for suffix, table in self._tables.items():
            if str(path).endswith(suffix):
                return table() if callable(table) else table.copy()
        raise FileNotFoundError(f"the registration reads no csv named {path}")


def _run_with_recorders(figures, function, *args, **kwargs):
    """Run `function` with the legacy modules' `plt` replaced by `figures`; the figures are closed afterwards."""
    with (
        mock.patch.object(legacy_fit_tests, "plt", figures),
        mock.patch.object(legacy_comparison, "plt", figures),
    ):
        try:
            return function(*args, **kwargs)
        finally:
            pyplot.close("all")


@registers(unit="_b5_fit_vine_copulas.py:58-71")
def empirical_joint_probability(part, inputs):
    """The share of observations at or below each observation in every variable, over the count plus one."""
    return _pre_refactor("dependence-modelling.empirical-joint-probability")(inputs["obs"])


@registers(unit="_b5_fit_vine_copulas.py:72-75")
def cvm_distance(part, inputs):
    """The distance between two columns of the observations, as a number."""
    obs = inputs["obs"]
    return float(_pre_refactor("dependence-modelling.cvm-distance")(obs.iloc[:, 0], obs.iloc[:, 1]))


@registers(unit="_b5_fit_vine_copulas.py:120-127")
def observed_cvm_distance(part, inputs):
    """The distance of the fitted copula's probabilities at the observations from their empirical ones."""
    vine = _vine(inputs, _Library(int(inputs["seed"])))
    return float(_pre_refactor("dependence-modelling.observed-cvm-distance")(inputs["obs"], vine))


@registers(unit="_b5_fit_vine_copulas.py:76-96")
def monte_carlo_cvm_test(part, inputs):
    """The observed distance, the test's result, its p-value and the simulated distances, at eight simulations."""
    vine = _vine(inputs, _Library(int(inputs["seed"])))
    result, pvalue, observed, simulated = _pre_refactor("dependence-modelling.monte-carlo-cvm-test")(
        CVM_TEST_SAMPLES, inputs["obs"], vine, ALPHA
    )
    return xarray.Dataset(
        {
            "cvm_crit_obs": ((), float(observed)),
            "mc_result": ((), str(result)),
            "pvalue": ((), float(pvalue)),
            "s_cvm_crit_sim": ("simulation", simulated.to_numpy(dtype=float)),
        }
    )


@registers(unit="_b5_fit_vine_copulas.py:38-57")
def margin_comparison(part, inputs):
    """The figures of the margin comparison of the fitted copula with the observations: paths, labels, dashed lines and titles."""
    vine = _vine(inputs, _Library(int(inputs["seed"])))
    figures = _Figures()
    _run_with_recorders(
        figures,
        _pre_refactor("dependence-modelling.margin-comparison"),
        inputs["obs"],
        vine,
        MARGIN_SAMPLES,
        PLOT_FOLDER,
        ALPHA,
    )
    return xarray.Dataset(_pack_figures(figures.saved))


@registers(unit="_b5_fit_vine_copulas.py:97-119")
def goodness_of_fit_figures(part, inputs):
    """The figures saved for the fitted copula, in order, and what each drew."""
    vine = _vine(inputs, _Library(int(inputs["seed"])))
    figures = _Figures()
    _run_with_recorders(
        figures,
        legacy_fit_tests.create_vinecop_gof_plots,
        df_obs=inputs["obs"],
        cop_fitted=vine,
        n_for_density_plot=FIGURE_DENSITY_POINTS,
        n_for_marginal_cdf_comparison=FIGURE_MARGIN_SAMPLES,
        n_for_montecarlo_tau_test=FIGURE_TAU_SAMPLES,
        n_for_montecarlo_cvm_test=FIGURE_CVM_SAMPLES,
        alpha=ALPHA,
        fldr_plots=PLOT_FOLDER,
        event_key="rain_events",
    )
    return xarray.Dataset(_pack_figures(figures.saved))


@registers(unit="_b5_fit_vine_copulas.py:128-240")
def fit_control_sensitivity(part, inputs):
    """The table of tested settings the cell writes, ordered by setting, and the figures it saves."""
    workdir = tempfile.mkdtemp(prefix="dependence-modelling-registration-")
    prefix = workdir + "/"
    library = _Library(int(inputs["seed"]))
    figures = _Figures(prefix)
    tables = _Pandas({"_empirical_vs_fitted.csv": inputs["fitted_cdf_long"]})
    try:
        with (
            mock.patch.object(legacy_fit_tests, "pv", library),
            mock.patch.object(legacy_fit_tests, "pd", tables),
        ):
            _run_with_recorders(figures, legacy_fit_tests.fit_control_sensitivity, EVENT_TYPES, prefix)
        table = pandas.read_csv(
            prefix + "plots_other_events_control_testing/copula_fit_sensitivity_analysis_results.csv",
            index_col="control_idx",
        ).sort_index()
        data = {"control_idx": ("control", table.index.to_numpy())}
        for column in (
            "selection_criterion",
            "parametric_method",
            "tree_criterion",
            "select_trunc_lvl",
            "problems",
            "result",
        ):
            data[column] = ("control", table[column].astype(str).to_numpy())
        for column in (
            "trunc_lvl",
            "cvm_obs",
            "cvm_obs_before_exporting",
            "cvm_obs_after_loading_from_json",
            "nsims",
            "pvalue",
        ):
            data[column] = ("control", table[column].astype(float).to_numpy())
        settings = []
        for path, _contents in figures.saved:
            name = path.rsplit("/", 1)[-1]
            index, rest = name[len("cntrl_idx") :].split("_", 1)
            settings.append((int(index), rest.split("_p", 1)[1].split("_", 1)[1]))
        settings.sort()
        data["figure_control_idx"] = ("figure", numpy.asarray([i for i, _ in settings], dtype=int))
        data["figure_settings"] = ("figure", numpy.asarray([s for _, s in settings], dtype=str))
        return xarray.Dataset(data)
    finally:
        shutil.rmtree(workdir, ignore_errors=True)


@registers(unit="_b5_fit_vine_copulas.py:297-328")
def final_copula_and_figures(part, inputs):
    """The copy of the saved fit and the figures the cell saves."""
    workdir = tempfile.mkdtemp(prefix="dependence-modelling-registration-")
    prefix = workdir + "/"
    saved_fit_path = prefix + "selected_fit.json"
    pathlib.Path(saved_fit_path).write_text(str(inputs["vinecop_json"][0]), encoding="utf-8")
    library = _Library(int(inputs["seed"]))
    figures = _Figures(prefix)

    def sensitivity_results():
        table = inputs["sensitivity_results"].copy()
        table["f_vinecop_params"] = saved_fit_path
        return table

    tables = _Pandas(
        {
            "_empirical_vs_fitted.csv": inputs["fitted_cdf_long"],
            "copula_fit_sensitivity_analysis_results.csv": sensitivity_results,
        }
    )
    try:
        with (
            mock.patch.object(legacy_fit_tests, "pv", library),
            mock.patch.object(legacy_fit_tests, "pd", tables),
        ):
            _run_with_recorders(figures, legacy_fit_tests.plot_final_fits, EVENT_TYPES, prefix, 1)
        copied = pathlib.Path(prefix + "vinecop_params_other_events.json").read_text(encoding="utf-8")
        data = _pack_figures(figures.saved)
        data["copied_fit_matches_saved_fit"] = ((), copied == str(inputs["vinecop_json"][0]))
        return xarray.Dataset(data)
    finally:
        shutil.rmtree(workdir, ignore_errors=True)


@registers(unit="_utils.py:421-434")
def copula_sampling_function(part, inputs):
    """The tables the sampling function returns on the copula and the observations, or the current side's draws.

    Without a part the value is the dataset of the lift: the columns and the values of four calls, two naming no seeds,
    one naming a list of seeds and one naming a single seed. With the draw-law part the value is the table of
    `inputs["draws"]` draws of the sampling surface, seeded from a generator built from `inputs["seed"]`, under the
    observations' column names.
    """
    observed = inputs["obs"]
    seed = int(inputs["seed"])
    if part == DRAW_LAW:
        artifact = JointModelArtifact(
            event_class="draw-law",
            statistics=tuple(observed.columns),
            fit_setting={},
            fit_controls={},
            fit_threads=1,
            model=json.loads(str(inputs["vinecop_json"][0])),
        )
        return sample_from_vine(observed, int(inputs["draws"]), artifact, numpy.random.default_rng(seed))
    vine = _vine(inputs, _Library(seed))
    simulate = _pre_refactor(SIMULATE_FROM_COPULA_PAIR)
    calls = {
        "unseeded_first": simulate(df_obs=observed, n=12, cop_fitted=vine),
        "unseeded_second": simulate(df_obs=observed, n=12, cop_fitted=vine),
        "seed_list": simulate(df_obs=observed, n=12, cop_fitted=vine, seeds=[7, 11]),
        "seed_scalar": simulate(df_obs=observed, n=12, cop_fitted=vine, seeds=7),
    }
    data = {}
    for name, frame in calls.items():
        data[f"{name}_columns"] = (f"{name}_axis", numpy.asarray(list(frame.columns), dtype=str))
        for column in frame.columns:
            data[f"{name}__{column}"] = (name, frame[column].to_numpy(dtype=float))
    return xarray.Dataset(data)


@registers(unit="_b6_simulate_from_vincop.py:522-548")
def inverse_transform_of_the_draw(part, inputs):
    """The real-space columns of the over-simulation of each event type, drawn with the fixture's seed."""
    seed = int(inputs["seed"])
    occurrences = inputs["b6_occurrences"]
    data = {}
    for event_type, short in EVENT_TYPES_OF_THE_DRAW.items():
        suffix = {"surge": "surge", "rain": "rain", "compound": "combined"}[short]
        tables = _Pandas({"_empirical_vs_fitted.csv": inputs[f"b6_cdf_long_{suffix}"]})
        with mock.patch.object(legacy_fit_tests, "pd", tables):
            observed = legacy_fit_tests.format_fitted_cdf_values_for_fitting_copula(event_type_key=event_type)
        frame = real_space_over_simulation(
            event_type,
            pyvinecopulib.Vinecop.from_json(str(inputs[f"b6_vinecop_{suffix}"][0])),
            int(occurrences[short].sum()),
            inputs[f"b6_marginals_{suffix}"].copy(),
            observed,
            seeds=seed,
        )
        dimension = f"over_sim_{event_type}"
        for column in frame.columns:
            data[f"{dimension}__{column}"] = (dimension, frame[column].to_numpy(dtype=float))
    return xarray.Dataset(data)
