"""Lift declarations of the legacy units owned by dependence-modelling.

A declaration supplies the names a stored legacy text reads and reduces the finished namespace to the value a test
compares; it imports no module of this checkout, and any helper it needs sits inside it, where the lift's digest
covers it. This file is written by a generator, so each declaration repeats the kits it needs.

The legacy script targets an older release of the vine-copula library than the one installed: a fitted copula's
`cdf` and `select` take arrays and not tables, `to_json` returns text, and a copula is built by `from_data` or
`from_file`. The lifts that fit, load or evaluate a copula bind `pv` and the copula they pass to a stand-in over
the installed library that accepts the legacy calls; the legacy text is unchanged. The library's `cdf` is quasi-Monte
Carlo and unseeded unless seeds are given, and the legacy calls of `simulate` name none. The stand-in therefore passes
the committed fixture `seed` itself to every `cdf` call, and to every `simulate` call a seed drawn from one generator
built from it (`numpy.random.default_rng(seed)`, one `integers(1, 2**31 - 1)` per call, in the order the legacy text
calls): the lift's value is repeatable, the repeated simulations are independent, and the new side receives the same
value as `inputs["seed"]` and builds the same generator.
"""

from tests.correspondence.lift import declares_lift


@declares_lift(unit="_b5_fit_vine_copulas.py:58-71", fixtures=["obs"])
def declare_empirical_multivariate_cdf(fixtures):
    """Run the empirical joint-probability function on the invented observations; reduce to the series it returns."""
    import pandas

    return {"pd": pandas}, lambda finished: finished["empirical_multivariate_cdf"](fixtures["obs"])


@declares_lift(unit="_b5_fit_vine_copulas.py:72-75", fixtures=["obs"])
def declare_cramer_von_mises_criterion(fixtures):
    """Run the distance function on two columns of the invented observations; reduce to the distance it returns."""
    obs = fixtures["obs"]

    return {}, lambda finished: float(finished["compute_cvm_criterion"](obs.iloc[:, 0], obs.iloc[:, 1]))


@declares_lift(unit="_b5_fit_vine_copulas.py:120-127", fixtures=["obs", "vinecop_json", "seed"], draws="seeded")
def declare_observed_cvm_statistic(fixtures):
    """Run the observed-distance function on the invented observations and fitted copula; reduce to the distance."""
    import hashlib
    import pathlib

    import numpy
    import pandas
    import pyvinecopulib

    root = pathlib.Path(__file__).resolve().parents[2]
    stored = "tests/correspondence/extractions/stormy/"
    seed = int(
        fixtures["seed"]
    )  # the one seed, a committed fixture; the new side receives the same value as inputs["seed"]
    seed_stream = numpy.random.default_rng(
        seed
    )  # one seed per simulate call whose legacy call names none, in call order

    class Vine:
        """A fitted vine copula as the legacy calls use it, over the installed library's array interface."""

        def __init__(self, fitted):
            """Hold the library's own fitted copula."""
            self.fitted = fitted

        @property
        def trunc_lvl(self):
            """The truncation level of the fit."""
            return self.fitted.trunc_lvl

        def cdf(self, u, **kwargs):
            """The copula's probabilities at the rows of `u`, with the fixture's seed, on the array form the library takes."""
            return self.fitted.cdf(numpy.asfortranarray(numpy.asarray(u, dtype=float)), seeds=[seed])

        def simulate(self, n, seeds=None):
            """`n` draws as an array; the seeds the legacy call names, else the next seed of the stream built from the fixture's seed."""
            if seeds is None:
                seeds = [int(seed_stream.integers(1, 2**31 - 1))]
            return self.fitted.simulate(n=n, seeds=list(seeds))

        def select(self, data=None, controls=None):
            """Select the structure and pair copulas for `data` in place."""
            self.fitted.select(numpy.asfortranarray(numpy.asarray(data, dtype=float)), controls)

        def to_json(self, path=None):
            """The copula as json text, written to `path` too when one is given."""
            text = self.fitted.to_json()
            if path is not None:
                pathlib.Path(path).write_text(text, encoding="utf-8")
            return text

    def vinecop(source=None, data=None, controls=None):
        """A copula fitted to `data` under `controls`, or loaded from the json file named by `source`."""
        if data is not None:
            return Vine(
                pyvinecopulib.Vinecop.from_data(numpy.asfortranarray(numpy.asarray(data, dtype=float)), controls)
            )
        return Vine(pyvinecopulib.Vinecop.from_file(str(source)))

    callee_labels = {
        ("_b5_fit_vine_copulas", "58-71"): (
            "stored-text:1:8be614a46a8213b16672ec7a4dcf588adc63b56fbc661a7a1ceadd8f9ee3258c",
            58,
        ),
        ("_b5_fit_vine_copulas", "72-75"): (
            "stored-text:1:ccbb3f556df6d718de11f1980cca6eb116ca913821018a2816c5155fc59a1b8f",
            72,
        ),
    }
    namespace = {"np": numpy, "pd": pandas}
    for (stem, name), (label, first) in callee_labels.items():
        data = (root / stored / stem / f"{name}.txt").read_bytes()
        if "stored-text:1:" + hashlib.sha256(data).hexdigest() != label:
            raise ValueError(f"the stored text {stem}/{name}.txt is not the text this declaration was written against")
        # Blank lines first, so that the callee's line numbers are its legacy ones; compiled under its own stored path.
        exec(compile("\n" * (first - 1) + data.decode("utf-8"), f"{stored}{stem}/{name}.txt", "exec"), namespace)
    vine = Vine(pyvinecopulib.Vinecop.from_json(str(fixtures["vinecop_json"][0])))
    bindings = {
        "pd": pandas,
        "empirical_multivariate_cdf": namespace["empirical_multivariate_cdf"],
        "compute_cvm_criterion": namespace["compute_cvm_criterion"],
    }

    return bindings, lambda finished: float(finished["compute_obs_cvm_stat"](fixtures["obs"], vine))


@declares_lift(unit="_b5_fit_vine_copulas.py:76-96", fixtures=["obs", "vinecop_json", "seed"], draws="seeded")
def declare_monte_carlo_cvm_test(fixtures):
    """Run the Monte Carlo distance test on the invented observations and fitted copula; reduce to the observed distance and the test's result, p-value and simulated distances."""
    import hashlib
    import inspect
    import pathlib
    import tomllib

    import numpy
    import pandas
    import pyvinecopulib
    import xarray

    root = pathlib.Path(__file__).resolve().parents[2]
    stored = "tests/correspondence/extractions/stormy/"
    seed = int(
        fixtures["seed"]
    )  # the one seed, a committed fixture; the new side receives the same value as inputs["seed"]
    seed_stream = numpy.random.default_rng(
        seed
    )  # one seed per simulate call whose legacy call names none, in call order

    class Vine:
        """A fitted vine copula as the legacy calls use it, over the installed library's array interface."""

        def __init__(self, fitted):
            """Hold the library's own fitted copula."""
            self.fitted = fitted

        @property
        def trunc_lvl(self):
            """The truncation level of the fit."""
            return self.fitted.trunc_lvl

        def cdf(self, u, **kwargs):
            """The copula's probabilities at the rows of `u`, with the fixture's seed, on the array form the library takes."""
            return self.fitted.cdf(numpy.asfortranarray(numpy.asarray(u, dtype=float)), seeds=[seed])

        def simulate(self, n, seeds=None):
            """`n` draws as an array; the seeds the legacy call names, else the next seed of the stream built from the fixture's seed."""
            if seeds is None:
                seeds = [int(seed_stream.integers(1, 2**31 - 1))]
            return self.fitted.simulate(n=n, seeds=list(seeds))

        def select(self, data=None, controls=None):
            """Select the structure and pair copulas for `data` in place."""
            self.fitted.select(numpy.asfortranarray(numpy.asarray(data, dtype=float)), controls)

        def to_json(self, path=None):
            """The copula as json text, written to `path` too when one is given."""
            text = self.fitted.to_json()
            if path is not None:
                pathlib.Path(path).write_text(text, encoding="utf-8")
            return text

    def vinecop(source=None, data=None, controls=None):
        """A copula fitted to `data` under `controls`, or loaded from the json file named by `source`."""
        if data is not None:
            return Vine(
                pyvinecopulib.Vinecop.from_data(numpy.asfortranarray(numpy.asarray(data, dtype=float)), controls)
            )
        return Vine(pyvinecopulib.Vinecop.from_file(str(source)))

    unit_texts = [
        ("_b5_fit_vine_copulas.py", 76, 96),
        ("_b5_fit_vine_copulas.py", 58, 71),
        ("_b5_fit_vine_copulas.py", 72, 75),
        ("_utils.py", 421, 434),
        ("_utils.py", 597, 604),
    ]  # (file, first line, last line) of every text this lift runs, the unit's own included
    stop_lines = [
        ("_b5_fit_vine_copulas.py", 78)
    ]  # (file, line) of every register stop marker inside those texts, passed by the recorder
    expected = sorted(
        (entry["key"].split(":")[0], entry["line"])
        for entry in tomllib.loads((root / "tests/correspondence/known_defects.toml").read_text(encoding="utf-8"))[
            "entry"
        ]
        if entry["kind"] == "stop marker"
        and any(
            entry["key"].startswith(file + ":") and first <= entry["line"] <= last for file, first, last in unit_texts
        )
    )
    if expected != sorted(stop_lines):
        raise ValueError(
            f"the register's stop markers inside the texts this lift runs are {expected}, not {sorted(stop_lines)}"
        )

    class Sys:
        """The `sys` the legacy texts read: `exit` is passed at a register stop-marker line and raises anywhere else."""

        def exit(self, *args):
            """Return at a stop-marker line, as the run behind the kept outputs did; else exit as legacy does."""
            frame = inspect.currentframe().f_back
            name = pathlib.Path(frame.f_code.co_filename)
            where = (name.name if name.suffix == ".py" else name.parent.name + ".py", frame.f_lineno)
            if where in stop_lines:
                return None
            raise SystemExit(*args)

        def __getattr__(self, name):
            """Refuse any other attribute: a legacy use of `sys` beyond `exit` must be seen, not stood in for."""
            raise AttributeError(f"the lift's sys recorder does not model sys.{name}")

    callee_labels = {
        ("_b5_fit_vine_copulas", "58-71"): (
            "stored-text:1:8be614a46a8213b16672ec7a4dcf588adc63b56fbc661a7a1ceadd8f9ee3258c",
            58,
        ),
        ("_b5_fit_vine_copulas", "72-75"): (
            "stored-text:1:ccbb3f556df6d718de11f1980cca6eb116ca913821018a2816c5155fc59a1b8f",
            72,
        ),
        ("_utils", "421-434"): ("stored-text:1:4ef6e81b8733a313a33f666ed883055d16ca97779e8c7c13d1f63dfdb23def9d", 421),
        ("_utils", "597-604"): ("stored-text:1:efef30214c4a04554a2932afb505cf3fe056333ff4b223b46bd16ee7581d7394", 597),
    }
    namespace = {"np": numpy, "pd": pandas, "sys": Sys()}
    for (stem, name), (label, first) in callee_labels.items():
        data = (root / stored / stem / f"{name}.txt").read_bytes()
        if "stored-text:1:" + hashlib.sha256(data).hexdigest() != label:
            raise ValueError(f"the stored text {stem}/{name}.txt is not the text this declaration was written against")
        # Blank lines first, so that the callee's line numbers are its legacy ones; compiled under its own stored path.
        exec(compile("\n" * (first - 1) + data.decode("utf-8"), f"{stored}{stem}/{name}.txt", "exec"), namespace)
    vine = Vine(pyvinecopulib.Vinecop.from_json(str(fixtures["vinecop_json"][0])))
    bindings = {
        "np": numpy,
        "pd": pandas,
        "sys": namespace["sys"],
        "empirical_multivariate_cdf": namespace["empirical_multivariate_cdf"],
        "compute_cvm_criterion": namespace["compute_cvm_criterion"],
        "simulate_from_copula": namespace["simulate_from_copula"],
        "get_quantile_from_value": namespace["get_quantile_from_value"],
    }

    def reduce(finished):
        """The observed distance, and the test's result, position and simulated distances."""
        result, pvalue, observed, simulated = finished["compare_emp_cvm_criterion_to_dist_from_copula_sims"](
            8, fixtures["obs"], vine, 0.05
        )
        return xarray.Dataset(
            {
                "cvm_crit_obs": ((), float(observed)),
                "mc_result": ((), str(result)),
                "pvalue": ((), float(pvalue)),
                "s_cvm_crit_sim": ("simulation", simulated.to_numpy(dtype=float)),
            }
        )

    return bindings, reduce


@declares_lift(unit="_b5_fit_vine_copulas.py:97-119", fixtures=["obs", "vinecop_json", "seed"], draws="seeded")
def declare_goodness_of_fit_figures(fixtures):
    """Run the figure-drawing function on the invented observations and fitted copula; reduce to the figures it saves and what they drew."""
    import hashlib
    import inspect
    import pathlib
    import textwrap
    import tomllib
    import types

    import matplotlib
    import numpy
    import pandas
    import pyvinecopulib
    import seaborn
    from matplotlib import patches as mpatches
    from matplotlib.lines import Line2D
    from scipy import stats

    matplotlib.use("agg")
    import matplotlib.pyplot as pyplot
    import xarray

    root = pathlib.Path(__file__).resolve().parents[2]
    stored = "tests/correspondence/extractions/stormy/"
    tmp_prefix = ""
    seed = int(
        fixtures["seed"]
    )  # the one seed, a committed fixture; the new side receives the same value as inputs["seed"]
    seed_stream = numpy.random.default_rng(
        seed
    )  # one seed per simulate call whose legacy call names none, in call order

    class Vine:
        """A fitted vine copula as the legacy calls use it, over the installed library's array interface."""

        def __init__(self, fitted):
            """Hold the library's own fitted copula."""
            self.fitted = fitted

        @property
        def trunc_lvl(self):
            """The truncation level of the fit."""
            return self.fitted.trunc_lvl

        def cdf(self, u, **kwargs):
            """The copula's probabilities at the rows of `u`, with the fixture's seed, on the array form the library takes."""
            return self.fitted.cdf(numpy.asfortranarray(numpy.asarray(u, dtype=float)), seeds=[seed])

        def simulate(self, n, seeds=None):
            """`n` draws as an array; the seeds the legacy call names, else the next seed of the stream built from the fixture's seed."""
            if seeds is None:
                seeds = [int(seed_stream.integers(1, 2**31 - 1))]
            return self.fitted.simulate(n=n, seeds=list(seeds))

        def select(self, data=None, controls=None):
            """Select the structure and pair copulas for `data` in place."""
            self.fitted.select(numpy.asfortranarray(numpy.asarray(data, dtype=float)), controls)

        def to_json(self, path=None):
            """The copula as json text, written to `path` too when one is given."""
            text = self.fitted.to_json()
            if path is not None:
                pathlib.Path(path).write_text(text, encoding="utf-8")
            return text

    def vinecop(source=None, data=None, controls=None):
        """A copula fitted to `data` under `controls`, or loaded from the json file named by `source`."""
        if data is not None:
            return Vine(
                pyvinecopulib.Vinecop.from_data(numpy.asfortranarray(numpy.asarray(data, dtype=float)), controls)
            )
        return Vine(pyvinecopulib.Vinecop.from_file(str(source)))

    pv_binding = types.SimpleNamespace(FitControlsVinecop=pyvinecopulib.FitControlsVinecop, Vinecop=vinecop)

    saved = []  # one entry per figure the callees saved: the path they named and what the figure drew

    def figure_contents(figure):
        """What a figure drew that does not depend on a random draw: axis labels, dashed observed-statistic lines, titles of the first panel."""
        axes = figure.axes
        return {
            "xlabels": [ax.get_xlabel() for ax in axes],
            "ylabels": [ax.get_ylabel() for ax in axes],
            "observed": sorted(
                float(line.get_xdata()[0]) for ax in axes for line in ax.lines if line.get_linestyle() == "--"
            ),
            "titles": [ax.get_title() for ax in axes],
        }

    class Plt:
        """The `plt` the callees draw with: real figures drawn in memory, a record of each save, nothing written."""

        def subplots(self, *args, **kwargs):
            """A real figure and axes."""
            return pyplot.subplots(*args, **kwargs)

        def savefig(self, path, **kwargs):
            """Keep what the current figure drew under the path named, and write no file."""
            saved.append(
                (str(path).replace(tmp_prefix, "<tmp>/") if tmp_prefix else str(path), figure_contents(pyplot.gcf()))
            )

        def clf(self):
            """Clear the current figure, as the legacy callee does after each save."""
            pyplot.clf()

        def tight_layout(self, *args, **kwargs):
            """Lay the current figure out."""
            pyplot.tight_layout(*args, **kwargs)

        def __getattr__(self, name):
            """Refuse any other attribute: a drawing call this stand-in does not model must not pass unseen."""
            raise AttributeError(f"the lift's plt stand-in does not model plt.{name}")

    unit_texts = [
        ("_b5_fit_vine_copulas.py", 38, 57),
        ("_b5_fit_vine_copulas.py", 58, 71),
        ("_b5_fit_vine_copulas.py", 72, 75),
        ("_b5_fit_vine_copulas.py", 76, 96),
        ("_utils.py", 421, 434),
        ("_utils.py", 597, 604),
        ("_utils.py", 605, 660),
        ("_utils.py", 661, 717),
        ("_utils.py", 718, 746),
        ("_utils.py", 747, 856),
        ("_utils.py", 857, 921),
        ("_utils.py", 922, 990),
    ]  # (file, first line, last line) of every text this lift runs, the unit's own included
    stop_lines = [
        ("_b5_fit_vine_copulas.py", 48),
        ("_b5_fit_vine_copulas.py", 78),
    ]  # (file, line) of every register stop marker inside those texts, passed by the recorder
    expected = sorted(
        (entry["key"].split(":")[0], entry["line"])
        for entry in tomllib.loads((root / "tests/correspondence/known_defects.toml").read_text(encoding="utf-8"))[
            "entry"
        ]
        if entry["kind"] == "stop marker"
        and any(
            entry["key"].startswith(file + ":") and first <= entry["line"] <= last for file, first, last in unit_texts
        )
    )
    if expected != sorted(stop_lines):
        raise ValueError(
            f"the register's stop markers inside the texts this lift runs are {expected}, not {sorted(stop_lines)}"
        )

    class Sys:
        """The `sys` the legacy texts read: `exit` is passed at a register stop-marker line and raises anywhere else."""

        def exit(self, *args):
            """Return at a stop-marker line, as the run behind the kept outputs did; else exit as legacy does."""
            frame = inspect.currentframe().f_back
            name = pathlib.Path(frame.f_code.co_filename)
            where = (name.name if name.suffix == ".py" else name.parent.name + ".py", frame.f_lineno)
            if where in stop_lines:
                return None
            raise SystemExit(*args)

        def __getattr__(self, name):
            """Refuse any other attribute: a legacy use of `sys` beyond `exit` must be seen, not stood in for."""
            raise AttributeError(f"the lift's sys recorder does not model sys.{name}")

    callee_labels = {
        ("_b5_fit_vine_copulas", "38-57"): (
            "stored-text:1:cf07650fab513633921570bdc6cb5908f69b30151834e26e862639c7cdcf4025",
            38,
        ),
        ("_b5_fit_vine_copulas", "58-71"): (
            "stored-text:1:8be614a46a8213b16672ec7a4dcf588adc63b56fbc661a7a1ceadd8f9ee3258c",
            58,
        ),
        ("_b5_fit_vine_copulas", "72-75"): (
            "stored-text:1:ccbb3f556df6d718de11f1980cca6eb116ca913821018a2816c5155fc59a1b8f",
            72,
        ),
        ("_b5_fit_vine_copulas", "76-96"): (
            "stored-text:1:4478de3f0d6a992d5dbb2571eba1f9d5efdc2c516d9402ef821f77bf4fe44b65",
            76,
        ),
        ("_utils", "421-434"): ("stored-text:1:4ef6e81b8733a313a33f666ed883055d16ca97779e8c7c13d1f63dfdb23def9d", 421),
        ("_utils", "597-604"): ("stored-text:1:efef30214c4a04554a2932afb505cf3fe056333ff4b223b46bd16ee7581d7394", 597),
        ("_utils", "605-660"): ("stored-text:1:f7cf4b0fef56d6956864824f37f042b5c47a53dea922996f83e8a55b2051e89b", 605),
        ("_utils", "661-717"): ("stored-text:1:7a6467a5addf894a7aa686d1890eb41a333984baa05b02227784168e53f320fe", 661),
        ("_utils", "718-746"): ("stored-text:1:303748bf356cb7c6339e2c0ec17bbbbd763b791fef286d81c2c660b3fa97ebbb", 718),
        ("_utils", "747-856"): ("stored-text:1:9c39c8cfd602394a12629dd249401f6bfee7d305688b358193bc5d54d06b1ddd", 747),
        ("_utils", "857-921"): ("stored-text:1:3e0cbd9c540ac11b9f87e7993da1f4146b429e3ae6d54c828e9bfd189dce1c8e", 857),
        ("_utils", "922-990"): ("stored-text:1:cec2082f2179b8214be6828a5a2b22b73d52c27a5e247bf7492853a5841a587a", 922),
    }
    namespace = {
        "np": numpy,
        "pd": pandas,
        "sys": Sys(),
        "pv": pv_binding,
        "plt": Plt(),
        "sns": seaborn,
        "mpatches": mpatches,
        "Line2D": Line2D,
        "textwrap": textwrap,
        "kendalltau": stats.kendalltau,
        "gaussian_kde": stats.gaussian_kde,
        "stats": stats,
        "dir_fitting_maringals": "marginals/",
    }
    for (stem, name), (label, first) in callee_labels.items():
        data = (root / stored / stem / f"{name}.txt").read_bytes()
        if "stored-text:1:" + hashlib.sha256(data).hexdigest() != label:
            raise ValueError(f"the stored text {stem}/{name}.txt is not the text this declaration was written against")
        # Blank lines first, so that the callee's line numbers are its legacy ones; compiled under its own stored path.
        exec(compile("\n" * (first - 1) + data.decode("utf-8"), f"{stored}{stem}/{name}.txt", "exec"), namespace)

    def pack_figures(figure_records):
        """One variable group per saved figure: path, axis labels, dashed observed-statistic lines and the panel titles in three groups.

        The titles of the observed panels and of the simulated panels ("Simulated Data (n=...)") depend on nothing but the
        data and the seeded vine draws. The other titles state a test's result and rate, which the licensed stop markers
        change and the pandas draws of the bootstrap test decide, so they form a component of their own.
        """
        data = {}
        for i, (path, contents) in enumerate(figure_records):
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

    vine = Vine(pyvinecopulib.Vinecop.from_json(str(fixtures["vinecop_json"][0])))
    bindings = {
        "compare_emp_cvm_criterion_to_dist_from_copula_sims": namespace[
            "compare_emp_cvm_criterion_to_dist_from_copula_sims"
        ],
        "simulate_from_copula": namespace["simulate_from_copula"],
        "plot_obs_vs_montecarlo_simulated_statstic": namespace["plot_obs_vs_montecarlo_simulated_statstic"],
        "evaluate_copula_fit_based_on_comparing_simulated_marginals_with_obervations": namespace[
            "evaluate_copula_fit_based_on_comparing_simulated_marginals_with_obervations"
        ],
        "evaluate_copula_fit_based_on_comparing_kendalltaus_for_each_variable_pair": namespace[
            "evaluate_copula_fit_based_on_comparing_kendalltaus_for_each_variable_pair"
        ],
    }

    def reduce(finished):
        """The saved figures, in order, and what each drew."""
        finished["create_vinecop_gof_plots"](
            df_obs=fixtures["obs"],
            cop_fitted=vine,
            n_for_density_plot=60,
            n_for_marginal_cdf_comparison=2,
            n_for_montecarlo_tau_test=6,
            n_for_montecarlo_cvm_test=6,
            alpha=0.05,
            fldr_plots="plots/",
            event_key="rain_events",
        )
        pyplot.close("all")
        return xarray.Dataset(pack_figures(saved))

    return bindings, reduce


@declares_lift(
    unit="_b5_fit_vine_copulas.py:297-328",
    fixtures=["obs", "vinecop_json", "fitted_cdf_long", "sensitivity_results", "seed"],
    draws="seeded",
)
def declare_final_copula_and_figures(fixtures):
    """Run the final-copula cell on the invented fitted copula and tables; reduce to the copy of the saved fit and the figures it saves."""
    import hashlib
    import inspect
    import pathlib
    import textwrap
    import tomllib
    import types

    import matplotlib
    import numpy
    import pandas
    import pyvinecopulib
    import seaborn
    from matplotlib import patches as mpatches
    from matplotlib.lines import Line2D
    from scipy import stats

    matplotlib.use("agg")
    import shutil
    import tempfile

    import matplotlib.pyplot as pyplot
    import xarray

    root = pathlib.Path(__file__).resolve().parents[2]
    stored = "tests/correspondence/extractions/stormy/"
    workdir = tempfile.mkdtemp(
        prefix="dependence-modelling-lift-"
    )  # the run's own scratch directory, removed by the reduction
    tmp_prefix = workdir + "/"

    class PdBinding:
        """pandas as the legacy cells name it, except that `read_csv` returns the fixture the named file stands for."""

        def __getattr__(self, name):
            """Everything but `read_csv` is pandas' own."""
            return getattr(pandas, name)

        def read_csv(self, path, **kwargs):
            """The fixture table for the csv the legacy code reads; any other file is an error."""
            if str(path).endswith("_empirical_vs_fitted.csv"):
                return fixtures["fitted_cdf_long"].copy()
            if str(path).endswith("copula_fit_sensitivity_analysis_results.csv"):
                table = fixtures["sensitivity_results"].copy()
                table["f_vinecop_params"] = saved_fit_path
                return table
            raise FileNotFoundError(f"the lift reads no csv named {path}")

    pd_binding = PdBinding()
    saved_fit_path = tmp_prefix + "selected_fit.json"
    pathlib.Path(saved_fit_path).write_text(str(fixtures["vinecop_json"][0]), encoding="utf-8")
    seed = int(
        fixtures["seed"]
    )  # the one seed, a committed fixture; the new side receives the same value as inputs["seed"]
    seed_stream = numpy.random.default_rng(
        seed
    )  # one seed per simulate call whose legacy call names none, in call order

    class Vine:
        """A fitted vine copula as the legacy calls use it, over the installed library's array interface."""

        def __init__(self, fitted):
            """Hold the library's own fitted copula."""
            self.fitted = fitted

        @property
        def trunc_lvl(self):
            """The truncation level of the fit."""
            return self.fitted.trunc_lvl

        def cdf(self, u, **kwargs):
            """The copula's probabilities at the rows of `u`, with the fixture's seed, on the array form the library takes."""
            return self.fitted.cdf(numpy.asfortranarray(numpy.asarray(u, dtype=float)), seeds=[seed])

        def simulate(self, n, seeds=None):
            """`n` draws as an array; the seeds the legacy call names, else the next seed of the stream built from the fixture's seed."""
            if seeds is None:
                seeds = [int(seed_stream.integers(1, 2**31 - 1))]
            return self.fitted.simulate(n=n, seeds=list(seeds))

        def select(self, data=None, controls=None):
            """Select the structure and pair copulas for `data` in place."""
            self.fitted.select(numpy.asfortranarray(numpy.asarray(data, dtype=float)), controls)

        def to_json(self, path=None):
            """The copula as json text, written to `path` too when one is given."""
            text = self.fitted.to_json()
            if path is not None:
                pathlib.Path(path).write_text(text, encoding="utf-8")
            return text

    def vinecop(source=None, data=None, controls=None):
        """A copula fitted to `data` under `controls`, or loaded from the json file named by `source`."""
        if data is not None:
            return Vine(
                pyvinecopulib.Vinecop.from_data(numpy.asfortranarray(numpy.asarray(data, dtype=float)), controls)
            )
        return Vine(pyvinecopulib.Vinecop.from_file(str(source)))

    pv_binding = types.SimpleNamespace(FitControlsVinecop=pyvinecopulib.FitControlsVinecop, Vinecop=vinecop)

    saved = []  # one entry per figure the callees saved: the path they named and what the figure drew

    def figure_contents(figure):
        """What a figure drew that does not depend on a random draw: axis labels, dashed observed-statistic lines, titles of the first panel."""
        axes = figure.axes
        return {
            "xlabels": [ax.get_xlabel() for ax in axes],
            "ylabels": [ax.get_ylabel() for ax in axes],
            "observed": sorted(
                float(line.get_xdata()[0]) for ax in axes for line in ax.lines if line.get_linestyle() == "--"
            ),
            "titles": [ax.get_title() for ax in axes],
        }

    class Plt:
        """The `plt` the callees draw with: real figures drawn in memory, a record of each save, nothing written."""

        def subplots(self, *args, **kwargs):
            """A real figure and axes."""
            return pyplot.subplots(*args, **kwargs)

        def savefig(self, path, **kwargs):
            """Keep what the current figure drew under the path named, and write no file."""
            saved.append(
                (str(path).replace(tmp_prefix, "<tmp>/") if tmp_prefix else str(path), figure_contents(pyplot.gcf()))
            )

        def clf(self):
            """Clear the current figure, as the legacy callee does after each save."""
            pyplot.clf()

        def tight_layout(self, *args, **kwargs):
            """Lay the current figure out."""
            pyplot.tight_layout(*args, **kwargs)

        def __getattr__(self, name):
            """Refuse any other attribute: a drawing call this stand-in does not model must not pass unseen."""
            raise AttributeError(f"the lift's plt stand-in does not model plt.{name}")

    unit_texts = [
        ("_b5_fit_vine_copulas.py", 38, 57),
        ("_b5_fit_vine_copulas.py", 58, 71),
        ("_b5_fit_vine_copulas.py", 72, 75),
        ("_b5_fit_vine_copulas.py", 76, 96),
        ("_utils.py", 421, 434),
        ("_utils.py", 597, 604),
        ("_utils.py", 605, 660),
        ("_utils.py", 661, 717),
        ("_utils.py", 718, 746),
        ("_utils.py", 747, 856),
        ("_utils.py", 857, 921),
        ("_utils.py", 922, 990),
        ("_b5_fit_vine_copulas.py", 97, 119),
        ("_b5_fit_vine_copulas.py", 297, 328),
        ("_utils.py", 410, 420),
    ]  # (file, first line, last line) of every text this lift runs, the unit's own included
    stop_lines = [
        ("_b5_fit_vine_copulas.py", 48),
        ("_b5_fit_vine_copulas.py", 78),
    ]  # (file, line) of every register stop marker inside those texts, passed by the recorder
    expected = sorted(
        (entry["key"].split(":")[0], entry["line"])
        for entry in tomllib.loads((root / "tests/correspondence/known_defects.toml").read_text(encoding="utf-8"))[
            "entry"
        ]
        if entry["kind"] == "stop marker"
        and any(
            entry["key"].startswith(file + ":") and first <= entry["line"] <= last for file, first, last in unit_texts
        )
    )
    if expected != sorted(stop_lines):
        raise ValueError(
            f"the register's stop markers inside the texts this lift runs are {expected}, not {sorted(stop_lines)}"
        )

    class Sys:
        """The `sys` the legacy texts read: `exit` is passed at a register stop-marker line and raises anywhere else."""

        def exit(self, *args):
            """Return at a stop-marker line, as the run behind the kept outputs did; else exit as legacy does."""
            frame = inspect.currentframe().f_back
            name = pathlib.Path(frame.f_code.co_filename)
            where = (name.name if name.suffix == ".py" else name.parent.name + ".py", frame.f_lineno)
            if where in stop_lines:
                return None
            raise SystemExit(*args)

        def __getattr__(self, name):
            """Refuse any other attribute: a legacy use of `sys` beyond `exit` must be seen, not stood in for."""
            raise AttributeError(f"the lift's sys recorder does not model sys.{name}")

    callee_labels = {
        ("_b5_fit_vine_copulas", "38-57"): (
            "stored-text:1:cf07650fab513633921570bdc6cb5908f69b30151834e26e862639c7cdcf4025",
            38,
        ),
        ("_b5_fit_vine_copulas", "58-71"): (
            "stored-text:1:8be614a46a8213b16672ec7a4dcf588adc63b56fbc661a7a1ceadd8f9ee3258c",
            58,
        ),
        ("_b5_fit_vine_copulas", "72-75"): (
            "stored-text:1:ccbb3f556df6d718de11f1980cca6eb116ca913821018a2816c5155fc59a1b8f",
            72,
        ),
        ("_b5_fit_vine_copulas", "76-96"): (
            "stored-text:1:4478de3f0d6a992d5dbb2571eba1f9d5efdc2c516d9402ef821f77bf4fe44b65",
            76,
        ),
        ("_utils", "421-434"): ("stored-text:1:4ef6e81b8733a313a33f666ed883055d16ca97779e8c7c13d1f63dfdb23def9d", 421),
        ("_utils", "597-604"): ("stored-text:1:efef30214c4a04554a2932afb505cf3fe056333ff4b223b46bd16ee7581d7394", 597),
        ("_utils", "605-660"): ("stored-text:1:f7cf4b0fef56d6956864824f37f042b5c47a53dea922996f83e8a55b2051e89b", 605),
        ("_utils", "661-717"): ("stored-text:1:7a6467a5addf894a7aa686d1890eb41a333984baa05b02227784168e53f320fe", 661),
        ("_utils", "718-746"): ("stored-text:1:303748bf356cb7c6339e2c0ec17bbbbd763b791fef286d81c2c660b3fa97ebbb", 718),
        ("_utils", "747-856"): ("stored-text:1:9c39c8cfd602394a12629dd249401f6bfee7d305688b358193bc5d54d06b1ddd", 747),
        ("_utils", "857-921"): ("stored-text:1:3e0cbd9c540ac11b9f87e7993da1f4146b429e3ae6d54c828e9bfd189dce1c8e", 857),
        ("_utils", "922-990"): ("stored-text:1:cec2082f2179b8214be6828a5a2b22b73d52c27a5e247bf7492853a5841a587a", 922),
        ("_b5_fit_vine_copulas", "97-119"): (
            "stored-text:1:1cee0038b11a5b982bcf6f10e6898be1513131fed3a5f8c17b3ae26ea978bd8d",
            97,
        ),
        ("_utils", "410-420"): ("stored-text:1:c0f0f53e259dcbcf9ef15a91817aea99299930c746892cafe6700f9a1424baff", 410),
    }
    namespace = {
        "np": numpy,
        "pd": pd_binding,
        "dir_vinecop": tmp_prefix,
        "sys": Sys(),
        "pv": pv_binding,
        "plt": Plt(),
        "sns": seaborn,
        "mpatches": mpatches,
        "Line2D": Line2D,
        "textwrap": textwrap,
        "kendalltau": stats.kendalltau,
        "gaussian_kde": stats.gaussian_kde,
        "stats": stats,
        "dir_fitting_maringals": "marginals/",
    }
    for (stem, name), (label, first) in callee_labels.items():
        data = (root / stored / stem / f"{name}.txt").read_bytes()
        if "stored-text:1:" + hashlib.sha256(data).hexdigest() != label:
            raise ValueError(f"the stored text {stem}/{name}.txt is not the text this declaration was written against")
        # Blank lines first, so that the callee's line numbers are its legacy ones; compiled under its own stored path.
        exec(compile("\n" * (first - 1) + data.decode("utf-8"), f"{stored}{stem}/{name}.txt", "exec"), namespace)

    def pack_figures(figure_records):
        """One variable group per saved figure: path, axis labels, dashed observed-statistic lines and the panel titles in three groups.

        The titles of the observed panels and of the simulated panels ("Simulated Data (n=...)") depend on nothing but the
        data and the seeded vine draws. The other titles state a test's result and rate, which the licensed stop markers
        change and the pandas draws of the bootstrap test decide, so they form a component of their own.
        """
        data = {}
        for i, (path, contents) in enumerate(figure_records):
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

    bindings = {
        "format_fitted_cdf_values_for_fitting_copula": namespace["format_fitted_cdf_values_for_fitting_copula"],
        "create_vinecop_gof_plots": namespace["create_vinecop_gof_plots"],
    }
    bindings.update(
        {
            "pd": pd_binding,
            "pv": pv_binding,
            "shutil": shutil,
            "Path": pathlib.Path,
            "dic_event_summaries": {
                "surge_events": None,
                "rain_events": None,
                "compound_events": None,
                "other_events": None,
            },
            "dir_vinecop": tmp_prefix,
            "control_idx": 1,
        }
    )

    def reduce(finished):
        """The saved fit's copy (its text), the figures saved, and what they drew."""
        copied = pathlib.Path(tmp_prefix + "vinecop_params_other_events.json").read_text(encoding="utf-8")
        pyplot.close("all")
        data = pack_figures(saved)
        data["copied_fit_matches_saved_fit"] = ((), copied == str(fixtures["vinecop_json"][0]))
        shutil.rmtree(workdir, ignore_errors=True)
        return xarray.Dataset(data)

    return bindings, reduce


@declares_lift(unit="_b5_fit_vine_copulas.py:128-240", fixtures=["fitted_cdf_long", "seed"], draws="seeded")
def declare_fit_control_sensitivity(fixtures):
    """Run the fit-sensitivity cell on the invented tables; reduce to the table of tested settings it writes and the figures it saves."""
    import hashlib
    import inspect
    import pathlib
    import textwrap
    import tomllib
    import types

    import matplotlib
    import numpy
    import pandas
    import pyvinecopulib
    import seaborn
    from matplotlib import patches as mpatches
    from matplotlib.lines import Line2D
    from scipy import stats

    matplotlib.use("agg")
    import shutil
    import tempfile

    import matplotlib.pyplot as pyplot
    import xarray

    root = pathlib.Path(__file__).resolve().parents[2]
    stored = "tests/correspondence/extractions/stormy/"
    workdir = tempfile.mkdtemp(
        prefix="dependence-modelling-lift-"
    )  # the run's own scratch directory, removed by the reduction
    tmp_prefix = workdir + "/"

    class PdBinding:
        """pandas as the legacy cells name it, except that `read_csv` returns the fixture the named file stands for."""

        def __getattr__(self, name):
            """Everything but `read_csv` is pandas' own."""
            return getattr(pandas, name)

        def read_csv(self, path, **kwargs):
            """The fixture table for the csv the legacy code reads; any other file is an error."""
            if str(path).endswith("_empirical_vs_fitted.csv"):
                return fixtures["fitted_cdf_long"].copy()
            raise FileNotFoundError(f"the lift reads no csv named {path}")

    pd_binding = PdBinding()
    seed = int(
        fixtures["seed"]
    )  # the one seed, a committed fixture; the new side receives the same value as inputs["seed"]
    seed_stream = numpy.random.default_rng(
        seed
    )  # one seed per simulate call whose legacy call names none, in call order

    class Vine:
        """A fitted vine copula as the legacy calls use it, over the installed library's array interface."""

        def __init__(self, fitted):
            """Hold the library's own fitted copula."""
            self.fitted = fitted

        @property
        def trunc_lvl(self):
            """The truncation level of the fit."""
            return self.fitted.trunc_lvl

        def cdf(self, u, **kwargs):
            """The copula's probabilities at the rows of `u`, with the fixture's seed, on the array form the library takes."""
            return self.fitted.cdf(numpy.asfortranarray(numpy.asarray(u, dtype=float)), seeds=[seed])

        def simulate(self, n, seeds=None):
            """`n` draws as an array; the seeds the legacy call names, else the next seed of the stream built from the fixture's seed."""
            if seeds is None:
                seeds = [int(seed_stream.integers(1, 2**31 - 1))]
            return self.fitted.simulate(n=n, seeds=list(seeds))

        def select(self, data=None, controls=None):
            """Select the structure and pair copulas for `data` in place."""
            self.fitted.select(numpy.asfortranarray(numpy.asarray(data, dtype=float)), controls)

        def to_json(self, path=None):
            """The copula as json text, written to `path` too when one is given."""
            text = self.fitted.to_json()
            if path is not None:
                pathlib.Path(path).write_text(text, encoding="utf-8")
            return text

    def vinecop(source=None, data=None, controls=None):
        """A copula fitted to `data` under `controls`, or loaded from the json file named by `source`."""
        if data is not None:
            return Vine(
                pyvinecopulib.Vinecop.from_data(numpy.asfortranarray(numpy.asarray(data, dtype=float)), controls)
            )
        return Vine(pyvinecopulib.Vinecop.from_file(str(source)))

    pv_binding = types.SimpleNamespace(FitControlsVinecop=pyvinecopulib.FitControlsVinecop, Vinecop=vinecop)

    saved = []  # one entry per figure the callees saved: the path they named and what the figure drew

    def figure_contents(figure):
        """What a figure drew that does not depend on a random draw: axis labels, dashed observed-statistic lines, titles of the first panel."""
        axes = figure.axes
        return {
            "xlabels": [ax.get_xlabel() for ax in axes],
            "ylabels": [ax.get_ylabel() for ax in axes],
            "observed": sorted(
                float(line.get_xdata()[0]) for ax in axes for line in ax.lines if line.get_linestyle() == "--"
            ),
            "titles": [ax.get_title() for ax in axes],
        }

    class Plt:
        """The `plt` the callees draw with: real figures drawn in memory, a record of each save, nothing written."""

        def subplots(self, *args, **kwargs):
            """A real figure and axes."""
            return pyplot.subplots(*args, **kwargs)

        def savefig(self, path, **kwargs):
            """Keep what the current figure drew under the path named, and write no file."""
            saved.append(
                (str(path).replace(tmp_prefix, "<tmp>/") if tmp_prefix else str(path), figure_contents(pyplot.gcf()))
            )

        def clf(self):
            """Clear the current figure, as the legacy callee does after each save."""
            pyplot.clf()

        def tight_layout(self, *args, **kwargs):
            """Lay the current figure out."""
            pyplot.tight_layout(*args, **kwargs)

        def __getattr__(self, name):
            """Refuse any other attribute: a drawing call this stand-in does not model must not pass unseen."""
            raise AttributeError(f"the lift's plt stand-in does not model plt.{name}")

    unit_texts = [
        ("_b5_fit_vine_copulas.py", 128, 240),
        ("_b5_fit_vine_copulas.py", 58, 71),
        ("_b5_fit_vine_copulas.py", 72, 75),
        ("_b5_fit_vine_copulas.py", 76, 96),
        ("_b5_fit_vine_copulas.py", 120, 127),
        ("_utils.py", 410, 420),
        ("_utils.py", 421, 434),
        ("_utils.py", 597, 604),
        ("_utils.py", 605, 660),
        ("_utils.py", 661, 717),
        ("_utils.py", 718, 746),
        ("_utils.py", 747, 856),
    ]  # (file, first line, last line) of every text this lift runs, the unit's own included
    stop_lines = [
        ("_b5_fit_vine_copulas.py", 78)
    ]  # (file, line) of every register stop marker inside those texts, passed by the recorder
    expected = sorted(
        (entry["key"].split(":")[0], entry["line"])
        for entry in tomllib.loads((root / "tests/correspondence/known_defects.toml").read_text(encoding="utf-8"))[
            "entry"
        ]
        if entry["kind"] == "stop marker"
        and any(
            entry["key"].startswith(file + ":") and first <= entry["line"] <= last for file, first, last in unit_texts
        )
    )
    if expected != sorted(stop_lines):
        raise ValueError(
            f"the register's stop markers inside the texts this lift runs are {expected}, not {sorted(stop_lines)}"
        )

    class Sys:
        """The `sys` the legacy texts read: `exit` is passed at a register stop-marker line and raises anywhere else."""

        def exit(self, *args):
            """Return at a stop-marker line, as the run behind the kept outputs did; else exit as legacy does."""
            frame = inspect.currentframe().f_back
            name = pathlib.Path(frame.f_code.co_filename)
            where = (name.name if name.suffix == ".py" else name.parent.name + ".py", frame.f_lineno)
            if where in stop_lines:
                return None
            raise SystemExit(*args)

        def __getattr__(self, name):
            """Refuse any other attribute: a legacy use of `sys` beyond `exit` must be seen, not stood in for."""
            raise AttributeError(f"the lift's sys recorder does not model sys.{name}")

    callee_labels = {
        ("_b5_fit_vine_copulas", "58-71"): (
            "stored-text:1:8be614a46a8213b16672ec7a4dcf588adc63b56fbc661a7a1ceadd8f9ee3258c",
            58,
        ),
        ("_b5_fit_vine_copulas", "72-75"): (
            "stored-text:1:ccbb3f556df6d718de11f1980cca6eb116ca913821018a2816c5155fc59a1b8f",
            72,
        ),
        ("_b5_fit_vine_copulas", "76-96"): (
            "stored-text:1:4478de3f0d6a992d5dbb2571eba1f9d5efdc2c516d9402ef821f77bf4fe44b65",
            76,
        ),
        ("_b5_fit_vine_copulas", "120-127"): (
            "stored-text:1:d6ec7761d6d47ba44e6fd879ffc0b5d03b723e3f0d79bf4df82afed629be00c0",
            120,
        ),
        ("_utils", "410-420"): ("stored-text:1:c0f0f53e259dcbcf9ef15a91817aea99299930c746892cafe6700f9a1424baff", 410),
        ("_utils", "421-434"): ("stored-text:1:4ef6e81b8733a313a33f666ed883055d16ca97779e8c7c13d1f63dfdb23def9d", 421),
        ("_utils", "597-604"): ("stored-text:1:efef30214c4a04554a2932afb505cf3fe056333ff4b223b46bd16ee7581d7394", 597),
        ("_utils", "605-660"): ("stored-text:1:f7cf4b0fef56d6956864824f37f042b5c47a53dea922996f83e8a55b2051e89b", 605),
        ("_utils", "661-717"): ("stored-text:1:7a6467a5addf894a7aa686d1890eb41a333984baa05b02227784168e53f320fe", 661),
        ("_utils", "718-746"): ("stored-text:1:303748bf356cb7c6339e2c0ec17bbbbd763b791fef286d81c2c660b3fa97ebbb", 718),
        ("_utils", "747-856"): ("stored-text:1:9c39c8cfd602394a12629dd249401f6bfee7d305688b358193bc5d54d06b1ddd", 747),
    }
    namespace = {
        "np": numpy,
        "pd": pd_binding,
        "dir_vinecop": tmp_prefix,
        "sys": Sys(),
        "pv": pv_binding,
        "plt": Plt(),
        "sns": seaborn,
        "mpatches": mpatches,
        "Line2D": Line2D,
        "textwrap": textwrap,
        "kendalltau": stats.kendalltau,
        "gaussian_kde": stats.gaussian_kde,
        "stats": stats,
        "dir_fitting_maringals": "marginals/",
    }
    for (stem, name), (label, first) in callee_labels.items():
        data = (root / stored / stem / f"{name}.txt").read_bytes()
        if "stored-text:1:" + hashlib.sha256(data).hexdigest() != label:
            raise ValueError(f"the stored text {stem}/{name}.txt is not the text this declaration was written against")
        # Blank lines first, so that the callee's line numbers are its legacy ones; compiled under its own stored path.
        exec(compile("\n" * (first - 1) + data.decode("utf-8"), f"{stored}{stem}/{name}.txt", "exec"), namespace)

    def pack_figures(figure_records):
        """One variable group per saved figure: path, axis labels, dashed observed-statistic lines and the panel titles in three groups.

        The titles of the observed panels and of the simulated panels ("Simulated Data (n=...)") depend on nothing but the
        data and the seeded vine draws. The other titles state a test's result and rate, which the licensed stop markers
        change and the pandas draws of the bootstrap test decide, so they form a component of their own.
        """
        data = {}
        for i, (path, contents) in enumerate(figure_records):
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

    bindings = {
        "format_fitted_cdf_values_for_fitting_copula": namespace["format_fitted_cdf_values_for_fitting_copula"],
        "compare_emp_cvm_criterion_to_dist_from_copula_sims": namespace[
            "compare_emp_cvm_criterion_to_dist_from_copula_sims"
        ],
        "compute_obs_cvm_stat": namespace["compute_obs_cvm_stat"],
        "evaluate_copula_fit_based_on_comparing_kendalltaus_for_each_variable_pair": namespace[
            "evaluate_copula_fit_based_on_comparing_kendalltaus_for_each_variable_pair"
        ],
        "plot_obs_vs_montecarlo_simulated_statstic": namespace["plot_obs_vs_montecarlo_simulated_statstic"],
    }
    bindings.update(
        {
            "pd": pd_binding,
            "np": numpy,
            "pv": pv_binding,
            "shutil": shutil,
            "Path": pathlib.Path,
            "dic_event_summaries": {
                "surge_events": None,
                "rain_events": None,
                "compound_events": None,
                "other_events": None,
            },
            "dir_vinecop": tmp_prefix,
        }
    )

    def reduce(finished):
        """The written table, ordered by setting, the figures saved."""
        table = pandas.read_csv(
            tmp_prefix + "plots_other_events_control_testing/copula_fit_sensitivity_analysis_results.csv",
            index_col="control_idx",
        ).sort_index()
        pyplot.close("all")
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
        figures = []
        for path, _contents in saved:
            name = path.rsplit("/", 1)[-1]
            index, rest = name[len("cntrl_idx") :].split("_", 1)
            figures.append((int(index), rest.split("_p", 1)[1].split("_", 1)[1]))
        figures.sort()
        data["figure_control_idx"] = ("figure", numpy.asarray([i for i, _ in figures], dtype=int))
        data["figure_settings"] = ("figure", numpy.asarray([s for _, s in figures], dtype=str))
        shutil.rmtree(workdir, ignore_errors=True)
        return xarray.Dataset(data)

    return bindings, reduce


@declares_lift(
    unit="_b6_simulate_from_vincop.py:522-548",
    form="adapted",
    draws="seeded",
    fixtures=[
        "b6_occurrences",
        "b6_cdf_long_surge",
        "b6_cdf_long_rain",
        "b6_cdf_long_combined",
        "b6_marginals_surge",
        "b6_marginals_rain",
        "b6_marginals_combined",
        "b6_vinecop_surge",
        "b6_vinecop_rain",
        "b6_vinecop_combined",
        "seed",
    ],
)
def declare_simulation_draw_cell(fixtures):
    """Run the adapted copula-draw and inverse-transform lines over the three event types; reduce to the real-space columns of each type's over-simulation.

    The range is the middle of the legacy per-type loop, so the adapted copy heads it with the loop's own header
    (`for event_type_key in dic_copulas:`) and appends one line that keeps each type's real-space draw in
    `dic_realspace_draws`. The loop's lists and skip list, the source tag, the fraction invalid, the labels and the
    kept samples belong to other keys, so only the three real-space columns of each type are left here.
    """
    import hashlib
    import pathlib

    import numpy
    import pandas
    import pyvinecopulib
    import xarray
    from scipy import stats

    root = pathlib.Path(__file__).resolve().parents[2]
    stored = "tests/correspondence/extractions/stormy/"
    tables = {
        "surge_events_distributions.csv": fixtures["b6_marginals_surge"],
        "rain_events_distributions.csv": fixtures["b6_marginals_rain"],
        "compound_events_distributions.csv": fixtures["b6_marginals_combined"],
    }

    class PdBinding:
        """pandas as the legacy cell names it, except that `read_csv` returns the fixture table the named file stands for."""

        def __getattr__(self, name):
            """Everything but `read_csv` is pandas' own."""
            return getattr(pandas, name)

        def read_csv(self, path, **kwargs):
            """The fixture table for the csv the legacy code reads; any other file is an error."""
            name = str(path).rsplit("/", 1)[-1]
            if name.endswith("_empirical_vs_fitted.csv"):
                event_type = name[: -len("_empirical_vs_fitted.csv")].replace("_events", "")
                suffix = {"surge": "surge", "rain": "rain", "compound": "combined"}[event_type]
                return fixtures[f"b6_cdf_long_{suffix}"].copy()
            if name in tables:
                return tables[name].copy()
            raise FileNotFoundError(f"the lift reads no csv named {path}")

    pd_binding = PdBinding()
    marginals_dir = "marginals/"
    callee_labels = {
        ("__ref_ams_functions", "31-38"): (
            "stored-text:1:19651879b8df3efb84101dfc7c6d6730a4056e76539d1b71ef9550729b5cb4b8",
            31,
        ),
        ("__ref_ams_functions", "44-47"): (
            "stored-text:1:fa9a3c07ac825aa2193af7cf461333193307ac90ac10d50dc1538a43d5bdb37a",
            44,
        ),
        ("__ref_ams_functions", "52-55"): (
            "stored-text:1:56cb15bf030fde05bc8f9108ebfc02257f55b64ee9c511985f33896f9f9abc93",
            52,
        ),
        ("__ref_ams_functions", "89-104"): (
            "stored-text:1:d9b815e4ac92d98b897eac33306bc3dfdcf2b2a259e380021052acdbeaf983c9",
            89,
        ),
        ("_utils", "410-420"): ("stored-text:1:c0f0f53e259dcbcf9ef15a91817aea99299930c746892cafe6700f9a1424baff", 410),
        ("_utils", "421-434"): ("stored-text:1:4ef6e81b8733a313a33f666ed883055d16ca97779e8c7c13d1f63dfdb23def9d", 421),
    }
    namespace = {"np": numpy, "pd": pd_binding, "dir_fitting_maringals": marginals_dir}
    for (stem, name), (label, first) in callee_labels.items():
        data = (root / stored / stem / f"{name}.txt").read_bytes()
        if "stored-text:1:" + hashlib.sha256(data).hexdigest() != label:
            raise ValueError(f"the stored text {stem}/{name}.txt is not the text this declaration was written against")
        # Blank lines first, so that the callee's line numbers are its legacy ones; compiled under its own stored path.
        exec(compile("\n" * (first - 1) + data.decode("utf-8"), f"{stored}{stem}/{name}.txt", "exec"), namespace)
    event_types = ("surge_events", "rain_events", "compound_events")
    copula_json = {
        "surge_events": str(fixtures["b6_vinecop_surge"][0]),
        "rain_events": str(fixtures["b6_vinecop_rain"][0]),
        "compound_events": str(fixtures["b6_vinecop_combined"][0]),
    }
    occurrences = fixtures["b6_occurrences"]
    bindings = {
        "dic_n_to_simulate": {
            "compound_events": int(occurrences["compound"].sum()),
            "rain_events": int(occurrences["rain"].sum()),
            "surge_events": int(occurrences["surge"].sum()),
        },
        "n_oversimulate_multiplier": 2,
        "dic_realspace_draws": {},
        "dir_fitting_maringals": marginals_dir,
        "dic_copulas": {key: pyvinecopulib.Vinecop.from_json(copula_json[key]) for key in event_types},
        "dic_event_summaries": dict.fromkeys(event_types),
        "random_seed": int(fixtures["seed"]),  # the one seed: the legacy call names it, so every simulate call keeps it
        "pd": pd_binding,
        "np": numpy,
        "stats": stats,
        "simulate_from_copula": namespace["simulate_from_copula"],
        "format_fitted_cdf_values_for_fitting_copula": namespace["format_fitted_cdf_values_for_fitting_copula"],
        "backtransform_data": namespace["backtransform_data"],
    }

    def reduce(finished):
        """The real-space columns of each event type's over-simulation."""
        data = {}
        for key in event_types:
            frame = finished["dic_realspace_draws"][key]
            dimension = f"over_sim_{key}"
            for column in frame.columns:
                data[f"{dimension}__{column}"] = (dimension, frame[column].to_numpy(dtype=float))
        return xarray.Dataset(data)

    return bindings, reduce


@declares_lift(unit="_utils.py:421-434", draws="seeded", fixtures=["obs", "vinecop_json", "seed"])
def declare_simulate_from_copula(fixtures):
    """Run the copula-sampling function on the invented copula with no seeds, a list of seeds and one seed; reduce to the three tables."""
    import numpy
    import pandas
    import pyvinecopulib
    import xarray

    seed = int(
        fixtures["seed"]
    )  # the one seed, a committed fixture; the new side receives the same value as inputs["seed"]
    seed_stream = numpy.random.default_rng(
        seed
    )  # one seed per simulate call whose legacy call names none, in call order

    class Vine:
        """A fitted vine copula as the legacy call uses it, over the installed library's array interface."""

        def __init__(self, fitted):
            """Hold the library's own fitted copula."""
            self.fitted = fitted

        def simulate(self, n, seeds=None):
            """`n` draws as an array; the seeds the legacy call names, else the next seed of the stream built from the fixture's seed."""
            if seeds is None:
                seeds = [int(seed_stream.integers(1, 2**31 - 1))]
            return self.fitted.simulate(n=n, seeds=list(seeds))

    vine = Vine(pyvinecopulib.Vinecop.from_json(str(fixtures["vinecop_json"][0])))
    obs = fixtures["obs"]

    def reduce(finished):
        """The unseeded call twice (two different seeds of the stream), a call naming a list of seeds, and one naming a single seed."""
        calls = {
            "unseeded_first": finished["simulate_from_copula"](df_obs=obs, n=12, cop_fitted=vine),
            "unseeded_second": finished["simulate_from_copula"](df_obs=obs, n=12, cop_fitted=vine),
            "seed_list": finished["simulate_from_copula"](df_obs=obs, n=12, cop_fitted=vine, seeds=[7, 11]),
            "seed_scalar": finished["simulate_from_copula"](df_obs=obs, n=12, cop_fitted=vine, seeds=7),
        }
        data = {}
        for name, frame in calls.items():
            data[f"{name}_columns"] = (f"{name}_axis", numpy.asarray(list(frame.columns), dtype=str))
            for column in frame.columns:
                data[f"{name}__{column}"] = (name, frame[column].to_numpy(dtype=float))
        return xarray.Dataset(data)

    return {"pd": pandas}, reduce


@declares_lift(unit="_utils.py:421-434", part="draw-law", draws="none", fixtures=["obs", "vinecop_json"])
def declare_simulate_from_copula_law(fixtures):
    """Run the copula-sampling function's definition; reduce to the parameters of the law its draws follow: the copula's json text and the columns."""
    import pandas

    obs = fixtures["obs"]
    copula_json = str(fixtures["vinecop_json"][0])

    def reduce(finished):
        """The vine copula's json text and the column names the function gives the sample; the function itself draws nothing here."""
        return pandas.Series({"vine_json": copula_json, "columns": list(obs.columns)})

    return {"pd": pandas}, reduce


@declares_lift(
    unit="_b6_simulate_from_vincop.py:597-626",
    fixtures=["gv_sim_realspace", "gv_obs_summaries"],
    draws="unseeded",
)
def declare_simulated_vs_observed_distribution_tests(fixtures):
    """Run the cell that compares each statistic's simulated and observed distribution for each copula source; reduce to the tables it builds and the figures it saves.

    The text loops over the copula sources of the simulated table, keeps the statistics a source's simulated rows all
    have, and calls `compare_2_distributions` (bound to its stored text, with `perform_two_sample_tests` and
    `plot_pvalue_distributions`) for each: 1000 bootstrap resamples of both samples (the draw, through pandas
    `sample` with no seed), the p-value figure of the bootstrap, and a histogram of the full samples with the
    full-sample tests. The value holds the per-source simulated tables, the folders asked for, and for each saved
    figure its path, the keyword arguments of the save and what does not depend on the draw (axis counts, labels,
    test names, and for a histogram its bars, lines, texts and legend); the bars of the p-value figures and the
    rates in their titles depend on the draw and are components of their own, named with `draw`. The text reads no
    `sys` except through `plot_obs_vs_montecarlo_simulated_statstic`, which this cell does not call, and
    no register stop marker lies in the texts it runs.
    """
    import hashlib
    import pathlib
    import textwrap
    import tomllib

    import matplotlib
    import numpy
    import pandas
    import seaborn
    import xarray
    from matplotlib import patches as mpatches
    from matplotlib.lines import Line2D
    from scipy import stats

    matplotlib.use("agg")
    import matplotlib.pyplot as pyplot

    root = pathlib.Path(__file__).resolve().parents[2]
    stored = "tests/correspondence/extractions/stormy/"

    saved = []  # one entry per figure the callees saved: the path they named, the save's keywords and what the figure holds
    folders = []  # one entry per folder the cell asked for

    def figure_record(figure):
        """What a figure holds: size of the axes list, the super title, and for each axes its title, labels, limits, bars, lines, texts and legend."""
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

    class Plt:
        """The `plt` the callees draw with: real figures in memory, a record of each save, nothing written."""

        def subplots(self, *args, **kwargs):
            """A real figure and axes."""
            return pyplot.subplots(*args, **kwargs)

        def tight_layout(self, *args, **kwargs):
            """Lay the current figure out."""
            pyplot.tight_layout(*args, **kwargs)

        def savefig(self, path, **kwargs):
            """Keep what the current figure holds under the path named, with the save's keyword arguments, and write no file."""
            saved.append((str(path), repr(sorted(kwargs.items())), figure_record(pyplot.gcf())))

        def clf(self):
            """Clear the current figure, as the legacy callees do after each save."""
            pyplot.clf()

        def __getattr__(self, name):
            """Refuse any other attribute: a drawing call this stand-in does not model must not pass unseen."""
            raise AttributeError(f"the lift's plt stand-in does not model plt.{name}")

    class PathBinding:
        """`Path` as the legacy cells name it: a call returns a handle whose `mkdir` is recorded and creates nothing."""

        def __call__(self, path):
            """A handle for `path`."""

            class Handle:
                """A path whose `mkdir` records the request."""

                def mkdir(self, *args, **kwargs):
                    """Record the folder asked for."""
                    folders.append(f"{path}|{sorted(kwargs.items())}")

            return Handle()

    class Sys:
        """The `sys` the legacy texts read: `exit` raises `SystemExit`, as the legacy call does; nothing else is modelled."""

        def exit(self, *args):
            """Exit as legacy does: no register stop marker lies in the texts this lift runs."""
            raise SystemExit(*args)

        def __getattr__(self, name):
            """Refuse any other attribute: a legacy use of `sys` beyond `exit` must be seen, not stood in for."""
            raise AttributeError(f"the lift's sys recorder does not model sys.{name}")

    unit_texts = [("_utils.py", 857, 921), ("_utils.py", 922, 990), ("_utils.py", 991, 1055)]
    expected = sorted(
        (entry["key"].split(":")[0], entry["line"])
        for entry in tomllib.loads((root / "tests/correspondence/known_defects.toml").read_text(encoding="utf-8"))[
            "entry"
        ]
        if entry["kind"] == "stop marker"
        and any(
            entry["key"].startswith(file + ":") and first <= entry["line"] <= last for file, first, last in unit_texts
        )
    )
    if expected:
        raise ValueError(f"the register holds stop markers {expected} inside the texts this lift runs; it binds none")

    callee_labels = {
        ("_utils", "857-921"): ("stored-text:1:3e0cbd9c540ac11b9f87e7993da1f4146b429e3ae6d54c828e9bfd189dce1c8e", 857),
        ("_utils", "922-990"): ("stored-text:1:cec2082f2179b8214be6828a5a2b22b73d52c27a5e247bf7492853a5841a587a", 922),
        ("_utils", "991-1055"): ("stored-text:1:3ba1b0d48bc7d0330a6f5120079e390e678349ac5cc20ebec05fad50b6e5fc2e", 991),
    }
    namespace = {
        "np": numpy,
        "pd": pandas,
        "sys": Sys(),
        "plt": Plt(),
        "sns": seaborn,
        "mpatches": mpatches,
        "Line2D": Line2D,
        "textwrap": textwrap,
        "stats": stats,
        "Path": PathBinding(),
    }
    for (stem, name), (label, first) in callee_labels.items():
        data = (root / stored / stem / f"{name}.txt").read_bytes()
        if "stored-text:1:" + hashlib.sha256(data).hexdigest() != label:
            raise ValueError(f"the stored text {stem}/{name}.txt is not the text this declaration was written against")
        # Blank lines first, so that the callee's line numbers are its legacy ones; compiled under its own stored path.
        exec(compile("\n" * (first - 1) + data.decode("utf-8"), f"{stored}{stem}/{name}.txt", "exec"), namespace)

    observed = fixtures["gv_obs_summaries"]
    summaries = {
        event_type: group.drop(columns=["event_type", "event_id"]).reset_index(drop=True)
        for event_type, group in observed.groupby("event_type", sort=False)
    }
    bindings = {
        "df_simulated_realspace": fixtures["gv_sim_realspace"].copy(),
        "dic_event_summaries": summaries,
        "dir_plot": "plots/",
        "compare_2_distributions": namespace["compare_2_distributions"],
    }

    def reduce(finished):
        """The per-source simulated tables, the folders asked for, and the saved figures split into what does and does not depend on the draw."""
        pyplot.close("all")
        data = {}
        for event_type, table in finished["dic_simulations"].items():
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
                # a p-value figure: one panel per test; the test names do not depend on the draw, the rates and bars do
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

    return bindings, reduce


@declares_lift(unit="_b5_fit_vine_copulas.py:38-57", fixtures=["obs", "vinecop_json", "seed"], draws="seeded")
def declare_margin_comparison(fixtures):
    """Run the margin comparison on the invented observations and fitted copula; reduce to the figures it saves and what they drew."""
    import hashlib
    import inspect
    import pathlib
    import textwrap
    import tomllib

    import matplotlib
    import numpy
    import pandas
    import pyvinecopulib
    import seaborn
    from matplotlib import patches as mpatches
    from scipy import stats

    matplotlib.use("agg")
    import matplotlib.pyplot as pyplot
    import xarray

    root = pathlib.Path(__file__).resolve().parents[2]
    stored = "tests/correspondence/extractions/stormy/"
    seed = int(
        fixtures["seed"]
    )  # the one seed, a committed fixture; the new side receives the same value as inputs["seed"]
    seed_stream = numpy.random.default_rng(
        seed
    )  # one seed per simulate call whose legacy call names none, in call order

    class Vine:
        """A fitted vine copula as the legacy calls use it, over the installed library's array interface."""

        def __init__(self, fitted):
            """Hold the library's own fitted copula."""
            self.fitted = fitted

        def simulate(self, n, seeds=None):
            """`n` draws as an array; the seeds the legacy call names, else the next seed of the stream built from the fixture's seed."""
            if seeds is None:
                seeds = [int(seed_stream.integers(1, 2**31 - 1))]
            return self.fitted.simulate(n=n, seeds=list(seeds))

    saved = []  # one entry per figure the callees saved: the path they named and what the figure drew

    def figure_contents(figure):
        """What a figure drew that does not depend on a random draw: axis labels, dashed observed-statistic lines, titles of the first panel."""
        axes = figure.axes
        return {
            "xlabels": [ax.get_xlabel() for ax in axes],
            "ylabels": [ax.get_ylabel() for ax in axes],
            "observed": sorted(
                float(line.get_xdata()[0]) for ax in axes for line in ax.lines if line.get_linestyle() == "--"
            ),
            "titles": [ax.get_title() for ax in axes],
        }

    class Plt:
        """The `plt` the callees draw with: real figures drawn in memory, a record of each save, nothing written."""

        def subplots(self, *args, **kwargs):
            """A real figure and axes."""
            return pyplot.subplots(*args, **kwargs)

        def savefig(self, path, **kwargs):
            """Keep what the current figure drew under the path named, and write no file."""
            saved.append((str(path), figure_contents(pyplot.gcf())))

        def clf(self):
            """Clear the current figure, as the legacy callee does after each save."""
            pyplot.clf()

        def tight_layout(self, *args, **kwargs):
            """Lay the current figure out."""
            pyplot.tight_layout(*args, **kwargs)

        def __getattr__(self, name):
            """Refuse any other attribute: a drawing call this stand-in does not model must not pass unseen."""
            raise AttributeError(f"the lift's plt stand-in does not model plt.{name}")

    unit_texts = [
        ("_b5_fit_vine_copulas.py", 38, 57),
        ("_utils.py", 421, 434),
        ("_utils.py", 857, 921),
        ("_utils.py", 922, 990),
    ]  # (file, first line, last line) of every text this lift runs, the unit's own included
    stop_lines = [
        ("_b5_fit_vine_copulas.py", 48)
    ]  # (file, line) of every register stop marker inside those texts, passed by the recorder
    expected = sorted(
        (entry["key"].split(":")[0], entry["line"])
        for entry in tomllib.loads((root / "tests/correspondence/known_defects.toml").read_text(encoding="utf-8"))[
            "entry"
        ]
        if entry["kind"] == "stop marker"
        and any(
            entry["key"].startswith(file + ":") and first <= entry["line"] <= last for file, first, last in unit_texts
        )
    )
    if expected != sorted(stop_lines):
        raise ValueError(
            f"the register's stop markers inside the texts this lift runs are {expected}, not {sorted(stop_lines)}"
        )

    class Sys:
        """The `sys` the legacy texts read: `exit` is passed at a register stop-marker line and raises anywhere else."""

        def exit(self, *args):
            """Return at a stop-marker line, as the run behind the kept outputs did; else exit as legacy does."""
            frame = inspect.currentframe().f_back
            name = pathlib.Path(frame.f_code.co_filename)
            where = (name.name if name.suffix == ".py" else name.parent.name + ".py", frame.f_lineno)
            if where in stop_lines:
                return None
            raise SystemExit(*args)

        def __getattr__(self, name):
            """Refuse any other attribute: a legacy use of `sys` beyond `exit` must be seen, not stood in for."""
            raise AttributeError(f"the lift's sys recorder does not model sys.{name}")

    callee_labels = {
        ("_utils", "421-434"): ("stored-text:1:4ef6e81b8733a313a33f666ed883055d16ca97779e8c7c13d1f63dfdb23def9d", 421),
        ("_utils", "857-921"): ("stored-text:1:3e0cbd9c540ac11b9f87e7993da1f4146b429e3ae6d54c828e9bfd189dce1c8e", 857),
        ("_utils", "922-990"): ("stored-text:1:cec2082f2179b8214be6828a5a2b22b73d52c27a5e247bf7492853a5841a587a", 922),
    }
    namespace = {
        "np": numpy,
        "pd": pandas,
        "sys": Sys(),
        "plt": Plt(),
        "sns": seaborn,
        "mpatches": mpatches,
        "textwrap": textwrap,
        "stats": stats,
    }
    for (stem, name), (label, first) in callee_labels.items():
        data = (root / stored / stem / f"{name}.txt").read_bytes()
        if "stored-text:1:" + hashlib.sha256(data).hexdigest() != label:
            raise ValueError(f"the stored text {stem}/{name}.txt is not the text this declaration was written against")
        # Blank lines first, so that the callee's line numbers are its legacy ones; compiled under its own stored path.
        exec(compile("\n" * (first - 1) + data.decode("utf-8"), f"{stored}{stem}/{name}.txt", "exec"), namespace)

    def pack_figures(figure_records):
        """One variable group per saved figure: path, axis labels, dashed observed-statistic lines and the panel titles in three groups."""
        data = {}
        for i, (path, contents) in enumerate(figure_records):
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

    vine = Vine(pyvinecopulib.Vinecop.from_json(str(fixtures["vinecop_json"][0])))
    bindings = {
        "np": numpy,
        "pd": pandas,
        "sys": namespace["sys"],
        "simulate_from_copula": namespace["simulate_from_copula"],
        "perform_two_sample_tests": namespace["perform_two_sample_tests"],
        "plot_pvalue_distributions": namespace["plot_pvalue_distributions"],
    }

    def reduce(finished):
        """The figures the comparison saves, in order, and what each drew."""
        finished["evaluate_copula_fit_based_on_comparing_simulated_marginals_with_obervations"](
            fixtures["obs"], vine, 3, "plots/", 0.05
        )
        pyplot.close("all")
        return xarray.Dataset(pack_figures(saved))

    return bindings, reduce
