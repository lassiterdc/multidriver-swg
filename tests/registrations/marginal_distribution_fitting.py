"""The new side of the legacy units that marginal-distribution-fitting registers, called by the equivalence tests.

Each function below is the registered callable of one unit: `callable(part, inputs)`, where `inputs` holds the fixtures
the unit's lift reads. It produces the components of the unit's output that the lift packs, in the way the lift packs
them.

The chain-maps component registers the units that apply or undo a transformation step with the values the lift passes.
The two inverse units run the pre-refactor side of the pair `marginal-distribution-fitting.truncated-inverse`, as a
pre-refactor reproduction: the legacy helpers take transformed values and not probabilities, so each callable hands the
legacy inverse a family whose quantile function is the identity, which leaves the chain's back-transformation as the
whole of what it computes. The shift, the unshift and the application of recorded transformations run the steps
`chain_maps` defines.

The units that fit the chain's constants (lines 23-30 and 71-88) run `fit_boxcox` and `fit_chain`.

The fitting function (lines 111-214) and the two cells that call it (`_b4_selecting_marginals.py` lines 66-181 and
268-316) run one fit through `fit_single_sample` and `real_space_metrics`: the parameters, the chain's constants, the
support and the table of values are the new code's. The equivalence tests compare the pre-refactor run, so the scores a
registered departure changes (the Cramer-von Mises p-value, the two relative-difference scores and the parameter count)
are read from the pre-refactor sides of the pairs `marginal-distribution-fitting.gof-pvalue-calibration` and
`marginal-distribution-fitting.fit-metric-set`, from the row `legacy_fit_row` returns; the AIC and the
Kolmogorov-Smirnov p-value, which the tests drop by name, are the real-space AIC of the current side and the screen
p-value of the pre-refactor side. A fit the legacy function rejects is a fit `legacy_fit_row` returns nothing for, and
a fixed-location fit the vocabulary does not offer (the gamma and the lognormal) is the legacy error. A fit the legacy
function accepted whose family puts no mass inside the chain's interval is one the new code refuses (`ChainMap`), so
its parameters are the legacy estimate of the chain's transformed sample and its AIC is undefined; only a family whose
mass inside the interval is measured as zero takes that route, and any other refusal of the new fit propagates. The two scores
(lines 105-110) have no function of their own in the new code, which computes them inside the row, so each callable
states the formula; the candidate list (lines 325-387) is read from the vocabulary's families; the final names are read
by `legacy_fit_identifier`; the warning of the final-selection cell is the pre-refactor side of the pair
`marginal-distribution-fitting.coverage-refusals`; and the thresholds the loading cell takes from the class samples are
the pre-refactor side of the pair `marginal-distribution-fitting.fit-bounds`. The loading cell reads event tables and
names files, which no component of the new code does, so its callable is the cell's own reading of the tables. The
fitted-probability pivot (`_utils.py:410-420`) is likewise the cell's own reading of the long table, pivoted and
complete rows kept; the final-selection function (`_utils.py:1198-1238`) shares the final cell's helper over the two
event types and chosen fits its lift states.
"""

from __future__ import annotations

import io

import numpy
import pandas
import xarray
from scipy import stats

from multidriver_swg.marginal_distribution_fitting.acceptance import legacy_coverage_warning
from multidriver_swg.marginal_distribution_fitting.candidate_fitting import (
    LOWER,
    CandidateFitError,
    ChainSpec,
    fit_single_sample,
    legacy_fit_row,
    sample_minimum_bound,
)
from multidriver_swg.marginal_distribution_fitting.chain_maps import (
    BoxCox,
    Reflect,
    Shift,
    Standardize,
    fit_boxcox,
    fit_chain,
    legacy_inverse,
)
from multidriver_swg.marginal_distribution_fitting.fit_metrics import legacy_metrics, real_space_metrics
from multidriver_swg.marginal_distribution_fitting.gof_calibration import legacy_screen_pvalues
from multidriver_swg.marginal_distribution_fitting.vocabulary import (
    FAMILY_VOCABULARY,
    FIXED_LOC_SUFFIX,
    LEGACY_EVENT_KEY_CLASS,
    STEP_BOXCOX,
    STEP_REFLECT,
    STEP_SHIFT,
    STEP_STANDARDIZE,
    LocationPolicy,
    family_entry,
    legacy_fit_identifier,
)
from tests.correspondence.binding import registers

EVENT_KEYS = ("compound_events", "rain_events", "surge_events")  # the order the loading cell builds its tables in
RAIN_STATISTIC = "precip_depth_mm"  # `threshold_varname_rain_events`
SURGE_STATISTIC = "surge_peak_ft"  # `threshold_varname_surge_events`
# The thresholds and the statistics of the all-fits cell. A lift imports nothing of this checkout, so its declaration
# binds them to these values; the equivalence test is what holds the two statements together.
ALL_FITS_RAIN_THRESHOLD_MM = 12.0
ALL_FITS_SURGE_THRESHOLD_FT = 2.0
ALL_FITS_STATISTICS = (RAIN_STATISTIC, SURGE_STATISTIC)
# The statistics of each class and the four fits the final-selection cell names for each, in the cell's order.
FINAL_STATISTICS = {
    "surge_events": [
        "surge_peak_ft",
        "precip_depth_mm",
        "max_mean_1hrsurge_peak_after_4hrrain_peak_h",
        "max_4hr_mean_mm_per_hr",
    ],
    "rain_events": [
        "surge_peak_ft",
        "precip_depth_mm",
        "max_mean_1hrsurge_peak_after_16hrrain_peak_h",
        "max_4hr_mean_mm_per_hr",
    ],
    "compound_events": [
        "surge_peak_ft",
        "precip_depth_mm",
        "max_mean_16hrsurge_peak_after_24hrrain_peak_h",
        "max_4hr_mean_mm_per_hr",
    ],
}
FINAL_FITS = {
    "surge_events": [
        "surge_peak_ft_cvm-0.86_notrns_dist-weibull_min_fixed_loc",
        "precip_depth_mm_cvm-0.72_trns_1_ub_dist-genpareto",
        "max_mean_1hrsurge_peak_after_4hrrain_peak_h_cvm-0.85_notrns_dist-gumbel_l",
        "max_4hr_mean_mm_per_hr_cvm-0.91_notrns_dist-genpareto_fixed_loc",
    ],
    "rain_events": [
        "surge_peak_ft_cvm-0.96_trns_1_ub_dist-exponpow",
        "precip_depth_mm_cvm-0.96_notrns_dist-weibull_min_fixed_loc",
        "max_mean_1hrsurge_peak_after_16hrrain_peak_h_cvm-0.98_notrns_dist-t",
        "max_4hr_mean_mm_per_hr_cvm-0.96_notrns_dist-chi",
    ],
    "compound_events": [
        "surge_peak_ft_cvm-0.94_notrns_dist-weibull_min_fixed_loc",
        "precip_depth_mm_cvm-0.86_notrns_dist-genpareto",
        "max_mean_16hrsurge_peak_after_24hrrain_peak_h_cvm-0.94_notrns_dist-weibull_min",
        "max_4hr_mean_mm_per_hr_cvm-0.97_trns_1_bxcx_dist-t",
    ],
}
FINAL_CUTOFF = 0.2  # `cvm_cutoff` and `ks_cutoff` of the final-selection cell
FINAL_DIRECTORY = "<tmp>/"  # how the lift writes the folder it was given
MKDIR_KEYWORDS = (
    "[('exist_ok', True), ('parents', True)]"  # `sorted(kwargs.items())` of every `mkdir` the legacy code asks for
)
SAVE_KEYWORDS = "[('bbox_inches', 'tight'), ('dpi', 400)]"  # `sorted(kwargs.items())` of the legacy `savefig`
REJECTED_TEXT = "return None conditional triggered during distribution fitting"
FIT_RECORD_FIELDS = (
    "data",
    "distribution",
    "n_params",
    "shape",
    "loc",
    "scale",
    "cvm_pval",
    "ks_pval",
    "aic",
    "msdi",
    "madi",
    "log",
    "scalar_shift",
    "upper_bound",
    "fix_loc_to_min",
    "normalize",
    "boxcox",
    "scalar_shift_for_boxcox",
)
FAILED_FIT_FIELDS = (
    "data",
    "distribution",
    "n_params",
    "scalar_shift",
    "upper_bound",
    "fix_loc_to_min",
    "normalize",
    "boxcox",
    "problem",
)
# The statistic files of the loading cell as the lift lists them, in its order, with the fixture each stands for.
STATISTIC_FILES = (
    ("stats/rain_event_pairs.csv", "msel_stats_rain"),
    ("stats/other_pairs.csv", "msel_stats_other"),
    ("stats/compound_events_pairs.csv", "msel_stats_combined"),
    ("stats/surge_event_pairs.csv", "msel_stats_surge"),
)


class _IdentityQuantile:
    """A family whose quantile function returns its argument, so the legacy inverse back-transforms the values it is given."""

    def ppf(self, values):
        """Return `values` unchanged."""
        return values


def _series(inputs, name):
    """The named fixture as a float array."""
    return numpy.asarray(inputs[name], dtype=float)


@registers(unit="__ref_ams_functions.py:23-30")
def boxcox_transformation(part, inputs):
    """The transformed values, the power and the shift for each series, and each series after the call (the helper adds the shift to it in place)."""
    data = {}
    for case in ("positive", "mixed"):
        series = inputs[f"series_{case}"].copy()
        step, transformed = fit_boxcox(series)
        series += step.shift
        data[f"{case}_transformed"] = (case, transformed)
        data[f"{case}_lambda"] = ((), float(step.exponent))
        data[f"{case}_shift"] = ((), float(step.shift))
        data[f"{case}_series_after"] = (f"{case}_after", numpy.asarray(series, dtype=float))
    return xarray.Dataset(data)


@registers(unit="__ref_ams_functions.py:71-88")
def transform_data_for_fitting(part, inputs):
    """For each case the transformed series, the Box-Cox shift and power, and the mean and deviation of the rescaling."""
    cases = {
        "plain": ("series_positive", {}),
        "bounded": ("series_positive", {"upper_bound": 80.0, "shift": 1.5, "standardize": True}),
        "boxcox_mixed": ("series_mixed", {"boxcox": True}),
    }
    data = {}
    for case, (name, arguments) in cases.items():
        chain, series = fit_chain(inputs[name], **arguments)
        constants = {step_name: value for step in chain for step_name, value in step.fitted_constants()}
        data[f"{case}_series"] = (case, series)
        data[f"{case}_scalar_shift_for_boxcox"] = ((), constants.get("boxcox_shift", float("nan")))
        data[f"{case}_lambda"] = ((), constants.get("boxcox_exponent", float("nan")))
        data[f"{case}_mean"] = ((), constants.get("mean", float("nan")))
        data[f"{case}_std"] = ((), constants.get("std", float("nan")))
    return xarray.Dataset(data)


@registers(unit="__ref_ams_functions.py:31-38")
def inverse_boxcox(part, inputs):
    """The values returned for a zero power and for a non-zero power, each with a shift of 0.25."""
    values = _series(inputs, "series_positive") / 10.0
    zero = legacy_inverse(_IdentityQuantile(), (BoxCox(0.0, 0.25),), values)
    nonzero = legacy_inverse(_IdentityQuantile(), (BoxCox(0.5, 0.25),), values)
    return xarray.Dataset({"zero_power": ("value", zero), "nonzero_power": ("value", nonzero)})


@registers(unit="__ref_ams_functions.py:48-51")
def shift_data(part, inputs):
    """The series for a shift of 2.5 and for a shift of zero."""
    values = _series(inputs, "series_positive")
    return xarray.Dataset(
        {
            "shift_2_5": ("value", Shift(2.5).forward(values)),
            "shift_0": ("value", Shift(0.0).forward(values)),
        }
    )


@registers(unit="__ref_ams_functions.py:52-55")
def unshift_data(part, inputs):
    """The series for a shift of 2.5 and for a shift of zero, undone."""
    values = _series(inputs, "series_positive")
    return xarray.Dataset(
        {
            "shift_2_5": ("value", Shift(2.5).inverse(values)),
            "shift_0": ("value", Shift(0.0).inverse(values)),
        }
    )


@registers(unit="__ref_ams_functions.py:56-70")
def transform_given_transformations(part, inputs):
    """The values transformed under a fit with every transformation and under one with a shift only."""
    values = _series(inputs, "series_positive")
    full = values
    for step in (Reflect(80.0), Shift(1.5), Standardize(20.0, 12.0), BoxCox(0.3, 0.2)):
        full = step.forward(full)
    return xarray.Dataset({"full": ("value", full), "shift_only": ("value", Shift(1.5).forward(values))})


@registers(unit="__ref_ams_functions.py:89-104")
def backtransform_data(part, inputs):
    """The values returned to the units of the event statistic under a fit with every transformation and under one with a shift only."""
    values = _series(inputs, "series_positive") / 10.0
    chain = (Reflect(70.0), Shift(1.0), Standardize(0.1, 1.2), BoxCox(0.4, 0.2))
    return xarray.Dataset(
        {
            "full": ("value", legacy_inverse(_IdentityQuantile(), chain, values)),
            "shift_only": ("value", legacy_inverse(_IdentityQuantile(), (Shift(0.5),), values)),
        }
    )


def _perturbed_scores(inputs, score):
    """The score of the series against a perturbed copy of it (times 1.05, less 0.3, as the lift states) and against itself."""
    empirical = _series(inputs, "series_positive")
    fitted = empirical * 1.05 - 0.3
    return xarray.Dataset(
        {"perturbed": ((), float(score(empirical, fitted))), "identical": ((), float(score(empirical, empirical)))}
    )


@registers(unit="__ref_ams_functions.py:105-107")
def mean_squared_relative_difference(part, inputs):
    """The mean squared relative difference of a perturbed series from the series, and of the series from itself."""
    return _perturbed_scores(
        inputs, lambda empirical, fitted: numpy.sum(((empirical - fitted) / empirical) ** 2) / empirical.size
    )


@registers(unit="__ref_ams_functions.py:108-110")
def mean_absolute_relative_difference(part, inputs):
    """The mean absolute relative difference of a perturbed series from the series, and of the series from itself."""
    return _perturbed_scores(
        inputs, lambda empirical, fitted: numpy.sum(numpy.abs((empirical - fitted) / empirical)) / empirical.size
    )


def _legacy_chain(upper_bound, shift, normalize, boxcox):
    """The chain spec of the legacy arguments: `nan` is no upper bound, zero is no shift."""
    return ChainSpec(
        upper_bound=None if numpy.isnan(upper_bound) else float(upper_bound),
        shift=float(shift),
        standardize=bool(normalize),
        boxcox=bool(boxcox),
    )


class _Fitted:
    """The family fitted to the transformed sample and the chain it was fitted through, as the figures and tables read them."""

    def __init__(self, distribution, chain):
        """Hold the frozen family and the steps of the chain, in the order they were applied."""
        self.distribution = distribution
        self.chain = chain

    def from_fit_domain(self, values):
        """The real values whose transformed images are `values`, undoing the steps in reverse order."""
        real = numpy.asarray(values, dtype=float)
        for step in reversed(self.chain):
            real = step.inverse(real)
        return real


def _legacy_estimate(distribution, transformed, fixed_location):
    """The parameters the legacy fitting function estimates: the family's `fit`, the location fixed at the minimum where asked."""
    if fixed_location:
        return tuple(float(value) for value in distribution.fit(transformed, floc=float(numpy.min(transformed))))
    return tuple(float(value) for value in distribution.fit(transformed))


def _mass_inside_chain(fitted_family):
    """The mass the family puts inside the interval its chain maps, read from the survival function where that is the accurate side."""
    lower, upper = -numpy.inf, numpy.inf
    for step in fitted_family.chain:
        lower, upper = step.forward_interval(lower, upper)
    distribution = fitted_family.distribution
    if lower >= float(distribution.median()):
        return float(distribution.sf(lower) - distribution.sf(upper))
    return float(distribution.cdf(upper) - distribution.cdf(lower))


def _fit_record(sample, spelling, chain):
    """The fit record, table of values and fitted family of the legacy fitting function for `sample` under `spelling` and `chain`.

    Returns `(None, None, None)` where the legacy function returns nothing; raises where it raises (a fixed location
    the vocabulary does not offer, or a fit that cannot be carried out). The new code refuses a fit whose family puts
    no mass inside the chain's interval, which the legacy function accepted: for such a fit the parameters are the
    legacy estimate of the chain's transformed sample and the AIC, which the tests drop, is undefined.
    """
    entry = family_entry(spelling)
    distribution = getattr(stats, entry.distribution)
    ordered = sample.sort_values()
    original_index = ordered.index
    values = ordered.to_numpy(dtype=float)
    legacy_row = legacy_fit_row(values, spelling, chain)
    if legacy_row is None:
        return None, None, None
    n_params = int(distribution.numargs) + 2
    fixed_location = entry.location_policy is LocationPolicy.FIXED_AT_SAMPLE_MINIMUM
    nan = float("nan")
    try:
        fit = fit_single_sample(values, spelling, chain)
    except CandidateFitError:
        steps, transformed = fit_chain(
            values,
            upper_bound=chain.upper_bound,
            shift=chain.shift,
            standardize=chain.standardize,
            boxcox=chain.boxcox,
        )
        steps = tuple(step for step in steps if not (isinstance(step, Shift) and step.amount == 0.0))
        parameters = _legacy_estimate(distribution, transformed, fixed_location)
        fitted_family = _Fitted(distribution(*parameters), steps)
        if _mass_inside_chain(fitted_family) > 0.0:
            raise  # the new fit refused a candidate whose family does have mass in the interval: not the known refusal
        constants = {name: value for step in steps for name, value in step.fitted_constants()}
        real_space_aic = None
    else:
        parameters = fit.parameters
        fitted_family = _Fitted(fit.chain_map.distribution, fit.chain_map.chain)
        constants = dict(fit.chain_map.fitted_constants())
        transformed = fit.chain_map.to_fit_domain(values)
        real_space_aic = real_space_metrics(fit.chain_map, values, fixed_location=fixed_location).aic
    screens = legacy_screen_pvalues(legacy_row)
    legacy_scores = legacy_metrics(legacy_row).metrics
    upper_bound = nan if chain.upper_bound is None else chain.upper_bound

    frozen = fitted_family.distribution
    support_lower, support_upper = frozen.support()
    empirical = pandas.Series(stats.mstats.plotting_positions(transformed, 0.44, 0.44), name="cdf_emp")
    fitted = pandas.Series(frozen.ppf(empirical), name="x_fit_at_empirical_cdf_val")
    cdf_fit = pandas.Series(frozen.cdf(transformed), name="cdf_fit")
    pdf_fit = pandas.Series(frozen.pdf(fitted), name="y_pdf_fit")
    fitted_real = pandas.Series(legacy_inverse(frozen, fitted_family.chain, empirical.to_numpy()))
    table = pandas.concat(
        [pandas.Series(transformed), fitted, pandas.Series(values), fitted_real, pdf_fit, cdf_fit, empirical],
        axis=1,
        ignore_index=True,
    )
    table.columns = [
        "observations_transformed",
        f"{fitted.name}_transformed",
        "observations_realspace",
        f"{fitted.name}_realspace",
        pdf_fit.name,
        cdf_fit.name,
        empirical.name,
    ]
    table.sort_values(empirical.name, inplace=True)
    table.index = original_index

    record = pandas.Series(index=list(FIT_RECORD_FIELDS), dtype=object)
    record.loc["data"] = sample.name
    record.loc["distribution"] = distribution.name
    record.loc["n_params"] = n_params
    record.loc["scalar_shift"] = chain.shift
    record.loc["normalize"] = chain.standardize
    record.loc["boxcox"] = chain.boxcox
    record.loc["upper_bound"] = upper_bound
    record.loc["fix_loc_to_min"] = fixed_location
    record.loc["scalar_shift_for_boxcox"] = constants.get("boxcox_shift", nan)
    record.loc["lambda"] = constants.get("boxcox_exponent", nan)
    record.loc["mean"] = constants.get("mean", nan)
    record.loc["std"] = constants.get("std", nan)
    record["any_transformation"] = bool(
        chain.upper_bound is not None or chain.shift != 0 or chain.standardize or chain.boxcox
    )
    record.loc["support_lb"] = support_lower
    record.loc["support_ub"] = support_upper
    record.loc["loc"] = parameters[-2]
    record.loc["scale"] = parameters[-1]
    if n_params == 3:
        record.loc["shape"] = parameters[0]
    record.loc["cvm_pval"] = screens["cvm_pvalue"]
    record.loc["ks_pval"] = screens["ks_pvalue"]
    record.loc["aic"] = nan if real_space_aic is None else real_space_aic
    record.loc["msdi"] = legacy_scores["msdi"].value
    record.loc["madi"] = legacy_scores["madi"].value
    record.name = sample.name
    return record, table, fitted_family


def _spelling(distribution_name, fix_loc_to_min):
    """The vocabulary spelling of a legacy family name and fixed-location flag."""
    return distribution_name + FIXED_LOC_SUFFIX if fix_loc_to_min else distribution_name


@registers(unit="__ref_ams_functions.py:111-214")
def fit_dist(part, inputs):
    """Per case: whether the fit was rejected, its record (text, counts, scores, parameters) and the table of values."""
    nan = float("nan")
    series = inputs["series_positive"].copy()
    top = float(series.max()) + 20.0
    # (family, upper bound, location fixed at the minimum, shift, standardize, Box-Cox), as the lift states them
    cases = {
        "norm": ("norm", nan, False, 0, False, False),
        "gamma": ("gamma", nan, False, 0, False, False),
        "genextreme_fixed_loc": ("genextreme", nan, True, 0, False, False),
        "weibull_fixed_loc": ("weibull_min", nan, True, 0, False, False),
        "lognorm_all": ("lognorm", nan, False, 2.0, True, True),
        "gamma_bounded": ("gamma", top, False, 0, False, False),
        "norm_bounded": ("norm", top, False, 0, False, False),
    }
    data = {}
    for case, (family, upper_bound, fix_loc_to_min, shift, normalize, boxcox) in cases.items():
        record, table, _ = _fit_record(
            series.copy(),
            _spelling(family, fix_loc_to_min),
            _legacy_chain(upper_bound, shift, normalize, boxcox),
        )
        data[f"{case}_rejected"] = ((), record is None)
        if record is None:
            continue
        for key in ("data", "distribution"):
            data[f"{case}_{key}"] = ((), str(record[key]))
        for key in ("fix_loc_to_min", "normalize", "boxcox", "any_transformation"):
            data[f"{case}_{key}"] = ((), bool(record[key]))
        for key in (
            "n_params",
            "shape",
            "loc",
            "scale",
            "cvm_pval",
            "ks_pval",
            "aic",
            "msdi",
            "madi",
            "scalar_shift",
            "upper_bound",
            "scalar_shift_for_boxcox",
            "lambda",
            "mean",
            "std",
            "support_lb",
            "support_ub",
        ):
            data[f"{case}_{key}"] = ((), float(record[key]))
        for column in table.columns:
            data[f"{case}_table_{column}"] = (f"{case}_row", numpy.asarray(table[column], dtype=float))
    return xarray.Dataset(data)


def _free_families():
    """The families of the vocabulary with a free location, in the order the legacy candidate list holds them, with their parameter counts."""
    return [
        (entry.distribution, int(getattr(stats, entry.distribution).numargs) + 2)
        for entry in FAMILY_VOCABULARY.values()
        if entry.location_policy is LocationPolicy.FREE
    ]


@registers(unit="__ref_ams_functions.py:325-387")
def candidate_distributions(part, inputs):
    """The name and parameter count of each candidate family, in the order the vocabulary lists them."""
    families = _free_families()
    return xarray.Dataset(
        {
            "distribution": ("candidate", numpy.asarray([name for name, _ in families], dtype=str)),
            "n_params": ("candidate", numpy.asarray([count for _, count in families], dtype=int)),
        }
    )


def _pack_table(data, name, table):
    """Add a table to `data` as one variable per column on its own row dimension: flags as flags, numbers as numbers, text as text."""
    for column in table.columns:
        values = table[column]
        if values.dtype == bool:
            data[f"{name}__{column}"] = (f"{name}__row", values.to_numpy(dtype=bool))
        elif values.dtype.kind in "fiu":
            data[f"{name}__{column}"] = (f"{name}__row", values.to_numpy(dtype=float))
        else:
            data[f"{name}__{column}"] = (f"{name}__row", values.astype(str).to_numpy())


def _through_csv(table, index=False):
    """The table as the legacy cell leaves it: written to a csv and read back, so column types are the file's."""
    buffer = io.StringIO()
    table.to_csv(buffer, index=index)
    return pandas.read_csv(io.StringIO(buffer.getvalue()))


def _fitted_cdf_pivot(table, verbose, printed):
    """The long table of fitted probabilities pivoted to one column per statistic, dropping rows with a missing value."""
    data = table[["observation_id", "data", "cdf_fit"]]
    observations = data.pivot(index="observation_id", columns="data", values="cdf_fit")
    missing = int(observations.isnull().any(axis=1).sum())
    if missing > 0:
        observations = observations.dropna()
        if verbose:
            printed.append(
                f"Dropping {missing} obs. with missing rain or surge data from dataset leaving {len(observations)} "
                "observations for fitting"
            )
    return observations


@registers(unit="_utils.py:410-420")
def fitted_cdf_values_for_copula_input(part, inputs):
    """The table of fitted probabilities, one column per statistic, with its message when observations are dropped."""
    table = inputs["msel_cdf_long"].copy()
    printed = []
    data = {}
    for prefix, verbose in (("verbose", True), ("quiet", False)):
        observations = _fitted_cdf_pivot(table, verbose, printed)
        data[f"{prefix}__index"] = (f"{prefix}__row", numpy.asarray(observations.index.to_numpy(), dtype=float))
        data[f"{prefix}__columns"] = (f"{prefix}__column", numpy.asarray(list(observations.columns), dtype=str))
        for column in observations.columns:
            data[f"{prefix}__{column}"] = (f"{prefix}__row", observations[column].to_numpy(dtype=float))
    data["printed"] = ("line", numpy.asarray(printed, dtype=str))
    return xarray.Dataset(data)


@registers(unit="_b4_selecting_marginals.py:23-65")
def event_statistics_loading_cell(part, inputs):
    """The event tables by type, the thresholds, the statistics each type kept, the folders asked for and the lines printed."""
    summaries = inputs["msel_combined_events"]
    tables = {key: summaries[summaries["event_type"] == key.removesuffix("_events")] for key in EVENT_KEYS}
    thresholds = {
        statistic: sample_minimum_bound(
            {cls: {statistic: tables[key][statistic].to_numpy(dtype=float)}}, cls, statistic, None, LOWER
        ).value
        for key, cls, statistic in (
            ("surge_events", "surge", SURGE_STATISTIC),
            ("rain_events", "rain", RAIN_STATISTIC),
        )
    }
    printed = []
    statistics = {}
    for file, fixture in STATISTIC_FILES:
        pairs = inputs[fixture]
        listed = list(pandas.Series(list(pairs.var1) + list(pairs.var2)).unique())
        if "compound" in file:
            statistics["compound_events"] = listed
        elif "rain_event" in file:
            statistics["rain_events"] = listed
        elif "surge_event" in file:
            statistics["surge_events"] = listed
        else:
            printed.append(f"file {file} not recognized")
    data = {
        "surge_threshold_ft": ((), float(thresholds[SURGE_STATISTIC])),
        "rain_threshold_mm": ((), float(thresholds[RAIN_STATISTIC])),
        "folders": ("folder", numpy.asarray([f"marginals/fitted_distributions_all/|{MKDIR_KEYWORDS}"], dtype=str)),
        "printed": ("line", numpy.asarray(printed, dtype=str)),
    }
    for key, table in tables.items():
        for column in table.columns:
            values = table[column]
            if values.dtype.kind == "M":
                data[f"{key}__{column}"] = (f"{key}__row", values.to_numpy())
            elif values.dtype.kind in "fiu":
                data[f"{key}__{column}"] = (f"{key}__row", values.to_numpy(dtype=float))
            else:
                data[f"{key}__{column}"] = (f"{key}__row", values.astype(str).to_numpy())
    for key, listed in statistics.items():
        data[f"stats__{key}"] = (f"stats__{key}__item", numpy.asarray(listed, dtype=str))
    return xarray.Dataset(data)


def _all_fits_grid(key, variable):
    """The shifts and upper bounds the all-fits cell tries for `variable` of the class `key`, as the cell builds them."""
    shifts = [0]
    upper_bounds = [float("nan")]
    if key == "rain_events":
        if variable == RAIN_STATISTIC:
            shifts.append(-ALL_FITS_RAIN_THRESHOLD_MM)
        if variable == SURGE_STATISTIC:
            upper_bounds.append(ALL_FITS_SURGE_THRESHOLD_FT)
    if key == "surge_events":
        if variable == SURGE_STATISTIC:
            shifts.append(-ALL_FITS_SURGE_THRESHOLD_FT)
        if variable == RAIN_STATISTIC:
            upper_bounds.append(ALL_FITS_RAIN_THRESHOLD_MM)
    if key == "compound_events":
        if variable == RAIN_STATISTIC:
            shifts.append(-ALL_FITS_RAIN_THRESHOLD_MM)
        if variable == SURGE_STATISTIC:
            shifts.append(-ALL_FITS_SURGE_THRESHOLD_FT)
    return shifts, upper_bounds


@registers(unit="_b4_selecting_marginals.py:66-181")
def all_marginal_fits_cell(part, inputs):
    """For each event type, the table of successful fits and the table of failed fits (with the kind of each problem and its text apart)."""
    families = _free_families()
    kinds = {"": "none", REJECTED_TEXT: "returned none"}
    data = {}
    for key in EVENT_KEYS:
        summary = inputs[
            {
                "surge_events": "msel_surge_events",
                "rain_events": "msel_rain_events",
                "compound_events": "msel_combo_events",
            }[key]
        ]
        fits = []
        failures = []
        for variable in ALL_FITS_STATISTICS:
            sample = summary[variable].dropna()
            shifts, upper_bounds = _all_fits_grid(key, variable)
            for family, n_params in families:
                for upper_bound in upper_bounds:
                    for shift in shifts:
                        for boxcox in (False, True):
                            for fix_loc_to_min in (True, False):
                                if n_params == 2 and fix_loc_to_min:
                                    continue
                                failure = pandas.Series(index=list(FAILED_FIT_FIELDS), dtype=object)
                                failure.loc["data"] = sample.name
                                failure.loc["distribution"] = family
                                failure.loc["n_params"] = n_params
                                failure.loc["scalar_shift"] = shift
                                failure.loc["normalize"] = False
                                failure.loc["boxcox"] = boxcox
                                failure.loc["upper_bound"] = upper_bound
                                failure.loc["fix_loc_to_min"] = fix_loc_to_min
                                failure.loc["problem"] = ""
                                try:
                                    record, _, _ = _fit_record(
                                        sample,
                                        _spelling(family, fix_loc_to_min),
                                        _legacy_chain(upper_bound, shift, False, boxcox),
                                    )
                                    if record is not None:
                                        fits.append(pandas.concat([pandas.Series([key], index=["dataset"]), record]))
                                    else:
                                        failure.loc["problem"] = REJECTED_TEXT
                                        failures.append(failure)
                                except Exception as error:
                                    failure.loc["problem"] = f"Error: {error}"
                                    failures.append(failure)
        _pack_table(data, f"fits_{key}", _through_csv(pandas.concat(fits, axis=1, ignore_index=True).T))
        failed = _through_csv(pandas.concat(failures, axis=1, ignore_index=True).T)
        failed["problem_kind"] = [kinds.get(problem, "error") for problem in failed["problem"].fillna("")]
        failed["problem_text"] = failed["problem"].fillna("")
        _pack_table(data, f"failed_{key}", failed.drop(columns=["problem"]))
    return xarray.Dataset(data)


def _legacy_fit_name(row):
    """The name the legacy final selection generates for a row of the table of fits."""
    steps = [
        marker
        for present, marker in (
            (not numpy.isnan(row["upper_bound"]), "ub"),
            (row["scalar_shift"] != 0, "shift"),
            (row["normalize"], "nrmlz"),
            (row["boxcox"], "bxcx"),
        )
        if present
    ]
    prefix = f"trns_{len(steps)}" + "".join(f"_{marker}" for marker in steps) if steps else "notrns"
    name = f"{row.data}_cvm-{round(row.cvm_pval, 2)}_{prefix}_dist-{row.distribution}"
    return name + "_fixed_loc" if row["fix_loc_to_min"] else name


def _transformation_label(record):
    """The label of the fitted variable under the transformations of `record`."""
    label = record.name
    if not numpy.isnan(record["upper_bound"]):
        label = f"({label} - {record['upper_bound']:.2f})*-1"
    if record["scalar_shift"] != 0:
        label = f"(({label}) - {-record['scalar_shift']:.2f})"
    if record["normalize"]:
        label = f"normalized({label})"
    if record["boxcox"]:
        boxcox_shift = record["scalar_shift_for_boxcox"]
        label = f"boxcox({label} + {round(0 if boxcox_shift == 0 else boxcox_shift, 2)})"
    return label


def _figure_title(record, fitted_family):
    """The super title of a fit's figure: its scores, its support in the fit's domain and, under a transformation, in the data's."""
    transformation = _transformation_label(record)
    title = (
        f"{record.loc['distribution']}: AIC = {round(record.loc['aic'], 1)} | CVM P = {round(record.loc['cvm_pval'], 3)}"
        f" | KS P = {round(record.loc['ks_pval'], 3)}\n"
        f"{record.loc['support_lb']:.2f}<={transformation}<={record.loc['support_ub']:.2f}\n"
    )
    if transformation != record.name:
        bounds = numpy.array([record.loc["support_lb"], record.loc["support_ub"]], dtype=float)
        with numpy.errstate(all="ignore"):
            lower, upper = (float(value) for value in fitted_family.from_fit_domain(bounds))
        if numpy.isinf(bounds[0]):
            lower = bounds[0]
        if numpy.isinf(bounds[1]):
            upper = bounds[1]
        if not numpy.isnan(record["upper_bound"]):
            lower, upper = -1 * upper, lower
        title += f"{lower:.2f}<={record.name}<={upper:.2f}\n"
    if record.loc["fix_loc_to_min"]:
        title += f"loc param fixed to min of {transformation}"
    return title


def _figure_record(record, table, fitted_family):
    """What the figure of one fit holds: its super title and, for each axes, its title, labels, limits, bars and lines."""
    import seaborn
    from matplotlib.figure import Figure
    from matplotlib.patches import Rectangle

    transformation = _transformation_label(record)
    figure = Figure(dpi=400, figsize=[10, 9])
    axes = figure.subplots(2, 2)
    fit_color, observed_color = "red", "blue"

    axes[1, 1].hist(table["cdf_fit"], bins=30, alpha=0.3, label="CDF Fit", color=fit_color, density=True)
    seaborn.kdeplot(table["cdf_fit"], ax=axes[1, 1], color=fit_color, fill=False, label="CDF Fit", bw_adjust=0.4)
    axes[1, 1].hist(table["cdf_emp"], bins=30, alpha=0.3, label="CDF Empirical", color=observed_color, density=True)
    seaborn.kdeplot(
        table["cdf_emp"], ax=axes[1, 1], color=observed_color, fill=False, label="CDF Empirical", bw_adjust=0.4
    )
    axes[1, 1].set_title("Density of Empirical (Gringerton) vs. Fitted CDF Values")
    axes[1, 1].set_ylabel("Probability Density")
    axes[1, 1].set_xlabel("CDF Value Operated at Observation")
    axes[1, 1].set_xlim((-0.1, 1.1))

    transformed = table["observations_transformed"]
    axes[0, 0].hist(
        transformed, density=True, histtype="stepfilled", alpha=0.2, label=" empirical", color=observed_color, bins=20
    )
    seaborn.kdeplot(transformed, ax=axes[0, 0], color=observed_color, fill=False, label="empirical", bw_adjust=0.6)
    data_min, data_max = transformed.min(), transformed.max()
    extension = 0.35 * (data_max - data_min)
    grid = numpy.linspace(data_min - extension * 2, data_max + extension * 2, 1000)
    axes[0, 0].plot(grid, fitted_family.distribution.pdf(grid), label="fitted", color=fit_color)
    axes[0, 0].set_xlim((data_min - extension, data_max + extension))
    axes[0, 0].set_ylabel("Probability Density")
    axes[0, 0].set_xlabel(transformation)
    axes[0, 0].set_title("Probability Density Function")

    axes[0, 1].plot(table["observations_realspace"], table.cdf_emp, label="empirical", color=observed_color)
    axes[0, 1].plot(table["observations_realspace"], table.cdf_fit, label="fitted", color=fit_color, ls="--")
    axes[0, 1].legend()
    axes[0, 1].set_ylabel("Cumulative Probability")
    axes[0, 1].set_title("Cumulative Density Function")
    axes[0, 1].set_xlabel(record.name)

    parameters = (record.loc["loc"], record.loc["scale"])
    if not numpy.isnan(record.loc["shape"]):
        parameters = (record.loc["shape"], *parameters)
    stats.probplot(transformed, sparams=parameters, dist=record.loc["distribution"], plot=axes[1, 0])
    figure.suptitle(_figure_title(record, fitted_family))

    axes_records = []
    for axis in figure.axes:
        bars = [patch for patch in axis.patches if isinstance(patch, Rectangle)]
        legend = axis.get_legend()
        axes_records.append(
            {
                "title": axis.get_title(),
                "labels": [axis.get_xlabel(), axis.get_ylabel()],
                "lims": [float(v) for v in axis.get_xlim()] + [float(v) for v in axis.get_ylim()],
                "bars": [
                    v for bar in bars for v in (float(bar.get_x()), float(bar.get_width()), float(bar.get_height()))
                ],
                "line_meta": [
                    f"{line.get_label()}|{line.get_linestyle()}|{len(line.get_xdata())}" for line in axis.lines
                ],
                "line_data": [
                    float(v)
                    for line in axis.lines
                    for v in list(numpy.asarray(line.get_xdata(), dtype=float))
                    + list(numpy.asarray(line.get_ydata(), dtype=float))
                ],
                "legend": [] if legend is None else [text.get_text() for text in legend.get_texts()],
            }
        )
    return {"suptitle": figure._suptitle.get_text(), "axes": axes_records}


def _final_fit(summary, performance, statistics, key, name, printed, folders):
    """Fit and draw the fit the final selection names for one class: its record, its table of values and its figure record.

    The row of the table of fits whose generated name is `name` supplies the bound and the shift; the family and the
    chain are those `legacy_fit_identifier` reads from the name.
    """
    folders.append(f"{FINAL_DIRECTORY}plots_{key}/slxn_final/|{MKDIR_KEYWORDS}")
    identifier = legacy_fit_identifier(name, LEGACY_EVENT_KEY_CLASS[key])
    steps = identifier.transformation_chain
    found = None
    for variable in statistics:
        single = performance[performance["data"] == variable]
        best = single[(single.cvm_pval > FINAL_CUTOFF) & (single.ks_pval > FINAL_CUTOFF)]
        if len(best) == 0:
            printed.append(f"WARNING: NO GOOD FITS WERE FOUND FOR VARIABLE {variable}")
            break
        for _, row in best.iterrows():
            if _legacy_fit_name(row) != name:
                continue
            chain = _legacy_chain(
                row["upper_bound"] if STEP_REFLECT in steps else float("nan"),
                row["scalar_shift"] if STEP_SHIFT in steps else 0,
                STEP_STANDARDIZE in steps,
                STEP_BOXCOX in steps,
            )
            record, table, fitted_family = _fit_record(
                summary[row.data].dropna(), identifier.distribution_family, chain
            )
            found = (record, table, fitted_family)
    if found is None:
        printed.append("WARNING: FOR SOME REASONG THE FOLLOWING PLOT NOT CREATED:")
        printed.append(f"{name}")
        raise LookupError(f"no row of the table of fits of {key} is named {name!r}")
    record, table, fitted_family = found
    return record, table, _figure_record(record, table, fitted_family)


# The fits the final-selection function of `_utils.py:1198-1238` redraws: the rain-only type's fourth statistic is left
# unmodelled, so that the function warns.
FINAL_UTILS_FITS = {
    "surge_events": FINAL_FITS["surge_events"],
    "rain_events": FINAL_FITS["rain_events"][:3],
}


def _final_selection(inputs, keys, chosen, *, announce):
    """The two tables written for each event type, the figures saved, the folders asked for and the lines printed."""
    printed = []
    folders = []
    saved = []
    data = {}
    for key in keys:
        summary = inputs[
            {
                "surge_events": "msel_surge_events",
                "rain_events": "msel_rain_events",
                "compound_events": "msel_combo_events",
            }[key]
        ]
        performance = inputs[
            {
                "surge_events": "msel_perf_surge_events",
                "rain_events": "msel_perf_rain_events",
                "compound_events": "msel_perf_combined_events",
            }[key]
        ]
        if announce:
            printed.append(f"Plotting {key} distributions.")
        fits = []
        values = []
        for name in chosen[key]:
            record, table, figure = _final_fit(summary, performance, FINAL_STATISTICS[key], key, name, printed, folders)
            saved.append((f"{FINAL_DIRECTORY}plots_{key}/slxn_final/{name}.png", SAVE_KEYWORDS, figure))
            columns = table.columns.tolist()
            record = pandas.concat([pandas.Series([key], index=["event_type"]), record])
            fits.append(record)
            table["data"] = record["data"]
            table["distribution"] = record["distribution"]
            table["event_type"] = record["event_type"]
            table["any_transformation"] = record["any_transformation"]
            if not record["any_transformation"]:
                table["observations_transformed"] = numpy.nan
                table["x_fit_at_empirical_cdf_val_transformed"] = numpy.nan
            table["data_source"] = "combined_event_summaries.csv"
            table = table.reset_index().rename(columns={"index": "observation_id"})
            order = ["event_type", "observation_id", "data", "data_source", "any_transformation", "distribution"]
            values.append(table[order + columns].set_index(["event_type", "observation_id", "data"]))
        warning = legacy_coverage_warning(LEGACY_EVENT_KEY_CLASS[key], FINAL_STATISTICS[key], chosen[key])
        if warning is not None:
            printed.append(warning)
        _pack_table(data, f"fits_{key}", _through_csv(pandas.concat(fits, axis=1).T.reset_index(drop=True)))
        _pack_table(data, f"emp_vs_fit_{key}", _through_csv(pandas.concat(values), index=True))
    data["folders"] = ("folder", numpy.asarray(folders, dtype=str))
    data["printed"] = ("line", numpy.asarray(printed, dtype=str))
    data["n_figures"] = ((), len(saved))
    for number, (path, keywords, figure) in enumerate(saved):
        tag = f"fig{number:02d}"
        axes = figure["axes"]
        data[f"{tag}__path"] = ((), path)
        data[f"{tag}__kwargs"] = ((), keywords)
        data[f"{tag}__suptitle"] = ((), figure["suptitle"])
        data[f"{tag}__titles"] = (f"{tag}__axis", numpy.asarray([a["title"] for a in axes], dtype=str))
        data[f"{tag}__labels"] = (f"{tag}__label", numpy.asarray([x for a in axes for x in a["labels"]], dtype=str))
        data[f"{tag}__lims"] = (f"{tag}__lim", numpy.asarray([x for a in axes for x in a["lims"]], dtype=float))
        data[f"{tag}__bars"] = (f"{tag}__bar", numpy.asarray([x for a in axes for x in a["bars"]], dtype=float))
        data[f"{tag}__line_meta"] = (
            f"{tag}__linem",
            numpy.asarray([x for a in axes for x in a["line_meta"]], dtype=str),
        )
        data[f"{tag}__line_data"] = (
            f"{tag}__lined",
            numpy.asarray([x for a in axes for x in a["line_data"]], dtype=float),
        )
        data[f"{tag}__legend"] = (f"{tag}__entry", numpy.asarray([x for a in axes for x in a["legend"]], dtype=str))
    return xarray.Dataset(data)


@registers(unit="_b4_selecting_marginals.py:268-316")
def final_marginal_selection_cell(part, inputs):
    """The two tables written for each event type, the figures saved (path, keywords, title, panels), the folders asked for and the lines printed."""
    return _final_selection(inputs, ("surge_events", "rain_events", "compound_events"), FINAL_FITS, announce=True)


@registers(unit="_utils.py:1198-1238")
def final_selection_plot_and_write_csv(part, inputs):
    """The fit and empirical-versus-fitted tables, the seven figures, the folders and the warning for an unmodelled statistic."""
    return _final_selection(inputs, ("surge_events", "rain_events"), FINAL_UTILS_FITS, announce=False)
