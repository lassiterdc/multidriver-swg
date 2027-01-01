"""The return-period fit library: one statistic and duration fitted by one method and one candidate family.

A fit publishes two scales as two paired function sets, each pair an exact inverse of the other. The annual scale
carries the annual-maxima law — `annual_period` reads `T(x) = 1/(1 - F(x))` and its inverse `annual_level` reads a
level off a period — and every peaks-over-threshold fit also carries the average-recurrence scale, whose `T_ARI(x) =
1/(lambda_u (1 - G(x - u)))` and its inverse are refused below `T = 1/lambda_u`. A peaks-over-threshold fit's
`annual_period` is `T(x) = 1/(1 - exp(-lambda_u (1 - G(x - u))))`; its `level` is the average-recurrence inverse,
because that is the scale a fitted level is read on.

The annual-maxima law depends on the configured year rule. Under `censored` the fit is one GEV fitted by
left-censored maximum likelihood, a year whose largest candidate reaches the censoring level `c0` is exact, a year
below it or holding no candidate is censored at `c0`, and a level below `c0` is refused by name. Under `mixture`
the censored years are removed to the share `p0` and `F` is fitted to the others by a likelihood truncated at `c0`,
with `T(x) = 1/((1 - p0)(1 - F_c(x)))` and `F_c(x) = (F(x) - F(c0))/(1 - F(c0))`. Under `candidate_maxima` the
estimand is the annual maximum among candidates: `F` is fitted to every year's largest candidate with no censoring
and below-`c0` values exact, an empty year raises `p0` only, and `T(x) = 1/((1 - p0)(1 - F(x)))`.

Every annual inverse is ONE predicate over the rule's conditional exceedance share `s`: `s = 1/T` under `censored`
and `s = 1/((1 - p0) T)` under the other two rules, the quantile probability is `1 - s` under `censored` and
`candidate_maxima` and `F(c0) + (1 - F(c0))(1 - s)` under `mixture`, and the level is admitted only when
`0 <= s <= 1`, the level is finite and, under `censored`, the level reaches `c0`. No bound on the period is stated
separately, because every domain case is that one predicate.

A fit also stores the interval it publishes. `replicates` are the parameter sets a bootstrap drew — whole record
years resampled, or a parametric draw of the configured estimand — each with its own counts, so a peaks-over-threshold
replicate's rate is its own exceedances over its own record years. A replicate that cannot be fitted is stored
`invalid` with its reason and is never refitted or replaced, and a level a replicate cannot evaluate makes it
unsupported for that level: both are counted, and an interval over a valid share below the configured minimum is
refused by name. Drawing is the caller's, keyed on the fit's identifier, so a fit object never draws by itself.
"""

from __future__ import annotations

import hashlib
import json
import math
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

import numpy as np
from scipy import optimize, stats
from scipy.stats import CensoredData

from multidriver_swg.combined_event_identification.statistics import StatisticKey
from multidriver_swg.event_frequency_assessment.diagnostics.measures import measures_for
from multidriver_swg.event_frequency_assessment.sample import AnnualMaximaSample, PeaksOverThresholdSample
from multidriver_swg.run_configuration.main_configuration import (
    AM_YEAR_RULES,
    ESTIMATORS,
    FIT_METHODS,
    INTERVAL_METHODS,
)


class FitError(ValueError):
    """A fit, a level or an interval this library refuses, with the reason and the statistic in its message."""


# The candidate families each fit method ships, by the name the selection artifact uses. A family is passed to the
# scipy distribution of that name, so the table is the one statement of which distributions this library fits.
FAMILIES: Mapping[str, tuple[str, ...]] = {
    "annual_maxima": ("genextreme",),
    "peaks_over_threshold": ("genpareto",),
}
"""The default candidate families per fit method, which the configuration's own `families` table may narrow."""

_DISTRIBUTIONS = {
    "genextreme": stats.genextreme,
    "genpareto": stats.genpareto,
}

# The distribution's name in lmoments3, whose L-moment estimators this library reaches for the `lmoments` option.
_LMOMENT_DISTRIBUTIONS = {
    "genextreme": "gev",
    "genpareto": "gpa",
}

# How many parameters a family's fit states: the shape the distribution declares, and location and scale. A sample
# with fewer values than this many states no fit, whatever estimator is asked for.
_PARAMETER_COUNTS = {name: len(distribution.shapes.split(",")) + 2 for name, distribution in _DISTRIBUTIONS.items()}

_ANNUAL_MAXIMA = "annual_maxima"
_PEAKS_OVER_THRESHOLD = "peaks_over_threshold"

_CENSORED = "censored"
_MIXTURE = "mixture"
_CANDIDATE_MAXIMA = "candidate_maxima"

_RECORD_YEAR_BOOTSTRAP = "record_year_bootstrap"

# The nominal level an interval publishes: the share of the valid replicates' levels its bounds span, one half of the
# rest at each end. It is stated here, and carried on every interval, so a coverage study reads its realised share
# against the level the fit publishes instead of a convention the reader has to assume.
INTERVAL_LEVEL = 0.90

# The bounds are read at the plot positions of that level over the replicate count, so the pair of order
# statistics they land on spans the stated share rather than the share a linear quantile approximation gives at a
# small count: the count is stated beside every interval, and a reader who compares a realised coverage against
# the published level is entitled to the share the bounds actually span.
_INTERVAL_QUANTILE = "weibull"

_MLE = "mle"
_LMOMENTS = "lmoments"


@dataclass(frozen=True)
class AnnualMaximaFit:
    """One annual-maxima law: the family, its parameters, the censoring level, the no-value share and the year rule.

    `parameters` are the fitted scipy parameters in the distribution's own order (shape, location, scale).
    `c0` is the level an unobserved event could reach at most, `p0` is the share of record years the rule reads as
    holding no value above `c0` — the censored share under `censored`, the share removed from the truncated fit
    under `mixture`, the empty-year share under `candidate_maxima` — and `years` is the record-year count the fit
    annualises over.
    """

    family: str
    parameters: tuple[float, ...]
    c0: float
    p0: float
    year_rule: str
    years: int

    def __post_init__(self) -> None:
        """Refuse a family the annual-maxima method does not fit, a parameter set of the wrong length, and a share outside the unit interval."""
        if self.family not in FAMILIES[_ANNUAL_MAXIMA]:
            raise FitError(
                f"family {self.family!r} is not one of {_closed(FAMILIES[_ANNUAL_MAXIMA])}: the annual-maxima method "
                "fits the families the configuration names for it"
            )
        parameters = _parameters(self.family, self.parameters)
        if self.year_rule not in AM_YEAR_RULES:
            raise FitError(
                f"year rule {self.year_rule!r} is not one of {_closed(AM_YEAR_RULES)}: how a record year without a "
                "value enters an annual-maxima fit is a configured choice"
            )
        share = _share(self.p0, "the p0 share")
        _count_years(self.years)
        object.__setattr__(self, "parameters", parameters)
        object.__setattr__(self, "c0", _number(self.c0, "the censoring level"))
        object.__setattr__(self, "p0", share)

    @property
    def distribution(self) -> Any:
        """The scipy distribution this family is fitted with."""
        return _DISTRIBUTIONS[self.family]

    def probability(self, level: float) -> float:
        """`F(x)` at `level`: the fit's own distribution function, untruncated."""
        return float(self.distribution.cdf(_number(level, "the level"), *self.parameters))

    def quantile(self, probability: float) -> float:
        """`F^-1(q)` at `probability`, which may be the boundary the inverse law then refuses."""
        share = _share(probability, "the quantile probability")
        return float(self.distribution.ppf(share, *self.parameters))

    def logpdf(self, level: float) -> float:
        """The fitted density's logarithm at `level`."""
        return float(self.distribution.logpdf(_number(level, "the level"), *self.parameters))

    def logsf(self, level: float) -> float:
        """The logarithm of the fitted survival function at `level`."""
        return float(self.distribution.logsf(_number(level, "the level"), *self.parameters))

    def states_period_at(self, level: float) -> bool:
        """Whether the law states a period at `level`: under `censored` and `mixture`, only at or above `c0`."""
        return self.year_rule not in (_CENSORED, _MIXTURE) or level >= self.c0

    def annual_period(self, level: float) -> float:
        """The annual return period `T(x)` of `level`, under this fit's year rule."""
        value = _number(level, "the level")
        if self.year_rule == _CENSORED:
            if value < self.c0:
                raise FitError(
                    f"level {value:g} lies below the censoring level {self.c0:g}: a censored annual-maxima fit states "
                    "no period for a level no observed year could reach"
                )
            return _one_over(1.0 - self.probability(value))
        survival = 1.0 - self.probability(value)
        if self.year_rule == _MIXTURE:
            if value < self.c0:
                raise FitError(
                    f"level {value:g} lies below the censoring level {self.c0:g}: the mixture law is stated above it"
                )
            upper = 1.0 - self.probability(self.c0)
            if upper <= 0.0:
                raise FitError(
                    f"the mixture fit states no conditional law: its own probability at the censoring level "
                    f"{self.c0:g} is one, so no record year lies above it"
                )
            survival = survival / upper
        if self.p0 >= 1.0:
            raise FitError(f"p0 is {self.p0:g}: every record year holds no value, so no annual-maxima period is stated")
        return _one_over((1.0 - self.p0) * survival)

    def annual_level(self, period: float) -> float:
        """The level `x` whose annual return period is `period`, refusing a period outside the law's domain.

        One predicate decides every rule, over the rule's conditional exceedance share `s`: the period is admitted
        only when `0 <= s <= 1`, the level it names is finite, and, under `censored`, the level reaches `c0`.
        """
        years = _period(period)
        if self.year_rule == _CENSORED:
            share = 1.0 / years
            probability = 1.0 - share
        else:
            if self.p0 >= 1.0:
                raise FitError(
                    f"p0 is {self.p0:g}: every record year holds no value, so no annual-maxima period is stated"
                )
            share = 1.0 / ((1.0 - self.p0) * years)
            if self.year_rule == _MIXTURE:
                base = self.probability(self.c0)
                probability = base + (1.0 - base) * (1.0 - share)
            else:
                probability = 1.0 - share
        if not 0.0 <= share <= 1.0:
            raise FitError(
                f"return period {years:g} years states a conditional exceedance share of {share:g}, outside [0, 1]: "
                f"under the {self.year_rule!r} rule no annual maximum reaches that period"
            )
        level = self.quantile(probability)
        if not math.isfinite(level):
            raise FitError(
                f"return period {years:g} years names a nonfinite level under the {self.year_rule!r} rule, whose "
                f"quantile probability is {probability:g}"
            )
        if self.year_rule == _CENSORED and level < self.c0:
            raise FitError(
                f"return period {years:g} years names level {level:g}, below the censoring level {self.c0:g}: a "
                "censored fit states no level its censoring cannot support"
            )
        return level

    def level(self, period: float) -> float:
        """The level this fit publishes for `period`: the annual inverse, which is the scale an annual fit reads."""
        return self.annual_level(period)

    def log_likelihood(self, observations: Sequence[float]) -> float:
        """The maximised log-likelihood the fit's own year rule states over `observations`.

        Under `censored` a censored year contributes `log F(c0)`; under `mixture` the fit is truncated at `c0`, so
        every fitted year contributes its density less `log(1 - F(c0))`; under `candidate_maxima` the fit is
        ordinary and every stated value contributes its density.
        """
        values = _observations(observations)
        total = float(np.sum(self.distribution.logpdf(values, *self.parameters)))
        if self.year_rule == _CENSORED:
            censored = self.censored_years
            if censored:
                total += censored * float(self.distribution.logcdf(self.c0, *self.parameters))
        elif self.year_rule == _MIXTURE:
            total -= len(values) * self.logsf(self.c0)
        return total

    @property
    def censored_years(self) -> int:
        """How many record years the rule holds as censored at `c0`: the censored rule's share, and none under the others."""
        if self.year_rule != _CENSORED:
            return 0
        return int(round(self.p0 * self.years))

    @property
    def free_parameters(self) -> int:
        """How many parameters the fit estimated, which is the family's parameter count."""
        return _PARAMETER_COUNTS[self.family]


@dataclass(frozen=True)
class PeaksOverThresholdFit:
    """One peaks-over-threshold law: the family, its parameters, the threshold and the years and exceedances it annualises.

    `parameters` are the fitted scipy parameters of the exceedance distribution in its own order, with the location
    fixed at zero because an exceedance is measured from the threshold. `years` is the record-year count and
    `exceedances` the count above the threshold, so the rate `lambda_u` is the two divided.
    """

    family: str
    parameters: tuple[float, ...]
    threshold: float
    years: int
    exceedances: int

    def __post_init__(self) -> None:
        """Refuse a family the peaks-over-threshold method does not fit, a bad parameter set, and a count no record states."""
        if self.family not in FAMILIES[_PEAKS_OVER_THRESHOLD]:
            raise FitError(
                f"family {self.family!r} is not one of {_closed(FAMILIES[_PEAKS_OVER_THRESHOLD])}: the "
                "peaks-over-threshold method fits the families the configuration names for it"
            )
        object.__setattr__(self, "parameters", _parameters(self.family, self.parameters))
        object.__setattr__(self, "threshold", _number(self.threshold, "the threshold"))
        _count_years(self.years)
        if isinstance(self.exceedances, bool) or not isinstance(self.exceedances, int) or self.exceedances < 0:
            raise FitError(f"exceedances {self.exceedances!r} is not a whole number of exceedances")

    @property
    def distribution(self) -> Any:
        """The scipy distribution this family is fitted with."""
        return _DISTRIBUTIONS[self.family]

    @property
    def rate(self) -> float:
        """`lambda_u`, the exceedances per record year."""
        return self.exceedances / self.years

    def probability(self, excess: float) -> float:
        """`G(x - u)` of `excess`, the amount a candidate rises above the threshold.

        This is the fitted distribution's own function of the quantity it models, which is the excess and not the
        level; `annual_period` and the level inverses below convert a level to its excess first.
        """
        return float(self.distribution.cdf(_number(excess, "the excess"), *self.parameters))

    def quantile(self, probability: float) -> float:
        """The excess whose exceedance probability is `probability`, zero at the threshold's own end."""
        share = _share(probability, "the exceedance probability")
        return float(self.distribution.ppf(share, *self.parameters))

    def annual_period(self, level: float) -> float:
        """The annual return period `T(x) = 1/(1 - exp(-lambda_u (1 - G(x - u))))` of `level`."""
        survival = 1.0 - self.probability(self._excess(level))
        return _one_over(1.0 - math.exp(-self.rate * survival))

    def annual_level(self, period: float) -> float:
        """The level whose annual return period is `period`, refusing a period at or below one year of exposure."""
        years = _period(period)
        share = 1.0 / years
        if not 0.0 <= share < 1.0:
            raise FitError(
                f"return period {years:g} years is at or below one year: an annual period states a share of years "
                "strictly inside the unit interval"
            )
        probability = 1.0 + math.log1p(-share) / self.rate
        if not 0.0 <= probability <= 1.0:
            raise FitError(
                f"return period {years:g} years names an exceedance probability of {probability:g}, outside [0, 1]: "
                f"the rate of {self.rate:g} exceedances per year reaches no such level"
            )
        return self._level(self.quantile(probability), years)

    def average_recurrence_period(self, level: float) -> float:
        """The average-recurrence period `T_ARI(x) = 1/(lambda_u (1 - G(x - u)))` of `level`."""
        return _one_over(self.rate * (1.0 - self.probability(self._excess(level))))

    def average_recurrence_level(self, period: float) -> float:
        """The level whose average-recurrence period is `period`, refused below `1/lambda_u`."""
        years = _period(period)
        share = 1.0 / (self.rate * years)
        if not 0.0 <= share <= 1.0:
            floor = 1.0 / self.rate if self.rate > 0 else math.inf
            raise FitError(
                f"average-recurrence period {years:g} years is below the fit's own floor of {floor:g} years "
                f"(1/lambda_u with lambda_u = {self.rate:g}): no average-recurrence level is stated below it"
            )
        return self._level(self.quantile(1.0 - share), years)

    def level(self, period: float) -> float:
        """The level this fit publishes for `period`: the average-recurrence inverse, which a POT level is read on."""
        return self.average_recurrence_level(period)

    def log_likelihood(self, observations: Sequence[float]) -> float:
        """The maximised log-likelihood of the exceedance distribution over `observations`, the amounts above the threshold."""
        values = _observations(observations)
        return float(np.sum(self.distribution.logpdf(values, *self.parameters)))

    @property
    def free_parameters(self) -> int:
        """How many parameters the fit estimated, which is the family's parameter count."""
        return _PARAMETER_COUNTS[self.family]

    def _level(self, excess: float, years: float) -> float:
        """The level an excess states, refused when the fitted excess reaches the distribution's upper end."""
        if not math.isfinite(excess):
            raise FitError(f"return period {years:g} years names a nonfinite level: the fit's upper end is reached")
        return self.threshold + excess

    def states_period_at(self, level: float) -> bool:
        """Whether the law states a period at `level`: only at or above the threshold."""
        return level >= self.threshold

    def _excess(self, level: float) -> float:
        """`level` less the threshold, refusing a level below it."""
        value = _number(level, "the level")
        if value < self.threshold:
            raise FitError(
                f"level {value:g} lies below the threshold {self.threshold:g}: a peaks-over-threshold fit states no "
                "period for a level below the level it samples above"
            )
        return value - self.threshold


@dataclass(frozen=True)
class FitReplicate:
    """One bootstrap replicate: the sample it was fitted on, its fit, and the reason it holds none.

    `sample` is the resampled or simulated sample the replicate states, so its record-year count and, for peaks over
    threshold, its own exceedance count are read off it. `fit` is the replicate's fit, or `None` when the replicate
    cannot be fitted, in which case `reason` names why and the replicate is counted invalid rather than replaced.
    """

    sample: AnnualMaximaSample | PeaksOverThresholdSample
    fit: AnnualMaximaFit | PeaksOverThresholdFit | None
    reason: str | None = None

    def __post_init__(self) -> None:
        """Refuse a replicate that states neither a fit nor a reason, and one that states both."""
        if (self.fit is None) == (self.reason is None):
            raise FitError(
                "a replicate states a fit or the reason it holds none, and not both: an invalid replicate is counted "
                "with its reason, and a valid one is counted with its parameters"
            )

    @property
    def valid(self) -> bool:
        """Whether the replicate holds a fit, which is what an interval is taken over."""
        return self.fit is not None

    @property
    def years(self) -> int:
        """The replicate's own record-year count."""
        return self.sample.years

    @property
    def count(self) -> int:
        """The replicate's own count: its exceedances under peaks over threshold, and its valued years under annual maxima."""
        if isinstance(self.sample, PeaksOverThresholdSample):
            return self.sample.count
        return len(self.sample.observed())

    def level(self, period: float) -> float:
        """The replicate's own level at `period`, refused when it holds no fit or the period lies outside its domain."""
        if self.fit is None:
            raise FitError(f"the replicate holds no fit ({self.reason}), so it states no level")
        return self.fit.level(period)


@dataclass(frozen=True)
class LevelInterval:
    """An interval over the valid replicates: its percentile bounds at the level it states, and the replicate counts.

    `low` and `high` are the bounds of the share `level` of the valid replicates' levels, one half of the remaining
    share at each end, so a reader compares a realised coverage against the nominal level the interval publishes.
    `valid` counts the replicates a level was evaluated on, `unsupported` those whose own domain refused the period,
    and `invalid` those that hold no fit at all; every count is published beside the interval so a reader sees how
    much of the bootstrap it stands on.
    """

    low: float
    high: float
    level: float
    valid: int
    unsupported: int
    invalid: int


@dataclass(frozen=True)
class FittedStatistic:
    """One statistic and duration fitted by one method and family, with its replicates, measures and identity.

    `key` is the statistic and duration, `method` the fit method, `fit` the point fit, and `replicates` the
    bootstrap's parameter sets. `observations` are the values the fit was estimated on, in the sample's order, and
    `measures` are the goodness-of-fit measures computed for it. `identifier` is the fit identifier, a digest of the
    settings the fit read, which keys the stream a later draw for this fit comes from.
    """

    key: StatisticKey
    method: str
    fit: AnnualMaximaFit | PeaksOverThresholdFit
    replicates: tuple[FitReplicate, ...]
    observations: tuple[float, ...]
    measures: Mapping[str, float]
    identifier: str
    estimator: str
    family: str
    min_valid_share: float

    def __post_init__(self) -> None:
        """Refuse a method and fit that disagree, a share outside the unit interval, and a statistic no key states."""
        if not isinstance(self.key, StatisticKey):
            raise FitError(f"key {self.key!r} is a {type(self.key).__name__}: a fit belongs to a StatisticKey")
        expected = _ANNUAL_MAXIMA if isinstance(self.fit, AnnualMaximaFit) else _PEAKS_OVER_THRESHOLD
        if self.method != expected:
            raise FitError(
                f"method {self.method!r} and a {type(self.fit).__name__} disagree: a fit states the method that made it"
            )
        if self.estimator not in ESTIMATORS:
            raise FitError(f"estimator {self.estimator!r} is not one of {_closed(ESTIMATORS)}")
        _share(self.min_valid_share, "the minimum valid replicate share")
        object.__setattr__(self, "replicates", tuple(self.replicates))
        object.__setattr__(self, "observations", tuple(float(value) for value in self.observations))
        object.__setattr__(self, "measures", dict(self.measures))

    def level(self, period: float) -> float:
        """The point fit's level at `period`, on the scale this method publishes levels on."""
        return self.fit.level(period)

    def annual_level(self, period: float) -> float:
        """The point fit's level on the annual scale."""
        return self.fit.annual_level(period)

    def annual_period(self, level: float) -> float:
        """The point fit's annual period at `level`."""
        return self.fit.annual_period(level)

    def average_recurrence_level(self, period: float) -> float:
        """The point fit's level on the average-recurrence scale, refused for an annual-maxima fit."""
        if not isinstance(self.fit, PeaksOverThresholdFit):
            raise FitError(
                f"statistic {self.key} is fitted by {_ANNUAL_MAXIMA!r}, whose law states no average-recurrence period: "
                "the average-recurrence scale belongs to a peaks-over-threshold fit"
            )
        return self.fit.average_recurrence_level(period)

    def average_recurrence_period(self, level: float) -> float:
        """The point fit's average-recurrence period at `level`, refused for an annual-maxima fit."""
        if not isinstance(self.fit, PeaksOverThresholdFit):
            raise FitError(
                f"statistic {self.key} is fitted by {_ANNUAL_MAXIMA!r}, whose law states no average-recurrence period: "
                "the average-recurrence scale belongs to a peaks-over-threshold fit"
            )
        return self.fit.average_recurrence_period(level)

    def level_interval(self, period: float) -> LevelInterval:
        """The interval `period`'s level spans over the valid replicates, refused when too few of them state one.

        Every replicate that holds no fit is counted invalid, and every replicate whose own domain refuses the period
        is counted unsupported. The bounds are the `INTERVAL_LEVEL` plot positions of the rest's levels, so the
        stated share is the share the bounds span at the replicate count the bootstrap actually drew; the interval is
        refused by name when the rest's share of the bootstrap is below `min_valid_share`, because an interval
        standing on too few draws is no interval a consumer may read as one.
        """
        if not self.replicates:
            raise FitError(
                f"statistic {self.key} holds no replicate: an interval is taken over a bootstrap, and none was drawn"
            )
        levels: list[float] = []
        unsupported = 0
        invalid = 0
        for replicate in self.replicates:
            if replicate.fit is None:
                invalid += 1
                continue
            try:
                levels.append(replicate.level(period))
            except FitError:
                unsupported += 1
        share = len(levels) / len(self.replicates)
        if share < self.min_valid_share:
            raise FitError(
                f"statistic {self.key} holds {len(levels)} valid replicate(s) of {len(self.replicates)} at a return "
                f"period of {period:g} years ({invalid} invalid, {unsupported} unsupported), a share of {share:g} "
                f"below the configured minimum of {self.min_valid_share:g}: the fit publishes its point estimate with "
                "no interval"
            )
        tail = (1.0 - INTERVAL_LEVEL) / 2.0
        low, high = (float(bound) for bound in np.quantile(levels, [tail, 1.0 - tail], method=_INTERVAL_QUANTILE))
        return LevelInterval(
            low=low,
            high=high,
            level=INTERVAL_LEVEL,
            valid=len(levels),
            unsupported=unsupported,
            invalid=invalid,
        )

    def ranking_measures(self) -> Mapping[str, float]:
        """The measures computed for this fit, by the registry's identifier."""
        return dict(self.measures)


def fit_identifier(
    *,
    record_id: str,
    key: StatisticKey,
    method: str,
    family: str,
    year_rule: str | None,
    estimator: str,
    interval_method: str,
) -> str:
    """The fit identifier: a digest of the record, the statistic, the method, the family and the fitted settings.

    `year_rule` is the annual-maxima year rule, and it is absent for a peaks-over-threshold fit, whose law reads no
    year rule: a setting the fit does not read is not part of the digest that identifies it. No measure and no score
    enters the digest, so two runs that fitted the same sample under the same choices name the same fit.
    """
    document = {
        "record": _text(record_id, "the record id"),
        "statistic": str(key),
        "method": _closed_value(method, FIT_METHODS, "the fit method"),
        "family": _text(family, "the family"),
        "estimator": _closed_value(estimator, ESTIMATORS, "the estimator"),
        "interval_method": _closed_value(interval_method, INTERVAL_METHODS, "the interval method"),
    }
    if year_rule is not None:
        document["am_year_rule"] = _closed_value(year_rule, AM_YEAR_RULES, "the annual-maxima year rule")
    payload = json.dumps(document, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def check_selection_totality(
    method_set: Mapping[StatisticKey, Collection[str]],
    selection: Mapping[StatisticKey, str],
) -> None:
    """Refuse a selection that names no method for a statistic the run fits by both methods.

    `method_set` is the run's method set: every statistic the run fits, mapped to the methods it fits it by.
    `selection` is the artifact's chosen method per statistic. A statistic fitted by both methods and selected by
    neither is refused by name, because the reader would otherwise pick one of two fits the run published; so is a
    selected method the statistic is not fitted by, which selects a fit that does not exist.
    """
    if not isinstance(method_set, Mapping):
        raise FitError(
            f"method set {method_set!r} is a {type(method_set).__name__}: it maps a statistic to its methods"
        )
    if not isinstance(selection, Mapping):
        raise FitError(f"selection {selection!r} is a {type(selection).__name__}: it maps a statistic to its method")
    for key, methods in method_set.items():
        if not isinstance(key, StatisticKey):
            raise FitError(f"statistic {key!r} is a {type(key).__name__}: a method set belongs to a StatisticKey")
        fitted = tuple(methods)
        for method in fitted:
            _closed_value(method, FIT_METHODS, f"the method of statistic {key}")
        if len(fitted) > 1 and key not in selection:
            raise FitError(
                f"statistic {key} is fitted by both {_closed(fitted)} and the selection names neither: the run's "
                "selection states the method a reader takes, and no default stands in for it"
            )
    for key, method in selection.items():
        if not isinstance(key, StatisticKey):
            raise FitError(f"statistic {key!r} is a {type(key).__name__}: a selection belongs to a StatisticKey")
        if key not in method_set:
            raise FitError(
                f"the selection names statistic {key}, which the run fits by no method: a selection states a method "
                "for a fit the run published"
            )
        if method not in tuple(method_set[key]):
            raise FitError(
                f"the selection names {method!r} for statistic {key}, which the run fits by "
                f"{_closed(tuple(method_set[key]))}: a selected method is one a fit exists for"
            )


def fit_statistic(
    sample: AnnualMaximaSample | PeaksOverThresholdSample,
    *,
    record_id: str,
    key: StatisticKey,
    method: str,
    family: str | None = None,
    year_rule: str = _CENSORED,
    estimator: str = _MLE,
    interval_method: str = _RECORD_YEAR_BOOTSTRAP,
    replicates: int,
    min_valid_share: float,
    plotting_convention: tuple[float, float],
    generator: np.random.Generator | None = None,
) -> FittedStatistic:
    """Fit `sample` by `method` and `family` under the configured year rule, estimator and interval method.

    `sample` is the duration statistic's own sample, and its form selects the method: an `AnnualMaximaSample` is
    fitted by `annual_maxima` and a `PeaksOverThresholdSample` by `peaks_over_threshold`. `family` defaults to the
    method's first shipped family. `replicates` is how many bootstrap replicates the interval is taken over and
    `min_valid_share` the share of them an interval needs; `generator` is the per-fit stream the caller keyed on the
    fit's identifier, required whenever a replicate is to be drawn. `plotting_convention` is the `(alpha, beta)` the
    goodness-of-fit measures rank the sample against.
    """
    _closed_value(method, FIT_METHODS, "the fit method")
    _closed_value(year_rule, AM_YEAR_RULES, "the annual-maxima year rule")
    _closed_value(estimator, ESTIMATORS, "the estimator")
    _closed_value(interval_method, INTERVAL_METHODS, "the interval method")
    if isinstance(sample, AnnualMaximaSample):
        if method != _ANNUAL_MAXIMA:
            raise FitError(
                f"method {method!r} was handed an annual-maxima sample: the sample's form is the method that fits it"
            )
    elif isinstance(sample, PeaksOverThresholdSample):
        if method != _PEAKS_OVER_THRESHOLD:
            raise FitError(
                f"method {method!r} was handed a peaks-over-threshold sample: the sample's form is the method that fits it"
            )
    else:
        raise FitError(
            f"sample {sample!r} is a {type(sample).__name__}: a fit is estimated on an annual-maxima or a "
            "peaks-over-threshold sample"
        )
    chosen = _family_for(method, family)
    minimum = _share(min_valid_share, "the minimum valid replicate share")
    if isinstance(replicates, bool) or not isinstance(replicates, int) or replicates < 0:
        raise FitError(f"replicates {replicates!r} is not a whole number of bootstrap replicates")
    if replicates and not isinstance(generator, np.random.Generator):
        raise FitError(
            "no generator was handed for a fit that draws replicates: an interval is drawn from the per-fit stream "
            "the caller keys on the fit's identifier, and this library draws from no stream of its own"
        )
    point = _fit_point(sample, method=method, family=chosen, year_rule=year_rule, estimator=estimator)
    identifier = fit_identifier(
        record_id=record_id,
        key=key,
        method=method,
        family=chosen,
        year_rule=year_rule if method == _ANNUAL_MAXIMA else None,
        estimator=estimator,
        interval_method=interval_method,
    )
    draws = _bootstrap(
        sample,
        point=point,
        method=method,
        family=chosen,
        year_rule=year_rule,
        estimator=estimator,
        interval_method=interval_method,
        replicates=replicates,
        generator=generator,
    )
    observations = _observations_for(point, sample)
    return FittedStatistic(
        key=key,
        method=method,
        fit=point,
        replicates=draws,
        observations=observations,
        measures=measures_for(point, observations, alpha=plotting_convention[0], beta=plotting_convention[1]),
        identifier=identifier,
        estimator=estimator,
        family=chosen,
        min_valid_share=minimum,
    )


def _fit_point(
    sample: AnnualMaximaSample | PeaksOverThresholdSample,
    *,
    method: str,
    family: str,
    year_rule: str,
    estimator: str,
) -> AnnualMaximaFit | PeaksOverThresholdFit:
    """The point fit of `sample`, refusing a sample no fit of `family` is stated on."""
    if isinstance(sample, AnnualMaximaSample):
        maxima = sample.maxima
        if year_rule == _CANDIDATE_MAXIMA:
            exact = [value for value in maxima if value is not None]
            p0 = (sample.years - len(exact)) / sample.years
            parameters = _estimate(family, exact, estimator, c0=sample.c0)
        elif year_rule == _MIXTURE:
            exact = [value for value in maxima if value is not None and value >= sample.c0]
            censored = sample.years - len(exact)
            if estimator == _LMOMENTS and censored:
                raise FitError(
                    f"estimator 'lmoments' was asked for a sample with {censored} censored record year(s): L-moments "
                    "take no censoring, and maximum likelihood is the only estimator that fits a censored sample"
                )
            p0 = censored / sample.years
            parameters = _estimate(family, exact, estimator, c0=sample.c0, truncated=True)
        else:
            exact = [value for value in maxima if value is not None and value >= sample.c0]
            censored = sample.years - len(exact)
            if estimator == _LMOMENTS and censored:
                raise FitError(
                    f"estimator 'lmoments' was asked for a sample with {censored} censored record year(s): L-moments "
                    "take no censoring, and maximum likelihood is the only estimator that fits a censored sample"
                )
            p0 = censored / sample.years
            parameters = _estimate(family, exact, estimator, c0=sample.c0, censored=censored)
        return AnnualMaximaFit(
            family=family,
            parameters=parameters,
            c0=sample.c0,
            p0=p0,
            year_rule=year_rule,
            years=sample.years,
        )
    if sample.count < _PARAMETER_COUNTS[family]:
        raise FitError(
            f"{sample.count} exceedance(s) of a {family} fit that states {_PARAMETER_COUNTS[family]} parameters: "
            "the sample states no fit of this family"
        )
    parameters = _estimate(family, list(sample.exceedances), estimator, c0=sample.threshold)
    return PeaksOverThresholdFit(
        family=family,
        parameters=parameters,
        threshold=sample.threshold,
        years=sample.years,
        exceedances=sample.count,
    )


def _estimate(
    family: str,
    values: Sequence[float],
    estimator: str,
    *,
    c0: float,
    censored: int = 0,
    truncated: bool = False,
) -> tuple[float, ...]:
    """The family's parameters, estimated from `values` by `estimator`, refusing a sample that states no fit.

    `censored` values are censored at `c0` and fitted by left-censored maximum likelihood; `truncated` fits the
    density conditioned on exceeding `c0`, which is the mixture rule's fit; neither applies to an L-moment estimate,
    whose sample is the exact values alone.
    """
    exact = _observations(values, label="the fitted values")
    required = _PARAMETER_COUNTS[family]
    if len(exact) < required:
        raise FitError(
            f"{len(exact)} value(s) of a {family} fit that states {required} parameters: the sample states no fit of "
            "this family"
        )
    if estimator == _LMOMENTS:
        return _lmoment_parameters(family, exact)
    if censored:
        return _censored_parameters(family, exact, c0, censored)
    if truncated:
        return _truncated_parameters(family, exact, c0)
    return _maximum_likelihood(family, exact)


def _maximum_likelihood(family: str, values: np.ndarray) -> tuple[float, ...]:
    """The family's maximum-likelihood parameters on the whole sample, an excess distribution's location fixed at zero."""
    distribution = _DISTRIBUTIONS[family]
    try:
        fitted = distribution.fit(values, floc=0.0) if family == "genpareto" else distribution.fit(values)
    except Exception as error:  # scipy raises several types across versions; any of them states no fit
        raise FitError(f"the {family} fit did not converge: {error}") from error
    return _parameters(family, fitted)


def _censored_parameters(family: str, exact: np.ndarray, c0: float, censored: int) -> tuple[float, ...]:
    """The family's left-censored maximum-likelihood parameters, with `censored` observations at `c0`."""
    distribution = _DISTRIBUTIONS[family]
    data = CensoredData(uncensored=exact, left=np.full(censored, c0, dtype=float))
    try:
        fitted = distribution.fit(data)
    except Exception as error:
        raise FitError(f"the censored {family} fit did not converge: {error}") from error
    return _parameters(family, fitted)


def _truncated_parameters(family: str, values: np.ndarray, c0: float) -> tuple[float, ...]:
    """The family's parameters on the density conditioned on exceeding `c0`, maximised over the exact values."""
    distribution = _DISTRIBUTIONS[family]
    start = np.array(_maximum_likelihood(family, values), dtype=float)

    def negative(parameters: np.ndarray) -> float:
        if parameters[-1] <= 0.0:
            return np.inf
        with np.errstate(all="ignore"):
            survival = distribution.sf(c0, *parameters)
            if not (np.isfinite(survival) and survival > 0.0):
                return np.inf
            total = float(np.sum(distribution.logpdf(values, *parameters))) - len(values) * math.log(float(survival))
        return -total if math.isfinite(total) else np.inf

    result = optimize.minimize(
        negative,
        start,
        method="Nelder-Mead",
        options={"maxiter": 2000, "xatol": 1e-9, "fatol": 1e-10},
    )
    if not result.success or not bool(np.all(np.isfinite(result.x))):
        raise FitError(f"the truncated {family} fit did not converge: {result.message}")
    return _parameters(family, result.x)


def _lmoment_parameters(family: str, values: np.ndarray) -> tuple[float, ...]:
    """The family's L-moment parameters, through lmoments3's estimator for it."""
    name = _LMOMENT_DISTRIBUTIONS[family]
    try:
        from lmoments3 import distr
    except ImportError as error:
        raise FitError(
            f"estimator 'lmoments' needs the lmoments3 package, which this environment does not provide: {error}"
        ) from error
    try:
        fitted = getattr(distr, name).lmom_fit(np.asarray(values, dtype=float))
    except Exception as error:
        raise FitError(f"the L-moment fit of {family} did not converge: {error}") from error
    location = float(fitted["loc"])
    if family == "genpareto" and location != 0.0:
        raise FitError(
            f"the L-moment fit of genpareto states a location of {location!r}: an excess distribution's location is "
            "fixed at zero, because an exceedance is already measured from the threshold"
        )
    return _parameters(family, (fitted.get("c", 0.0), location, fitted["scale"]))


def _bootstrap(
    sample: AnnualMaximaSample | PeaksOverThresholdSample,
    *,
    point: AnnualMaximaFit | PeaksOverThresholdFit,
    method: str,
    family: str,
    year_rule: str,
    estimator: str,
    interval_method: str,
    replicates: int,
    generator: np.random.Generator | None,
) -> tuple[FitReplicate, ...]:
    """The bootstrap's replicates: each a resampled or simulated sample with its own refit, or the reason it holds none."""
    if not replicates:
        return ()
    assert generator is not None  # the caller refuses a drawing fit without one
    draws: list[FitReplicate] = []
    for _ in range(replicates):
        drawn = (
            _resampled_sample(sample, generator)
            if interval_method == _RECORD_YEAR_BOOTSTRAP
            else _simulated_sample(sample, point, year_rule, generator)
        )
        try:
            fitted = _fit_point(drawn, method=method, family=family, year_rule=year_rule, estimator=estimator)
        except FitError as error:
            draws.append(FitReplicate(sample=drawn, fit=None, reason=str(error)))
        else:
            draws.append(FitReplicate(sample=drawn, fit=fitted))
    return tuple(draws)


def _resampled_sample(
    sample: AnnualMaximaSample | PeaksOverThresholdSample,
    generator: np.random.Generator,
) -> AnnualMaximaSample | PeaksOverThresholdSample:
    """A record-year bootstrap's sample: the record years drawn with replacement, whole."""
    drawn = generator.integers(0, sample.years, size=sample.years)
    if isinstance(sample, AnnualMaximaSample):
        return AnnualMaximaSample(
            years=sample.years,
            maxima=tuple(sample.maxima[int(index)] for index in drawn),
            c0=sample.c0,
        )
    return PeaksOverThresholdSample(
        years=sample.years,
        threshold=sample.threshold,
        by_year=tuple(sample.by_year[int(index)] for index in drawn),
    )


def _simulated_sample(
    sample: AnnualMaximaSample | PeaksOverThresholdSample,
    point: AnnualMaximaFit | PeaksOverThresholdFit,
    year_rule: str,
    generator: np.random.Generator,
) -> AnnualMaximaSample | PeaksOverThresholdSample:
    """A parametric bootstrap's sample: the configured estimand drawn from the point fit, its counts stored.

    Under `censored` each year is drawn from the fitted GEV with the censoring reapplied at `c0`; under `mixture`
    each year is below `c0` with probability `p0` and otherwise drawn from `F` conditioned on exceeding `c0`; under
    `candidate_maxima` each year is empty with probability `p0` and otherwise drawn from `F`, a value below `c0`
    kept exact. A peaks-over-threshold replicate draws its exceedance count from Poisson of the rate over the record
    years and its excesses from the fitted exceedance distribution; a simulated sample holds no record-year
    structure, so its excesses are stated under the first year and its rate is that count over the record years.
    """
    if isinstance(sample, AnnualMaximaSample):
        assert isinstance(point, AnnualMaximaFit)
        maxima: list[float | None] = []
        for _ in range(sample.years):
            if point.p0 >= 1.0 or (year_rule == _CANDIDATE_MAXIMA and generator.random() < point.p0):
                maxima.append(None)
                continue
            if year_rule == _CENSORED:
                drawn = float(point.distribution.rvs(*point.parameters, random_state=generator))
                maxima.append(drawn if drawn >= point.c0 else None)
                continue
            if year_rule == _MIXTURE:
                if generator.random() < point.p0:
                    maxima.append(None)
                    continue
                base = point.probability(point.c0)
                maxima.append(point.quantile(base + (1.0 - base) * float(generator.random())))
                continue
            maxima.append(float(point.distribution.rvs(*point.parameters, random_state=generator)))
        return AnnualMaximaSample(years=sample.years, maxima=tuple(maxima), c0=sample.c0)
    assert isinstance(point, PeaksOverThresholdFit)
    count = int(generator.poisson(point.rate * sample.years))
    excesses = tuple(
        float(value) for value in point.distribution.rvs(*point.parameters, size=count, random_state=generator)
    )
    empty = tuple(() for _ in range(sample.years - 1))
    by_year = (excesses, *empty) if count else tuple(() for _ in range(sample.years))
    return PeaksOverThresholdSample(years=sample.years, threshold=sample.threshold, by_year=by_year)


def _observations_for(
    fit: AnnualMaximaFit | PeaksOverThresholdFit,
    sample: AnnualMaximaSample | PeaksOverThresholdSample,
) -> tuple[float, ...]:
    """The values the point fit was estimated on: the exact years' maxima under the year rule, and a POT sample's exceedances."""
    if isinstance(sample, AnnualMaximaSample):
        assert isinstance(fit, AnnualMaximaFit)
        if fit.year_rule == _CANDIDATE_MAXIMA:
            return sample.observed()
        return tuple(value for value in sample.observed() if value >= sample.c0)
    return sample.exceedances


def _family_for(method: str, family: str | None) -> str:
    """The family a fit states: `family` when named, otherwise the method's first shipped family."""
    shipped = FAMILIES[method]
    if family is None:
        return shipped[0]
    return _closed_value(family, shipped, f"the family of the {method} method")


def _parameters(family: str, parameters: Sequence[float]) -> tuple[float, ...]:
    """`parameters` as a tuple of the family's parameter count, each finite, with a positive scale."""
    values = tuple(float(value) for value in parameters)
    if len(values) != _PARAMETER_COUNTS[family]:
        raise FitError(
            f"{len(values)} parameter(s) for a {family} fit that states {_PARAMETER_COUNTS[family]}: a fit states the "
            "distribution's parameters in its own order"
        )
    for value in values[:-1]:
        if not math.isfinite(value):
            raise FitError(f"parameter {value!r} of the {family} fit is not finite")
    scale = values[-1]
    if not math.isfinite(scale) or scale <= 0:
        raise FitError(f"scale {scale!r} of the {family} fit is not a positive finite number")
    return values


def _observations(values: Sequence[float], *, label: str = "the observations") -> np.ndarray:
    """`values` as a float array, refusing an empty sequence and any nonfinite entry."""
    array = np.asarray(tuple(values), dtype=float)
    if array.size == 0:
        raise FitError(f"{label} hold no value: a fit is estimated on a non-empty sample")
    if not bool(np.all(np.isfinite(array))):
        raise FitError(f"{label} hold a nonfinite value: a fit is estimated on finite observations")
    return array


def _one_over(denominator: float) -> float:
    """`1 / denominator`, the period of a level at the fit's upper end being an infinite one."""
    if denominator <= 0.0:
        return math.inf
    return 1.0 / denominator


def _number(value: object, label: str) -> float:
    """`value` as a finite float, refusing a boolean, a non-number and an infinity."""
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise FitError(f"{label} {value!r} is a {type(value).__name__}, not a number")
    number = float(value)
    if not math.isfinite(number):
        raise FitError(f"{label} {value!r} is not a finite number")
    return number


def _share(value: object, label: str) -> float:
    """`value` as a number inside the unit interval."""
    share = _number(value, label)
    if not 0.0 <= share <= 1.0:
        raise FitError(f"{label} {share!r} is outside the unit interval")
    return share


def _period(value: object) -> float:
    """`value` as a positive finite return period in years."""
    years = _number(value, "the return period")
    if years <= 0:
        raise FitError(f"return period {years:g} is not positive: a period is a positive number of years")
    return years


def _count_years(value: object) -> int:
    """`value` as a positive whole record-year count."""
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise FitError(f"record years {value!r} is not a positive whole number")
    return value


def _text(value: object, label: str) -> str:
    """`value` as non-empty text."""
    if not isinstance(value, str) or not value:
        raise FitError(f"{label} {value!r} is not non-empty text")
    return value


def _closed_value(value: object, names: Sequence[str], label: str) -> str:
    """`value` as one of `names`, refusing anything outside the closed set by name."""
    if value not in names:
        raise FitError(f"{label} {value!r} is not one of {_closed(names)}")
    return str(value)


def _closed(names: Sequence[str]) -> str:
    """The closed set a refusal names, as one comma-separated list."""
    return ", ".join(repr(name) for name in names)
