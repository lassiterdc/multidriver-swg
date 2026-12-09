"""The reader of the supplied lag-support file: the observed lag samples and the fitted lag distributions the two drawing lag methods read.

The file is a run input that another system writes. This system measures and fits nothing for it and only draws from
it. It holds two sections, `samples` and `fits`, each a list of entries keyed by the lag key (a name, or a list of
names), so a sample and a fit are separately addressable and a run reads only the entries it reaches:

- a sample entry holds the lag key, the `sample_identity`, the observed lags in hours (`values`) and its declarations;
- a fit entry holds the lag key, the `fit_identifier`, the identity of the sample it was fitted from
  (`fit_sample_identity`), the name of a continuous `scipy.stats` distribution, its parameters and its declarations.

Each entry's `declarations` are the four statements a support carries: the `peak_definition` its lags were measured
under, the `sign_convention` of the lag, the `ntr_basis` of the series it was measured from, and its `units`. A support
publishes no lag bound: the admissible support of a fit is its distribution's own, and the observed support is the
extent of the sample.

`read_lag_supports` interprets only the sections it is asked for. A section a run does not reach is never parsed, so a
malformed entry in it is not an error of that run. An entry is read as the file gives it; no lag is converted.

Not established: that an entry's declarations match what a run selects (the timing contributions of the preflight
compare them), or that a fit is a good description of its sample.
"""

from __future__ import annotations

import json
import math
import numbers
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from types import MappingProxyType

import numpy
import scipy.stats

__all__ = [
    "HOURS",
    "FitEntry",
    "LagDeclarations",
    "LagKey",
    "LagSupportError",
    "LagSupports",
    "SampleEntry",
    "parse_lag_supports",
    "read_lag_supports",
]

HOURS = "hours"

LagKey = str | tuple[str, ...]

_DECLARATION_FIELDS = ("peak_definition", "sign_convention", "ntr_basis", "units")


class LagSupportError(ValueError):
    """A lag-support file or entry that cannot be read; `field` names what was refused."""

    def __init__(self, field: str, message: str) -> None:
        super().__init__(f"decision 'lag_supply', field {field!r}: {message}")
        self.field = field


@dataclass(frozen=True)
class LagDeclarations:
    """What an entry declares about its lags; None for a declaration the entry does not make."""

    peak_definition: str | None = None
    sign_convention: str | None = None
    ntr_basis: str | None = None
    units: str | None = None

    def __post_init__(self) -> None:
        """Refuse a declaration that is neither None nor non-empty text."""
        for name in _DECLARATION_FIELDS:
            value = getattr(self, name)
            if value is not None and (not isinstance(value, str) or not value.strip()):
                raise LagSupportError(name, f"declaration {value!r} is non-empty text, or absent")


@dataclass(frozen=True)
class SampleEntry:
    """The observed lag sample of one lag key: its identity, its lags in hours and its declarations."""

    key: LagKey
    sample_identity: str
    values: tuple[float, ...]
    declarations: LagDeclarations = field(default_factory=LagDeclarations)

    def __post_init__(self) -> None:
        """Refuse a blank identity and an empty sample or a non-finite lag."""
        _identity(self.sample_identity, "sample_identity")
        values = tuple(_finite(value, "values") for value in self.values)
        if not values:
            raise LagSupportError("values", f"the sample of key {self.key!r} holds at least one lag")
        object.__setattr__(self, "values", values)

    @property
    def observed_support(self) -> tuple[float, float]:
        """The least and the greatest observed lag."""
        return min(self.values), max(self.values)


@dataclass(frozen=True)
class FitEntry:
    """The fitted lag distribution of one lag key: a `scipy.stats` continuous family and its parameters, with the identity of the fit and of its sample."""

    key: LagKey
    fit_identifier: str
    fit_sample_identity: str
    distribution: str
    parameters: tuple[float, ...]
    declarations: LagDeclarations = field(default_factory=LagDeclarations)

    def __post_init__(self) -> None:
        """Refuse blank identities, a family that is not a continuous `scipy.stats` distribution, and parameters the family does not accept."""
        _identity(self.fit_identifier, "fit_identifier")
        _identity(self.fit_sample_identity, "fit_sample_identity")
        family = getattr(scipy.stats, str(self.distribution), None)
        if not isinstance(family, scipy.stats.rv_continuous):
            raise LagSupportError(
                "distribution", f"{self.distribution!r} is not a continuous distribution of scipy.stats"
            )
        parameters = tuple(_finite(value, "parameters") for value in self.parameters)
        object.__setattr__(self, "parameters", parameters)
        try:
            low, high = family.support(*parameters)
        except (TypeError, ValueError) as error:
            raise LagSupportError(
                "parameters", f"{list(parameters)} are not the parameters of {self.distribution!r}: {error}"
            ) from None
        if math.isnan(low) or math.isnan(high):
            raise LagSupportError("parameters", f"{list(parameters)} are not valid parameters of {self.distribution!r}")

    @property
    def _family(self) -> scipy.stats.rv_continuous:
        return getattr(scipy.stats, self.distribution)

    def admissible_support(self) -> tuple[float, float]:
        """The interval the distribution has mass on: the bound a drawn value must lie within."""
        low, high = self._family.support(*self.parameters)
        return float(low), float(high)

    def mass_between(self, low: float, high: float) -> float:
        """The probability the distribution gives to [`low`, `high`]."""
        family = self._family
        return float(family.cdf(high, *self.parameters) - family.cdf(low, *self.parameters))

    def draw(self, generator: numpy.random.Generator, truncation: tuple[float, float] | None = None) -> float:
        """Draw one lag by inverting the distribution function at one uniform variate of `generator`.

        With `truncation` the variate is taken over the probability between the two bounds, so the drawn lag lies
        inside them and the draw needs no rejection loop. The bounds are first clipped to the admissible support.
        """
        family = self._family
        floor, ceiling = self.admissible_support()
        low_cdf, high_cdf = 0.0, 1.0
        if truncation is not None:
            low = max(truncation[0], floor)
            high = min(truncation[1], ceiling)
            low_cdf = float(family.cdf(low, *self.parameters))
            high_cdf = float(family.cdf(high, *self.parameters))
            if not high_cdf > low_cdf:
                raise LagSupportError(
                    "distribution",
                    f"fit {self.fit_identifier!r} gives no probability to the observed support {list(truncation)}",
                )
        quantile = low_cdf + (high_cdf - low_cdf) * float(generator.random())
        tiny = float(numpy.finfo(float).tiny)
        quantile = min(max(quantile, tiny), 1.0 - float(numpy.finfo(float).eps))
        return float(family.ppf(quantile, *self.parameters))


@dataclass(frozen=True)
class LagSupports:
    """The entries of a lag-support file that a run reached, addressable by lag key.

    `samples_read` and `fits_read` say which sections were interpreted; a section that was not read holds no entry,
    and asking it for one is a different statement from asking a read section for a key it lacks.
    """

    samples: Mapping[LagKey, SampleEntry] = field(default_factory=dict)
    fits: Mapping[LagKey, FitEntry] = field(default_factory=dict)
    samples_read: bool = False
    fits_read: bool = False

    def __post_init__(self) -> None:
        """Freeze both tables."""
        object.__setattr__(self, "samples", MappingProxyType(dict(self.samples)))
        object.__setattr__(self, "fits", MappingProxyType(dict(self.fits)))

    def sample(self, key: LagKey) -> SampleEntry | None:
        """The sample entry of `key`, or None when the section holds none."""
        return self.samples.get(key)

    def fit(self, key: LagKey) -> FitEntry | None:
        """The fit entry of `key`, or None when the section holds none."""
        return self.fits.get(key)


def read_lag_supports(path: str | Path, *, sample: bool, fit: bool) -> LagSupports:
    """Read the lag-support file at `path`, interpreting the sample section when `sample` and the fit section when `fit`."""
    where = str(path)
    try:
        document = json.loads(Path(path).read_text(encoding="utf-8"))
    except OSError as error:
        raise LagSupportError("lag_supports", f"the lag-support file {where!r} cannot be read: {error}") from None
    except UnicodeDecodeError as error:
        raise LagSupportError("lag_supports", f"the lag-support file {where!r} is not UTF-8 text: {error}") from None
    except json.JSONDecodeError as error:
        raise LagSupportError("lag_supports", f"the lag-support file {where!r} is not JSON: {error}") from None
    return parse_lag_supports(document, sample=sample, fit=fit, where=where)


def parse_lag_supports(document: object, *, sample: bool, fit: bool, where: str = "lag supports") -> LagSupports:
    """Return the reached entries of `document`, the decoded file; a section not asked for is not interpreted."""
    if not isinstance(document, Mapping):
        raise LagSupportError(
            "lag_supports", f"{where} is {document!r}: it is a table of the sections 'samples' and 'fits'"
        )
    samples = _section(document, "samples", where) if sample else []
    fits = _section(document, "fits", where) if fit else []
    return LagSupports(
        samples=_by_key((_sample_entry(raw, where) for raw in samples), "samples"),
        fits=_by_key((_fit_entry(raw, where) for raw in fits), "fits"),
        samples_read=sample,
        fits_read=fit,
    )


def _section(document: Mapping[str, object], name: str, where: str) -> Sequence[object]:
    entries = document.get(name, [])
    if isinstance(entries, str) or not isinstance(entries, list | tuple):
        raise LagSupportError(name, f"{where} section {name!r} is {entries!r}: it is a list of entries")
    return entries


def _by_key(entries, section: str) -> dict:
    table: dict = {}
    for entry in entries:
        if entry.key in table:
            raise LagSupportError("key", f"section {section!r} holds key {entry.key!r} twice")
        table[entry.key] = entry
    return table


def _entry_table(raw: object, required: tuple[str, ...], where: str) -> Mapping[str, object]:
    if not isinstance(raw, Mapping):
        raise LagSupportError("lag_supports", f"{where} holds the entry {raw!r}: an entry is a table")
    for name in required:
        if name not in raw:
            raise LagSupportError(name, f"{where} holds an entry without {name!r}")
    return raw


def _key(value: object) -> LagKey:
    if isinstance(value, str) and value.strip():
        return value
    if isinstance(value, list | tuple) and value and all(isinstance(part, str) and part.strip() for part in value):
        return tuple(value)
    raise LagSupportError("key", f"lag key {value!r} is non-empty text or a list of such text")


def _declarations(raw: Mapping[str, object]) -> LagDeclarations:
    declared = raw.get("declarations", {})
    if not isinstance(declared, Mapping):
        raise LagSupportError("declarations", f"declarations {declared!r} are a table")
    extra = set(declared) - set(_DECLARATION_FIELDS)
    if extra:
        raise LagSupportError("declarations", f"declarations {sorted(extra)} are not among {list(_DECLARATION_FIELDS)}")
    return LagDeclarations(**{name: declared.get(name) for name in _DECLARATION_FIELDS})


def _sample_entry(raw: object, where: str) -> SampleEntry:
    table = _entry_table(raw, ("key", "sample_identity", "values"), where)
    values = table["values"]
    if isinstance(values, str) or not isinstance(values, list | tuple):
        raise LagSupportError("values", f"values {values!r} are a list of lags in hours")
    return SampleEntry(_key(table["key"]), table["sample_identity"], tuple(values), _declarations(table))


def _fit_entry(raw: object, where: str) -> FitEntry:
    table = _entry_table(raw, ("key", "fit_identifier", "fit_sample_identity", "distribution", "parameters"), where)
    parameters = table["parameters"]
    if isinstance(parameters, str) or not isinstance(parameters, list | tuple):
        raise LagSupportError("parameters", f"parameters {parameters!r} are a list of numbers")
    return FitEntry(
        _key(table["key"]),
        table["fit_identifier"],
        table["fit_sample_identity"],
        table["distribution"],
        tuple(parameters),
        _declarations(table),
    )


def _identity(value: object, field_name: str) -> None:
    if not isinstance(value, str) or not value.strip():
        raise LagSupportError(field_name, f"{value!r} is not a non-empty identity")


def _finite(value: object, field_name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, numbers.Real) or not math.isfinite(value):
        raise LagSupportError(field_name, f"{value!r} is not a finite number")
    return float(value)
