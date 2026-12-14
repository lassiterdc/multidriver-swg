"""Check the `[event_frequency_assessment]` table: its membership declaration and its refusals.

The table is where the return-period set is declared. Which statistic carries a return period is a
property the run declares, so the table holds one flag per modelled statistic and no list of statistic
names exists in code. The declaration has two halves — `members` and `methods` — and each check below
is a way of writing one half without the other, plus the peaks-over-threshold duration that names a fit
with no level to sample above.

Each refusal names the statistic or the fit it refuses, because an operator repairing a long
configuration needs the entry, not the line number.
"""

from __future__ import annotations

import pytest

from multidriver_swg.run_configuration.main_configuration import (
    MainConfigurationError,
    _event_frequency_assessment_value,
)

_VALID = {
    "members": {"rain": True, "surge": False},
    "methods": {"rain": {"24h": ["annual_maxima", "peaks_over_threshold"]}},
    "pot_thresholds": {"rain": {"24h": 5.0}},
    "plotting_convention": [0.44, 0.44],
    "min_valid_replicate_share": 0.75,
}


def test_a_fitted_statistic_without_a_membership_entry_is_refused_naming_it() -> None:
    """Property: a `methods` statistic with no `members` entry is refused, and the refusal names the statistic.

    Class: the membership half of the declaration omitted for a statistic the run fits.
    Why it is required: whether a statistic carries a return period would then be undecided for exactly
    the statistics the run fits, which is the state the declaration exists to make unrepresentable.
    What kills it: reading `methods` without comparing its statistics against `members`.
    Second correct implementation: a membership set built from `methods` and checked for its own flags.
    """
    table = {
        "members": {"surge": True},
        "methods": {"rain": {"24h": ["annual_maxima"]}, "surge": {"1h": ["annual_maxima"]}},
        "plotting_convention": [0.44, 0.44],
        "min_valid_replicate_share": 0.75,
    }
    with pytest.raises(MainConfigurationError) as raised:
        _event_frequency_assessment_value(table)
    assert "rain" in str(raised.value)


def test_a_member_with_no_method_is_refused_naming_it() -> None:
    """Property: a statistic flagged a member with no `methods` entry is refused, naming the statistic.

    Class: the other half of the declaration omitted — declared a member, then fitted at no duration.
    Why it is required: a run would publish a return-period set whose members have no fit, and every
    reader of the set would look up a result nothing produced.
    What kills it: accepting a flag without a method, or dropping flagged-false entries before the check.
    Second correct implementation: a required `methods` entry per member, refused by the key's absence.
    """
    table = {
        "members": {"rain": True, "surge": True},
        "methods": {"rain": {"24h": ["annual_maxima"]}},
        "plotting_convention": [0.44, 0.44],
        "min_valid_replicate_share": 0.75,
    }
    with pytest.raises(MainConfigurationError) as raised:
        _event_frequency_assessment_value(table)
    assert "surge" in str(raised.value)


def test_a_valid_table_reads_with_its_declaration_and_the_design_defaults() -> None:
    """Property: a complete table loads into the configuration, and the fields it omits take the ruled defaults.

    Class: a valid table refused, or a stated value replaced by a default.
    Why it is required: the fit rule reads these values instead of a document, so a member flagged false
    with no method must be admitted and a stated convention must survive the read.
    What kills it: requiring a method of every statistic, or defaulting a field the file states.
    Second correct implementation: a loader that reads the same keys through the constructor's defaults.
    """
    loaded = _event_frequency_assessment_value(_VALID)
    assert dict(loaded.members) == {"rain": True, "surge": False}
    assert dict(loaded.methods["rain"]) == {"24h": ("annual_maxima", "peaks_over_threshold")}
    assert dict(loaded.pot_thresholds["rain"]) == {"24h": 5.0}
    assert loaded.plotting_convention == (0.44, 0.44)
    assert loaded.min_valid_replicate_share == 0.75
    assert (loaded.am_year_rule, loaded.estimator, loaded.interval_method) == (
        "censored",
        "mle",
        "record_year_bootstrap",
    )
    assert loaded.bootstrap_replicates > 0
    assert loaded.families is None
    assert loaded.to_document()["plotting_convention"] == [0.44, 0.44]


def test_a_peaks_over_threshold_duration_without_a_threshold_is_refused_naming_the_fit() -> None:
    """Property: a duration fitted by peaks over threshold with no level is refused, naming the fit.

    Class: that fit declared with the level it samples above left out.
    Why it is required: the sample is the candidates above the threshold, so the fit would sample above a
    level nobody stated and the run would report a return level for a sample it never defined.
    What kills it: reading `pot_thresholds` only where it is present and letting a POT duration default.
    Second correct implementation: a threshold required per statistic, refused when the statistic's is absent.
    """
    table = {
        "members": {"rain": True},
        "methods": {"rain": {"24h": ["peaks_over_threshold"]}},
        "plotting_convention": [0.44, 0.44],
        "min_valid_replicate_share": 0.75,
    }
    with pytest.raises(MainConfigurationError) as raised:
        _event_frequency_assessment_value(table)
    assert "rain.24h" in str(raised.value)
