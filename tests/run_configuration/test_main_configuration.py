"""Check the multivariate return-period keys of the `[event_frequency_assessment]` table.

The keys are the joint query's draw counts, its subset size, the bootstrap and the budget, plus five registry
selectors. The loader writes each default into the value so the run-start record carries the choice the run
made, refuses a numeric key by name outside its range, and checks a registry key as non-empty text only,
because `run_configuration` imports no compute system.
"""

from __future__ import annotations

import pytest

from multidriver_swg.run_configuration.main_configuration import (
    MainConfigurationError,
    _event_frequency_assessment_value,
)

_TABLE: dict[str, object] = {
    "members": {"rain": True},
    "methods": {"rain": {"24h": ["annual_maxima"]}},
    "plotting_convention": [0.44, 0.44],
    "min_valid_replicate_share": 0.75,
}

_DEFAULTS: dict[str, object] = {
    "multivariate_max_subset_size": 3,
    "joint_query_points": 1_000_000,
    "joint_query_replicates": 8,
    "joint_query_replicate_points": 10_000,
    "multivariate_bootstrap_replicates": 199,
    "multivariate_draw_budget": 100_000_000_000,
    "multivariate_marginal_source": "accepted-marginal",
    "multivariate_interval_method": "record_year_bootstrap",
    "multivariate_subset_rule": "size-range",
    "multivariate_unresolved_policy": "report",
    "multivariate_rate_record": "observed",
}

_LOWER_BOUNDS: dict[str, int] = {
    "multivariate_max_subset_size": 2,
    "joint_query_points": 1,
    "joint_query_replicates": 8,
    "joint_query_replicate_points": 1,
    "multivariate_bootstrap_replicates": 1,
    "multivariate_draw_budget": 1,
}

_REGISTRY_KEYS = tuple(key for key, default in _DEFAULTS.items() if isinstance(default, str))


def test_an_omitted_multivariate_key_takes_its_default_in_the_value_and_the_run_start_document() -> None:
    """Property: a table stating none of the multivariate keys carries every default, in the value and the document.

    Class: a table with only the required keys.
    Why it is required: the run-start record is what a later reader trusts for the choice the run made, so an
    absent key must be written as its default and never left for the reader to re-default.
    What kills it: a default missing from the loader, a field missing from `to_document`, or a default that
    differs from the one the design's config-keys table states.
    Second correct implementation: the defaults held in a mapping the loader and the document both read.
    """
    table = _event_frequency_assessment_value(_TABLE)
    document = table.to_document()

    for key, default in _DEFAULTS.items():
        assert getattr(table, key) == default, key
        assert document[key] == default, key


def test_stated_multivariate_keys_are_read_as_stated_and_recorded() -> None:
    """Property: each stated value replaces its default and reaches the run-start document unchanged.

    Class: a table stating every multivariate key with a value other than its default.
    Why it is required: a key read under another key's name, or dropped on the way to the document, runs
    the joint query with a setting nobody chose and records one the run did not use.
    What kills it: crossing two keys on the read, ignoring a stated value, or omitting a key from `to_document`.
    Second correct implementation: the keys carried through a sub-record and read by name.
    """
    stated: dict[str, object] = {
        "multivariate_max_subset_size": 4,
        "joint_query_points": 500,
        "joint_query_replicates": 16,
        "joint_query_replicate_points": 77,
        "multivariate_bootstrap_replicates": 31,
        "multivariate_draw_budget": 123456,
        "multivariate_marginal_source": "marginal-a",
        "multivariate_interval_method": "interval-b",
        "multivariate_subset_rule": "rule-c",
        "multivariate_unresolved_policy": "policy-d",
        "multivariate_rate_record": "record-e",
    }
    table = _event_frequency_assessment_value({**_TABLE, **stated})
    document = table.to_document()

    for key, value in stated.items():
        assert getattr(table, key) == value, key
        assert document[key] == value, key


@pytest.mark.parametrize("key", sorted(_LOWER_BOUNDS))
def test_a_numeric_key_is_accepted_at_its_lower_bound_and_refused_one_below_by_name(key: str) -> None:
    """Property: the lower bound is inclusive, and the value one below it is refused naming the key.

    Class: each numeric key at its bound and one below it.
    Why it is required: `joint_query_replicates` below 8 is refused by the query library after a long run
    has started, so the loader must refuse it first, and an exclusive bound elsewhere would reject a valid run.
    What kills it: an exclusive bound, a bound restated wrongly, or a refusal that does not name the key.
    Second correct implementation: a per-key schema table checked on read; the same refusals result.
    """
    bound = _LOWER_BOUNDS[key]

    assert getattr(_event_frequency_assessment_value({**_TABLE, key: bound}), key) == bound
    with pytest.raises(MainConfigurationError) as raised:
        _event_frequency_assessment_value({**_TABLE, key: bound - 1})

    assert f"event_frequency_assessment.{key}" in str(raised.value)


@pytest.mark.parametrize("key", sorted(_LOWER_BOUNDS))
@pytest.mark.parametrize("value", [True, False, 5.0, "5", None])
def test_a_numeric_key_refuses_a_boolean_a_float_text_and_null_by_name(key: str, value: object) -> None:
    """Property: only an integer is a count; a boolean, a float, text or null is refused naming the key.

    Class: each numeric key with a value of another kind, including `true`, which is the integer `1` in Python.
    Why it is required: `true` would otherwise pass as a draw count of one and `5.0` as a subset size.
    What kills it: an `isinstance(value, int)` test without the boolean exclusion, or a coercion of a float.
    Second correct implementation: a typed schema read that rejects every non-integer kind.
    """
    with pytest.raises(MainConfigurationError) as raised:
        _event_frequency_assessment_value({**_TABLE, key: value})

    assert f"event_frequency_assessment.{key}" in str(raised.value)


@pytest.mark.parametrize("key", _REGISTRY_KEYS)
@pytest.mark.parametrize("value", ["", "   ", 3, True, None, ["accepted-marginal"]])
def test_a_registry_key_refuses_empty_or_non_text_by_name(key: str, value: object) -> None:
    """Property: a registry key is non-empty text, and anything else is refused naming the key.

    Class: each of the five registry keys with empty, blank, numeric, boolean, null and list values.
    Why it is required: an empty selector reaches `pre_run.py`'s registry check as a name nothing registers.
    What kills it: a text test that admits the empty string or a non-string.
    Second correct implementation: the keys checked against a one-entry registry at load; the same refusals result.
    """
    with pytest.raises(MainConfigurationError) as raised:
        _event_frequency_assessment_value({**_TABLE, key: value})

    assert f"event_frequency_assessment.{key}" in str(raised.value)


def test_an_unregistered_registry_value_is_accepted_by_the_loader() -> None:
    """Property: the loader does not judge a registry value's membership; `pre_run.py` does.

    Class: a non-empty text no registry holds.
    Why it is required: `run_configuration` imports no compute system, so a loader-side membership test would
    need that import or a restated list that goes stale.
    What kills it: a hard-coded list of registered values in the loader.
    Second correct implementation: none, the loader is text-only by the design's rule.
    """
    table = _event_frequency_assessment_value({**_TABLE, "multivariate_subset_rule": "not-registered"})

    assert table.multivariate_subset_rule == "not-registered"
