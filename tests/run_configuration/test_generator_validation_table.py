"""Check the `[generator_validation]` table: optional, route names checked by name, settings left to the resolver.

The table is the seventh compute-system table. It is optional like `[timeseries_synthesis]`, and each key is
either a route name or a table of `route` and optional `settings`. `tau_statistic` is required when the table is
present, since that decision has no default. The loader checks key names and route names against
generator-validation's own registries by name only; the selected route's settings validator runs when
`resolve_routes` resolves the table, so an entry whose settings a route refuses must still load and then be
refused by the resolver.
"""

from __future__ import annotations

import contextlib
import json
from typing import TYPE_CHECKING

import pytest

from multidriver_swg.generator_validation.routes import (
    DEFAULT_ROUTES,
    RouteSelectionError,
    resolve_routes,
)
from multidriver_swg.run_configuration.main_configuration import (
    ComputeSystemTables,
    GeneratorValidationConfiguration,
    GeneratorValidationDecisionConfiguration,
    MainConfiguration,
    MainConfigurationError,
    _generator_validation_value,
)
from tests.test_main_configuration import _document, _toml

if TYPE_CHECKING:
    from pathlib import Path


def load(tmp_path: Path, extra: str) -> MainConfiguration:
    """Load a conforming document followed by `extra`."""
    path = tmp_path / "run_configuration.toml"
    path.write_text(_toml(_document()) + extra, encoding="utf-8")
    return MainConfiguration.load(path)


def refused(tmp_path: Path, extra: str) -> str:
    """Load a conforming document followed by `extra`, assert a refusal, return its message."""
    with pytest.raises(MainConfigurationError) as caught:
        load(tmp_path, extra)
    return str(caught.value)


def test_a_file_without_the_table_loads_and_records_none(tmp_path: Path) -> None:
    """An absent table is a run that exercises no generator-validation decision, and the record writes no key.

    Killed by: requiring the table of every run, or writing it as an empty or null entry.
    """
    configuration = load(tmp_path, "")

    assert configuration.generator_validation is None
    document = configuration.compute_system_tables().to_document()
    assert "generator_validation" not in document
    assert ComputeSystemTables.from_document(document, "the record").generator_validation is None


def test_a_table_omitting_tau_statistic_is_refused_by_the_loader_and_the_resolver(tmp_path: Path) -> None:
    """After the activation boundary an empty table and one omitting `tau_statistic` are each refused naming the decision.

    Killed by: leaving `tau_statistic` optional after the boundary, or refusing without naming the decision and its three
    registered routes.
    """
    for extra in ("\n[generator_validation]\n", '\n[generator_validation]\ntwo_sample_battery = "legacy_seven"\n'):
        message = refused(tmp_path, extra)
        assert "generator-validation.tau-statistic" in message
        for name in ("kendall_tau_b", "kendall_tau_a_manuscript", "spearman_rho"):
            assert name in message
    for configuration in (
        GeneratorValidationConfiguration(),
        GeneratorValidationConfiguration(
            (GeneratorValidationDecisionConfiguration("two_sample_battery", "legacy_seven"),)
        ),
    ):
        with pytest.raises(RouteSelectionError) as caught:
            resolve_routes(configuration)
        message = str(caught.value)
        assert "generator-validation.tau-statistic" in message
        for name in ("kendall_tau_b", "kendall_tau_a_manuscript", "spearman_rho"):
            assert name in message


def test_an_explicit_tau_selection_loads_and_resolves_the_omitted_report_and_battery_to_their_defaults(
    tmp_path: Path,
) -> None:
    """The success control: a table naming `kendall_tau_b` loads and resolves to `DEFAULT_ROUTES`.

    Killed by: making the report or battery key required too, or resolving an omitted key to another route.
    """
    configuration = load(tmp_path, '\n[generator_validation]\ntau_statistic = "kendall_tau_b"\n')

    assert configuration.generator_validation == GeneratorValidationConfiguration(
        (GeneratorValidationDecisionConfiguration("tau_statistic", "kendall_tau_b"),)
    )
    resolved = resolve_routes(configuration.generator_validation)
    assert (resolved.tau_statistic.name, resolved.tau_report.name, resolved.two_sample_battery.name) == (
        "kendall_tau_b",
        "monte_carlo_p_value",
        "legacy_seven",
    )
    assert resolved == DEFAULT_ROUTES


def test_each_registered_non_default_route_loads_and_resolves(tmp_path: Path) -> None:
    """Each non-default route the activation registers loads through the loader and resolves through `resolve_routes`.

    Killed by: a loader that keeps refusing a registered route, or a resolver that selects another route.
    """
    for key, route in (
        ("tau_statistic", "kendall_tau_a_manuscript"),
        ("tau_statistic", "spearman_rho"),
        ("tau_report", "percentile_only"),
        ("two_sample_battery", "manuscript_six"),
    ):
        lines = ["[generator_validation]", 'tau_statistic = "kendall_tau_b"', f'{key} = "{route}"']
        if key == "tau_statistic":
            lines = ["[generator_validation]", f'{key} = "{route}"']
        configuration = load(tmp_path, "\n" + "\n".join(lines) + "\n")
        with pytest.warns(UserWarning) if route == "kendall_tau_a_manuscript" else contextlib.nullcontext():
            resolved = resolve_routes(configuration.generator_validation)
        selected = {
            "tau_statistic": resolved.tau_statistic,
            "tau_report": resolved.tau_report,
            "two_sample_battery": resolved.two_sample_battery,
        }[key]
        assert selected.name == route


def test_the_table_loads_into_compute_system_tables_and_round_trips_through_the_record(tmp_path: Path) -> None:
    """Every selected route is carried by `compute_system_tables()`, and the record document reads back to the value.

    Killed by: a table the record drops, reorders or writes in a form the reader cannot read back.
    """
    configuration = load(
        tmp_path,
        '\n[generator_validation]\ntau_statistic = "kendall_tau_b"\ntau_report = "monte_carlo_p_value"\n'
        'two_sample_battery = "legacy_seven"\n',
    )

    assert configuration.generator_validation == GeneratorValidationConfiguration(
        (
            GeneratorValidationDecisionConfiguration("tau_statistic", "kendall_tau_b"),
            GeneratorValidationDecisionConfiguration("tau_report", "monte_carlo_p_value"),
            GeneratorValidationDecisionConfiguration("two_sample_battery", "legacy_seven"),
        )
    )
    tables = configuration.compute_system_tables()
    document = json.loads(json.dumps(tables.to_document()))
    assert document["generator_validation"] == {
        "tau_statistic": "kendall_tau_b",
        "tau_report": "monte_carlo_p_value",
        "two_sample_battery": "legacy_seven",
    }
    assert ComputeSystemTables.from_document(document, "the record") == tables


def test_a_route_name_the_decision_does_not_register_is_refused_naming_the_field(tmp_path: Path) -> None:
    """A route name the registry does not hold is refused before the table loads, naming the field and the value.

    Killed by: checking only that the value is text, or refusing without naming the field.
    """
    message = refused(tmp_path, '\n[generator_validation]\ntau_statistic = "not_a_route"\n')
    assert "generator_validation.tau_statistic" in message
    assert "not_a_route" in message
    assert "kendall_tau_b" in message


@pytest.mark.parametrize(
    ("key", "decision", "registered"),
    [
        ("reuse_qualification", "generator-validation.reuse-qualification", ("descriptive",)),
        ("series_acceptance", "generator-validation.series-acceptance", ("no_bound", "configured_bounds")),
    ],
)
def test_a_decision_key_loads_its_registered_route_or_is_refused_as_unregistered(
    tmp_path: Path, key: str, decision: str, registered: tuple[str, ...]
) -> None:
    """A built decision key loads and resolves its listed route and refuses another naming decision and routes.

    Killed by: refusing a route its registry now lists, accepting any route name, or refusing without naming the
    decision and its registered values.
    """
    table = f'\n[generator_validation]\ntau_statistic = "kendall_tau_b"\n{key} = "{registered[0]}"\n'
    configuration = load(tmp_path, table)
    resolved = resolve_routes(configuration.generator_validation)
    selected = getattr(resolved, key)
    assert selected.name == registered[0]
    assert selected.decision == decision
    message = refused(tmp_path, f'\n[generator_validation]\ntau_statistic = "kendall_tau_b"\n{key} = "not_a_route"\n')
    assert key in message
    assert decision in message
    assert "not_a_route" in message
    for name in registered:
        assert name in message


def test_an_unnamed_key_and_a_malformed_entry_are_each_refused(tmp_path: Path) -> None:
    """A foreign key, a non-route value, a table missing its route and a table with a foreign key are each refused.

    Killed by: admitting a key no decision reads, or accepting a table entry whose shape names no route.
    """
    unnamed = refused(tmp_path, '\n[generator_validation]\nnot_a_decision = "x"\n')
    assert "generator_validation" in unnamed
    assert "not_a_decision" in unnamed
    assert "generator_validation.tau_statistic" in refused(tmp_path, "\n[generator_validation]\ntau_statistic = 1\n")
    assert "generator_validation.tau_statistic.route" in refused(
        tmp_path, "\n[generator_validation.tau_statistic]\nsettings = {}\n"
    )
    assert "generator_validation.tau_statistic" in refused(
        tmp_path, '\n[generator_validation.tau_statistic]\nroute = "kendall_tau_b"\nforeign = 1\n'
    )


def test_settings_pass_the_loader_unchecked_and_are_refused_by_the_resolver(tmp_path: Path) -> None:
    """The loader accepts a setting table under a registered no-settings route; `resolve_routes` refuses it.

    Killed by: validating route settings at load (the split DR-3 states), or resolving settings without the
    route's own validator.
    """
    configuration = load(
        tmp_path,
        '\n[generator_validation.tau_statistic]\nroute = "kendall_tau_b"\n'
        "\n[generator_validation.tau_statistic.settings]\nn_resamples = 99\n",
    )

    assert configuration.generator_validation == GeneratorValidationConfiguration(
        (GeneratorValidationDecisionConfiguration("tau_statistic", "kendall_tau_b", {"n_resamples": 99}),)
    )
    with pytest.raises(RouteSelectionError, match="generator-validation.tau-statistic") as caught:
        resolve_routes(configuration.generator_validation)
    assert "n_resamples" in str(caught.value)


def test_a_hand_built_configuration_refuses_a_non_entry_and_a_repeated_decision() -> None:
    """A hand-built configuration checks its own entries, so a value the loader cannot build is still refused."""
    with pytest.raises(MainConfigurationError):
        GeneratorValidationConfiguration(("tau_statistic",))  # type: ignore[arg-type]
    entry = GeneratorValidationDecisionConfiguration("tau_statistic", "kendall_tau_b")
    with pytest.raises(MainConfigurationError):
        GeneratorValidationConfiguration((entry, entry))


def test_a_document_table_with_settings_round_trips_and_resolves() -> None:
    """The document form writes the route string when no settings exist and a route/settings table otherwise."""
    entry = GeneratorValidationDecisionConfiguration("two_sample_battery", "legacy_seven", {"flag": True})
    tau = GeneratorValidationDecisionConfiguration("tau_statistic", "kendall_tau_b")
    assert entry.to_document() == {"route": "legacy_seven", "settings": {"flag": True}}
    configuration = GeneratorValidationConfiguration((tau, entry))
    assert _generator_validation_value(configuration.to_document()) == configuration
