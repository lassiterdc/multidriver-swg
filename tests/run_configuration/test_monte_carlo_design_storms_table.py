"""The `[monte_carlo_design_storms]` table: a design source and its keys, refused at load, and the run graph built from it.

Class: NEW CAPABILITY. A run configuration that names the table selects a registered design source, and the run's rule
table is built from the design that source returns, so a configured run's graph carries the design-storm rows' real edges.
"""

from __future__ import annotations

import json
from types import SimpleNamespace
from typing import TYPE_CHECKING

import pytest

from multidriver_swg.event_frequency_assessment.artifact import write
from multidriver_swg.monte_carlo_design_storms import design_source, routes
from multidriver_swg.monte_carlo_design_storms.design_source import DESIGN_SOURCES, DesignSource, DesignSourceError
from multidriver_swg.monte_carlo_design_storms.ledger import AttemptLedger
from multidriver_swg.monte_carlo_design_storms.row import RowInputError, load_inputs, run_engine_row
from multidriver_swg.run_configuration.main_configuration import (
    ComputeSystemTables,
    MainConfiguration,
    MainConfigurationError,
)
from multidriver_swg.workflow.fingerprint import row_fingerprint
from multidriver_swg.workflow.graph import GRAPH
from multidriver_swg.workflow.run_graph import graph_for_tables
from tests.event_frequency_assessment.test_artifact import INTERVAL, RECORD, _fitted
from tests.monte_carlo_design_storms import OCCURRENCE, PAIR_COPULA, RAIN, config, target
from tests.test_main_configuration import _document, _toml

if TYPE_CHECKING:
    from pathlib import Path

INLINE = f"""
[monte_carlo_design_storms]
[[monte_carlo_design_storms.targets]]
formulation = "MCDS-OR"
return_period = 50.0
statistics = ["{RAIN}", "ntr"]
realizations = 3
copula = "{PAIR_COPULA}"
occurrence_record = "{OCCURRENCE}"
[monte_carlo_design_storms.targets.fits]
{RAIN} = "fit-{RAIN}"
ntr = "fit-ntr"
"""
UNION = {"exceedance_fits.json", "observed_occurrence.json", f"{PAIR_COPULA}.json"}


def load(tmp_path: Path, extra: str) -> MainConfiguration:
    """Load a conforming document followed by `extra`."""
    path = tmp_path / "run_configuration.toml"
    path.write_text(_toml(_document()) + extra, encoding="utf-8")
    return MainConfiguration.load(path)


def row(graph, name):
    return next(rule for rule in graph if rule.name == name)


def test_an_inline_table_loads_reaches_the_tables_value_and_builds_a_graph_with_the_designs_edges(
    tmp_path: Path,
) -> None:
    """Property: the table the file states is the table the run's tables hold and its graph reads the design's union, the copula it names as a file of its own and the publisher reads that union.

    Class: one inline joint target.
    Why it is required: the run's graph is built from its own configuration, so the sampler's edges must follow the design the file states.
    What kills it: a loader that drops the table, or a graph built from no design.
    Second correct implementation: expanding the target's reads by hand.
    """
    configuration = load(tmp_path, INLINE)
    tables = configuration.compute_system_tables()
    assert tables.monte_carlo_design_storms is not None
    assert ComputeSystemTables.from_document(tables.to_document(), "record") == tables

    graph = graph_for_tables(tables, base=tmp_path, seed=configuration.seed)

    assert set(row(graph, "monte_carlo_design_storms").reads) == UNION
    assert set(row(graph, "boundary_condition_output_design").reads) >= UNION
    assert f"{PAIR_COPULA}.json" in row(graph, "dependence_modelling").outputs
    assert [rule.name for rule in graph if rule.name not in {r.name for r in GRAPH}] == []


def test_a_run_with_no_table_has_the_design_less_graph(tmp_path: Path) -> None:
    """Property: a configuration without the table gets the shipped graph unchanged."""
    configuration = load(tmp_path, "")

    assert configuration.compute_system_tables().monte_carlo_design_storms is None
    assert graph_for_tables(configuration.compute_system_tables(), base=tmp_path, seed=0) is GRAPH


@pytest.mark.parametrize("suffix", [".json", ".toml"])
def test_a_file_source_gives_the_same_graph_as_the_inline_source(tmp_path: Path, suffix: str) -> None:
    """Property: a design stated in a JSON or TOML file beside the configuration builds the graph the inline table builds.

    Class: the same design under the inline source and under the file source, in both formats.
    Why it is required: the sources are alternatives for one design, so the graph must not depend on which one stated it.
    What kills it: a file source that resolves its path against the working directory, or ignores a format.
    Second correct implementation: parsing the design file by hand.
    """
    inline = load(tmp_path, INLINE).compute_system_tables()
    document = {"targets": [json.loads(json.dumps(inline.monte_carlo_design_storms["targets"][0]))]}
    path = tmp_path / f"design{suffix}"
    if suffix == ".json":
        path.write_text(json.dumps(document), encoding="utf-8")
    else:
        path.write_text(
            INLINE.replace("monte_carlo_design_storms.", "").replace("[monte_carlo_design_storms]\n", ""),
            encoding="utf-8",
        )
    sourced = load(tmp_path, f'\n[monte_carlo_design_storms]\nsource = "file"\npath = "design{suffix}"\n')

    expected = graph_for_tables(inline, base=tmp_path, seed=0)
    built = graph_for_tables(sourced.compute_system_tables(), base=tmp_path, seed=0)

    assert built == expected


@pytest.mark.parametrize(
    ("extra", "needle"),
    [
        ('\n[monte_carlo_design_storms]\nsource = "no_such_source"\n', "not registered"),
        ('\n[monte_carlo_design_storms]\nsource = "file"\ntargets = []\n', "reads"),
        ("\n[monte_carlo_design_storms]\nselections = {}\n", "targets"),
        ('\n[monte_carlo_design_storms]\nsource = "file"\npath = "design.csv"\n', "neither .json nor .toml"),
    ],
    ids=["unregistered", "key-of-another-source", "inline-without-targets", "file-of-another-format"],
)
def test_a_table_the_registry_refuses_is_refused_at_load(tmp_path: Path, extra: str, needle: str) -> None:
    """Property: a source that is not registered, a key its source does not read, or a value its check refuses stops the load, naming it."""
    with pytest.raises(MainConfigurationError, match=needle):
        load(tmp_path, extra)


def test_a_source_registered_in_one_call_is_selectable_without_any_other_change(tmp_path: Path) -> None:
    """Property: registering a design source is the whole of adding one: the table selects it, the graph is built from its design.

    Class: a registered test source that returns one fixed target.
    Why it is required: the developer's constraint is that further sources are easy to support.
    What kills it: a source list kept anywhere but the registry.
    Second correct implementation: the shipped sources, which register the same way.
    """
    fixed = json.loads(
        json.dumps(
            {
                "targets": [
                    {
                        "formulation": "MCDS-U",
                        "return_period": 20.0,
                        "statistics": [RAIN],
                        "realizations": 1,
                        "fits": {RAIN: "f"},
                    }
                ]
            }
        )
    )
    entry = DesignSource("fixed_test_design", ("note",), lambda table: [], lambda table, base: fixed)
    DESIGN_SOURCES.register(entry)
    try:
        tables = SimpleNamespace(monte_carlo_design_storms={"source": "fixed_test_design", "note": "x"})
        graph = graph_for_tables(tables, base=tmp_path, seed=1)  # type: ignore[arg-type]
    finally:
        DESIGN_SOURCES.unregister("fixed_test_design")

    assert row(graph, "monte_carlo_design_storms").reads == ("exceedance_fits.json",)
    with pytest.raises(DesignSourceError):
        design_source.check_table({"source": "fixed_test_design"})


def test_coordinates_state_the_specifications_and_roles_each_once() -> None:
    """Property: the configured coordinates become one specification and one role per statistic, and a repeated statistic is refused."""
    entry = {"statistic": RAIN, "unit": "mm", "role": "rain_depth", "driver": "rain"}

    specs, roles = design_source.coordinates_of({"coordinates": [entry]})

    assert specs[RAIN].unit == "mm"
    assert [role.name for role in roles] == ["rain_depth"]
    with pytest.raises(DesignSourceError, match="repeats"):
        design_source.coordinates_of({"coordinates": [entry, entry]})


def univariate_table(statistic: str, identifier: str) -> str:
    """One inline MCDS-U table whose `statistic` names the stored fit `identifier`."""
    return f"""
[monte_carlo_design_storms]
coordinates = [{{ statistic = "{statistic}", unit = "mm", role = "rain_depth", driver = "rain", duration_hours = 24.0 }}]
[[monte_carlo_design_storms.targets]]
formulation = "MCDS-U"
return_period = 20.0
statistics = ["{statistic}"]
realizations = 2
fits = {{ "{statistic}" = "{identifier}" }}
"""


def sample(tmp_path: Path, table: str) -> list[Path]:
    """Run the sampler row for the configuration's `table` over a fits file written by the fit row's writer."""
    write(tmp_path / "exceedance_fits.json", record=RECORD, interval_method=INTERVAL, fits=_fitted())
    tables = load(tmp_path, table).compute_system_tables()
    design = design_source.resolve_design(tables.monte_carlo_design_storms, base=tmp_path, seed=7)
    sampler = row(graph_for_tables(tables, base=tmp_path, seed=7), "monte_carlo_design_storms")
    outputs = [tmp_path / "sampler" / name for name in sampler.outputs]
    run_engine_row([tmp_path / name for name in sampler.reads], outputs, design, tables.monte_carlo_design_storms, 7)
    return outputs


def window_fit():
    """The fixture's fit of `window_mean@24h`."""
    return next(fit for fit in _fitted() if fit.method == "peaks_over_threshold")


def test_a_configured_univariate_target_is_sampled_from_the_stored_fit_it_names(tmp_path: Path) -> None:
    """Property: the sampler row, given the design its configuration states and the fits file the engine hands it, draws attempts at the level the stored fit states.

    Class: one inline MCDS-U target over a fits file the fit row's own writer produced.
    Why it is required: a configured run has to sample design storms from the artifacts of its own graph, not from inputs a test builds.
    What kills it: a row that reads no coordinates, loses the fit identifier or draws from another level.
    Second correct implementation: reading the level from the stored law and binding it by hand.
    """
    fitted = window_fit()

    outputs = sample(tmp_path, univariate_table(str(fitted.key), fitted.identifier))

    attempts = AttemptLedger.from_bytes(outputs[1].read_bytes()).rows
    level = pytest.approx(fitted.annual_level(20.0))
    assert [attempt["outcome"] for attempt in attempts] == ["handed_on"] * 2
    assert [attempt["vector"]["rain_values"] for attempt in attempts] == [{"rain_depth": level}] * 2


@pytest.mark.parametrize("statistic", ["rain", "trailing_mean@24h"])
def test_a_target_naming_the_fit_of_another_statistic_is_refused_and_writes_nothing(
    tmp_path: Path, statistic: str
) -> None:
    """Property: a design that names for a statistic the fit of a different one is refused naming both, and no ledger is written.

    Class: a name no fit has, and the key of another fit in the same file, each naming the `window_mean@24h` fit.
    Why it is required: a mistyped identifier would otherwise give a design storm from another statistic's law.
    What kills it: labelling the margin with the configured statistic instead of the stored key.
    Second correct implementation: making the same comparison when the target is admitted.
    """
    fitted = window_fit()

    with pytest.raises(RowInputError, match=f"{statistic}.*window_mean@24h"):
        sample(tmp_path, univariate_table(statistic, fitted.identifier))

    assert not (tmp_path / "sampler").exists()


def test_one_fit_identifier_cannot_serve_two_statistics(tmp_path: Path) -> None:
    """Property: a joint target naming one fit for two statistics is refused at the statistic the fit is not of."""
    write(tmp_path / "exceedance_fits.json", record=RECORD, interval_method=INTERVAL, fits=_fitted())
    fitted = window_fit()
    key = str(fitted.key)
    joint = target(routes.MCDS_OR, statistics=[key, "ntr"], fits={key: fitted.identifier, "ntr": fitted.identifier})

    with pytest.raises(RowInputError, match="'ntr'.*window_mean@24h"):
        load_inputs(config([joint]), [tmp_path / "exceedance_fits.json"])


SAMPLED = ("monte_carlo_design_storms", "boundary_condition_output_design")


def fingerprints(tmp_path: Path, extra: str) -> dict[str, str]:
    """The design rows' fingerprints of the configuration followed by `extra`."""
    configuration = load(tmp_path, extra)
    graph = graph_for_tables(configuration.compute_system_tables(), base=tmp_path, seed=configuration.seed)
    return {name: row_fingerprint(row(graph, name), configuration) for name in SAMPLED}


@pytest.mark.parametrize(
    ("old", "new"),
    [
        ("return_period = 20.0", "return_period = 100.0"),
        ("realizations = 2", "realizations = 300"),
        ('"mm"', '"cm"'),
    ],
    ids=["return-period", "realizations", "coordinates"],
)
def test_a_changed_design_changes_the_fingerprint_of_the_sampler_and_publisher_rows(
    tmp_path: Path, old: str, new: str
) -> None:
    """Property: a changed target or coordinate is a changed fingerprint, so the engine rebuilds the design storms.

    Class: one inline design changed in one value.
    Why it is required: the design is in no input file of the sampler, so only its params can trigger the rebuild.
    What kills it: a fingerprint that does not cover the design.
    Second correct implementation: digesting the design table.
    """
    table = univariate_table("rain", "f")
    before = fingerprints(tmp_path, table)

    assert fingerprints(tmp_path, table) == before
    changed = fingerprints(tmp_path, table.replace(old, new))
    assert all(changed[name] != before[name] for name in SAMPLED)


def test_a_changed_design_file_changes_the_fingerprint_though_the_table_does_not(tmp_path: Path) -> None:
    """Property: the content of a file source's design is in the fingerprint."""
    extra = '\n[monte_carlo_design_storms]\nsource = "file"\npath = "design.json"\n'
    path = tmp_path / "design.json"

    def written(return_period: float) -> dict[str, str]:
        stated = {
            "formulation": "MCDS-U",
            "return_period": return_period,
            "statistics": ["rain"],
            "realizations": 3,
            "fits": {"rain": "f"},
        }
        path.write_text(json.dumps({"targets": [stated]}), encoding="utf-8")
        return fingerprints(tmp_path, extra)

    before, changed = written(50.0), written(100.0)

    assert all(changed[name] != before[name] for name in SAMPLED)
