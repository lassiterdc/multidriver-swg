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
from multidriver_swg.monte_carlo_design_storms import design_source
from multidriver_swg.monte_carlo_design_storms.design_source import DESIGN_SOURCES, DesignSource, DesignSourceError
from multidriver_swg.monte_carlo_design_storms.ledger import AttemptLedger
from multidriver_swg.monte_carlo_design_storms.row import run_engine_row
from multidriver_swg.run_configuration.main_configuration import (
    ComputeSystemTables,
    MainConfiguration,
    MainConfigurationError,
)
from multidriver_swg.workflow.graph import GRAPH
from multidriver_swg.workflow.run_graph import graph_for_tables
from tests.event_frequency_assessment.test_artifact import INTERVAL, RECORD, _fitted
from tests.monte_carlo_design_storms import OCCURRENCE, PAIR_COPULA, RAIN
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
    target = json.loads(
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
    entry = DesignSource("fixed_test_design", ("note",), lambda table: [], lambda table, base: target)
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


def test_a_configured_univariate_target_is_sampled_from_the_stored_fit_it_names(tmp_path: Path) -> None:
    """Property: the sampler row, given the design its configuration states and the fits file the engine hands it, draws attempts at the level the stored fit states.

    Class: one inline MCDS-U target over a fits file the fit row's own writer produced.
    Why it is required: a configured run has to sample design storms from the artifacts of its own graph, not from inputs a test builds.
    What kills it: a row that reads no coordinates, loses the fit identifier or draws from another level.
    Second correct implementation: reading the level from the stored law and binding it by hand.
    """
    write(tmp_path / "exceedance_fits.json", record=RECORD, interval_method=INTERVAL, fits=_fitted())
    fitted = next(fit for fit in _fitted() if fit.method == "peaks_over_threshold")
    extra = f"""
[monte_carlo_design_storms]
coordinates = [{{ statistic = "rain", unit = "mm", role = "rain_depth", driver = "rain", duration_hours = 24.0 }}]
[[monte_carlo_design_storms.targets]]
formulation = "MCDS-U"
return_period = 20.0
statistics = ["rain"]
realizations = 2
fits = {{ rain = "{fitted.identifier}" }}
"""
    tables = load(tmp_path, extra).compute_system_tables()
    design = design_source.resolve_design(tables.monte_carlo_design_storms, base=tmp_path, seed=7)
    graph = graph_for_tables(tables, base=tmp_path, seed=7)
    sampler = row(graph, "monte_carlo_design_storms")
    outputs = [tmp_path / "sampler" / name for name in sampler.outputs]

    run_engine_row([tmp_path / name for name in sampler.reads], outputs, design, tables.monte_carlo_design_storms, 7)

    attempts = AttemptLedger.from_bytes(outputs[1].read_bytes()).rows
    assert [attempt["outcome"] for attempt in attempts] == ["handed_on"] * 2
    assert [attempt["vector"]["rain_values"] for attempt in attempts] == [
        {"rain_depth": pytest.approx(fitted.annual_level(20.0))}
    ] * 2
