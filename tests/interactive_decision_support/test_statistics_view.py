"""The statistics decision view: its adapter, its figures, figure delivery through `write_view`, and its two graph rows."""

from __future__ import annotations

import hashlib
import json
import re
from pathlib import Path
from types import SimpleNamespace

import pytest

from multidriver_swg.combined_event_identification.event_set import EventSetDocument, EventSetEvent, write_event_set
from multidriver_swg.interactive_decision_support.adapters.statistics import ADAPTER, StatisticsViewError
from multidriver_swg.interactive_decision_support.figures import figure_name
from multidriver_swg.interactive_decision_support.figures.statistic_pair import render_statistics
from multidriver_swg.interactive_decision_support.judgements import JUDGEMENTS, resolve_adapter
from multidriver_swg.interactive_decision_support.statistic_evidence import (
    CORRELATION_METHODS,
    PLOTTING_POSITIONS,
    build_statistic_evidence,
    write_statistic_evidence,
)
from multidriver_swg.interactive_decision_support.views import run_view, write_view
from multidriver_swg.workflow.graph import GRAPH, rule_named
from multidriver_swg.workflow.rule_bodies import RULE_BODIES, body_for

STATISTICS = next(row for row in JUDGEMENTS if row.key == "statistics")

RAIN_ROWS: list[dict[str, float | None]] = [
    {"peak": 5.0, "volume": 10.0, "duration": 3.0, "empty": None},
    {"peak": 7.0, "volume": 12.0, "duration": 9.0, "empty": None},
    {"peak": 2.0, "volume": 9.0, "duration": 4.0, "empty": None},
    {"peak": 9.0, "volume": 20.0, "duration": 5.0, "empty": None},
    {"peak": 4.0, "volume": 11.0, "duration": 8.0, "empty": None},
]
SURGE_ROWS: list[dict[str, float | None]] = [{"height": 1.0}, {"height": 2.5}, {"height": 1.7}]


def _event_set() -> EventSetDocument:
    events = [
        EventSetEvent(identifier=f"rain-{index}", event_class="rain", statistics=row)
        for index, row in enumerate(RAIN_ROWS)
    ] + [
        EventSetEvent(identifier=f"surge-{index}", event_class="surge", statistics=row)
        for index, row in enumerate(SURGE_ROWS)
    ]
    return EventSetDocument(events=tuple(events))


@pytest.fixture
def records(tmp_path: Path) -> dict[str, Path]:
    document = _event_set()
    event_set = tmp_path / "event_set.json"
    write_event_set(event_set, document)
    evidence = tmp_path / "statistic_evidence.json"
    write_statistic_evidence(evidence, build_statistic_evidence(document))
    return {"statistic_evidence.json": evidence, "event_set.json": event_set}


def _context(output_root: Path, inputs: list[Path]) -> SimpleNamespace:
    return SimpleNamespace(
        rule_name="ids_statistics",
        system="interactive-decision-support",
        inputs=tuple(inputs),
        outputs=(output_root / "ids_statistics_view",),
        display={},
    )


def _island(index: Path) -> dict:
    match = re.search(r'<script type="application/json" id="ids-data">(.*?)</script>', index.read_text("utf-8"), re.S)
    assert match is not None
    return json.loads(match.group(1))


def _page(output_root: Path, records: dict[str, Path]) -> tuple[Path, dict]:
    output_root.mkdir(exist_ok=True)
    run_view(_context(output_root, list(records.values())))
    directory = output_root / "ids_statistics_view"
    return directory, _island(directory / "index.html")


def test_the_row_resolves_its_adapter_and_names_no_display_input() -> None:
    assert resolve_adapter(STATISTICS) is ADAPTER
    assert rule_named("ids_statistics").display_inputs == ()


def test_the_page_lists_each_statistic_of_each_class_and_a_pair_figure_per_convention(
    tmp_path: Path, records: dict[str, Path]
) -> None:
    directory, data = _page(tmp_path / "run", records)

    by_class: dict[str, list[str]] = {}
    for candidate in data["candidates"]:
        by_class.setdefault(candidate["key"][0], []).append(candidate["identifier"])
    assert by_class == {"rain": ["peak", "volume", "duration", "empty"], "surge": ["height"]}

    members = [unit["members"] for unit in data["comparison_units"]]
    assert members == [["peak", "volume"], ["peak", "duration"], ["volume", "duration"]]
    for unit in data["comparison_units"]:
        inputs = unit["figure_inputs"]
        assert set(inputs["variants"]) == set(PLOTTING_POSITIONS)
        assert inputs["default_variant"] == "cunnane"
        assert set(inputs["coefficients"]) == set(CORRELATION_METHODS)
        for relative in inputs["variants"].values():
            assert relative.startswith("figures/")
            assert (directory / relative).is_file(), relative


def test_a_figure_carries_the_pair_both_scatters_and_every_coefficient(
    tmp_path: Path, records: dict[str, Path]
) -> None:
    directory, data = _page(tmp_path / "run", records)
    unit = data["comparison_units"][0]
    svg = (directory / unit["figure_inputs"]["variants"]["weibull"]).read_text("utf-8")
    assert svg.lstrip().startswith(("<?xml", "<svg"))
    for method, value in unit["figure_inputs"]["coefficients"].items():
        assert f"{method} {value:.3f}" in svg
    assert "peak" in svg and "volume" in svg
    assert "weibull" in svg
    assert svg.count("<path") >= 2 * len(RAIN_ROWS)  # a marker per event in each of the two scatters
    cunnane = (directory / unit["figure_inputs"]["variants"]["cunnane"]).read_text("utf-8")
    assert cunnane != svg


def test_the_figures_are_the_same_bytes_on_a_rerun(tmp_path: Path, records: dict[str, Path]) -> None:
    first_directory, first = _page(tmp_path / "first", records)
    second_directory, second = _page(tmp_path / "second", records)
    assert first["comparison_units"] == second["comparison_units"]
    paths = [path for unit in first["comparison_units"] for path in unit["figure_inputs"]["variants"].values()]
    assert paths
    for relative in paths:
        assert (first_directory / relative).read_bytes() == (second_directory / relative).read_bytes()


def test_the_page_evidence_is_the_statistic_evidence_alone(tmp_path: Path, records: dict[str, Path]) -> None:
    _, data = _page(tmp_path / "run", records)
    digest = hashlib.sha256(records["statistic_evidence.json"].read_bytes()).hexdigest()
    assert [(Path(entry["path"]).name, entry["sha256"]) for entry in data["evidence"]] == [
        ("statistic_evidence.json", digest)
    ]
    assert data["display"]["outcome"] == "interactive"
    assert data["display"]["chosen"] == []


def test_a_class_with_one_statistic_or_no_pair_row_has_candidates_and_no_comparison_unit(
    tmp_path: Path, records: dict[str, Path]
) -> None:
    _, data = _page(tmp_path / "run", records)
    surge = [candidate for candidate in data["candidates"] if candidate["key"] == ["surge"]]
    assert [candidate["identifier"] for candidate in surge] == ["height"]
    assert surge[0]["metrics"] == {"events": len(SURGE_ROWS), "pairs": 0}
    # the all-null statistic is a candidate with no events and in no pair
    empty = next(candidate for candidate in data["candidates"] if candidate["identifier"] == "empty")
    assert empty["metrics"] == {"events": 0, "pairs": 0}
    assert all("empty" not in unit["members"] and "height" not in unit["members"] for unit in data["comparison_units"])


def test_a_figure_name_is_one_file_per_pair_and_convention_whatever_the_identifiers_look_like() -> None:
    names = {
        figure_name("rain", "a b", "c", "cunnane"),
        figure_name("rain", "a_b", "c", "cunnane"),
        figure_name("rain", "a b", "c", "weibull"),
        figure_name("surge", "a b", "c", "cunnane"),
    }
    assert len(names) == 4
    for name in names:
        assert re.fullmatch(r"[A-Za-z0-9._-]+\.svg", name), name


def test_write_view_writes_figures_under_figures_and_refuses_a_name_that_leaves_it(tmp_path: Path) -> None:
    figures = {"one.svg": "<svg/>", "two.svg": b"<svg/>"}
    index = write_view(tmp_path / "view", STATISTICS, [], [], [], "interactive", figures)
    assert (index.parent / "figures" / "one.svg").read_text("utf-8") == "<svg/>"
    assert (index.parent / "figures" / "two.svg").read_bytes() == b"<svg/>"
    for name in ("../escape.svg", "nested/one.svg", ""):
        with pytest.raises(ValueError, match="plain file name"):
            write_view(tmp_path / "other", STATISTICS, [], [], [], "interactive", {name: "<svg/>"})
    assert not (tmp_path / "escape.svg").exists()


def test_a_view_rerun_replaces_its_figures_and_keeps_no_stale_file(tmp_path: Path) -> None:
    write_view(tmp_path / "view", STATISTICS, [], [], [], "interactive", {"old.svg": "<svg/>"})
    write_view(tmp_path / "view", STATISTICS, [], [], [], "interactive", {"new.svg": "<svg/>"})
    assert sorted(path.name for path in (tmp_path / "view" / "figures").iterdir()) == ["new.svg"]


def test_a_view_without_figures_has_no_figures_directory(tmp_path: Path) -> None:
    write_view(tmp_path / "view", STATISTICS, [], [], [], "interactive")
    assert not (tmp_path / "view" / "figures").exists()


def test_the_adapter_and_the_renderer_refuse_a_missing_evidence_record_and_missing_values() -> None:
    with pytest.raises(StatisticsViewError, match=r"statistic_evidence\.json"):
        ADAPTER.candidates({})
    with pytest.raises(StatisticsViewError, match=r"event_set\.json"):
        render_statistics({"statistic_evidence.json": build_statistic_evidence(_event_set())})


def test_a_stub_record_gives_no_candidate_no_unit_and_no_figure_and_another_malformed_record_is_refused() -> None:
    """An upstream stub rule writes a zero-byte record, which the engine parses as an empty mapping."""
    stub = {"statistic_evidence.json": {}, "event_set.json": {}}
    assert ADAPTER.candidates(stub) == []
    assert ADAPTER.comparison_units(stub) == []
    assert render_statistics(stub) == {}
    for malformed in ([], "text", {"classes": []}):
        with pytest.raises(StatisticsViewError, match=r"statistic_evidence\.json"):
            ADAPTER.candidates({"statistic_evidence.json": malformed})


def test_the_adapter_names_figures_that_the_renderer_writes_and_draws_none_itself(records: dict[str, Path]) -> None:
    parsed = {name: json.loads(path.read_text("utf-8")) for name, path in records.items()}
    named = {
        Path(path).name
        for unit in ADAPTER.comparison_units(parsed)
        for path in unit.figure_inputs["variants"].values()  # type: ignore[union-attr]
    }
    assert named == set(render_statistics(parsed))
    assert not hasattr(ADAPTER, "figures")


# The sha256 of the statistics page of `records` (the fixed fixture of this file) written by the tree before the
# figures module became a package and the adapter stopped drawing: the page and each of its figures. The controller
# and the vendored table library are not pinned, because the controller is the file this chunk's UI change edits.
PAGE_BEFORE_THE_MOVE = {
    "figures/rain-peak-duration-blom-cbaa77cdbc.svg": "35d65a955894d21ee612d5806b5f0a53aca3ec45ebdd88c7116352969cb52182",
    "figures/rain-peak-duration-cunnane-ef568fd33f.svg": "1f5a3b895b687ad6b55b191403373e774491cdcff8ad204341108dc8b75d849e",
    "figures/rain-peak-duration-gringorten-70dee0c228.svg": "e8827d5df5bcd49aec977f308787498ec8af0967946ab64d8202c8d07958e653",
    "figures/rain-peak-duration-hazen-c92a729115.svg": "1ee713ed4eb8e1c53d7fa0cc0ff5f984d248223db4b939111321b00e4f55a7fb",
    "figures/rain-peak-duration-weibull-77a18d79ed.svg": "e581e8bc63247f7a6467c1c25e178c15def93265e3a49227fd938cb2cfccf020",
    "figures/rain-peak-volume-blom-f183dfd459.svg": "73a20117c0651c0bf28021ee7273f68ab40887d1c66cff855b5f00cb7adc0a36",
    "figures/rain-peak-volume-cunnane-b1747a752c.svg": "df2e398b58ceac6a5e5cca771dfbb54c7faf97b9cba690c1ac8cd5793933b844",
    "figures/rain-peak-volume-gringorten-75fd3b6bda.svg": "77d8590f0e3e412118a176d517be22af61d000da549469a6c02e24a3048bf8cc",
    "figures/rain-peak-volume-hazen-0ac64afa44.svg": "0cee19625af6478407d68f7b1d8015e49e6f1d2c4d68ffc0d3ed371922b95821",
    "figures/rain-peak-volume-weibull-aaf77b61c8.svg": "e3d2d513dee3a18059e9e9fc079ccd1c3eee6080b2e61593646aeebc11825b06",
    "figures/rain-volume-duration-blom-0f51d786f1.svg": "289e32cf706c21d53d5eec6fddef695652ead520a53422bef0fd4d63c3aed2b6",
    "figures/rain-volume-duration-cunnane-c81cf42b38.svg": "0f3a933ea74f0af503a5a5f525242b89349594eb74eddb2636e3fca2535c1316",
    "figures/rain-volume-duration-gringorten-3cc7a5e2b7.svg": "606cd366c53723ed25ab381f23927bd59b4caad87e916298ef10b075bd0a1dc7",
    "figures/rain-volume-duration-hazen-0a8c6b6106.svg": "5f8bc844ac14acb74eb1f3d377afdd8926590400941f61d9aaa0d1529079b025",
    "figures/rain-volume-duration-weibull-a996aa1841.svg": "5ba64d8f924a41900e624b71f7624272e6736a18178ba72385ed7d86af9d8574",
    "index.html": "f5fbceecf74e09c0a288b4f2f07b1afc99a3637a1f3b70f21810097dc0c3d881",
}


def test_the_statistics_page_of_the_fixed_fixture_is_byte_identical_to_the_page_before_the_move(
    tmp_path: Path, records: dict[str, Path]
) -> None:
    run_view(_context(tmp_path, list(records.values())))
    directory = tmp_path / "ids_statistics_view"
    written = {
        path.relative_to(directory).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in sorted(directory.rglob("*"))
        if path.is_file() and path.name not in {"controller.js"} and "vendor" not in path.relative_to(directory).parts
    }
    assert written == PAGE_BEFORE_THE_MOVE


def test_the_two_graph_rows_carry_the_evidence_from_the_event_set_to_the_view() -> None:
    producer = rule_named("ids_statistic_evidence")
    assert producer.system == "interactive-decision-support"
    assert producer.reads == ("event_set.json",)
    assert producer.outputs == ("statistic_evidence.json",)
    view = rule_named("ids_statistics")
    assert "statistic_evidence.json" in view.reads
    names = [rule.name for rule in GRAPH]
    assert names.index("ids_statistic_evidence") < names.index("ids_statistics")
    assert names.index("combined_event_identification") < names.index("ids_statistic_evidence")


def test_both_rows_run_their_own_bodies_and_the_evidence_body_writes_the_record(tmp_path: Path) -> None:
    assert body_for("ids_statistic_evidence") is RULE_BODIES["ids_statistic_evidence"]
    assert body_for("ids_statistics") is RULE_BODIES["ids_statistics"]
    document = _event_set()
    event_set = tmp_path / "event_set.json"
    write_event_set(event_set, document)
    output = tmp_path / "statistic_evidence.json"
    context = SimpleNamespace(
        rule_name="ids_statistic_evidence", inputs=(event_set,), outputs=(output,), system="x", display={}
    )
    RULE_BODIES["ids_statistic_evidence"].run(context)  # type: ignore[arg-type]
    assert json.loads(output.read_text("utf-8")) == json.loads(
        json.dumps(build_statistic_evidence(document), allow_nan=False)
    )


def test_classes_sharing_statistic_names_get_units_keyed_by_class_and_distinct_figure_files(tmp_path: Path) -> None:
    shared = [{"peak": 5.0, "volume": 10.0}, {"peak": 7.0, "volume": 12.0}, {"peak": 2.0, "volume": 9.0}]
    document = EventSetDocument(
        events=tuple(
            EventSetEvent(identifier=f"{name}-{index}", event_class=name, statistics=row)
            for name in ("rain", "surge")
            for index, row in enumerate(shared)
        )
    )
    event_set = tmp_path / "event_set.json"
    write_event_set(event_set, document)
    evidence = tmp_path / "statistic_evidence.json"
    write_statistic_evidence(evidence, build_statistic_evidence(document))
    _, data = _page(tmp_path / "run", {"statistic_evidence.json": evidence, "event_set.json": event_set})
    units = data["comparison_units"]
    assert [unit["key"] for unit in units] == [["rain"], ["surge"]]
    assert [unit["members"] for unit in units] == [["peak", "volume"], ["peak", "volume"]]
    paths = [path for unit in units for path in unit["figure_inputs"]["variants"].values()]
    assert len(paths) == len(set(paths))
