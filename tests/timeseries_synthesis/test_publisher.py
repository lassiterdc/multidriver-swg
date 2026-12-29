"""Witnesses of the emission boundary (`publisher`): the series dataset, the diagnostic value and the import census.

Every fixture is invented; the expected values are decided by hand from the fixtures, never read back from the module under test.
"""

from __future__ import annotations

import ast
from pathlib import Path

import numpy
import pandas
import pytest

import multidriver_swg.timeseries_synthesis as package
from multidriver_swg.timeseries_synthesis import forms
from multidriver_swg.timeseries_synthesis.candidate_table import (
    ASSIGNED,
    EMITTED,
    REJECTED,
    CandidateRow,
    CandidateTableError,
    ReplayToken,
    StatisticRecord,
)
from multidriver_swg.timeseries_synthesis.publisher import (
    DiagnosticEntry,
    PublishedEvent,
    SynthesisOutputs,
    build_diagnostic,
    publish,
)

PROVENANCE = {"provenance_record_id": "prov-1", "provenance_record_sha256": "ab" * 32}
HOUR = pandas.Timedelta(hours=1)
UNITS = {"event_depth": "mm"}


def _index(steps: int, step: pandas.Timedelta = HOUR) -> pandas.TimedeltaIndex:
    return pandas.TimedeltaIndex([step * i for i in range(steps)], name="time")


def _constant_event(key: str, steps: int = 4, level: float = 1.5) -> PublishedEvent:
    forcing = pandas.DataFrame({"boundary": numpy.full(steps, level)}, index=_index(steps))
    return PublishedEvent(key, forms.COASTAL_ONLY_CONSTANT, "absolute", forcing, {"vertical_datum": "NAVD88"})


def _emitted_row(key: str) -> CandidateRow:
    return CandidateRow(
        event_form=forms.COASTAL_ONLY_CONSTANT,
        arm="absolute",
        candidate_outcome=EMITTED,
        design_event_id=key,
        emission_identity=key,
        token=ReplayToken("none"),
        **PROVENANCE,
    )


def test_each_event_is_its_own_dimension_and_its_absent_fields_are_attributes_not_series():
    outputs = publish(
        [_constant_event("A", 4, 1.5), _constant_event("B", 3, 2.5)],
        [_emitted_row("A"), _emitted_row("B")],
        UNITS,
        dataset_attributes={"scenario": "none"},
    )
    series = outputs.series
    assert set(series.data_vars) == {"A__boundary", "B__boundary"}
    assert series["A__boundary"].dims == ("time__A",) and series["A__boundary"].shape == (4,)
    assert series["B__boundary"].shape == (3,)
    assert series["B__boundary"].to_numpy().tolist() == [2.5, 2.5, 2.5]
    attrs = series["A__boundary"].attrs
    assert attrs["vertical_datum"] == "NAVD88"
    assert set(attrs["not_applicable"].split(",")) == {"rainfall", "tide", "ntr", "mean_sea_level_term"}
    assert series.attrs["scenario"] == "none"
    assert isinstance(outputs, SynthesisOutputs) and outputs.diagnostic is None


def test_a_rejected_candidate_has_a_row_and_no_series():
    rejected = CandidateRow(
        event_form=forms.COASTAL_ONLY_CONSTANT,
        arm="absolute",
        candidate_outcome=REJECTED,
        candidate_reason="unsupported_roles",
        design_event_id="C",
        **PROVENANCE,
    )
    outputs = publish([_constant_event("A")], [_emitted_row("A"), rejected], UNITS)
    assert set(outputs.series.data_vars) == {"A__boundary"}
    assert len(outputs.statistics) == 2


def test_an_event_without_a_row_or_a_row_without_an_event_is_refused():
    with pytest.raises(CandidateTableError, match="emission identities"):
        publish([_constant_event("A"), _constant_event("B")], [_emitted_row("A")], UNITS)
    with pytest.raises(CandidateTableError, match="emission identities"):
        publish([_constant_event("A")], [_emitted_row("A"), _emitted_row("B")], UNITS)


def test_an_event_whose_form_differs_from_its_row_is_refused():
    forcing = pandas.DataFrame({"rainfall": numpy.ones(3), "boundary": numpy.full(3, 1.0)}, index=_index(3))
    event = PublishedEvent("A", forms.RAINFALL_CONSTANT_BOUNDARY, "absolute", forcing)
    with pytest.raises(CandidateTableError, match="form"):
        publish([event], [_emitted_row("A")], UNITS)


@pytest.mark.parametrize(
    ("forcing", "match"),
    [
        (pandas.DataFrame({"boundary": [1.0, float("nan"), 1.0]}, index=_index(3)), "finite"),
        (pandas.DataFrame({"boundary": [1.0, float("inf"), 1.0]}, index=_index(3)), "finite"),
        (
            pandas.DataFrame(
                {"boundary": [1.0, 1.0, 1.0]}, index=pandas.TimedeltaIndex([HOUR * 0, HOUR, HOUR * 3], name="time")
            ),
            "uniform",
        ),
        (pandas.DataFrame({"boundary": [1.0, 1.0], "extra": [0.0, 0.0]}, index=_index(2)), "publishes"),
        (pandas.DataFrame({"base": [1.0, 1.0]}, index=_index(2)), "publishes"),
    ],
)
def test_a_series_that_is_not_one_finite_uniform_step_of_the_forms_variables_is_refused(forcing, match):
    event = PublishedEvent("A", forms.COASTAL_ONLY_CONSTANT, "absolute", forcing)
    with pytest.raises(CandidateTableError, match=match):
        publish([event], [_emitted_row("A")], UNITS)


def test_an_assigned_row_is_keyed_by_its_slot_key():
    row = CandidateRow(
        event_form=forms.COASTAL_ONLY_CONSTANT,
        arm="absolute",
        candidate_outcome=ASSIGNED,
        event_type="coastal",
        candidate_index=3,
        emission_identity="slot-7",
        token=ReplayToken("none"),
        **PROVENANCE,
    )
    outputs = publish([_constant_event("slot-7")], [row], UNITS)
    assert "slot-7__boundary" in outputs.series.data_vars
    assert outputs.statistics.loc[0, "emission_identity"] == "slot-7"


def _entry(key_index: int, ordinal: int, kind: str, position: int | None, **fields) -> DiagnosticEntry:
    driver = fields.pop("driver", "rain" if kind in ("skip", "driver_rescaling") else None)
    return DiagnosticEntry(
        ordinal=ordinal,
        entry_kind=kind,
        event_type="coastal",
        candidate_index=key_index,
        executed_position=position,
        driver=driver,
        **fields,
    )


def test_the_diagnostic_is_none_when_off_and_holds_one_row_per_entry_when_on():
    row = _emitted_row("A")
    entries = [
        _entry(0, 2, "composition", 1, driver=None, passed=True, route_names={"donor": "n_nearest"}),
        _entry(0, 1, "skip", None, driver="ntr"),
    ]
    off = publish([_constant_event("A")], [row], UNITS, diagnostic_record=False, diagnostic_entries=entries)
    assert off.diagnostic is None
    on = publish([_constant_event("A")], [row], UNITS, diagnostic_record=True, diagnostic_entries=entries)
    frame = on.diagnostic
    assert frame is not None
    assert frame["diagnostic_ordinal"].tolist() == [1, 2]
    assert frame["entry_kind"].tolist() == ["skip", "composition"]
    assert pandas.isna(frame["executed_position"].iloc[0]) and frame["executed_position"].iloc[1] == 1
    assert frame["route_names"].iloc[1] == '{"donor":"n_nearest"}'


def test_the_diagnostic_changes_no_other_output():
    row = _emitted_row("A")
    entries = [_entry(0, 1, "skip", None), _entry(0, 2, "driver_rescaling", 1, passed=True)]
    on = publish([_constant_event("A")], [row], UNITS, diagnostic_record=True, diagnostic_entries=entries)
    off = publish([_constant_event("A")], [row], UNITS)
    assert on.statistics.equals(off.statistics) and on.series.identical(off.series)
    assert on.diagnostic is not None and on.diagnostic["diagnostic_ordinal"].tolist() == [1, 2]


def test_a_gap_in_the_ordinals_or_the_executed_positions_is_refused():
    with pytest.raises(CandidateTableError, match="ordinals"):
        build_diagnostic([_entry(0, 1, "skip", None), _entry(0, 3, "composition", 1, driver=None)])
    with pytest.raises(CandidateTableError, match="executed positions"):
        build_diagnostic([_entry(0, 1, "composition", 2, driver=None)])


def test_an_empty_diagnostic_keeps_its_columns():
    frame = build_diagnostic([])
    assert len(frame) == 0 and "diagnostic_ordinal" in frame.columns


def test_a_skip_that_claims_an_executed_position_or_a_reason_is_refused():
    with pytest.raises(CandidateTableError):
        _entry(0, 1, "skip", 1)
    with pytest.raises(CandidateTableError):
        _entry(0, 1, "skip", None, reason="attainment_missed")


def test_a_row_with_statistics_the_units_do_not_declare_is_refused():
    row = CandidateRow(
        event_form=forms.COASTAL_ONLY_CONSTANT,
        arm="absolute",
        candidate_outcome=EMITTED,
        design_event_id="A",
        emission_identity="A",
        token=ReplayToken("none"),
        statistics={"event_depth": StatisticRecord(1.0, 1.0)},
        **PROVENANCE,
    )
    with pytest.raises(CandidateTableError, match="units"):
        publish([_constant_event("A")], [row], {})


# DR-4 places the synthesis files' writer in this package, so `output_files.py` is the one module that imports the
# publication system; every other module of the package still guards against importing it.
_FILE_WRITER_MODULE = "output_files.py"


def test_no_module_of_the_package_imports_the_publication_system_or_calls_a_writer():
    writers = {"to_netcdf", "to_zarr", "to_csv", "to_parquet", "to_pickle", "write_text", "write_bytes"}
    root = Path(package.__file__).parent
    for source in sorted(root.glob("*.py")):
        tree = ast.parse(source.read_text())
        imports_publication = source.name != _FILE_WRITER_MODULE
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom):
                if imports_publication:
                    assert "boundary_condition_output" not in (node.module or ""), source.name
            elif isinstance(node, ast.Import):
                if imports_publication:
                    assert all("boundary_condition_output" not in alias.name for alias in node.names), source.name
            elif isinstance(node, ast.Call):
                func = node.func
                name = func.attr if isinstance(func, ast.Attribute) else getattr(func, "id", "")
                assert name not in writers, f"{source.name} calls {name}"
