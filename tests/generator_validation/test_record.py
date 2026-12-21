"""Check the validation record's schema, its one writer and the contributor composition contract."""

from __future__ import annotations

import copy
import json
from collections.abc import Callable, Mapping
from pathlib import Path

import jsonschema
import pytest

from multidriver_swg.generator_validation.qualification import COMPARISON_KINDS, eligibility_document
from multidriver_swg.generator_validation.record import (
    CARRIES_RUN_VERDICT,
    DECISION_RULE,
    SCHEMA_NAME,
    SCHEMA_VERSION,
    RecordError,
    compose_contributions,
    record_document,
    schema_document,
    validate_record,
    write_record,
    write_validation_results,
)


def _method_identity() -> dict[str, object]:
    return {"side": "current", "divergences": []}


def _descriptive_test_row() -> dict[str, object]:
    """A `test` row of a descriptive comparison: statistic, sizes and percentile, and no level or decision."""
    return {
        "row_kind": "test",
        "comparison_kind": "statistic_distribution",
        "event_class": "compound",
        "statistic": "peak_rain",
        "cell_id": "compound/peak_rain",
        "method_identity": _method_identity(),
        "test": "ks_2samp",
        "null_hypothesis": "the simulated and observed values share one distribution",
        "decision_rule": "published per cell; no run verdict",
        "reuse_qualification": "descriptive",
        "status": "tested",
        "statistic_value": 0.25,
        "percentile": 0.4,
        "sample_sizes": {"observed_size": 12, "reference_size": 400},
        "replicate_count": 0,
    }


def _qualified_test_row() -> dict[str, object]:
    """A `test` row a further, qualifying route may publish: matched calibration, p-value, level and decision."""
    row = _descriptive_test_row()
    row.update(
        {
            "reuse_qualification": "some_further_route",
            "calibration": "matched",
            "p_value": 0.03,
            "level": 0.05,
            "decision": "reject",
        }
    )
    return row


def _not_tested_row() -> dict[str, object]:
    row = _descriptive_test_row()
    row.update({"status": "not tested", "statistic_value": None, "reason": "fewer than two observed events"})
    del row["percentile"]
    return row


def _statistic_row() -> dict[str, object]:
    return {
        "row_kind": "statistic",
        "comparison_kind": "synthesized_series",
        "event_class": "compound",
        "statistic": "peak_surge",
        "cell_id": "compound/peak_surge",
        "method_identity": _method_identity(),
        "reuse_qualification": "descriptive",
        "status": "computed",
        "value": 1.5,
        "unit": "m",
        "counts": {"events": 30},
    }


def _not_computed_statistic_row() -> dict[str, object]:
    row = _statistic_row()
    row.update({"status": "not computed", "value": None, "reason": "the applied value is not published"})
    return row


def _replication_summary(**overrides: object) -> dict[str, object]:
    summary: dict[str, object] = {
        "attempted": 100,
        "tested": 98,
        "eligible": 90,
        "replicate_design": {
            "description": "independent replicates under a known null",
            "conditional_independence": True,
            "one_rejection_probability": True,
        },
        "target": "type I rate of 0.05",
        "precision": "binomial interval",
        "rejection_count": 5,
        "rate": 5 / 90,
        "rate_interval": [0.02, 0.12],
    }
    summary.update(overrides)
    return summary


def _record(*rows: Mapping[str, object]) -> dict[str, object]:
    return record_document(rows)


def _refused_at(record: object, pointer: str) -> None:
    with pytest.raises(RecordError, match=f"validation record at {pointer}:"):
        validate_record(record)


def _refused_in(record: object, row_pointer: str) -> None:
    """Require a refusal at `row_pointer` or any member beneath it, for rules whose member pointer is pinned apart."""
    with pytest.raises(RecordError, match=rf"validation record at {row_pointer}(/[^:]*)?:"):
        validate_record(record)


# ---- the two row forms --------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "row_factory",
    [
        _descriptive_test_row,
        _qualified_test_row,
        _not_tested_row,
        _statistic_row,
        _not_computed_statistic_row,
    ],
)
def test_every_row_form_the_design_states_validates(row_factory: Callable[[], dict[str, object]]) -> None:
    """The row forms of the design each pass the schema, and a record of no rows passes too."""
    validate_record(_record(row_factory()))
    validate_record(_record())


def test_a_test_row_with_a_replication_summary_validates_with_and_without_a_rate_when_none_is_eligible() -> None:
    """A summary of eligible cells carries its count and rate; one with none eligible carries a reason instead."""
    row = _descriptive_test_row()
    row["replication_summary"] = _replication_summary()
    validate_record(_record(row))
    row["replication_summary"] = {
        key: value
        for key, value in _replication_summary(eligible=0, reason="no replicate was eligible").items()
        if key not in ("rejection_count", "rate", "rate_interval")
    }
    validate_record(_record(row))


@pytest.mark.parametrize("missing", ["method_identity", "sample_sizes", "test", "cell_id"])
def test_a_test_row_missing_a_required_member_is_refused_at_that_member(missing: str) -> None:
    """The method identity, the status and the sizes behind a result are each required of every test row."""
    row = _descriptive_test_row()
    del row[missing]
    _refused_at(_record(row), f"/rows/0/{missing}")


def test_a_not_tested_row_carries_a_reason_and_no_level_no_decision_and_no_p_value() -> None:
    """A `not tested` row is refused without its reason and with any of the fields only a decided cell may carry."""
    row = _not_tested_row()
    del row["reason"]
    _refused_at(_record(row), "/rows/0/reason")
    for extra, value in (("level", 0.05), ("decision", "reject"), ("p_value", 0.01)):
        row = _not_tested_row()
        row["reuse_qualification"] = "some_further_route"
        row[extra] = value
        with pytest.raises(RecordError, match=r"validation record at /rows/0(/[^:]*)?:"):
            validate_record(_record(row))


def test_a_tested_row_carries_a_number_and_no_reason() -> None:
    """A `tested` row refuses a null statistic value and a reason, which belong to a result not tested."""
    row = _descriptive_test_row()
    row["statistic_value"] = None
    _refused_at(_record(row), "/rows/0/statistic_value")
    row = _descriptive_test_row()
    row["reason"] = "not applicable"
    _refused_in(_record(row), "/rows/0")


def test_a_level_and_a_decision_travel_together() -> None:
    """A level without a decision and a decision without a level are each refused naming the missing member."""
    row = _qualified_test_row()
    del row["decision"]
    _refused_at(_record(row), "/rows/0/decision")
    row = _qualified_test_row()
    del row["level"]
    _refused_at(_record(row), "/rows/0/level")


def test_a_p_value_bound_needs_its_p_value() -> None:
    """The library bound on a p-value is published beside the p-value it bounds, never alone."""
    row = _qualified_test_row()
    row["p_value_bound"] = [0.0, 1.0]
    validate_record(_record(row))
    del row["p_value"]
    _refused_at(_record(row), "/rows/0/p_value")


def test_a_descriptive_comparison_publishes_no_p_value_no_level_and_no_decision() -> None:
    """Under the `descriptive` reuse qualification a row that carries any decided field is refused at that field."""
    for field, value in (("p_value", 0.03), ("level", 0.05), ("decision", "reject")):
        row = _descriptive_test_row()
        row[field] = value
        with pytest.raises(RecordError, match=r"validation record at /rows/0(/[^:]*)?:"):
            validate_record(_record(row))
    row = _descriptive_test_row()
    row["p_value"] = 0.03
    row["p_value_bound"] = [0.0, 1.0]
    with pytest.raises(RecordError, match=r"validation record at /rows/0(/[^:]*)?:"):
        validate_record(_record(row))


def test_a_nominal_calibration_publishes_no_level_and_no_decision() -> None:
    """A nominal p-value is published for reading; the level and the decision are for a matched calibration only."""
    row = _qualified_test_row()
    row["calibration"] = "nominal"
    with pytest.raises(RecordError, match=r"validation record at /rows/0(/[^:]*)?:"):
        validate_record(_record(row))
    del row["level"], row["decision"]
    validate_record(_record(row))


def test_the_paired_statistic_belongs_to_pair_distribution_rows_alone() -> None:
    """A pair comparison requires its paired statistic and every other kind refuses one."""
    row = _descriptive_test_row()
    row["paired_statistic"] = "peak_surge"
    _refused_in(_record(row), "/rows/0")
    row["comparison_kind"] = "pair_distribution"
    validate_record(_record(row))
    del row["paired_statistic"]
    _refused_at(_record(row), "/rows/0/paired_statistic")


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("p_value", 1.2),
        ("p_value", -0.1),
        ("percentile", 1.01),
        ("level", 2),
        ("replicate_count", -1),
        ("replicate_count", 1.5),
        ("status", "passed"),
        ("comparison_kind", "other_kind"),
        ("sample_sizes", {}),
        ("sample_sizes", {"observed_size": -3}),
        ("sample_sizes", {"observed_size": 2.5}),
    ],
)
def test_an_out_of_range_or_mistyped_test_row_value_is_refused_at_its_member(field: str, value: object) -> None:
    """A probability outside [0, 1], a negative or fractional count and an unknown enumeration are refused."""
    row = _qualified_test_row()
    row[field] = value
    with pytest.raises(RecordError, match=r"validation record at /rows/0(/[^:]*)?:"):
        validate_record(_record(row))


def test_a_statistic_row_is_computed_with_a_number_or_not_computed_with_a_reason() -> None:
    """A computed statistic carries a numeric value and no reason; one not computed carries a reason and no number."""
    row = _statistic_row()
    del row["value"]
    _refused_at(_record(row), "/rows/0/value")
    row = _statistic_row()
    row["value"] = None
    _refused_at(_record(row), "/rows/0/value")
    row = _statistic_row()
    row["reason"] = "also not computed"
    _refused_in(_record(row), "/rows/0")
    row = _not_computed_statistic_row()
    del row["reason"]
    _refused_at(_record(row), "/rows/0/reason")
    row = _not_computed_statistic_row()
    row["value"] = 1.0
    _refused_at(_record(row), "/rows/0/value")


@pytest.mark.parametrize(
    "test_field",
    ["test", "null_hypothesis", "decision_rule", "p_value", "level", "decision", "percentile", "sample_sizes"],
)
def test_a_statistic_row_carries_no_test_field(test_field: str) -> None:
    """A field of the test row on a statistic row is refused at that field, so the two kinds cannot blur."""
    row = _statistic_row()
    row[test_field] = "x" if test_field in ("test", "null_hypothesis", "decision_rule") else 0.5
    _refused_at(_record(row), f"/rows/0/{test_field}")


def test_a_statistic_row_method_identity_declares_no_divergence() -> None:
    """A statistic has no legacy counterpart, so its method identity lists no divergence from the manuscript."""
    row = _statistic_row()
    row["method_identity"] = {"side": "current", "divergences": ["rank ties"]}
    with pytest.raises(RecordError, match=r"validation record at /rows/0/method_identity/divergences"):
        validate_record(_record(row))
    test_row = _descriptive_test_row()
    test_row["method_identity"] = {"side": "pre_refactor", "divergences": ["rank ties"]}
    validate_record(_record(test_row))
    test_row["method_identity"] = {"side": "pre_refactor", "divergences": ["rank ties", "rank ties"]}
    with pytest.raises(RecordError, match=r"/rows/0/method_identity/divergences"):
        validate_record(_record(test_row))


def test_an_unknown_row_kind_and_a_missing_row_kind_are_refused() -> None:
    """The row kind selects the row's form, so a row naming neither form and a row naming none are both refused."""
    row = _statistic_row()
    row["row_kind"] = "summary"
    _refused_at(_record(row), "/rows/0/row_kind")
    del row["row_kind"]
    _refused_at(_record(row), "/rows/0/row_kind")


def test_a_row_of_the_wrong_form_for_its_kind_is_refused() -> None:
    """A test row labelled a statistic row fails the statistic form, and the reverse fails the test form."""
    row = _descriptive_test_row()
    row["row_kind"] = "statistic"
    with pytest.raises(RecordError, match=r"validation record at /rows/0/"):
        validate_record(_record(row))
    row = _statistic_row()
    row["row_kind"] = "test"
    with pytest.raises(RecordError, match=r"validation record at /rows/0/"):
        validate_record(_record(row))


def test_a_violation_names_the_row_it_occurs_in() -> None:
    """A violation in the third row is pointed at by index, so a reader can find the cell."""
    bad = _statistic_row()
    del bad["unit"]
    _refused_at(_record(_statistic_row(), _descriptive_test_row(), bad), "/rows/2/unit")


@pytest.mark.parametrize(
    ("make_row", "member", "value"),
    [
        (_descriptive_test_row, "p_value", 0.5),
        (_descriptive_test_row, "level", 0.05),
        (_descriptive_test_row, "decision", "reject"),
        (_descriptive_test_row, "reason", "not applicable"),
        (_descriptive_test_row, "paired_statistic", "peak_surge"),
        (_statistic_row, "reason", "also not computed"),
    ],
)
def test_a_member_a_row_may_not_carry_is_refused_at_that_member_and_not_at_its_row(
    make_row: Callable[[], dict[str, object]], member: str, value: object
) -> None:
    """The pointer of a refusal names the forbidden member itself, so a reader is told which field to remove."""
    row = make_row()
    row[member] = value
    with pytest.raises(RecordError) as refusal:
        validate_record(_record(row))
    assert str(refusal.value).startswith(f"validation record at /rows/0/{member}:")


def test_a_member_the_schema_does_not_define_is_refused_at_its_name_everywhere() -> None:
    """An unexpected member of the record, of a row and of a nested object is refused naming its own pointer."""
    document = _record(_statistic_row())
    document["verdict"] = "pass"
    _refused_at(document, "/verdict")
    row = _statistic_row()
    row["passed"] = True
    _refused_at(_record(row), "/rows/0/passed")
    row = _descriptive_test_row()
    row["method_identity"] = {"side": "current", "divergences": [], "notes": "x"}
    _refused_at(_record(row), "/rows/0/method_identity/notes")


# ---- the replication summary: no count of rejections without its denominator --------------------------------------


def test_a_replication_summary_publishes_a_rejection_count_only_with_the_eligible_count_beside_it() -> None:
    """A summary with eligible replicates states its rejection count and rate; none eligible forbids both."""
    row = _descriptive_test_row()
    summary = _replication_summary()
    del summary["rejection_count"]
    row["replication_summary"] = summary
    _refused_at(_record(row), "/rows/0/replication_summary/rejection_count")

    summary = _replication_summary()
    del summary["rate"]
    row["replication_summary"] = summary
    _refused_at(_record(row), "/rows/0/replication_summary/rate")

    summary = _replication_summary(eligible=0, reason="no replicate was eligible")
    row["replication_summary"] = summary
    with pytest.raises(RecordError, match=r"validation record at /rows/0/replication_summary(/[^:]*)?:"):
        validate_record(_record(row))

    summary = _replication_summary(reason="not expected when replicates are eligible")
    row["replication_summary"] = summary
    _refused_in(_record(row), "/rows/0/replication_summary")

    row["replication_summary"] = {
        key: value
        for key, value in _replication_summary(eligible=0).items()
        if key not in ("rejection_count", "rate", "rate_interval")
    }
    _refused_at(_record(row), "/rows/0/replication_summary/reason")


@pytest.mark.parametrize(
    "design",
    [
        {"conditional_independence": False, "one_rejection_probability": True},
        {"conditional_independence": True, "one_rejection_probability": False},
    ],
)
def test_a_rate_interval_is_refused_unless_the_replicates_are_independent_with_one_rejection_probability(
    design: dict[str, bool],
) -> None:
    """A binomial-style interval is published only for replicates the design states independent and identical."""
    row = _descriptive_test_row()
    summary = _replication_summary()
    summary["replicate_design"] = {"description": "dependent replicates", **design}
    row["replication_summary"] = summary
    with pytest.raises(RecordError, match=r"/rows/0/replication_summary/replicate_design/"):
        validate_record(_record(row))
    del summary["rate_interval"]
    validate_record(_record(row))


# ---- the record carries no run verdict ---------------------------------------------------------------------


def test_the_record_document_states_the_absence_of_a_run_verdict() -> None:
    """The composed document carries the header, the one decision rule and each comparison kind's eligibility."""
    document = _record(_statistic_row())
    assert document["schema_name"] == SCHEMA_NAME == "generator-validation.validation-results"
    assert document["schema_version"] == SCHEMA_VERSION == 1
    assert document["carries_run_verdict"] is CARRIES_RUN_VERDICT is False
    assert document["decision_rule"] == DECISION_RULE
    assert document["comparison_kinds"] == eligibility_document()
    assert set(document["comparison_kinds"]) == set(COMPARISON_KINDS)  # type: ignore[arg-type]
    validate_record(document)


def test_a_record_claiming_a_run_verdict_or_stating_another_decision_rule_is_refused() -> None:
    """The schema pins the no-verdict header, so a writer cannot publish a record that carries a verdict."""
    document = _record(_statistic_row())
    document["carries_run_verdict"] = True
    _refused_at(document, "/carries_run_verdict")
    document = _record(_statistic_row())
    document["decision_rule"] = "the run passes when every cell passes"
    _refused_at(document, "/decision_rule")
    document = _record(_statistic_row())
    document["schema_version"] = 2
    _refused_at(document, "/schema_version")
    document = _record(_statistic_row())
    document["schema_name"] = "something.else"
    _refused_at(document, "/schema_name")


def test_no_key_the_schema_admits_reads_as_a_run_pass_or_fail() -> None:
    """Every property the schema defines, at any depth, is free of verdict wording beyond the `carries_run_verdict` pin."""
    names: set[str] = set()

    def collect(node: object) -> None:
        if isinstance(node, dict):
            properties = node.get("properties")
            if isinstance(properties, dict):
                names.update(properties)
            for value in node.values():
                collect(value)
        elif isinstance(node, list):
            for value in node:
                collect(value)

    collect(schema_document())
    offenders = {
        name
        for name in names
        if any(word in name.lower() for word in ("pass", "fail", "verdict")) and name != "carries_run_verdict"
    }
    assert offenders == set()


def test_each_comparison_kind_embeds_its_eligibility_statement_exactly_once() -> None:
    """A record missing a kind's statement, or with an empty field of it, is refused at that statement."""
    document = _record()
    del document["comparison_kinds"]["yearly_counts"]  # type: ignore[attr-defined]
    _refused_at(document, "/comparison_kinds/yearly_counts")
    document = _record()
    document["comparison_kinds"]["yearly_counts"]["population"] = ""  # type: ignore[index]
    _refused_at(document, "/comparison_kinds/yearly_counts/population")
    document = _record()
    document["comparison_kinds"]["extra_kind"] = copy.deepcopy(document["comparison_kinds"]["yearly_counts"])  # type: ignore[index]
    _refused_at(document, "/comparison_kinds/extra_kind")


# ---- validate before any byte is written -------------------------------------------------------


def test_the_shipped_schema_is_a_valid_draft_2020_12_document_with_the_pinned_identity() -> None:
    """The shipped file parses, declares draft 2020-12 and is accepted as a schema by the library."""
    document = schema_document()
    assert document["$schema"] == "https://json-schema.org/draft/2020-12/schema"
    jsonschema.Draft202012Validator.check_schema(document)
    assert document["properties"]["schema_name"] == {"const": SCHEMA_NAME}  # type: ignore[index]
    assert document["properties"]["schema_version"] == {"const": SCHEMA_VERSION}  # type: ignore[index]


def test_schema_document_returns_a_fresh_copy_each_call() -> None:
    """Mutating one returned document cannot change the document the writer validates against."""
    first = schema_document()
    first["properties"]["carries_run_verdict"] = {"const": True}  # type: ignore[index]
    assert schema_document()["properties"]["carries_run_verdict"]["const"] is False  # type: ignore[index]
    _refused_at({**_record(), "carries_run_verdict": True}, "/carries_run_verdict")


def test_the_writer_writes_a_valid_record_as_sorted_two_space_json_with_one_trailing_newline(tmp_path: Path) -> None:
    """The written file parses back to the record and its bytes are the sorted, indented, newline-ended form."""
    path = tmp_path / "validation_results.json"
    rows = [_descriptive_test_row(), _statistic_row()]
    write_validation_results(path, rows)
    text = path.read_text(encoding="utf-8")
    document = json.loads(text)
    assert document == record_document(rows)
    assert text.endswith("}\n") and not text.endswith("\n\n")
    assert text == json.dumps(document, indent=2, sort_keys=True) + "\n"
    assert [row["row_kind"] for row in document["rows"]] == ["test", "statistic"]


def test_two_writes_of_the_same_rows_are_byte_identical_whatever_the_key_order_of_the_rows(tmp_path: Path) -> None:
    """The bytes depend on the rows' content and their order, never on the order their keys were inserted."""
    rows = [_descriptive_test_row(), _statistic_row()]
    reordered = [dict(reversed(list(row.items()))) for row in rows]
    first, second = tmp_path / "a.json", tmp_path / "b.json"
    write_validation_results(first, rows)
    write_validation_results(second, reordered)
    assert first.read_bytes() == second.read_bytes()
    swapped = tmp_path / "c.json"
    write_validation_results(swapped, rows[::-1])
    assert swapped.read_bytes() != first.read_bytes()


def test_an_invalid_record_is_refused_before_any_byte_is_written(tmp_path: Path) -> None:
    """No file is created for a refused record, and a file already at the path keeps its earlier content."""
    bad = _descriptive_test_row()
    bad["p_value"] = 0.5
    fresh = tmp_path / "fresh.json"
    with pytest.raises(RecordError, match=r"validation record at /rows/0(/[^:]*)?:"):
        write_validation_results(fresh, [bad])
    assert not fresh.exists()

    existing = tmp_path / "existing.json"
    write_validation_results(existing, [_statistic_row()])
    before = existing.read_bytes()
    with pytest.raises(RecordError):
        write_validation_results(existing, [bad])
    assert existing.read_bytes() == before


def test_write_record_validates_a_hand_built_record_and_accepts_a_path_as_text(tmp_path: Path) -> None:
    """The one writer validates a caller-built record too, so no other path publishes an unvalidated record."""
    document = _record(_statistic_row())
    document["carries_run_verdict"] = True
    target = tmp_path / "record.json"
    with pytest.raises(RecordError, match=r"/carries_run_verdict"):
        write_record(str(target), document)
    assert not target.exists()
    write_record(str(target), _record(_statistic_row()))
    assert json.loads(target.read_text(encoding="utf-8"))["rows"] == [_statistic_row()]


@pytest.mark.parametrize("value", [float("nan"), float("inf"), float("-inf")])
def test_a_non_finite_number_is_refused_at_its_pointer_and_never_written(tmp_path: Path, value: float) -> None:
    """NaN and infinities are not JSON; they are refused naming where they sit rather than written as bare tokens."""
    row = _statistic_row()
    row["value"] = value
    path = tmp_path / "record.json"
    with pytest.raises(RecordError, match=r"validation record at /rows/0/value: .* is not a finite JSON number"):
        write_validation_results(path, [row])
    assert not path.exists()


def test_a_value_json_cannot_carry_is_refused_at_its_pointer_with_escaped_keys() -> None:
    """A foreign object and a non-text key are refused naming their place, and `/` and `~` in a key are escaped."""
    row = _statistic_row()
    row["counts"] = {"a/b~c": object()}
    with pytest.raises(RecordError, match=r"validation record at /rows/0/counts/a~1b~0c: object is not a JSON value"):
        validate_record(_record(row))
    row = _statistic_row()
    row["counts"] = {1: 3}
    with pytest.raises(RecordError, match=r"object key 1 is not text"):
        validate_record(_record(row))


def test_a_tuple_in_a_row_is_written_as_a_json_array(tmp_path: Path) -> None:
    """A tuple where the schema expects an array validates and is written as an array."""
    row = _qualified_test_row()
    row["p_value_bound"] = (0.0, 1.0)
    path = tmp_path / "record.json"
    write_validation_results(path, [row])
    assert json.loads(path.read_text(encoding="utf-8"))["rows"][0]["p_value_bound"] == [0.0, 1.0]


def test_a_row_that_is_not_a_mapping_is_refused_at_its_index() -> None:
    """The document builder refuses a row that is not an object, naming its index."""
    with pytest.raises(RecordError, match=r"validation record at /rows/1: a row is a JSON object"):
        record_document([_statistic_row(), "not a row"])  # type: ignore[list-item]


def test_a_record_that_is_not_an_object_is_refused_at_the_root() -> None:
    """A document that is a list names the root pointer."""
    _refused_at([], "/")


def test_record_document_copies_its_rows() -> None:
    """The document holds its own row objects, so a later change to a caller's row does not alter it."""
    row = _statistic_row()
    document = record_document([row])
    row["status"] = "not computed"
    assert document["rows"][0]["status"] == "computed"  # type: ignore[index]


# ---- the contributor composition contract -------------------------------------------------------------------------


class _Contributor:
    """A contributor recording each call, returning fixed rows and report items."""

    def __init__(self, rows: object, items: object, log: list[tuple[str, object, object]], name: str) -> None:
        self._rows, self._items, self._log, self._name = rows, items, log, name

    def contribute(self, inputs: object, generators: object) -> tuple[object, object]:
        self._log.append((self._name, inputs, generators))
        return self._rows, self._items


def test_contributions_compose_in_the_fixed_list_order_each_called_once_with_the_same_arguments() -> None:
    """Rows and report items follow the contributor list, and the order is reversed only by reversing the list."""
    log: list[tuple[str, object, object]] = []
    first = _Contributor([_statistic_row()], ["figure-1"], log, "first")
    second = _Contributor(
        iter([_descriptive_test_row(), _not_tested_row()]), iter(["figure-2", "figure-3"]), log, "second"
    )
    inputs, generators = object(), object()

    rows, items = compose_contributions([first, second], inputs, generators)

    assert [row["row_kind"] for row in rows] == ["statistic", "test", "test"]
    assert items == ("figure-1", "figure-2", "figure-3")
    assert log == [("first", inputs, generators), ("second", inputs, generators)]
    assert isinstance(rows, tuple) and isinstance(items, tuple)

    reversed_log: list[tuple[str, object, object]] = []
    third = _Contributor([_statistic_row()], ["figure-1"], reversed_log, "first")
    fourth = _Contributor([_descriptive_test_row()], ["figure-2"], reversed_log, "second")
    swapped_rows, swapped_items = compose_contributions([fourth, third], inputs, generators)
    assert [row["row_kind"] for row in swapped_rows] == ["test", "statistic"]
    assert swapped_items == ("figure-2", "figure-1")
    assert [entry[0] for entry in reversed_log] == ["second", "first"]


def test_composed_rows_validate_and_publish_through_the_one_writer(tmp_path: Path) -> None:
    """Rows a contributor returns go through the writer unchanged and the record carries them in order."""
    log: list[tuple[str, object, object]] = []
    contributors = [
        _Contributor([_descriptive_test_row()], [], log, "a"),
        _Contributor([_statistic_row()], [], log, "b"),
    ]
    rows, _ = compose_contributions(contributors, None, None)
    path = tmp_path / "validation_results.json"
    write_validation_results(path, rows)
    assert json.loads(path.read_text(encoding="utf-8"))["rows"] == [_descriptive_test_row(), _statistic_row()]


def test_no_contributors_compose_to_no_rows_and_no_items() -> None:
    """The empty list is the registered contributor list before any contributor exists, and it is not an error."""
    assert compose_contributions([], object(), object()) == ((), ())


def test_a_plain_callable_is_accepted_as_a_contributor() -> None:
    """A function with the `contribute` signature stands as a contributor."""
    seen: list[tuple[object, object]] = []

    def contribute(inputs: object, generators: object) -> tuple[list[dict[str, object]], list[object]]:
        seen.append((inputs, generators))
        return [_statistic_row()], ["item"]

    rows, items = compose_contributions([contribute], "in", "gen")
    assert seen == [("in", "gen")]
    assert rows == (_statistic_row(),) and items == ("item",)


class _NotAContributor:
    contribute = "not callable"


@pytest.mark.parametrize(
    ("contributor", "message"),
    [
        (object(), r"contributor 1 is .*contribute\(inputs, generators\)"),
        (_NotAContributor(), r"contributor 1 is .*contribute\(inputs, generators\)"),
        (lambda inputs, generators: [_statistic_row()], r"contributor 1 returned .*\(rows, report items\)"),
        (lambda inputs, generators: ([_statistic_row()],), r"contributor 1 returned .*\(rows, report items\)"),
        (lambda inputs, generators: ([], [], []), r"contributor 1 returned .*\(rows, report items\)"),
        (lambda inputs, generators: ("abc", []), r"contributor 1 returned rows 'abc'"),
        (lambda inputs, generators: (_statistic_row(), []), r"contributor 1 returned rows"),
        (lambda inputs, generators: (None, []), r"contributor 1 returned rows None"),
        (lambda inputs, generators: ([], "abc"), r"contributor 1 returned report items 'abc'"),
        (lambda inputs, generators: ([], {"a": 1}), r"contributor 1 returned report items"),
        (lambda inputs, generators: ([], 3), r"contributor 1 returned report items 3"),
        (lambda inputs, generators: (["not a row"], []), r"contributor 1 contributed row 'not a row'"),
    ],
)
def test_a_malformed_contributor_is_refused_naming_its_index(contributor: object, message: str) -> None:
    """A contributor that is not callable, or returns another shape, is refused naming its place in the list."""
    good = _Contributor([_statistic_row()], [], [], "good")
    with pytest.raises(RecordError, match=message):
        compose_contributions([good, contributor], None, None)  # type: ignore[list-item]


def test_composed_rows_are_independent_copies_of_the_contributor_rows() -> None:
    """The composition hands back plain row copies, so a later change to a contributor's row leaves the record alone."""
    row = _statistic_row()
    rows, _ = compose_contributions([_Contributor([row], [], [], "a")], None, None)
    row["status"] = "not computed"
    assert rows[0]["status"] == "computed"
