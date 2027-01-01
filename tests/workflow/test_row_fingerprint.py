"""Checks of the digest a row's non-file settings make, which the workflow file binds into the row's params.

Every case changes exactly ONE setting and asks whether the digest moved, because that is the whole property:
a row rebuilds when a setting IT declares changes, and stays built when a setting it never names changes. The
loaded configuration is the run's own loader wherever a case can use one, so the digest is checked against the
document the run-start record actually carries rather than against a shape this file restates; the record's
field form is stood in for by the two values below, because a record needs a prepared run to exist.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path

import pytest

from multidriver_swg.dispatch import SideSelection
from multidriver_swg.run_configuration.main_configuration import MainConfiguration, populate_pair_registry
from multidriver_swg.workflow.fingerprint import DIGEST_NAME, FingerprintError, row_fingerprint
from multidriver_swg.workflow.graph import GRAPH, GraphLookupError, RuleSpec, rule_named

#: A run's configuration with every key the form requires, so a case changes one value and loads the rest.
_STATED = (
    'rule = "main-configuration:1"\n'
    'estate_root = "{root}"\n'
    'bindings = "config/paths.toml"\n'
    'project = "estate.smoke"\n'
    'mode = "local"\n'
    "seed = {seed}\n"
    "\n[local]\ncores = 1\n"
    '\n[event_occurrence_modelling]\nyear_start = "{year_start}"\n'
    "missing_day_limit = {missing_day_limit}\nsynthetic_years = 1000\nreserve = 0.5\ndraw_limit = 1000000\n"
    '\n[marginal_distribution_fitting]\nfit_metric_set = "legacy-scales"\n'
    'gof_pvalue_calibration = "legacy-screen"\npvalue_thresholds = [0.05, 0.1]\n'
)


def _configuration(
    tmp_path: Path, *, seed: int = 12345, year_start: str = "01-01", missing_day_limit: int = 10
) -> MainConfiguration:
    """Write one run's configuration under `tmp_path` and load it, so a case states one setting and reads it back."""
    path = tmp_path / "run.toml"
    path.write_text(
        _STATED.format(root=tmp_path / "estate", seed=seed, year_start=year_start, missing_day_limit=missing_day_limit),
        encoding="utf-8",
    )
    return MainConfiguration.load(path)


@dataclass(frozen=True)
class _Tables:
    """A configuration's tables as the one-level document the digest resolves a read through."""

    document: dict[str, object]

    def to_document(self) -> dict[str, object]:
        """Return the tables as the run prepared them."""
        return self.document


@dataclass(frozen=True)
class _Record:
    """A run-start record's settings fields, which are all the digest reads of the record."""

    seed: int
    compute_system_tables: _Tables
    procedure_outcome: dict[str, str] = field(default_factory=dict)
    selection: str | None = None
    side_selection: SideSelection = field(default_factory=SideSelection)


def _declaring(name: str = "probe", *, table: str | None = None, reads: tuple[str, ...] = ()) -> RuleSpec:
    """Return a row that reads nothing but the settings it is given, so a case isolates one declaration."""
    return RuleSpec(
        name=name,
        system="probe-system",
        outputs=("probe.json",),
        configuration_table=table,
        configuration_reads=reads,
    )


def test_the_digest_is_labelled_and_ends_in_a_sha256(tmp_path: Path) -> None:
    """Property: the value states the payload's version and one sha256 digest, so a reader can tell them apart."""
    digest = row_fingerprint(_declaring(), _configuration(tmp_path))
    assert digest.startswith(DIGEST_NAME + ":")
    hexdigest = digest[len(DIGEST_NAME) + 1 :]
    assert len(hexdigest) == 64
    assert set(hexdigest) <= set("0123456789abcdef")


def test_a_field_of_the_rows_own_table_changes_its_digest() -> None:
    """Property: the row states a table, so a value in it is a setting the row reads."""
    row = _declaring(table="event_frequency_assessment")
    by_mle = _Record(seed=1, compute_system_tables=_Tables({"event_frequency_assessment": {"estimator": "mle"}}))
    unstated = _Record(seed=1, compute_system_tables=_Tables({}))
    assert row_fingerprint(row, by_mle) != row_fingerprint(row, unstated)


def test_a_table_the_row_does_not_name_leaves_its_digest_alone() -> None:
    """Property: a row digests the table it names, not every table the run was prepared with."""
    row = _declaring(table="event_frequency_assessment")
    alone = _Record(seed=1, compute_system_tables=_Tables({"event_frequency_assessment": {"estimator": "mle"}}))
    beside = _Record(
        seed=1,
        compute_system_tables=_Tables(
            {
                "event_frequency_assessment": {"estimator": "mle"},
                "event_occurrence_modelling": {"year_start": "07-01", "missing_day_limit": 400},
            }
        ),
    )
    assert row_fingerprint(row, alone) == row_fingerprint(row, beside)


def test_an_undeclared_foreign_setting_leaves_the_digest_alone_and_a_declared_one_moves_it(
    tmp_path: Path,
) -> None:
    """Property: a foreign read is digested only where the row declares it, so an undeclared dependency is silent."""
    row = _declaring(reads=("event_occurrence_modelling.year_start",))
    base = row_fingerprint(row, _configuration(tmp_path))
    undeclared = row_fingerprint(row, _configuration(tmp_path, missing_day_limit=400))
    declared = row_fingerprint(row, _configuration(tmp_path, year_start="07-01"))
    assert base == undeclared
    assert base != declared


def test_the_run_seed_changes_the_digest_of_a_row_that_reads_no_table(tmp_path: Path) -> None:
    """Property: the seed is a setting every row reads, so a seed change rebuilds a row that declares nothing."""
    assert row_fingerprint(_declaring(), _configuration(tmp_path)) != row_fingerprint(
        _declaring(), _configuration(tmp_path, seed=999)
    )


def test_two_rows_with_equal_settings_digest_differently(tmp_path: Path) -> None:
    """Property: the row's name is in the payload, so two rows holding one table stay two recipes."""
    configuration = _configuration(tmp_path)
    assert row_fingerprint(_declaring("one"), configuration) != row_fingerprint(_declaring("two"), configuration)


def test_a_declared_read_the_configuration_does_not_carry_is_refused(tmp_path: Path) -> None:
    """Property: a read nothing states is refused by name, because digesting a missing value silences the change."""
    configuration = _configuration(tmp_path)
    with pytest.raises(FingerprintError, match="missing_day_ceiling"):
        row_fingerprint(_declaring(reads=("event_occurrence_modelling.missing_day_ceiling",)), configuration)
    with pytest.raises(FingerprintError, match="dependence_modelling"):
        row_fingerprint(_declaring(reads=("dependence_modelling.copulas",)), configuration)


def test_the_dependence_outcome_moves_only_the_dependence_ids_rows_digest() -> None:
    """Property: the three procedure outcomes give three different fingerprints for `ids_dependence`, an absent outcome digests as interactive, and another ids row's fingerprint ignores the outcome.

    Class: the row declaring the dependence display input, another ids row with no display input, and the three outcomes plus an empty mapping.
    Why it is required: a called procedure reads the prepared selection document and a cold or interactive run does not, so a change between the three must rebuild the row that reads that outcome; every other row takes no display input and must not rerun for a setting it never reads.
    What kills it: omitting the outcome from the payload, moving every row's digest on any outcome change, or reading the route name instead of the recorded outcome.
    Second correct implementation: any payload that includes each display decision's outcome only for rows that declare it; the same four comparisons result.
    """
    dependence = rule_named("ids_dependence")
    other = rule_named("ids_marginals")

    def digest(row: RuleSpec, outcome: str | None) -> str:
        outcomes = {} if outcome is None else {"dependence": outcome}
        record = _Record(seed=1, compute_system_tables=_Tables({}), procedure_outcome=outcomes)
        return row_fingerprint(row, record)

    outcomes = ("interactive", "elected-not-called", "called")
    assert len({digest(dependence, outcome) for outcome in outcomes}) == 3
    assert digest(dependence, None) == digest(dependence, "interactive")
    assert len({digest(other, outcome) for outcome in outcomes}) == 1


def test_a_row_refuses_a_read_that_is_not_one_table_and_one_key() -> None:
    """Property: the read's grammar is one dot, so a row naming no table or a deeper path is refused."""
    with pytest.raises(GraphLookupError, match="event_occurrence_modelling"):
        _declaring(reads=("event_occurrence_modelling",))
    with pytest.raises(GraphLookupError, match="event_occurrence_modelling.year.start"):
        _declaring(reads=("event_occurrence_modelling.year.start",))


_SELECTION = """rule = "modelled-selection:4"
selection = ["combined.rainfall_depth.gamma.identity", "combined.surge_height.lognormal.identity"]

[copula_input]
copula_input_values = "rank"
m_out_bound_per_n = 0.5

[[dependence]]
event_class = "combined"
marginals = ["combined.rainfall_depth.gamma.identity", "combined.surge_height.lognormal.identity"]

[dependence.fit_setting]
selection_criterion = "aic"
parametric_method = "mle"
tree_criterion = "tau"
select_trunc_lvl = true

[[lag_supports]]
key = "rain"
class = "rain"
statistic = "rainfall_depth"

[pooling.rainfall_depth]
decision = "pool"
writer = "alice"
justification = "the radar product is short"

[justifications."selection.rainfall_depth"]
writer = "alice"
text = "chosen on the evidence"
choice = "combined.rainfall_depth.gamma.identity"

[frequency.rainfall_depth."1h"]
family = "gamma"
method = "annual-maxima"

[stamp.inputs]
source = "test"
"""


#: One value per compute-system table the graph's rows declare, with the two foreign keys `event_frequency_fit`
#: reads; a row whose table or read is absent is refused, and these cases vary the selection and the sides only.
_TABLE_DOCUMENT: dict[str, object] = {
    "observed_record_assembly": {"probe": 1},
    "combined_event_identification": {"probe": 1},
    "event_frequency_assessment": {"probe": 1},
    "event_occurrence_modelling": {"year_start": "01-01", "missing_day_limit": 10},
    "marginal_distribution_fitting": {"probe": 1},
    "dependence_modelling": {"probe": 1},
    "timeseries_synthesis": {"probe": 1},
    "reconciliation": {"probe": 1},
    "generator_validation": {"probe": 1},
    "monte_carlo_design_storms": {"probe": 1},
}


def _with_selection(tmp_path: Path, text: str = _SELECTION, name: str = "selection.toml") -> _Record:
    """A record naming a selection document written under `tmp_path`."""
    path = tmp_path / name
    path.write_text(text, encoding="utf-8")
    return _Record(seed=1, compute_system_tables=_Tables(dict(_TABLE_DOCUMENT)), selection=str(path))


def _fingerprints(record: _Record) -> dict[str, str]:
    return {rule.name: row_fingerprint(rule, record) for rule in GRAPH}


def test_a_changed_marginal_choice_moves_marginal_acceptance_and_no_row_above_it(tmp_path: Path) -> None:
    """Property: changing one entry of the selection's marginal fits changes the fingerprint of `marginal_acceptance` and of no row before it in the table.

    Why it is required: no row but the summary followed the selection document, so a changed
    marginal choice rebuilt nothing; the rows that read a selection part must digest its choice values.
    What kills it: digesting no part, digesting the whole document on every row, or reading the marginal
    choice on `combined_event_identification` (which reads only the frequency part and sits above it).
    """
    before = _with_selection(tmp_path)
    after = _with_selection(
        tmp_path,
        _SELECTION.replace("combined.surge_height.lognormal.identity", "combined.surge_height.gamma.identity"),
        "after.toml",
    )

    first, second = _fingerprints(before), _fingerprints(after)
    order = [rule.name for rule in GRAPH]
    changed = {name for name in order if first[name] != second[name]}

    assert "marginal_acceptance" in changed
    assert changed.isdisjoint(order[: order.index("marginal_acceptance")])


def test_a_changed_note_changes_no_rows_fingerprint(tmp_path: Path) -> None:
    """Property: a changed note, writer or stamp leaves every row's fingerprint unchanged.

    Why it is required: a note is not a choice; rebuilding a model row because somebody edited
    prose would rerun a fit nothing changed. What kills it: digesting the whole selection document, or a
    part value with its `justification` or `writer` kept.
    """
    before = _with_selection(tmp_path)
    after = _with_selection(
        tmp_path,
        _SELECTION.replace("the radar product is short", "another note entirely")
        .replace('writer = "alice"', 'writer = "bob"')
        .replace('source = "test"', 'source = "other"'),
        "after.toml",
    )

    assert _fingerprints(before) == _fingerprints(after)


def test_changing_a_pair_side_moves_exactly_the_rows_that_declare_the_pair(tmp_path: Path) -> None:
    """Property: switching one registered pair to its pre-refactor side changes the fingerprint of exactly the rows whose `side_pairs` name it.

    Why it is required: a row declares the method pairs it calls, so switching one rebuilds
    those rows and no others. What kills it: digesting every pair on every row, digesting none, or the
    fingerprint reading the wrong side of the selector.
    """
    populate_pair_registry()
    from multidriver_swg import pairs

    record = _Record(seed=1, compute_system_tables=_Tables(dict(_TABLE_DOCUMENT)), selection=None)
    base = _fingerprints(record)
    declaring = {pair: {rule.name for rule in GRAPH if pair in rule.side_pairs} for pair in pairs.registered_pairs()}
    assert any(declaring.values())

    for pair, expected in sorted(declaring.items()):
        switched = _Record(
            seed=1,
            compute_system_tables=_Tables(dict(_TABLE_DOCUMENT)),
            selection=None,
            side_selection=SideSelection(per_pair={pair: pairs.PRE_REFACTOR}),
        )
        after = _fingerprints(switched)
        changed = {name for name in base if base[name] != after[name]}
        assert changed == expected, pair
