"""Check the pooling ruling: a document of rulings alone, the ruling's own fields, and the stop that reads one.

Three facts make this capability, and each is checked here rather than through a surface that would mask
which of the two fired.

- A selection document may hold a pooling table and NO selection. The two halves of a selection are
  written together or not at all, so this one shape exists so that a pooling decision can be recorded
  before any model is chosen; the artifact says so through `readiness`, and the preparation step
  reads that fact rather than the file's existence.
- A ruling is keyed by STATISTIC, holds the decision's own words and its writer, and refuses a key
  outside the identifier charset and a field value that states nothing.
- The run's stop reads the RULING, not a fit: a document holding the fit and no ruling stops the run, and
  a document holding the ruling continues it even where it holds no fit at all.

Every check names the wrong implementation it is red under, because a check that cannot fail for the
reason it claims constrains nothing.

Invocation isolation. Every test here is NEW CAPABILITY over a form this turn adds, so the pre-change tree
holds no such table to write and no reader that consults one: there, a document carrying `pooling` is
refused as an unnamed key and the stop asks about fits, so all three facts read the other way. The
discrimination arm therefore applies, and each test's `Killed by:` names a change to what the code DOES
on that test's input.

The names are imported from `multidriver_swg.run_configuration` for the artifact and from the module for
the stop, because each is the surface its own callers use.
"""

from __future__ import annotations

import dataclasses
from pathlib import Path
from types import MappingProxyType

import pytest

import multidriver_swg.workflow.pre_run as pre_run
from multidriver_swg.run_configuration import PoolingRuling, SeedOrigin, SelectionArtifactError, load_selection
from multidriver_swg.run_configuration.main_configuration import MainConfiguration
from multidriver_swg.run_configuration.selection_artifact import (
    SelectionArtifact,
)
from multidriver_swg.workflow.end_of_run import END_OF_RUN_RECORD
from multidriver_swg.workflow.pre_run import compute_targets, prepare_run
from multidriver_swg.workflow.ruling_stop import missing_entries
from multidriver_swg.workflow.run_start import RUN_START_FILE, read_run_start
from tests.workflow.conftest import PROJECT, Estate, ToolkitCopy, bind_three_keys, committed_copy

# The statistic every fixture rules on, and the two marginal fits the fixtures select. The event class is
# there because a fit identifier names one; the ruling is keyed by the statistic alone, which is the fact
# the last test below exercises from the other side.
STATISTIC = "rainfall_depth"
MARGINAL = "compound.rainfall_depth.gamma.identity"
OTHER_MARGINAL = "compound.surge_height.lognormal.identity"
DECISION = "pooled over the events of one instrument record"

_SELECTION_HALVES = f"""selection = ["{MARGINAL}", "{OTHER_MARGINAL}"]

[copula_input]
copula_input_values = "rank"

[[dependence]]
event_class = "compound"
marginals = ["{MARGINAL}", "{OTHER_MARGINAL}"]

[dependence.fit_setting]
selection_criterion = "aic"
parametric_method = "mle"
tree_criterion = "tau"
select_trunc_lvl = true
"""

# The one seed origin the fixtures' stamps carry: the run seed and the key a drawing rule of this run
# would record, so a stamp here is the shape a run writes rather than an integer the form refuses.
_SEED = SeedOrigin(run_seed=1, spawn_key=(458101277, 1142124451), wildcards=(), bit_generator="PCG64")

_STAMP_SEEDS = """
[stamp.inputs]
source = "test"

[stamp.seeds.swg]
run_seed = 1
spawn_key = [458101277, 1142124451]
wildcards = {}
bit_generator = "PCG64"
extensions = []
"""

_STAMP_IDENTITY = """
[stamp.identities.swg]
system = "swg"
implementation = "vine"
code_version = "0"
package_versions = { numpy = "2.4.6" }
"""

_RULING = f"""
[pooling.{STATISTIC}]
decision = "{DECISION}"
writer = "user"
justification = "one population, one gauge"
"""

# A document of rulings alone, as a person writes one by hand: a stamp naming energy for the run and no
# producer, a pooling table, and neither half of a selection.
RULINGS_ONLY_TOML = f"""rule = "modelled-selection:4"
{_STAMP_SEEDS}
[stamp.identities]
{_RULING}"""

# The same document holding both halves of a selection beside the ruling: the shape a resumed run reads
# once a person has answered the pooling question the first run stopped on.
RULED_SELECTION_TOML = f"""rule = "modelled-selection:4"
{_SELECTION_HALVES}
{_STAMP_SEEDS}
{_STAMP_IDENTITY}
{_RULING}"""

# A selection with no answer to the pooling question, which is every document a run has written so far.
UNRULED_SELECTION_TOML = f"""rule = "modelled-selection:4"
{_SELECTION_HALVES}
{_STAMP_SEEDS}
{_STAMP_IDENTITY}"""

# One half of a selection written without the other: what a writer produces by deleting a block rather
# than by choosing not to hold a selection.
SELECTION_WITHOUT_DEPENDENCE_TOML = f"""rule = "modelled-selection:4"
selection = ["{MARGINAL}", "{OTHER_MARGINAL}"]
[copula_input]
copula_input_values = "rank"
{_STAMP_SEEDS}
{_STAMP_IDENTITY}"""

_SWG_IDENTITY = {
    "system": "swg",
    "implementation": "vine",
    "code_version": "0",
    "package_versions": {"numpy": "2.4.6"},
}


def _stamp(identities: dict[str, object] | None = None) -> dict[str, object]:
    """One shape-valid stamp: inputs and a seed always, and the identities a test names or none at all."""
    return {
        "inputs": {"source": "test"},
        "seeds": {"swg": _SEED.to_document()},
        "identities": {} if identities is None else identities,
    }


def _ruling(**overrides: object) -> dict[str, object]:
    """One well-formed ruling, so a test states only the field it is proving something about."""
    ruling: dict[str, object] = {
        "decision": DECISION,
        "writer": "user",
        "justification": "one population, one gauge",
    }
    ruling.update(overrides)
    return ruling


def _rulings_only_document(**overrides: object) -> dict[str, object]:
    """One well-formed document of rulings alone, in the shape `tomllib` yields for it."""
    document: dict[str, object] = {
        "rule": "modelled-selection:4",
        "pooling": {STATISTIC: _ruling()},
        "stamp": _stamp(),
    }
    document.update(overrides)
    return document


def _selection_document(**overrides: object) -> dict[str, object]:
    """One well-formed document holding a selection: two marginal fits, their joint model, and a producer."""
    document: dict[str, object] = {
        "rule": "modelled-selection:4",
        "copula_input": {"copula_input_values": "rank"},
        "selection": [MARGINAL, OTHER_MARGINAL],
        "dependence": [
            {
                "event_class": "compound",
                "marginals": [MARGINAL, OTHER_MARGINAL],
                "fit_setting": {
                    "selection_criterion": "aic",
                    "parametric_method": "mle",
                    "tree_criterion": "tau",
                    "select_trunc_lvl": True,
                },
            }
        ],
        "stamp": _stamp({"swg": dict(_SWG_IDENTITY)}),
    }
    document.update(overrides)
    return document


def _estate(tmp_path: Path, toolkit: ToolkitCopy) -> Estate:
    """Write a full estate — the three keys' directories, the declaration, the configuration — and return it.

    The workflow fixtures are declared beside the workflow tests, and this module is not one of them, so it
    builds the same estate from the same helpers rather than borrowing a fixture it cannot see.
    """
    root = tmp_path / "estate"
    project_directory = root / "projects" / "smoke"
    project_directory.mkdir(parents=True)
    (root / "config").mkdir(parents=True)
    run_output = tmp_path / "run"
    run_output.mkdir()

    bindings = root / "config" / "paths_test.toml"
    bindings.write_text(
        f'rule = "path-bindings:1"\n\n[paths]\n"{PROJECT}.project_directory" = "{project_directory}"\n',
        encoding="utf-8",
    )
    (project_directory / "toolkit_revision.toml").write_text(
        f'rule = "toolkit-revision:1"\ncommit = "{toolkit.commit}"\n', encoding="utf-8"
    )
    configuration = root / "config" / "run.toml"
    configuration.write_text(
        'rule = "main-configuration:1"\n'
        f'estate_root = "{root}"\n'
        'bindings = "config/paths_test.toml"\n'
        f'project = "{PROJECT}"\n'
        'mode = "local"\n'
        "seed = 12345\n\n[local]\ncores = 1\n"
        '\n[event_occurrence_modelling]\nyear_start = "01-01"\nmissing_day_limit = 10\nsynthetic_years = 1000\nreserve = 0.5\ndraw_limit = 1000000\n\n[marginal_distribution_fitting]\n'
        'fit_metric_set = "legacy-scales"\n'
        'gof_pvalue_calibration = "legacy-screen"\n'
        "pvalue_thresholds = [0.05, 0.1]\n",
        encoding="utf-8",
    )
    return Estate(
        root=root,
        project_directory=project_directory,
        configuration=configuration,
        bindings=bindings,
        run_output=run_output,
    )


def _prepare(estate: Estate, toolkit: ToolkitCopy, monkeypatch: pytest.MonkeyPatch):
    """Run the preparation step as the command would, with the revision gate pointed at the committed copy."""
    monkeypatch.setattr(pre_run, "running_package_directory", lambda: toolkit.package)
    return prepare_run(MainConfiguration.load(estate.configuration), estate.configuration)


def test_a_document_of_rulings_alone_loads_and_returns_the_ruling_it_records(tmp_path):
    """Property: a document holding a pooling table and neither a selection nor a dependence block loads through the file reader; `readiness` is `none`; `pooling_ruling` returns the ruling's own words for the statistic it names and `None` for one it does not; and the mapping route yields the same facts.

    Class: the rulings-only shape, read from a file and constructed from a mapping.
    Why it is required: this is the one document shape that lets a pooling decision be recorded before any
    model exists, and an artifact that read it as a selection — or that could not read it at all — would
    make the decision unrecordable and the run unresumable.
    Reachability: two routes are exercised — the TOML reader and the constructor — so the file form and the
    mapping form are shown to carry the same facts rather than one of them only.
    Both-states anchor: the same call answers with a ruling for the statistic the table names and with
    `None` for one it does not, so what separates them is the lookup key and not the document.
    Killed by: refusing a document with no selection; answering `readiness` other than `none` for one; returning
    a default ruling for an unnamed statistic; or returning the document's raw table.
    Second correct implementation: a lookup into a frozen mapping built in the constructor — the test
    asserts the carried values, never the storage.
    Not established: that the decision says anything true about the data; this checks the form.
    """

    path = tmp_path / "selection.toml"
    path.write_text(RULINGS_ONLY_TOML, encoding="utf-8")

    loaded = load_selection(path)
    built = SelectionArtifact(_rulings_only_document())

    for artifact in (loaded, built):
        assert artifact.readiness == "none"
        assert artifact.fits == ()
        assert artifact.dependence == ()
        ruling = artifact.pooling_ruling(STATISTIC)
        assert isinstance(ruling, PoolingRuling)
        assert ruling.statistic == STATISTIC
        assert ruling.decision == DECISION
        assert ruling.writer == "user"
        assert ruling.justification == "one population, one gauge"
        assert artifact.pooling_ruling("surge_height") is None


def test_a_selection_with_no_dependence_block_loads_at_the_marginals_readiness(tmp_path):
    """Property: a document holding a `selection` and no `dependence` block loads, through the file reader as through the constructor, at readiness `marginals`, holding its fits and no joint model.

    Class: the marginal fits chosen and the joint fit setting not (the readiness states).
    Why it is required: the joint half references the marginal half and not the reverse, so the state where
    the marginals are chosen first is a state a run has to be able to load, and refusing it would send the
    writer back to invent a joint model before it is chosen.
    Reachability: both routes are exercised, so the file form and the mapping form carry the same facts.
    Both-states anchor: the same document WITH the block is `complete` in the test above, so what separates
    them is the block's presence.
    Killed by: refusing a selection without a dependence block; or reading it as `complete`.
    Second correct implementation: the readiness computed from the parsed collections — the test asserts
    the carried readiness, the fits and the empty dependence.
    """

    path = tmp_path / "selection.toml"
    path.write_text(SELECTION_WITHOUT_DEPENDENCE_TOML, encoding="utf-8")

    document = _selection_document()
    del document["dependence"]

    for artifact in (load_selection(path), SelectionArtifact(document)):
        assert artifact.readiness == "marginals"
        assert [str(fit) for fit in artifact.fits] == [MARGINAL, OTHER_MARGINAL]
        assert artifact.dependence == ()


@pytest.mark.parametrize(
    "statistic",
    ["rainfall depth", "rainfall.depth", "rain-fall+depth", "rainfall=depth", "rainfall(depth)", ""],
)
def test_a_ruling_key_outside_the_statistic_charset_is_refused_naming_the_field(statistic: str):
    """Property: a pooling key that is not one segment of letters, digits, `_` and `-` is refused naming the statistic, and the document is not built.

    Class: six keys, each carrying one separator the charset refuses — the dots, `+` and `=` that would
    re-partition or smuggle a value, a parenthesis, and the empty key.
    Why it is required: the key is what the stop looks a licence entry up by, so a key that is not a
    statistic is a ruling nothing can ever find — written, maintained and never read.
    Reachability: each member differs from the admitted key in one character or in emptiness.
    Both-states anchor: the fixture's own `rainfall_depth` key builds in every other test in this module,
    so the refusal is attributable to the key's spelling.
    Killed by: checking only that the key is text; or checking the charset with a search rather than a full
    match, which admits a leading or trailing separator.
    Second correct implementation: the identifier module's own segment test — the test asserts the class
    and that the message names the field.
    """

    with pytest.raises(SelectionArtifactError) as refused:
        SelectionArtifact(_rulings_only_document(pooling={statistic: _ruling()}))

    assert "statistic" in str(refused.value)
    if statistic:
        assert repr(statistic) in str(refused.value)


@pytest.mark.parametrize(
    ("field_name", "value"), [("decision", ""), ("decision", "   "), ("writer", ""), ("writer", "  ")]
)
def test_an_empty_decision_or_writer_is_refused_naming_the_field(field_name: str, value: str):
    """Property: a ruling whose `decision` or `writer` is empty or blank is refused naming that field, while the same field carrying text is admitted.

    Class: the two required fields, each empty and each whitespace-only.
    Why it is required: the ruling exists so that a stopped run has an answer, and an empty one is the state
    the run was already in — read as a ruling, it would let the merge proceed on nothing.
    Reachability: each member differs from the admitted fixture in one field's value.
    Both-states anchor: the fixture's own values are admitted in every other test here, so what separates
    them is the field's content.
    Killed by: testing truthiness only, which admits a blank string; or naming the table rather than the
    field, which sends the reader to the wrong line.
    Second correct implementation: one non-empty-text check per field — the test asserts the class and the
    field's name in the message.
    """

    with pytest.raises(SelectionArtifactError) as refused:
        SelectionArtifact(_rulings_only_document(pooling={STATISTIC: _ruling(**{field_name: value})}))

    assert field_name in str(refused.value)


@pytest.mark.parametrize("field_name", ["decision", "writer"])
def test_a_ruling_missing_a_required_field_is_refused_naming_it(field_name: str):
    """Property: a ruling omitting `decision` or `writer` is refused at load time naming the omitted field.

    Class: each of the two required fields, omitted.
    Why it is required: a reader that read the fields it found and defaulted the rest would accept a ruling
    that states no decision; the repair is the writer's, so the message must name the line to add.
    Reachability: each member omits exactly one field of an otherwise conforming ruling.
    Both-states anchor: the fixture's ruling with both fields is admitted everywhere else in this module.
    Killed by: `entry.get("decision")` followed by a truth test that never names the field; or raising the
    artifact's root with no text.
    Second correct implementation: a membership test over the required fields — the test asserts the class
    and the field's name.
    """

    ruling = _ruling()
    del ruling[field_name]

    with pytest.raises(SelectionArtifactError) as refused:
        SelectionArtifact(_rulings_only_document(pooling={STATISTIC: ruling}))

    assert field_name in str(refused.value)


def test_a_ruling_field_the_form_does_not_name_is_refused():
    """Property: a ruling carrying a fourth field — a test statistic above all — is refused naming that field.

    Class: one added field on an otherwise conforming ruling.
    Why it is required: the field a writer adds here is the number the decision was taken on, which changes
    on every re-fit; carried, it would be maintained and never read, and the document would look as though
    the decision rested on a value this form does not compare.
    Reachability: the member differs from the admitted ruling by exactly one added field with a plausible
    value under it.
    Both-states anchor: the same ruling without the field is admitted, so what separates them is the field.
    Killed by: reading the fields it knows and ignoring the rest.
    Second correct implementation: a set comparison over the entry's keys — the test asserts the class and
    the field's name.
    """

    with pytest.raises(SelectionArtifactError) as refused:
        SelectionArtifact(_rulings_only_document(pooling={STATISTIC: _ruling(p_value=0.03)}))

    assert "p_value" in str(refused.value)


def test_a_document_with_a_selection_and_no_pooling_table_holds_no_ruling():
    """Property: a document holding a selection and no pooling table loads, `pooling` is empty, and every statistic answers `None`.

    Class: the document every run has written so far — a selection with no answer to the pooling question.
    Why it is required: a reader that substituted a ruling for an absent table would answer the stop's
    question in the affirmative without anyone having decided anything.
    Reachability: the member is the conforming selection fixture, which carries no `pooling` key at all.
    Both-states anchor: the same document with one ruling added answers with that ruling in the test above.
    Killed by: defaulting an absent table to a permissive ruling; or refusing the document for the missing
    table, which would make every run impossible.
    Second correct implementation: `"pooling" not in document` returning an empty mapping — the test
    asserts the lookup's answers.
    """

    artifact = SelectionArtifact(_selection_document())

    assert artifact.readiness == "complete"
    assert artifact.pooling == {}
    assert artifact.pooling_ruling(STATISTIC) is None


def test_the_rulings_are_read_only_at_the_table_and_at_the_ruling():
    """Property: the artifact's `pooling` mapping refuses assignment, and a ruling it carries refuses assignment to any field.

    Class: the two write routes a consumer could take — into the table, and into a ruling it holds.
    Why it is required: a ruling edited after the document was validated is a decision the file does not
    record, and the stop's answer would then differ from what the file says on the next read.
    Reachability: both routes are attempted on the same artifact.
    Both-states anchor: the same two attempts succeed on a plain dict and a plain dataclass, so what
    separates them is the read-only wrapping rather than the attempt.
    Killed by: holding the parsed table instead of a proxy; or leaving the ruling mutable.
    Second correct implementation: any read-only mapping type — the test asserts the raised exception types.
    """

    artifact = SelectionArtifact(_rulings_only_document())
    ruling = artifact.pooling_ruling(STATISTIC)

    assert isinstance(artifact.pooling, MappingProxyType)
    with pytest.raises(TypeError):
        artifact.pooling[STATISTIC] = ruling
    assert isinstance(ruling, PoolingRuling)
    with pytest.raises(dataclasses.FrozenInstanceError):
        ruling.decision = "changed"


def test_missing_entries_is_met_by_a_ruling_and_not_by_a_fit():
    """Property: `missing_entries(["compound.rainfall_depth"], document)` is empty when the document rules `rainfall_depth`, is the entry itself when the document holds the fit and no ruling, and reports every entry when the document is absent.

    Class: the three states the stop distinguishes — ruled, selected but unruled, and no document at all.
    Why it is required: the licence gates whether the stage's samples may be pooled, so a fit says which
    model was chosen and nothing about that decision; reading the fit would let the merge proceed on a
    question nobody answered.
    Reachability: the unruled member holds the fit the entry names, so the entry cannot be reported for
    want of the fit; the ruled member holds it too, so only the ruling separates the two.
    Both-states anchor: the two documents differ by exactly the pooled table's presence, and the answers
    differ with it.
    Killed by: matching a fit's event class and statistic, as the previous reading did; returning an empty
    tuple for a document with no ruling; or returning an empty tuple for `None`.
    Second correct implementation: a lookup of the statistic behind every entry — the test asserts the
    reported entries and their order.
    """

    unruled = SelectionArtifact(_selection_document())
    ruled = SelectionArtifact(_selection_document(pooling={STATISTIC: _ruling()}))

    assert missing_entries(("compound.rainfall_depth",), unruled) == ("compound.rainfall_depth",)
    assert missing_entries(("compound.rainfall_depth",), ruled) == ()
    assert missing_entries(("compound.rainfall_depth", "compound.surge_height"), ruled) == ("compound.surge_height",)
    assert missing_entries(("compound.rainfall_depth",), None) == ("compound.rainfall_depth",)


def test_a_ruling_alone_meets_an_entry_that_names_no_fit_the_document_holds():
    """Property: a document of rulings alone meets the licence entry whose statistic it rules, even though it holds no fit at all, and the entry's event class does not enter the lookup.

    Class: the rulings-only document against an entry whose event class the document never mentions.
    Why it is required: the ruling is keyed by the statistic, so a decision taken before any model exists
    has to satisfy the entry it answers; an implementation that also asked for a fit would make the
    rulings-only shape unable to unblock anything, which is the whole point of admitting it.
    Reachability: the document holds no selection and no dependence block, so no fit can satisfy the entry.
    Both-states anchor: the same entry over an unruled selection document is reported missing in the test
    above, so what separates the two answers is the ruling.
    Killed by: looking the entry up by its whole `event_class.statistic` text, which no key can match.
    Second correct implementation: the statistic read from the entry at its one dot — the test asserts the
    reported entries.
    """

    artifact = SelectionArtifact(_rulings_only_document())

    assert missing_entries(("compound.rainfall_depth",), artifact) == ()
    assert missing_entries(("rain_only.rainfall_depth",), artifact) == ()
    assert missing_entries(("compound.surge_height",), artifact) == ("compound.surge_height",)


def test_the_preparation_records_a_rulings_only_document_path_with_the_kept_absent_state_and_the_shortened_list(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Property: with a document holding rulings alone, the preparation step records the document's path, the `kept-absent` judgement state and the shortened target list.

    Class: a full estate over a committed copy, with a rulings-only document at the selection key's path.
    Why it is required: the path is what tells the operator which file to answer in, and the shortened list
    is what keeps the judgement rows out of a run that has nothing to model — a step that read the file's
    existence as a selection would schedule them and then read a document with no fits.
    Reachability: the document exists and is read, so the path's presence and the selection's absence are
    both exercised in one call.
    Both-states anchor: the same estate prepared with a document that holds a selection records `present`
    and the full list in the test below, so what separates the records is the document's contents.
    Killed by: recording `None` for a document that exists; judging presence from the file's existence; or
    refusing the document for holding no selection.
    Second correct implementation: the artifact's own `readiness` read in either order against the
    path's existence — the test asserts the record's fields and its forwarded reader.
    """

    toolkit = committed_copy(tmp_path / "toolkit")
    estate = _estate(tmp_path, toolkit)
    selection_path = estate.project_directory / "selection.toml"
    selection_path.write_text(RULINGS_ONLY_TOML, encoding="utf-8")
    bind_three_keys(estate, selection_path)

    record = _prepare(estate, toolkit, monkeypatch)

    assert read_run_start(estate.run_output / RUN_START_FILE) == record
    assert record.selection == str(selection_path)
    assert record.judgement == "kept-absent"
    assert record.targets == compute_targets("none", False)
    assert "dependence_modelling/joint_model.json" not in record.targets
    assert END_OF_RUN_RECORD in record.targets


def test_the_preparation_records_a_selection_document_with_the_present_state_and_the_full_list(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Property: with a document holding a selection beside its ruling, the preparation step records the path, the `present` judgement state and the full target list.

    Class: the same estate and the same key, with a document holding both halves of a selection and a ruling.
    Why it is required: a document that holds a selection is what the judgement rows read, so the list must
    build them; and the run that stopped for want of a ruling resumes exactly by this route.
    Reachability: the document differs from the one above in containing a selection, so the fork is the
    document's contents rather than its path.
    Both-states anchor: the pair of tests over one estate shows the judgement state and the list following
    the selection's presence, with the path recorded in both.
    Killed by: reading the path's existence as `present` in both cases, which would leave the rulings-only
    case indistinguishable; or shortening the list for a document that holds a selection.
    Second correct implementation: the same two facts answered from one artifact — the test asserts the
    record's fields and the merge row's presence.
    """

    toolkit = committed_copy(tmp_path / "toolkit")
    estate = _estate(tmp_path, toolkit)
    selection_path = estate.project_directory / "selection.toml"
    selection_path.write_text(RULED_SELECTION_TOML, encoding="utf-8")
    bind_three_keys(estate, selection_path)

    record = _prepare(estate, toolkit, monkeypatch)

    assert read_run_start(estate.run_output / RUN_START_FILE) == record
    assert record.selection == str(selection_path)
    assert record.judgement == "present"
    assert record.targets == compute_targets("complete", False)
    assert "dependence_modelling/joint_model.json" in record.targets
