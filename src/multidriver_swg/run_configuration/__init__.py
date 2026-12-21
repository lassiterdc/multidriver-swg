"""Run configuration: the settings a stochastic weather generation run is given, and the seed contract.

This package holds the configuration a run is described by. Its first component is the seed
contract, which decides where a run's randomness comes from: every stochastic function takes a
required `numpy.random.Generator` named `rng`. The names below are re-exported from
`seed_contract` so a sibling imports them from the package; this file carries no logic of its own.
Its second component is the provenance capture surface, re-exported from `provenance`: each compute
system declares its implementation identity into the run's record, and a record that leaves an
exercised system's identity undeclared is refused at consumption. That component also carries the
persisted form: `persist_identity` writes one producer's identity beside the outputs it produced, with
the drawing rule's seed origin as its own required keyword, and `read_identity` is the only reader,
returning both as a `PersistedIdentity`; it refuses a record whose producer fields are absent or empty,
refusing the previous form with the rebuild that repairs it. The identity carries the installed versions
of the third-party distributions its system declares, which `resolve_package_versions` is the one
resolution of, so two rules of one system that ran under different libraries are refused as mixed.

Its third component is the path-resolution surface, re-exported from `path_resolver`: code names a
path by a logical key `domain.project.kind`, and the resolver returns the machine-specific path an
estate-side binding document supplies, so no tracked toolkit file carries one. An unbound key
refuses with `UnboundPathKeyError` rather than defaulting to any path, because a default would
resolve a missing binding to a machine-specific location, and a reader could not tell that path
apart from one the estate had actually bound.

Its fourth component is the selection artifact, re-exported from `selection_artifact`: one versioned,
provenance-stamped document holds a run's TWO selections — the marginal fits, each named by a four-part
fit identifier, and the joint model, whose marginals reference those identifiers — beside a table of
pooling rulings keyed by statistic, and `load_selection` is the only route to any of them, so a consumer
that reads the file itself bypasses the form this package enforces. The joint model names the fit setting the
vine library selects it under (`FitSetting`), not a structure or a pair-copula family. A document holds as
much of the two selections as its run has chosen, and `SelectionArtifact.readiness` says how much: `none` for
rulings alone, which is the state of a pooling decision recorded before any model is chosen, `marginals` for
the marginal fits with no joint model yet, and `complete` for both. `SelectionArtifact.pooling_ruling` is
the lookup a stopped run makes. The refusals a reader will meet are `SelectionArtifactError` for a document
that is malformed, and two leaves it raises where the recovery differs: `UnsupportedSelectionVersionError`
for a header this code does not read, and `UnstampedSelectionError` for a selection carrying no usable
provenance record.

Its fifth component is the main configuration, re-exported from `main_configuration`: one file, held by
the estate, states this machine's estate root, binding document, project and launch mode, plus the
values that mode reads. That value is also composed from three estate files — a run entry of relative
pointers, a machine file (`machine:1`, whose bindings `load_bindings` reads) and a project's run
definition — so the machine's values and the project's values are each stated once.
`MainConfiguration.load` is its only reader, and every refusal names both the
field and the file, because an operator repairs a file they cannot see from inside the toolkit. The
three path keys the toolkit fixes for a project are constructed from the configuration's project, so no
caller respells `domain.project.kind`. The required `[marginal_distribution_fitting]` and
`[event_occurrence_modelling]` tables are the form's COMPUTE-SYSTEM tables, and
`MainConfiguration.compute_system_tables()` returns every such table as
one `ComputeSystemTables` value, so the run-start record and the provenance file carry the same set
without either parsing the file again. The shared route record, re-exported from `routes`, is the entry
every compute system's own route registry holds, with the one function that warns of and reports the
known issues of the routes a run selected.

Its sixth component is the revision gate, re-exported from `revision_gate`: a run executes the package
of a git checkout, at the forty-character commit its project declares, with a clean working tree.
`require_revision_gate` runs those three checks in one fixed order for both call sites that need them,
and `running_revision` is the one place the executed commit is read, so a producer can record the code
version that made its output.

Its seventh component is seed propagation, re-exported from `seed_propagation`: `seed_keyring`
builds one `SeedKeyring` for a job, with its job generator and one object generator per identifier.
Its `origin()` snapshots the run seed, spawn key, sorted wildcard pairs, bit generator's class name
and object-stream extensions in construction order. `seeded_generator` retains the single-job
interface through a fresh keyring. `SeedOrigin.from_document` is the one origin reader: identity
and provenance files require five keys, while a `modelled-selection:2` stamp selects the four-key
decoder explicitly, so a containing form cannot silently lose object-stream information.

The selection document has one writer, re-exported from `selection_update`: `update_selection` sets or deletes key
paths with every other byte kept and validates the result with `load_selection` before it renames the file, and
`update_address` replaces one address with its dependent addresses, evidence records and justification. Both are
staged first by `stage_selection` and `stage_address`, which return a `StagedWrite` to commit or discard.
`resolve_path_keys`, re-exported from `path_resolver`, resolves a configuration's three fixed path keys.

Deliberately NOT re-exported are each module's constants — the version literals, the component-name
tuples and the configuration key sets — matching how `BINDING_RULE` and `SEED_PARAMETER` are treated in
their own modules: a constant a caller compares against is the module's, and a package-level alias would
invite a comparison against a name this file could change.
"""

from __future__ import annotations

from multidriver_swg.run_configuration.main_configuration import (
    ComputeSystemTables,
    EventOccurrenceModellingConfiguration,
    JudgementConfiguration,
    LocalConfiguration,
    MainConfiguration,
    MainConfigurationError,
    MarginalDistributionFittingConfiguration,
    SlurmConfiguration,
)
from multidriver_swg.run_configuration.path_resolver import (
    EstateNotConfiguredError,
    PathBindings,
    PathKey,
    PathResolutionError,
    UnboundPathKeyError,
    estate_root,
    load_bindings,
    resolve,
    resolve_path_keys,
)
from multidriver_swg.run_configuration.provenance import (
    IdentityDeclaration,
    ImplementationIdentity,
    PersistedIdentity,
    ProvenanceError,
    ProvenanceRecord,
    capture,
    persist_identity,
    read_identity,
    require_complete,
    resolve_package_versions,
)
from multidriver_swg.run_configuration.revision_gate import (
    DeclaredRevision,
    RevisionGateError,
    load_declared_revision,
    require_clean_checkout,
    require_declared_revision,
    require_package_checkout,
    require_revision_gate,
    running_package_directory,
    running_revision,
)
from multidriver_swg.run_configuration.routes import (
    KnownIssueReport,
    RouteEntry,
    RouteKnownIssueWarning,
    known_issue_report,
)
from multidriver_swg.run_configuration.seed_contract import SeededCallable, SeedGenerator, require_seed
from multidriver_swg.run_configuration.seed_propagation import (
    SeedKeyring,
    SeedOrigin,
    SeedOriginError,
    seed_keyring,
    seeded_generator,
)
from multidriver_swg.run_configuration.selection_artifact import (
    CopulaInput,
    DependenceSelection,
    FitIdentifier,
    FitSetting,
    FrequencySelection,
    LagSupportRequest,
    PoolingRuling,
    SelectionArtifact,
    SelectionArtifactError,
    UnstampedSelectionError,
    UnsupportedSelectionVersionError,
    load_selection,
    render_lag_supports,
)
from multidriver_swg.run_configuration.selection_update import (
    StagedWrite,
    canonical_choice,
    stage_address,
    stage_selection,
    update_address,
    update_selection,
)

__all__ = [
    "ComputeSystemTables",
    "CopulaInput",
    "DeclaredRevision",
    "DependenceSelection",
    "EstateNotConfiguredError",
    "EventOccurrenceModellingConfiguration",
    "FitIdentifier",
    "FitSetting",
    "FrequencySelection",
    "IdentityDeclaration",
    "ImplementationIdentity",
    "KnownIssueReport",
    "JudgementConfiguration",
    "LagSupportRequest",
    "LocalConfiguration",
    "MainConfiguration",
    "MainConfigurationError",
    "MarginalDistributionFittingConfiguration",
    "PathBindings",
    "PathKey",
    "PathResolutionError",
    "PersistedIdentity",
    "PoolingRuling",
    "ProvenanceError",
    "ProvenanceRecord",
    "RevisionGateError",
    "RouteEntry",
    "RouteKnownIssueWarning",
    "SeededCallable",
    "SeedGenerator",
    "SeedKeyring",
    "SeedOrigin",
    "SeedOriginError",
    "SelectionArtifact",
    "SelectionArtifactError",
    "SlurmConfiguration",
    "StagedWrite",
    "UnboundPathKeyError",
    "UnstampedSelectionError",
    "UnsupportedSelectionVersionError",
    "canonical_choice",
    "capture",
    "estate_root",
    "load_bindings",
    "load_declared_revision",
    "load_selection",
    "known_issue_report",
    "persist_identity",
    "read_identity",
    "render_lag_supports",
    "require_clean_checkout",
    "require_complete",
    "require_declared_revision",
    "require_package_checkout",
    "require_revision_gate",
    "require_seed",
    "resolve",
    "resolve_path_keys",
    "resolve_package_versions",
    "running_package_directory",
    "running_revision",
    "seed_keyring",
    "seeded_generator",
    "stage_address",
    "stage_selection",
    "update_address",
    "update_selection",
]
