"""Checks of a generator against its observed record, starting with the two tests the dependence model shares.

The package's public names are the surface a consumer imports from here. `shared_tests` holds the pairwise
rank-correlation test and the battery of two-sample tests, each registered as the current side of a pair with the
legacy test it replaces. `figures` compares a source's simulated events with its observed ones pair by pair and hands
one figure for each pair to the caller's save, with its name and no directory. `routes` holds the route registries of
the tau statistic, the tau report, the two-sample battery and reuse qualification, the frozen `ValidationRoutes`
record and its one resolver `resolve_routes`, which every shared test takes as its keyword-only `routes` argument.
`qualification` holds each comparison kind's eligibility statement and the `descriptive` reuse-qualification route.
`record` holds the versioned schema `validation_results.schema.json`, the one writer of `validation_results.json`
stating that the run carries no verdict, and the `RecordContributor` composition contract. `inputs` reads the
published artifacts the validation design names and refuses a missing or malformed input by name; `cells` builds
the comparison cells and their per-cell input and test generators; `replication` summarizes a cell's replicate
outcomes under the replication rule; and `rule` holds the validation rule's body `run_validation`, its fixed-order
contributor list and the one writer path.
"""

from multidriver_swg.generator_validation.cells import (
    ALPHA,
    CELL_REPLICATES,
    DECISION_RULE,
    TAU_SAMPLES,
    Cell,
    CellError,
    CellGeneratorError,
    CellGenerators,
    ComparisonCellsContributor,
    build_cell_generators,
    build_cells,
    cell_generators,
    observed_frame,
    rows_for_cells,
    simulated_frame,
)
from multidriver_swg.generator_validation.figures import (
    colour_scale_top,
    pair_figure,
    pairwise_realspace_comparison,
)
from multidriver_swg.generator_validation.inputs import (
    COMMENSURABILITY,
    EVENT_CLASSES,
    EVENT_SET,
    EVENT_SLOTS,
    MODELLED_STATISTICS,
    OBSERVED_OCCURRENCE,
    OBSERVED_RECORD,
    REQUIRED_INPUTS,
    SIMULATED_LABELS,
    SIMULATED_OCCURRENCE,
    SYNTHESIS_STATISTICS,
    SYNTHETIC_FORCING,
    InputError,
    ObservedEvent,
    OccurrenceCounts,
    SimulatedEvent,
    Slot,
    ValidationInputs,
    read_inputs,
)
from multidriver_swg.generator_validation.qualification import (
    COMPARISON_KINDS,
    ELIGIBILITY_STATEMENTS,
    EligibilityStatement,
    descriptive_qualify,
    eligibility_document,
    eligibility_statement,
)
from multidriver_swg.generator_validation.record import (
    RECORD_FILENAME,
    SCHEMA_NAME,
    SCHEMA_PATH,
    SCHEMA_VERSION,
    RecordContributor,
    RecordError,
    compose_contributions,
    record_document,
    validate_record,
    write_record,
    write_validation_results,
)
from multidriver_swg.generator_validation.replication import (
    RATE_INTERVAL_LEVEL,
    ReplicateDesign,
    ReplicateOutcome,
    ReplicationError,
    outcome_from_tau_result,
    summarize_replicates,
)
from multidriver_swg.generator_validation.routes import (
    DEFAULT_ROUTES,
    ValidationRoutes,
    resolve_routes,
)
from multidriver_swg.generator_validation.rule import (
    CONTRIBUTORS,
    ValidationJob,
    ValidationRuleError,
    run_validation,
)
from multidriver_swg.generator_validation.shared_tests import (
    TauTestResult,
    bootstrap_draw,
    pairwise_tau_test,
    two_sample_tests,
)

# The distributions this package's modules import from outside the toolkit and the standard library, under the names
# their installed metadata carries: `jsonschema`, which validates the published validation record against its shipped
# schema, `matplotlib`, which draws the comparison's figures, `numpy`, for the generator the tests take and the
# `scipy`, which supplies the rank
# correlation, the two-sample tests and the density of the figures' contours, and `xarray`, which reads the published
# synthesis statistics table and synthetic forcing series. A rule that persists its identity
# resolves this tuple into that identity's package versions, and a test holds it against the import statements of
# every module here, so a module importing a library this tuple omits is refused instead of recording the versions
# of another environment.
THIRD_PARTY_PACKAGES: tuple[str, ...] = ("jsonschema", "matplotlib", "numpy", "pandas", "scipy", "xarray")

__all__ = [
    "ALPHA",
    "CELL_REPLICATES",
    "COMMENSURABILITY",
    "COMPARISON_KINDS",
    "CONTRIBUTORS",
    "DECISION_RULE",
    "DEFAULT_ROUTES",
    "ELIGIBILITY_STATEMENTS",
    "EVENT_CLASSES",
    "EVENT_SET",
    "EVENT_SLOTS",
    "MODELLED_STATISTICS",
    "OBSERVED_OCCURRENCE",
    "OBSERVED_RECORD",
    "RATE_INTERVAL_LEVEL",
    "RECORD_FILENAME",
    "REQUIRED_INPUTS",
    "SCHEMA_NAME",
    "SCHEMA_PATH",
    "SCHEMA_VERSION",
    "SIMULATED_LABELS",
    "SIMULATED_OCCURRENCE",
    "SYNTHESIS_STATISTICS",
    "SYNTHETIC_FORCING",
    "TAU_SAMPLES",
    "THIRD_PARTY_PACKAGES",
    "Cell",
    "CellError",
    "CellGeneratorError",
    "CellGenerators",
    "ComparisonCellsContributor",
    "EligibilityStatement",
    "InputError",
    "ObservedEvent",
    "OccurrenceCounts",
    "RecordContributor",
    "RecordError",
    "ReplicateDesign",
    "ReplicateOutcome",
    "ReplicationError",
    "SimulatedEvent",
    "Slot",
    "TauTestResult",
    "ValidationInputs",
    "ValidationJob",
    "ValidationRoutes",
    "ValidationRuleError",
    "bootstrap_draw",
    "build_cell_generators",
    "build_cells",
    "cell_generators",
    "colour_scale_top",
    "compose_contributions",
    "descriptive_qualify",
    "eligibility_document",
    "eligibility_statement",
    "observed_frame",
    "outcome_from_tau_result",
    "pair_figure",
    "pairwise_realspace_comparison",
    "pairwise_tau_test",
    "read_inputs",
    "record_document",
    "resolve_routes",
    "rows_for_cells",
    "run_validation",
    "simulated_frame",
    "summarize_replicates",
    "two_sample_tests",
    "validate_record",
    "write_record",
    "write_validation_results",
]
