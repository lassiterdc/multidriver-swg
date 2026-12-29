"""The identification of combined events in the observed record: what an event is, and which events a run keeps.

The observed record reaches this package as series and leaves it as events: stretches of a variable's series that an
event definition separates, the statistics each event is summarised by, and the events a selection method keeps. The
event definition itself is stated in `configuration`, whose closed key set holds one table per variable and whose reader
refuses any key or value it cannot read, so no later module of this package reads a raw mapping. `independence` holds the
one rule that decides which stretches are one event, and every selection reads it rather than computing a boundary of
its own. `statistics` summarises an event: each statistic is named by a `StatisticKey` and read over a window of a
declared duration, `event_statistics` reads the windows on the record and `legacy_event_statistics` reproduces the legacy
function beside it, and `annual_events_figure` draws the events selected per year. `criterion` states how a selection
decides: the criterion is an expression of threshold tests, `evaluate` reads a statistic vector to a verdict that names
the pairs a missing statistic left unevaluated, `keep` filters the candidates by it, `LevelMap` and `check_floor` carry
and check the levels a fit states, `RateRecord` publishes the rate the selection realized, and a `MethodRegistry` holds
one variable's methods with the parameters and statistics each declares. `missing_data` states what a selection publishes
about the record's gaps and how a run removes an event because of one: `missing_measure` counts the steps of an event's
span, widened by the variable's separation, that the product holds no reading for, `event_identifier` builds the
identifier an event set publishes, `apply_exclusions` reads the configured exclusions against the events a method
returned, and `Selection` is what an entry point returns — the method's result unchanged, the events the exclusions keep,
and a `MissingDataReport` holding each event's measure and every exclusion with its reason. `rain_selection` states which
rain events a run keeps: `select_rain_events` looks the run's method up in `RAIN_METHODS`, refuses a duration that is not
a whole number of the series' steps before any method runs, and returns the `Selection` the exclusions make of the
method's result, while the rain pair's two sides — `single_duration`, whose one pair tests the depth of the threshold
window, and `legacy_single_duration`, the legacy selection's own text — are what a run chooses between.
`pairing` joins a product's rain events with the surge events into combined events by a registered combination rule, and
types an event from its two per-variable flags with `event_type`. `predicates` types a simulated event: the pair `simulated-type` has the legacy thresholds the observed events state, the
smallest surge peak and the smallest rain depth, as its pre-refactor side, and the resolved criteria the observed events
were selected with, read through `simulated_typing`, as its current side.
`simulated_labels` is the one writer and one reader of the simulated-side labels (`simulated_labels.json`) and the
commensurability evidence (`commensurability.json`): the agreement equals the one in `event_set.json` and the failure
fraction is published beside it, apart from it, with `none` a stated label. `commensurability` tests whether the
observed typing and the simulated typing agree: `commensurability_test` publishes the
confusion matrix of observed classes against simulated-side types, an interval per class from a registered interval route,
the criterion-failure fraction, the unmodelled-duration count from a registered count route and the undefined-entry count.
`surge_selection` states which surge events a run keeps the same way: `select_surge_events` looks the run's method up in
`SURGE_METHODS` and refuses a method whose parameters state the other method's stop rule, while the surge pair's two
sides — `peak_kernel`, whose one pair tests each event's peak against the level the run's rule comes to a stop at, and
`legacy_peak_selection`, the legacy selection's own text — are what a run chooses between; `surge_histogram_figure` and
`surge_selection_report` draw the two charts the legacy cells drew and compute the rates they published.

The distributions its modules import from outside the toolkit and the standard library are declared in
`THIRD_PARTY_PACKAGES`, which is what a rule's persisted identity resolves its package versions from and which a test
holds against these modules' own import statements.

The package's public names are the ones `__all__` lists, and each module that adds a name adds it there in the same change.
"""

from multidriver_swg.combined_event_identification.commensurability import (
    ANY_UNMODELLED,
    EXACT,
    INTERVAL_ROUTES,
    RE_RESOLVE,
    UNMODELLED_COUNT_ROUTES,
    WILSON,
    WILSONCC,
    ClassInterval,
    CommensurabilityInvariantError,
    CommensurabilityResult,
    DurationCriteria,
    EventVectors,
    ObservedEvent,
    commensurability_test,
)
from multidriver_swg.combined_event_identification.configuration import (
    EVENT_DEFINITION_TABLE,
    ConfigurationError,
    EventDefinitionConfiguration,
    LongEventTreatment,
    MissingStepTreatment,
    VariableDefinition,
    read_configuration,
    read_exclusion_identifier,
    stage_event_definition_table,
    threshold_address,
    update_event_definition_table,
)
from multidriver_swg.combined_event_identification.criterion import (
    MULTI_DURATION_DESCRIPTION,
    AllOf,
    AnyOf,
    DuplicateMethodRegistration,
    LevelMap,
    MethodRegistry,
    NoPreRefactorSideError,
    Pair,
    RateRecord,
    ReturnPeriodParameters,
    SelectionResult,
    UnknownMethodError,
    UnofferedStopRuleError,
    Verdict,
    check_floor,
    evaluate,
    keep,
    register_method,
)
from multidriver_swg.combined_event_identification.independence import (
    Event,
    fit_sample_separation,
    independent_events,
    thin_sample,
)
from multidriver_swg.combined_event_identification.missing_data import (
    ExclusionRecord,
    MissingDataReport,
    MissingMeasure,
    Selection,
    UnmatchedExclusionError,
    apply_exclusions,
    check_exclusion_scopes,
    event_identifier,
    missing_measure,
)
from multidriver_swg.combined_event_identification.pairing import (
    COMBINATION_RULES,
    SURGE_PEAK_WITHIN,
    TIME_STEP_OVERLAP,
    CombinedEvent,
    CombinedEventRecord,
    CombinedEvents,
    CombinedEventTable,
    EventType,
    RuleParameters,
    combine_events,
    combined_event_statistics,
    event_type,
    legacy_combined_event_statistics,
    legacy_event_combination,
)
from multidriver_swg.combined_event_identification.predicates import (
    EventThresholds,
    SimulatedTyping,
    TypingBasis,
    event_thresholds,
    label_events,
    legacy_simulated_type,
    simulated_type,
    simulated_typing,
)
from multidriver_swg.combined_event_identification.rain_selection import (
    LEGACY_RAIN,
    RAIN_METHODS,
    SingleDurationParameters,
    TargetCount,
    Threshold,
    legacy_single_duration,
    select_rain_events,
    single_duration,
)
from multidriver_swg.combined_event_identification.simulated_labels import (
    NONE,
    SIMULATED_LABEL_WORDS,
    SimulatedLabelsError,
    read_commensurability,
    read_simulated_labels,
    write_commensurability,
    write_simulated_labels,
)
from multidriver_swg.combined_event_identification.statistics import (
    DurationStepError,
    EventStatistics,
    StatisticKey,
    UnofferedAggregationError,
    annual_events_figure,
    event_statistics,
    legacy_event_statistics,
    require_whole_steps,
)
from multidriver_swg.combined_event_identification.surge_selection import (
    LEGACY_SURGE,
    SURGE_METHODS,
    AnnualCount,
    PeakKernelParameters,
    PeakThreshold,
    legacy_peak_selection,
    peak_kernel,
    select_surge_events,
    surge_histogram_figure,
    surge_selection_report,
)

# The distributions this system's modules import from outside the toolkit and the standard library, under the names
# their installed metadata carries: `pandas`, which every module holding a frame imports, `numpy`, which the two
# selections compute their kernels with, and `matplotlib`, which only the two chart modules import, and `scipy`, which the commensurability test's interval routes
# compute with, and `tomlkit`, which writes the configuration documents that must keep their layout. A rule that
# persists its identity resolves this tuple into that identity's package versions, and a test holds it against the
# import statements above, so a module importing a library this tuple omits is refused rather than recorded as a
# version set of some other environment.
THIRD_PARTY_PACKAGES: tuple[str, ...] = ("matplotlib", "numpy", "pandas", "scipy", "tomlkit")

__all__ = [
    "ANY_UNMODELLED",
    "AllOf",
    "AnnualCount",
    "AnyOf",
    "COMBINATION_RULES",
    "ClassInterval",
    "CombinedEvent",
    "CombinedEventRecord",
    "CombinedEventTable",
    "CombinedEvents",
    "CommensurabilityInvariantError",
    "CommensurabilityResult",
    "ConfigurationError",
    "DuplicateMethodRegistration",
    "DurationCriteria",
    "DurationStepError",
    "EVENT_DEFINITION_TABLE",
    "EXACT",
    "Event",
    "EventDefinitionConfiguration",
    "EventStatistics",
    "EventThresholds",
    "EventType",
    "EventVectors",
    "ExclusionRecord",
    "INTERVAL_ROUTES",
    "LEGACY_RAIN",
    "LEGACY_SURGE",
    "LevelMap",
    "LongEventTreatment",
    "MULTI_DURATION_DESCRIPTION",
    "MethodRegistry",
    "MissingDataReport",
    "MissingMeasure",
    "MissingStepTreatment",
    "NONE",
    "NoPreRefactorSideError",
    "ObservedEvent",
    "Pair",
    "PeakKernelParameters",
    "PeakThreshold",
    "RAIN_METHODS",
    "RE_RESOLVE",
    "RateRecord",
    "ReturnPeriodParameters",
    "RuleParameters",
    "SIMULATED_LABEL_WORDS",
    "SURGE_METHODS",
    "SURGE_PEAK_WITHIN",
    "Selection",
    "SelectionResult",
    "SimulatedLabelsError",
    "SimulatedTyping",
    "SingleDurationParameters",
    "StatisticKey",
    "THIRD_PARTY_PACKAGES",
    "TIME_STEP_OVERLAP",
    "TargetCount",
    "Threshold",
    "TypingBasis",
    "UNMODELLED_COUNT_ROUTES",
    "UnknownMethodError",
    "UnmatchedExclusionError",
    "UnofferedAggregationError",
    "UnofferedStopRuleError",
    "VariableDefinition",
    "Verdict",
    "WILSON",
    "WILSONCC",
    "annual_events_figure",
    "apply_exclusions",
    "check_exclusion_scopes",
    "check_floor",
    "combine_events",
    "combined_event_statistics",
    "commensurability_test",
    "evaluate",
    "event_identifier",
    "event_statistics",
    "event_thresholds",
    "event_type",
    "fit_sample_separation",
    "independent_events",
    "keep",
    "label_events",
    "legacy_combined_event_statistics",
    "legacy_event_combination",
    "legacy_event_statistics",
    "legacy_peak_selection",
    "legacy_simulated_type",
    "legacy_single_duration",
    "missing_measure",
    "peak_kernel",
    "read_commensurability",
    "read_configuration",
    "read_exclusion_identifier",
    "read_simulated_labels",
    "register_method",
    "require_whole_steps",
    "select_rain_events",
    "select_surge_events",
    "simulated_type",
    "simulated_typing",
    "single_duration",
    "stage_event_definition_table",
    "surge_histogram_figure",
    "surge_selection_report",
    "thin_sample",
    "threshold_address",
    "update_event_definition_table",
    "write_commensurability",
    "write_simulated_labels",
]
