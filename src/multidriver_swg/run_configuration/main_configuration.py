"""Read the one file that configures a run: its estate, its project, its mode and its machine values.

A run needs machine-specific facts — which estate directory it reads, which binding document names
this machine's paths, how many cores it may use or which scheduler account it bills — and none of
those facts may live in a tracked toolkit file, because writing one machine's arrangement into the
public repository publishes the private layout and bakes that machine into every other machine's
copy. So the facts live in a run configuration INSTANCE: one file, held by the estate, supplied to
the run by path. This module owns the form of that file and nothing else; it reads no bound path,
starts nothing and knows no machine.

The two statements this module implements follow, stated in its own words so a later reader can
check the code against them rather than against a paraphrase:

    One run configuration file exists per machine and project, and it is held by the estate rather than the toolkit, so a second machine adds its own file and edits none.

    No tracked toolkit file holds a machine-specific value: the configuration states every value the run reads from this machine, and the toolkit's only route to it is a path the caller supplies.

The form is six required top-level fields — `rule`, `estate_root`, `bindings`, `project`, `mode` and
`seed` — plus two optional values that choose which side of each registered pair a run calls, and up
to five tables. `seed` carries no default: every draw in the run is derived from it, so a default
would give a run a stream its operator never chose, and a stream nobody chose cannot be reproduced.
`pre_refactor_method` is a boolean that switches every pair to its legacy side, and the table
`[pre_refactor_pairs]` names the pairs to switch, each overriding the run-wide choice. The tables are
`[judgement]`, which carries the procedure a run may delegate the model choice to; `[local]`, which
carries a local launch's core count; `[slurm]`, which carries a cluster connection, the default and
per-row CPU, memory and time requests, the engine's own job request and the one-allocation job's size;
and `[version_stacking]`, which carries the rules a run rebuilds at the running toolkit commit and
whether a system whose rules were built at different commits is admitted. The fifth
table, `[marginal_distribution_fitting]`, is a COMPUTE-SYSTEM table: it carries the run-level values one
compute system's rule reads before any selection exists, and it is required in the file. Its two route
fields are also the side overrides of two pairs, so a pair's side is stated once — by the field, or by
`[pre_refactor_pairs]`, never both — and `side_selection` derives each pair's side from the field. The
second compute-system table, `[event_occurrence_modelling]`, is required in the same way and carries the
record-year, synthetic-year, count-route, reserve and draw-limit values that system's rules read.

The optional compute-system table `[timeseries_synthesis]` carries the timeseries-synthesis system's route
selections: one sub-table per decision, each with the `route` it selects and a `parameters` table, and a
`lag_supply` sub-table whose `methods` is the ordered list of lag methods. It is absent in a run that does
not exercise the system. A decision that has a legacy route is also the side override of that route's pair, so
its pair's side is stated once — by the selected route, or by `[pre_refactor_pairs]`, never both.

The optional compute-system table `[generator_validation]` carries generator-validation's route selections:
one key per decision — `tau_statistic`, `tau_report`, `two_sample_battery`, `reuse_qualification` and
`series_acceptance` — each either the selected route's name or a table of `route` and optional `settings`. It
is absent in a run that does not exercise the system. The loader checks these key names and route names
against generator-validation's own registries by name only; `generator_validation.routes.resolve_routes`
checks the settings. `tau_statistic` is required and a table omitting it is refused naming the decision and
its registered routes; a key whose decision has no registry yet is refused as unregistered.

The optional compute-system table `[event_frequency_assessment]` carries the event-frequency-assessment
system's declaration and fit settings: `members`, one flag per modelled statistic saying whether it carries a
return period; `methods`, each modelled statistic's durations and the fits each duration takes; and
`pot_thresholds`, the level each peaks-over-threshold duration is fitted above. It also carries the fits'
configured choices — `families`, `am_year_rule`, `estimator`, `interval_method`, `bootstrap_replicates`,
`min_valid_replicate_share`, `plotting_convention` and `ranking_measure` — and it is absent in a run that
fits no return period. Membership is declared here and nowhere in code: a statistic a `methods` entry fits
with no `members` flag, and a member with no method, are each refused when the table is read. The table also
carries the target return periods the interval outputs are evaluated at (`target_return_periods`), the
interval forms the run publishes (`interval_forms`, every registered form when absent), and the three
legacy-only arguments a pre-refactor side reads (`pre_refactor_duplicate_values_max_return`,
`pre_refactor_interval_alpha`, `pre_refactor_bootstrap_samples`), none of them defaulted: the active
labelling row refuses a table missing one when the run's side
selection chooses the pre-refactor side of a univariate pair, and a current-side run may omit them.

The optional table `[combined_event_identification]` carries the event definition of each variable: the `rain` and
`surge` tables, and the optional `exclusions`, that the combined-event-identification system reads into its event-definition
configuration. This module holds it as the plain mapping the file states, because that system's own reader is the one
place its keys are checked: the fit row reads each variable's separation and inactive level through it. It is absent
in a run that selects no event.

The optional table `[dependence_modelling]` carries `candidate_grid`, an array of fit-setting tables that
the joint-model diagnostics compare before any selection exists. Absent, it is the legacy grid of 48
settings; an empty grid and a repeated setting are refused. The final fit never reads it. It is a
compute-system table of the run-start record, which writes it where the grid is not the legacy one.

The optional table `[reconciliation]` carries the tolerances `boundary-condition-output` reconciles a published
statistics table against its series under: one sub-table per registered reconciliation pair, each stating `rtol` and
`atol`. There is no default, because a tolerance nobody stated has no meaning to a reader of the published file. A file
that names `[timeseries_synthesis]` must carry it, and a pair it omits, a pair the registry does not hold and a pair
missing either tolerance are each refused when the file is loaded, before any data is read.

The optional table `[observed_record_assembly]` carries the observed-record-assembly system's run-level values: the
bootstrap draw count `n_bootstrap`, the sample size `n_per_sample` and the significance level `alpha` of the pooling
licence's two-sample tests, and `products`, one entry per product key stating its `legacy_product`, its `priority` rank
and the logical `path_key` the estate binds. None of those fields has a default. Two further fields per product,
`resolved_path` and `sha256`, are written by the pre-run step into the run-start record's copy and are refused in a file.

`load` also reads the entry form. A file whose `rule` is `run-entry:1` holds three relative pointers —
`estate`, the estate root relative to the entry; `machine`, the machine file relative to that root; and
`run`, the run definition relative to the entry — and the loader composes the `main-configuration:1`
value this module has always produced from the machine file (`machine:1`: `mode`, `[local]`, `[slurm]`
and the bindings), the run definition (`run-definition:1`: every other value) and the entry's own
pointers. Every consumer therefore reads the same value, and every refusal of the flat form still
fires. The composition refuses a run definition whose `project` is not the entry's own project and a
machine file that binds that project's `project_directory` elsewhere, before any declaration is read.

The refusals are the mechanism, not an error-reporting detail. An operator holding a refused
configuration has to repair one field of a file they cannot see from inside the toolkit, so every
refusal names the FIELD in the configuration's own spelling (`slurm.partition`, not `partition`) and
`load` prefixes every refusal with the file it read, which is the one fact the operator needs to know
which machine's file failed. That is also why the loader takes its path and has NO default: a default
would be a toolkit-side well-known location, so an unset machine would resolve against whatever ships
in the wheel instead of failing loudly, and the refusal would name no file for the operator to fix.

`MainConfigurationError` is the root of every refusal in this module and its only class. A leaf would
separate defects by who can fix them, and here every refusal is one act on one file by one person:
an operator edits the named field. The version header is the one refusal whose repair is
regeneration rather than an edit, and it stays under the root because the same operator performs the
same act — they rewrite the file against the form this code names.

What the module deliberately does NOT do, because each would be a second source that drifts:

- It does not read the binding document the `bindings` field names. Resolving a key is
  `path_resolver`'s act, and reading one now would make the configuration's load depend on an estate
  the caller may be checking separately. The one exception is the entry form, which reads the machine
  file's `project_directory` binding to bind the run to its own project.
- It does not read `toolkit_revision.toml`. Comparing the declared revision is `revision_gate`'s act.
- It does not enumerate legal procedure names for `judgement.automatic_selection`, legal partitions,
  legal accounts, or estate domains and projects. Those vocabularies are the estate's, and a
  toolkit-side list would make every new value a toolkit release.
- It does not check the rule names in `version_stacking.rerun_rules` against the workflow's rule table.
  The module does not import the workflow graph, so a name is held as text and the pre-run step, which
  knows the table, refuses a name the table does not hold.

Not established: that the file was authored on the machine the run is on, or that the project it
names is the project the estate means. The file carries no machine field by design — its machine
identity is its filename, chosen by the operator — and no field can be compared against an estate
the toolkit cannot read.
"""

from __future__ import annotations

import datetime
import importlib
import math
import pkgutil
import re
import tomllib
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path, PurePath
from types import MappingProxyType
from typing import cast

import multidriver_swg
from multidriver_swg import pairs
from multidriver_swg.boundary_condition_output.reconciliation import registered_pair_names
from multidriver_swg.dispatch import SideSelection
from multidriver_swg.run_configuration.path_resolver import (
    MACHINE_KEYS,
    MACHINE_RULE,
    PathKey,
    PathResolutionError,
    load_bindings,
    resolve,
)
from multidriver_swg.run_configuration.selection_artifact import FitSetting, SelectionArtifactError

MAIN_CONFIGURATION_RULE = "main-configuration:1"

# The three launch bindings the form names. A mode decides what the run reads rather than what it
# computes, so it is stated here as one closed set and the conditional requirements below are drawn
# over it: a fourth mode would be a new set member, not a new branch in every check.
MODES = ("local", "batch_job", "1_job_many_srun_tasks")

# The three path keys the toolkit fixes for a project. A run resolves each of them through the
# machine's binding document, so the kinds are stated once here and every caller constructs them from
# the configuration's project rather than respelling the strings.
PATH_KEY_KINDS = ("run_output", "project_directory", "selection")

# The closed key set of each table the form names. A key outside its set is refused, because a setting
# this form does not name is one its writer believes is live while nothing reads it.
_TOP_LEVEL_KEYS = (
    "rule",
    "estate_root",
    "bindings",
    "project",
    "mode",
    "seed",
    "marginal_distribution_fitting",
    "event_occurrence_modelling",
    "pre_refactor_method",
    "pre_refactor_pairs",
    "judgement",
    "local",
    "slurm",
    "version_stacking",
    "dependence_modelling",
    "timeseries_synthesis",
    "event_frequency_assessment",
    "combined_event_identification",
    "generator_validation",
    "reconciliation",
    "observed_record_assembly",
    "monte_carlo_design_storms",
)

# The entry form composes `main-configuration:1` from three files, so each top-level key above is held
# by exactly one of them and no value is stated twice. A key varies by machine (the machine file
# holds it) or it does not (the run definition holds it); `rule` is written by the loader, and the
# entry's own pointers supply the estate root and the machine file's path. The two sets below plus
# those three keys partition `_TOP_LEVEL_KEYS`, which is why a key added to the form must be assigned
# to one of them before it loads.
RUN_ENTRY_RULE = "run-entry:1"

RUN_DEFINITION_RULE = "run-definition:1"

_RUN_ENTRY_KEYS = ("rule", "estate", "machine", "run")

_ENTRY_SUPPLIED_KEYS = ("estate_root", "bindings")

_MACHINE_VALUE_KEYS = tuple(key for key in MACHINE_KEYS if key not in ("rule", "bindings"))

_RUN_VALUE_KEYS = tuple(
    key for key in _TOP_LEVEL_KEYS if key not in ("rule", *_ENTRY_SUPPLIED_KEYS, *_MACHINE_VALUE_KEYS)
)

_RUN_DEFINITION_KEYS = ("rule", *_RUN_VALUE_KEYS)

_MACHINES_DIRECTORY = "machines"

_JUDGEMENT_KEYS = ("automatic_selection", "review")

_LOCAL_KEYS = ("cores",)

_SLURM_KEYS = ("partition", "account", "jobs", "default", "rows", "allocation", "engine")

_RESOURCE_REQUEST_KEYS = ("cpus", "memory_mb", "time_minutes")

_ALLOCATION_KEYS = ("cpus", "memory_mb", "time_minutes", "engine_cpus", "engine_memory_mb")

_VERSION_STACKING_KEYS = ("rerun_rules", "allow_mixed_versions")

_DEPENDENCE_MODELLING_KEYS = ("candidate_grid",)

# The keys one candidate setting of `[dependence_modelling]` names: the four controls and the optional
# conditioning set of the selection document's `fit_setting` table.
_CANDIDATE_SETTING_KEYS = (
    "selection_criterion",
    "parametric_method",
    "tree_criterion",
    "select_trunc_lvl",
    "conditioning_set",
)
_CANDIDATE_SETTING_REQUIRED_KEYS = _CANDIDATE_SETTING_KEYS[:4]

# The legacy grid of joint-model settings, in nested order: selection criterion outermost, then
# parametric method, tree criterion and truncation, each with an empty conditioning set.
LEGACY_CANDIDATE_GRID = tuple(
    FitSetting(
        selection_criterion=criterion,
        parametric_method=method,
        tree_criterion=tree,
        select_trunc_lvl=truncation,
    )
    for criterion in ("loglik", "aic", "bic")
    for method in ("mle", "itau")
    for tree in ("tau", "hoeffd", "rho", "mcor")
    for truncation in (True, False)
)

# The two route fields' closed value sets. Each value names the side its pair runs, so a value outside
# its set selects no function, and the set is stated here once rather than restated in the page and in
# the derivation.
FIT_METRIC_SETS = ("legacy-scales", "real-space-likelihood")

GOF_PVALUE_CALIBRATIONS = ("legacy-screen", "parametric-bootstrap")

# The two route fields' pair identifiers, and each value's side. A route field is its pair's side
# override, so these two maps are the single statement that a value names a side: `side_selection`
# derives the override from them, and `[pre_refactor_pairs]` may not name the same pair.
ROUTE_PAIRS = MappingProxyType(
    {
        "fit_metric_set": "marginal-distribution-fitting.fit-metric-set",
        "gof_pvalue_calibration": "marginal-distribution-fitting.gof-pvalue-calibration",
    }
)

ROUTE_SIDES = MappingProxyType(
    {
        "legacy-scales": pairs.PRE_REFACTOR,
        "legacy-screen": pairs.PRE_REFACTOR,
        "real-space-likelihood": pairs.CURRENT,
        "parametric-bootstrap": pairs.CURRENT,
    }
)

# The bootstrap replicate count a table that omits the key gets. The loader writes it into the value, so
# the run-start record and the provenance file carry the number the run actually drew with rather than
# an absence every reader would have to re-default.
_DEFAULT_BOOTSTRAP_REPLICATES = 1999

# The closed key set of the one compute-system table the form names today, and the set of compute-system
# tables itself. A later system's plan adds a table to the second tuple and a field to
# `ComputeSystemTables` in the same change.
_MARGINAL_DISTRIBUTION_FITTING_KEYS = (
    "fit_metric_set",
    "gof_pvalue_calibration",
    "pvalue_thresholds",
    "bootstrap_replicates",
    "calibration_finalists",
)

_EVENT_OCCURRENCE_MODELLING_KEYS = (
    "year_start",
    "missing_day_limit",
    "synthetic_years",
    "count_route",
    "reserve",
    "draw_limit",
)

# The closed key set of `[event_frequency_assessment]`, and the fields of it a file must state. `pot_thresholds`
# and `families` may be absent: the first is read only where a duration is fitted by peaks over threshold, and
# the second's absence is the fit library's own default family set. `target_return_periods` may be absent at
# load because an inactive labelling row needs none, and the three legacy fields may be absent at load
# because the row that reads them refuses their absence.
_EVENT_FREQUENCY_ASSESSMENT_KEYS = (
    "members",
    "methods",
    "pot_thresholds",
    "families",
    "am_year_rule",
    "estimator",
    "interval_method",
    "bootstrap_replicates",
    "min_valid_replicate_share",
    "plotting_convention",
    "ranking_measure",
    "target_return_periods",
    "interval_forms",
    "pre_refactor_duplicate_values_max_return",
    "pre_refactor_interval_alpha",
    "pre_refactor_bootstrap_samples",
    "multivariate_max_subset_size",
    "joint_query_points",
    "joint_query_replicates",
    "joint_query_replicate_points",
    "multivariate_bootstrap_replicates",
    "multivariate_draw_budget",
    "multivariate_marginal_source",
    "multivariate_interval_method",
    "multivariate_subset_rule",
    "multivariate_unresolved_policy",
    "multivariate_rate_record",
)

_EVENT_FREQUENCY_ASSESSMENT_REQUIRED_KEYS = (
    "members",
    "methods",
    "min_valid_replicate_share",
    "plotting_convention",
)

# The fits a duration takes, the rules a record year without a value enters the annual-maxima fit under, and
# the estimators and interval methods the fit library publishes. Each set is closed: a value outside it names
# a fit the library cannot make, and every member of each is an option the design ships.
FIT_METHODS = ("annual_maxima", "peaks_over_threshold")

AM_YEAR_RULES = ("censored", "mixture", "candidate_maxima")

ESTIMATORS = ("mle", "lmoments")

INTERVAL_METHODS = ("record_year_bootstrap", "parametric_bootstrap")

# The interval forms the label interval publishes, in registry order. A configured `interval_forms` is a
# subset of these names; the event-frequency-assessment interval registry builds its entries on them.
INTERVAL_FORM_NAMES = ("target_return_period", "target_return_level")

# The design's defaults, stated once: each is the answer the G1 and G2 rulings gave, and the loader writes it
# into the value, so the run-start record carries the choice the run made rather than an absence a reader
# would have to re-default.
_DEFAULT_AM_YEAR_RULE = "censored"

_DEFAULT_ESTIMATOR = "mle"

_DEFAULT_INTERVAL_METHOD = "record_year_bootstrap"

# The id the measure registry's tail-weighted quantile RMSE entry carries. Which measures the registry admits
# is the measure registry's test, so the value is text here and a name the registry does not hold is refused where the
# ranking is made, not here.
_DEFAULT_RANKING_MEASURE = "tail_weighted_quantile_rmse"

# The multivariate return-period defaults and lower bounds the design's config-keys table states, each written
# into the value when a file omits the key, so the run-start record carries the choice the run made. The
# registry keys' values are checked as non-empty text here only; `pre_run.py` checks them against
# `multivariate.py`'s registry, because this module imports no compute system.
_DEFAULT_MULTIVARIATE_MAX_SUBSET_SIZE = 3

_MIN_MULTIVARIATE_MAX_SUBSET_SIZE = 2

_DEFAULT_JOINT_QUERY_POINTS = 1_000_000

_MIN_JOINT_QUERY_POINTS = 1

# The joint query's `MIN_REPLICATES` (query.py:52) is 8; this module imports no compute system, so the
# bound is restated here and matches the query library's refusal.
_DEFAULT_JOINT_QUERY_REPLICATES = 8

_MIN_JOINT_QUERY_REPLICATES = 8

_DEFAULT_JOINT_QUERY_REPLICATE_POINTS = 10_000

_MIN_JOINT_QUERY_REPLICATE_POINTS = 1

_DEFAULT_MULTIVARIATE_BOOTSTRAP_REPLICATES = 199

_MIN_MULTIVARIATE_BOOTSTRAP_REPLICATES = 1

_DEFAULT_MULTIVARIATE_DRAW_BUDGET = 100_000_000_000

_MIN_MULTIVARIATE_DRAW_BUDGET = 1

_DEFAULT_MULTIVARIATE_MARGINAL_SOURCE = "accepted-marginal"

_DEFAULT_MULTIVARIATE_INTERVAL_METHOD = "record_year_bootstrap"

_DEFAULT_MULTIVARIATE_SUBSET_RULE = "size-range"

_DEFAULT_MULTIVARIATE_UNRESOLVED_POLICY = "report"

_DEFAULT_MULTIVARIATE_RATE_RECORD = "observed"

# `MM-DD`: two ASCII digits, a dash, two ASCII digits. `str.isdigit` and `int` admit signs, spaces and
# other scripts' digits, so the shape is matched here before any number is read.
_MONTH_DAY = re.compile(r"[0-9]{2}-[0-9]{2}")

_COMPUTE_SYSTEM_TABLE_KEYS = ("marginal_distribution_fitting", "event_occurrence_modelling")

# The optional compute-system tables: a record or a file that omits one is complete, and the value then holds none.
_OPTIONAL_COMPUTE_SYSTEM_TABLE_KEYS = (
    "timeseries_synthesis",
    "event_frequency_assessment",
    "combined_event_identification",
    "generator_validation",
    "reconciliation",
    "observed_record_assembly",
    "monte_carlo_design_storms",
    "dependence_modelling",
)

# The closed key set of `[generator_validation]`: one key per decision generator-validation registers, and the
# keys of one decision's table entry when it carries settings. A route name is checked against the system's
# own registry by name only; the route's settings validator checks the settings when `resolve_routes` runs.
_GENERATOR_VALIDATION_KEYS = (
    "tau_statistic",
    "tau_report",
    "two_sample_battery",
    "reuse_qualification",
    "series_acceptance",
)

_GENERATOR_VALIDATION_ENTRY_KEYS = ("route", "settings")

# The decisions of `[timeseries_synthesis]` that select one route, and the one decision that selects an ordered
# list of methods. A sub-table outside these names is refused, because it configures a decision no rule reads.
TIMESERIES_SYNTHESIS_ROUTE_DECISIONS = (
    "donor",
    "rainfall",
    "ntr",
    "lag_measurement",
    "lag_truncation",
    "tide",
    "sea_level_scenario",
    "pattern_resampling",
    "huff_derivation",
    "surge_shape_derivation",
    "surge_source",
    "acceptance_policy",
    "window",
)

_TIMESERIES_SYNTHESIS_LAG_SUPPLY = "lag_supply"

_TIMESERIES_SYNTHESIS_SETTINGS = ("diagnostic_record", "vertical_datum", "tidal_epoch")

_TIMESERIES_SYNTHESIS_KEYS = (
    *TIMESERIES_SYNTHESIS_ROUTE_DECISIONS,
    _TIMESERIES_SYNTHESIS_LAG_SUPPLY,
    *_TIMESERIES_SYNTHESIS_SETTINGS,
)

_TIMESERIES_SYNTHESIS_DECISION_KEYS = ("route", "parameters")

# A decision whose routes include a legacy route: the legacy route's name and the pair whose pre-refactor side that
# route is. Selecting the legacy route derives `pre_refactor` for the pair and any other route derives `current`, so
# this map is the single statement that a route of these decisions names a side, and `[pre_refactor_pairs]` may not
# name the same pairs.
TIMESERIES_SYNTHESIS_LEGACY_ROUTES = MappingProxyType(
    {
        "donor": ("legacy_two_search", "timeseries-synthesis.legacy_two_search"),
        "rainfall": ("multiplier_time_stretch", "timeseries-synthesis.multiplier_time_stretch"),
        "ntr": ("additive_offset", "timeseries-synthesis.additive_offset"),
        "tide": ("legacy_recent_years", "timeseries-synthesis.legacy_recent_years"),
        "acceptance_policy": ("legacy_attainment_only", "timeseries-synthesis.legacy_attainment_only"),
        "window": ("legacy_per_type", "timeseries-synthesis.legacy_per_type"),
    }
)

# A project is `domain.project`: exactly two segments. The segment RULES are the path-key grammar's
# own, and they are asked of `PathKey` below rather than restated here, so a key this configuration
# builds and a key the resolver accepts cannot disagree. The kind the probe passes is one the
# configuration fixes anyway, and only the domain and project segments are under test.
_PROJECT_SEGMENT_COUNT = 2

_PROJECT_PROBE_KIND = "run_output"


class MainConfigurationError(Exception):
    """A run configuration this module refuses: a field outside the form, or a value the form forbids.

    Deliberately NOT derived from `KeyError`: a `KeyError` renders its message inside repr quotes, and
    a refusal's message is the operator's whole recovery path, so quoting it would deliver the
    actionable part as a quoted literal.
    """


@dataclass(frozen=True)
class JudgementConfiguration:
    """The `[judgement]` table: what the run may do when no human selection artifact exists."""

    automatic_selection: str | None = None
    """The procedure that would choose the marginal and joint models without a human.

    It is OPTIONAL, and its absence means the run keeps the judgement stage — it does not mean the
    run has no rule. The name is held as text and is not compared against any list: the procedures
    belong to the computing systems, so a toolkit-side enumeration here would refuse a procedure the
    moment it is designed.

    Not established: that any procedure by this name exists. Whether a named procedure is provided is
    asked by the step that would call it, so a configuration naming one loads here and is refused
    there.
    """

    review: bool = False
    """Whether a review stop is checked after each judgement's evidence row is built.

    It is OPTIONAL and `False` by default, so a configuration that omits it runs as before: a judgement's
    recorded choice is consumed without asking for its confirmation on the run's own evidence. When true,
    the rows that write a judgement's evidence become checkpoints, and the run ends there until every
    needed address of that judgement carries a record that the choice was applied on that evidence.

    Not established: that a review run has a selection document to confirm choices in; the pre-run step
    refuses a review with no selection document, because there is no recorded choice to review.
    """

    def __post_init__(self) -> None:
        """Refuse a procedure name that is not non-empty text, and a review flag that is not a boolean."""
        if self.automatic_selection is not None and (
            not isinstance(self.automatic_selection, str) or not self.automatic_selection.strip()
        ):
            raise MainConfigurationError(
                f"field 'judgement.automatic_selection' is {self.automatic_selection!r}: it names a "
                "procedure that would choose the models without a human, so it is non-empty text and "
                "nothing else; omit the field to keep the judgement stage"
            )
        if not isinstance(self.review, bool):
            raise MainConfigurationError(
                f"field 'judgement.review' is {self.review!r}: it turns the review stop on or off, so it is "
                "true or false and nothing else; omit it for false"
            )


@dataclass(frozen=True)
class LocalConfiguration:
    """The `[local]` table: how much of this machine a local-mode run may use."""

    cores: int
    """A positive integer, required in this table: the engine's `--cores` value.

    It bounds every job the run schedules on this machine.

    Not established: that the machine HAS that many usable cores. A value larger than the host is the
    scheduler's or the operating system's to refuse, and this type checks the form only.
    """

    def __post_init__(self) -> None:
        """Refuse a core count that is not a positive integer."""
        _positive_integer_value(self.cores, "local.cores")


@dataclass(frozen=True)
class ResourceRequest:
    """A row's or the engine job's CPU, memory and time request: all three fields required and positive."""

    cpus: int
    """The number of CPUs the request asks for, as a positive integer."""

    memory_mb: int
    """The memory the request asks for, in megabytes, as a positive integer."""

    time_minutes: int
    """The wall time the request allows, in minutes, as a positive integer."""

    def __post_init__(self) -> None:
        """Refuse a value that is not a positive integer, naming the request's field."""
        _positive_integer_value(self.cpus, "cpus")
        _positive_integer_value(self.memory_mb, "memory_mb")
        _positive_integer_value(self.time_minutes, "time_minutes")


@dataclass(frozen=True)
class ResourceOverride:
    """A named row's override of the default request: any of the three fields may be absent."""

    cpus: int | None = None
    """The row's CPU count, as a positive integer, or `None` to keep the default CPU count."""

    memory_mb: int | None = None
    """The row's memory in megabytes, as a positive integer, or `None` to keep the default memory."""

    time_minutes: int | None = None
    """The row's wall time in minutes, as a positive integer, or `None` to keep the default time."""

    def __post_init__(self) -> None:
        """Refuse a present value that is not a positive integer, naming the request's field."""
        if self.cpus is not None:
            _positive_integer_value(self.cpus, "cpus")
        if self.memory_mb is not None:
            _positive_integer_value(self.memory_mb, "memory_mb")
        if self.time_minutes is not None:
            _positive_integer_value(self.time_minutes, "time_minutes")


@dataclass(frozen=True)
class AllocationConfiguration:
    """The `[slurm.allocation]` table: the one-allocation job's size and the share kept for the engine."""

    cpus: int
    """The CPUs the one-allocation job reserves, as a positive integer; required in this table."""

    memory_mb: int
    """The memory the one-allocation job reserves, in megabytes, as a positive integer; required in this table."""

    time_minutes: int
    """The wall time the one-allocation job asks for, in minutes, as a positive integer; required in this table."""

    engine_cpus: int
    """The CPUs kept for the engine inside the allocation, a positive integer less than `cpus`; required."""

    engine_memory_mb: int
    """The memory kept for the engine inside the allocation, in megabytes, positive and less than `memory_mb`; required."""

    def __post_init__(self) -> None:
        """Refuse a non-positive or non-integer field, and a share that leaves no room for a row."""
        for field_name in _ALLOCATION_KEYS:
            _positive_integer_value(getattr(self, field_name), f"slurm.allocation.{field_name}")
        if self.engine_cpus >= self.cpus:
            raise MainConfigurationError(
                f"field 'slurm.allocation.engine_cpus' is {self.engine_cpus!r}: the share kept for the engine "
                f"must be less than slurm.allocation.cpus ({self.cpus!r}), so at least one CPU is left for a row"
            )
        if self.engine_memory_mb >= self.memory_mb:
            raise MainConfigurationError(
                f"field 'slurm.allocation.engine_memory_mb' is {self.engine_memory_mb!r}: the share kept for the "
                f"engine must be less than slurm.allocation.memory_mb ({self.memory_mb!r}), so at least one "
                "megabyte is left for a row"
            )


@dataclass(frozen=True)
class SlurmConfiguration:
    """The `[slurm]` table: the scheduler connection, the row requests and the engine's own job.

    The connection is required whenever the table is present; which request table a mode reads, and
    that a default request is stated whenever the table is present, are `MainConfiguration`'s
    questions because only it knows the mode.

    Not established: that the partition and account exist on the cluster, or that a time limit is
    within the partition's maximum. Those are the scheduler's refusals, and they arrive when a job is
    submitted.
    """

    partition: str
    """The cluster partition an HPC mode submits to, as non-empty text; required in this table."""

    account: str
    """The scheduler account an HPC mode bills, as non-empty text; required in this table."""

    jobs: int | None = None
    """The engine's job limit in `batch_job` mode, which submits one job per rule.

    It is OPTIONAL here and required by that mode in `MainConfiguration`, so the table's own type
    cannot refuse a configuration that simply is not in that mode.
    """

    default: ResourceRequest | None = None
    """The `[slurm.default]` request every row takes unless a later table overrides a field.

    It is OPTIONAL here and required by `MainConfiguration` whenever the table is present, so the
    table's own type cannot refuse a configuration that simply omits the request.
    """

    rows: Mapping[str, ResourceOverride] = field(default_factory=dict)
    """The `[slurm.rows.{row}]` overrides, each naming a row and overriding any of the default's three fields.

    Empty by default, so a run that overrides no row takes the default request for every row. The row
    names are held as text; whether each names a row of the run's rule table is the pre-run step's
    question, because this module does not import the workflow graph.
    """

    allocation: AllocationConfiguration | None = None
    """The `[slurm.allocation]` table: the one-allocation job's CPUs, memory and time and the engine's share.

    It is OPTIONAL here and required by that mode in `MainConfiguration` for
    `1_job_many_srun_tasks`, so the table's own type cannot refuse a configuration in another mode.
    """

    engine: ResourceRequest | None = None
    """The `[slurm.engine]` request of the engine's own job, as its CPUs, memory and time in minutes.

    Its CPUs, memory and time are each a positive integer. It is OPTIONAL here and required by that mode in `MainConfiguration`
    for `batch_job`, so the table's own type cannot refuse a configuration in another mode.
    """

    def __post_init__(self) -> None:
        """Refuse an empty text field, a non-positive limit, and a request or override of the wrong type."""
        _text_value(self.partition, "slurm.partition")
        _text_value(self.account, "slurm.account")
        if self.jobs is not None:
            _positive_integer_value(self.jobs, "slurm.jobs")
        if self.default is not None and not isinstance(self.default, ResourceRequest):
            raise MainConfigurationError(
                f"field 'slurm.default' is {self.default!r}: it is a ResourceRequest carrying the default rows request"
            )
        if self.engine is not None and not isinstance(self.engine, ResourceRequest):
            raise MainConfigurationError(
                f"field 'slurm.engine' is {self.engine!r}: it is a ResourceRequest carrying the engine job's "
                "own request"
            )
        if not isinstance(self.rows, Mapping):
            raise MainConfigurationError(
                f"field 'slurm.rows' is {self.rows!r}: it is a table mapping a row name to its request overrides"
            )
        for row_name, override in self.rows.items():
            if not isinstance(row_name, str) or not row_name.strip():
                raise MainConfigurationError(
                    f"field 'slurm.rows' carries the row name {row_name!r}: a row name is non-empty text"
                )
            if not isinstance(override, ResourceOverride):
                raise MainConfigurationError(
                    f"field 'slurm.rows.{row_name}' is {override!r}: it is a ResourceOverride carrying the row's "
                    "own fields"
                )
        object.__setattr__(self, "rows", MappingProxyType(dict(self.rows)))
        if self.allocation is not None and not isinstance(self.allocation, AllocationConfiguration):
            raise MainConfigurationError(
                f"field 'slurm.allocation' is {self.allocation!r}: it is an AllocationConfiguration carrying "
                "the allocation's size and the engine's share"
            )


@dataclass(frozen=True)
class VersionStackingConfiguration:
    """The `[version_stacking]` table: which rules a run rebuilds, and whether mixed toolkit commits are admitted.

    A run at a new toolkit commit leaves every rule whose rendered text did not change as it was, so
    the outputs it keeps carry the earlier commit. This table is how a user asks for the mix on
    purpose.

    Whether two commits are compatible is the user's judgement; this type records the choice and
    decides nothing about it.
    """

    rerun_rules: tuple[str, ...] = ()
    """The names of rules the command passes to the engine as rules to rebuild in every run.

    A name listed here is rebuilt whatever the engine thinks is up to date. Empty by default. The
    list is read at EVERY run, so a name left in it is rebuilt again by each later run until it is
    removed. Names are held as text; whether each is a row of the rule table, and whether the list
    rebuilds every row the run builds below the ones it names, are the pre-run step's questions.

    Not established: that a rule name exists, or that rebuilding it leaves a coherent set of outputs.
    """

    allow_mixed_versions: bool = False
    """Whether the end-of-run step admits a system whose rules persisted unequal identities.

    `False` by default: the run is then refused, naming the two rules. `True` records every rule's
    identity and names the mixed systems instead.
    """

    def __post_init__(self) -> None:
        """Store the rule names as a tuple, then refuse a name that is not non-empty text and a flag that is not a boolean."""
        object.__setattr__(self, "rerun_rules", _name_list_value(self.rerun_rules, "version_stacking.rerun_rules"))
        _boolean_value(self.allow_mixed_versions, "version_stacking.allow_mixed_versions")


@dataclass(frozen=True)
class DependenceModellingConfiguration:
    """The `[dependence_modelling]` table: the candidate settings the pre-selection diagnostics compare.

    The one field is `candidate_grid`, an ordered tuple of `FitSetting` values. It defaults to the legacy
    grid of 48 settings. Only the diagnostics that run before a selection exists read it; the final fit
    reads the selection document and never this table.

    Not established: that a setting is admissible for a class's statistics; a conditioning set is checked
    against the class's statistics where the grid is used.
    """

    candidate_grid: tuple[FitSetting, ...] = LEGACY_CANDIDATE_GRID
    """The ordered joint-model settings the diagnostics compare before a selection exists.

    Written as one `[[dependence_modelling.candidate_grid]]` table per setting, each naming the four fit
    controls and optionally a conditioning set. The default, used when the table or the field is absent,
    is the legacy grid of 48 settings. An empty grid and a repeated setting are refused, and the order
    written is the order compared.

    Not established: that a setting suits a class's data; the grid is a list of candidates, not a choice.
    """

    def __post_init__(self) -> None:
        """Store the grid as a tuple, then refuse an empty grid, a non-setting entry and a repeated setting."""
        if isinstance(self.candidate_grid, str) or not isinstance(self.candidate_grid, list | tuple):
            raise MainConfigurationError(
                f"field 'dependence_modelling.candidate_grid' is {self.candidate_grid!r}: it is a list of "
                "fit settings, and a value of another kind names no setting to compare"
            )
        grid = tuple(self.candidate_grid)
        object.__setattr__(self, "candidate_grid", grid)
        if not grid:
            raise MainConfigurationError(
                "field 'dependence_modelling.candidate_grid' is empty: a grid with no setting compares "
                "nothing; name at least one setting, or omit the table to use the legacy grid of 48"
            )
        for index, setting in enumerate(grid):
            if not isinstance(setting, FitSetting):
                raise MainConfigurationError(
                    f"field 'dependence_modelling.candidate_grid' entry {index} is {setting!r}: every entry is "
                    "a FitSetting"
                )
            if setting in grid[:index]:
                raise MainConfigurationError(
                    f"field 'dependence_modelling.candidate_grid' entry {index} repeats an earlier setting "
                    f"{setting!r}: a repeated setting would be fitted and tested twice for one model; remove it"
                )

    def to_document(self) -> dict[str, object]:
        """Return the table as the mapping the file states, with the grid written out setting by setting."""
        return {
            "candidate_grid": [
                {
                    "selection_criterion": setting.selection_criterion,
                    "parametric_method": setting.parametric_method,
                    "tree_criterion": setting.tree_criterion,
                    "select_trunc_lvl": setting.select_trunc_lvl,
                    "conditioning_set": list(setting.conditioning_set),
                }
                for setting in self.candidate_grid
            ]
        }


@dataclass(frozen=True)
class MarginalDistributionFittingConfiguration:
    """The `[marginal_distribution_fitting]` table: the run-level values the fitting system's rule reads.

    The first COMPUTE-SYSTEM table: a top-level table holding the values one compute system's rule reads
    before any selection exists, keyed by the system's identifier with each hyphen written as an
    underscore. Those values cannot live in the selection document, which the run may not have written
    yet, and they must not live in the code, because a toolkit-side value would make every run of the
    algorithm draw with a setting nobody chose. So they are configuration, and the table is REQUIRED:
    every run that continues past its checkpoint runs that rule, and a resumed run reads the same file.

    Three fields are required and two carry the owning design's defaults, written into the value here:
    `bootstrap_replicates` is 1999 when absent, and `calibration_finalists` is `None`, which means every
    candidate is calibrated rather than a count nobody wrote. The two route fields are also the side
    overrides of their pairs, and `ROUTE_SIDES` is the one map from a value to a side: `legacy-scales`
    and `legacy-screen` name the pre-refactor side, `real-space-likelihood` and `parametric-bootstrap`
    the current side. A pair's side is therefore stated once — by its route field, or by
    `[pre_refactor_pairs]`, never both — and `MainConfiguration` refuses the second statement.

    Not established: that any rule reads these values or that a fit exists for the thresholds given. The
    configuration states what the run is asked to do; the rule that does it and the data it fits are
    other systems' questions, and neither is reachable from here.
    """

    fit_metric_set: str
    """Which scoring route the fitting rule uses: `legacy-scales` or `real-space-likelihood`; REQUIRED.

    The value also states the side of its registered pair, so `pre_refactor_pairs` may not name that pair.
    """

    gof_pvalue_calibration: str
    """How a goodness-of-fit p-value is calibrated: `legacy-screen` or `parametric-bootstrap`; REQUIRED.

    The value also states the side of its registered pair, so `pre_refactor_pairs` may not name that pair.
    """

    pvalue_thresholds: tuple[float, float]
    """Two numbers, each strictly between 0 and 1, the first less than the second; REQUIRED."""

    bootstrap_replicates: int = _DEFAULT_BOOTSTRAP_REPLICATES
    """A positive integer, `1999` when absent, written into the value by the loader."""

    calibration_finalists: int | None = None
    """A positive integer, or `None` when absent, which means every candidate is calibrated."""

    def __post_init__(self) -> None:
        """Refuse a route value outside its closed set, a threshold pair the form forbids and a count that is not a positive integer."""
        _closed_value(self.fit_metric_set, FIT_METRIC_SETS, "marginal_distribution_fitting.fit_metric_set")
        _closed_value(
            self.gof_pvalue_calibration,
            GOF_PVALUE_CALIBRATIONS,
            "marginal_distribution_fitting.gof_pvalue_calibration",
        )
        object.__setattr__(
            self,
            "pvalue_thresholds",
            _pvalue_thresholds_value(self.pvalue_thresholds, "marginal_distribution_fitting.pvalue_thresholds"),
        )
        _positive_integer_value(self.bootstrap_replicates, "marginal_distribution_fitting.bootstrap_replicates")
        if self.calibration_finalists is not None:
            _positive_integer_value(self.calibration_finalists, "marginal_distribution_fitting.calibration_finalists")

    def to_document(self) -> dict[str, object]:
        """Return this table as the document the run-start record and the provenance file carry.

        Every field is written, including the two the loader defaulted, so a reader of the record learns
        the replicate count the run drew with rather than re-deriving it from the form.
        """
        return {
            "fit_metric_set": self.fit_metric_set,
            "gof_pvalue_calibration": self.gof_pvalue_calibration,
            "pvalue_thresholds": list(self.pvalue_thresholds),
            "bootstrap_replicates": self.bootstrap_replicates,
            "calibration_finalists": self.calibration_finalists,
        }


@dataclass(frozen=True)
class EventOccurrenceModellingConfiguration:
    """The `[event_occurrence_modelling]` table: the run-level values the occurrence system's rules read.

    The second COMPUTE-SYSTEM table, REQUIRED for the reason the first is: the occurrence rules run in
    every run that reaches the marginals stage and read these values before any selection exists, so a
    default would be a setting no operator chose. Five fields are required. `count_route` is optional and
    absent means the system's default route, which this module cannot name because it imports no compute
    system; the run-preparation step resolves the name and refuses one the system's registry does not hold.

    Not established: that a count route named here is registered, or that the year start and the missing-day
    limit suit the observed calendar. The system's registry and the record it builds are those questions.
    """

    year_start: str
    """The month and day a record year starts, as text `MM-DD`; REQUIRED. `02-29` and a month-day that does not exist are refused."""

    missing_day_limit: int
    """The most uncovered days a record year may hold and still count; a positive integer, REQUIRED."""

    synthetic_years: int
    """The number of synthetic years a run simulates; a positive integer, REQUIRED."""

    count_route: str | None = field(default=None, kw_only=True)
    """The name of the count route, or `None` when absent, which means the system's default route."""

    reserve: int | float
    """The fraction of candidates drawn beyond the slots a type needs; a number at least 0, REQUIRED."""

    draw_limit: int
    """The most draws a candidate pool may make before it reports a shortfall; a positive integer, REQUIRED."""

    def __post_init__(self) -> None:
        """Refuse a year start that is not a real month-day other than 02-29, a limit that is not a positive integer, a negative or non-finite reserve and a route that is not text."""
        _year_start_value(self.year_start, "event_occurrence_modelling.year_start")
        _positive_integer_value(self.missing_day_limit, "event_occurrence_modelling.missing_day_limit")
        _positive_integer_value(self.synthetic_years, "event_occurrence_modelling.synthetic_years")
        _reserve_value(self.reserve, "event_occurrence_modelling.reserve")
        _positive_integer_value(self.draw_limit, "event_occurrence_modelling.draw_limit")
        if self.count_route is not None:
            _text_value(self.count_route, "event_occurrence_modelling.count_route")

    def to_document(self) -> dict[str, object]:
        """Return this table as the document the run-start record and the provenance file carry; every field is written."""
        return {
            "year_start": self.year_start,
            "missing_day_limit": self.missing_day_limit,
            "synthetic_years": self.synthetic_years,
            "count_route": self.count_route,
            "reserve": self.reserve,
            "draw_limit": self.draw_limit,
        }


@dataclass(frozen=True)
class TimeseriesSynthesisDecisionConfiguration:
    """One decision's entry of `[timeseries_synthesis]`: the route it selects and that route's parameters.

    The route has no default and the parameters have none either: a decision the table names states its route, and
    each parameter the route declares is stated by the operator. This module imports no compute system, so it
    checks the form of the entry — a closed decision name, text for the route, a table of scalar or list values —
    and the system's route mechanism checks the name and the parameters against what the route declares.

    Not established: that the route is registered for the decision or that the parameters are the ones it declares.
    """

    decision: str
    """The decision's name: one of `TIMESERIES_SYNTHESIS_ROUTE_DECISIONS`."""

    route: str
    """The name of the selected route, as non-empty text."""

    parameters: Mapping[str, object] = field(default_factory=dict)
    """The route's parameter table: names to a boolean, number, text, list of those or a table of text keys to those; empty when none."""

    def __post_init__(self) -> None:
        """Refuse a decision outside the closed set, a route that is not text and a parameter that is not a plain value."""
        _closed_value(self.decision, TIMESERIES_SYNTHESIS_ROUTE_DECISIONS, "timeseries_synthesis decision")
        _text_value(self.route, f"timeseries_synthesis.{self.decision}.route")
        object.__setattr__(
            self,
            "parameters",
            _parameter_table_value(self.parameters, f"timeseries_synthesis.{self.decision}.parameters"),
        )

    def to_document(self) -> dict[str, object]:
        """Return this entry as the document a record carries: the route and its parameters, lists written as lists and tables as tables."""
        return {
            "route": self.route,
            "parameters": {name: _parameter_document(value) for name, value in self.parameters.items()},
        }


def _parameter_document(value: object) -> object:
    """Return one parameter value as the document form: a list for a tuple, a plain table for a read-only table."""
    if isinstance(value, tuple):
        return list(value)
    if isinstance(value, Mapping):
        return dict(value)
    return value


@dataclass(frozen=True)
class TimeseriesSynthesisConfiguration:
    """The `[timeseries_synthesis]` table: the timeseries-synthesis system's route selections.

    A compute-system table that is OPTIONAL in the file, because a run that does not exercise the system names none
    of its decisions; the system's own preflight requires it for a run that does. It holds one entry per decision the
    table names and the ordered `lag_supply` methods. `pair_sides` is the derivation of each legacy pair's side from
    the selected route, which `MainConfiguration.side_selection` reads.

    Not established: that the decisions named here are all the decisions the run reaches, or that a method is
    registered; the system's preflight asks both.
    """

    decisions: tuple[TimeseriesSynthesisDecisionConfiguration, ...] = ()
    """The decisions the table names, each once, in the order written."""

    lag_supply_methods: tuple[str, ...] | None = None
    """The ordered lag methods of `lag_supply`, non-empty and without a repeat; `None` when the table does not name it."""

    diagnostic_record: bool = False
    """Whether the synthesis row writes `synthesis_diagnostic.nc`; off when absent."""

    vertical_datum: str | None = None
    """The vertical datum the row states for its published water-level variables; required when the row runs."""

    tidal_epoch: str | None = None
    """The tidal epoch the row states for its published water-level variables; required when the row runs."""

    def __post_init__(self) -> None:
        """Refuse an entry of another kind, a decision named twice and a method list that is empty, repeats or holds a non-name."""
        if isinstance(self.decisions, str | Mapping) or not isinstance(self.decisions, list | tuple):
            raise MainConfigurationError(
                f"field 'timeseries_synthesis' holds decisions {self.decisions!r}: they are a sequence of one "
                "entry per decision the table names"
            )
        decisions = tuple(self.decisions)
        seen: set[str] = set()
        for entry in decisions:
            if not isinstance(entry, TimeseriesSynthesisDecisionConfiguration):
                raise MainConfigurationError(
                    f"field 'timeseries_synthesis' holds {entry!r}: each decision is a "
                    "TimeseriesSynthesisDecisionConfiguration, so a value of another kind carries settings nothing reads"
                )
            if entry.decision in seen:
                raise MainConfigurationError(
                    f"field 'timeseries_synthesis.{entry.decision}' is stated twice: a decision selects one route, "
                    "so the table names it once"
                )
            seen.add(entry.decision)
        object.__setattr__(self, "decisions", decisions)
        if not isinstance(self.diagnostic_record, bool):
            raise MainConfigurationError(
                f"field 'timeseries_synthesis.diagnostic_record' is {self.diagnostic_record!r}: it is a boolean"
            )
        for name in ("vertical_datum", "tidal_epoch"):
            value = getattr(self, name)
            if value is not None and (not isinstance(value, str) or not value.strip()):
                raise MainConfigurationError(
                    f"field 'timeseries_synthesis.{name}' is {value!r}: it is non-empty text or absent"
                )
        if self.lag_supply_methods is not None:
            object.__setattr__(
                self,
                "lag_supply_methods",
                _lag_methods_value(self.lag_supply_methods, "timeseries_synthesis.lag_supply.methods"),
            )

    def pair_sides(self) -> dict[str, str]:
        """Return the side each legacy pair runs under the selected routes, for the decisions this table names.

        The legacy route of a decision names the pre-refactor side of its pair and every other route of that decision
        names the current side. A decision this table does not name contributes nothing, so a run that omits the table
        derives no side.
        """
        derived: dict[str, str] = {}
        for entry in self.decisions:
            legacy = TIMESERIES_SYNTHESIS_LEGACY_ROUTES.get(entry.decision)
            if legacy is not None:
                legacy_route, pair = legacy
                derived[pair] = pairs.PRE_REFACTOR if entry.route == legacy_route else pairs.CURRENT
        return derived

    def to_document(self) -> dict[str, object]:
        """Return the table as the document a record carries: one sub-table per decision, then `lag_supply` when named."""
        document: dict[str, object] = {entry.decision: entry.to_document() for entry in self.decisions}
        if self.lag_supply_methods is not None:
            document[_TIMESERIES_SYNTHESIS_LAG_SUPPLY] = {"methods": list(self.lag_supply_methods)}
        if self.diagnostic_record:
            document["diagnostic_record"] = True
        if self.vertical_datum is not None:
            document["vertical_datum"] = self.vertical_datum
        if self.tidal_epoch is not None:
            document["tidal_epoch"] = self.tidal_epoch
        return document


@dataclass(frozen=True)
class GeneratorValidationDecisionConfiguration:
    """One decision's entry of `[generator_validation]`: the route it selects and its route-specific settings.

    `decision` is one of `_GENERATOR_VALIDATION_KEYS`; `route` is the name the loader checks against the
    decision's registry by name only; `settings` is the raw table the selected route's settings validator
    checks when `generator_validation.routes.resolve_routes` resolves the run table.

    Not established: that the settings are the ones the selected route declares; the route's own validator
    is the one place that is checked.
    """

    decision: str
    route: str
    settings: Mapping[str, object] = field(default_factory=dict)

    def __post_init__(self) -> None:
        """Refuse a decision outside the closed set, a route that is not text and a setting that is not a plain value."""
        _closed_value(self.decision, _GENERATOR_VALIDATION_KEYS, "generator_validation decision")
        _text_value(self.route, f"generator_validation.{self.decision}.route")
        object.__setattr__(
            self,
            "settings",
            _parameter_table_value(self.settings, f"generator_validation.{self.decision}.settings"),
        )

    def to_document(self) -> str | dict[str, object]:
        """Return this entry as the document a record carries: the route name, or `route` and `settings` when settings are held."""
        if not self.settings:
            return self.route
        return {
            "route": self.route,
            "settings": {name: _parameter_document(value) for name, value in self.settings.items()},
        }


@dataclass(frozen=True)
class GeneratorValidationConfiguration:
    """The `[generator_validation]` table: generator-validation's route selections.

    A compute-system table that is OPTIONAL in the file, because a run that does not exercise the system names
    none of its decisions; the system's own preflight requires it for a run that does. A table that is present
    must name `tau_statistic`, since that decision has no default. It holds one entry per decision the table
    names. `to_document` is the run-level table the system's `resolve_routes` reads, so a record and the
    configuration resolve to the same routes.

    Not established: that the decisions named here are all the decisions the run reaches; the system's
    preflight asks that.
    """

    decisions: tuple[GeneratorValidationDecisionConfiguration, ...] = ()

    def __post_init__(self) -> None:
        """Refuse an entry of another kind and a decision named twice."""
        if isinstance(self.decisions, str | Mapping) or not isinstance(self.decisions, list | tuple):
            raise MainConfigurationError(
                f"field 'generator_validation' holds decisions {self.decisions!r}: they are a sequence of one "
                "entry per decision the table names"
            )
        decisions = tuple(self.decisions)
        seen: set[str] = set()
        for entry in decisions:
            if not isinstance(entry, GeneratorValidationDecisionConfiguration):
                raise MainConfigurationError(
                    f"field 'generator_validation' holds {entry!r}: each decision is a "
                    "GeneratorValidationDecisionConfiguration, so a value of another kind carries settings nothing reads"
                )
            if entry.decision in seen:
                raise MainConfigurationError(
                    f"field 'generator_validation.{entry.decision}' is stated twice: a decision selects one route, "
                    "so the table names it once"
                )
            seen.add(entry.decision)
        object.__setattr__(self, "decisions", decisions)

    def to_document(self) -> dict[str, object]:
        """Return the run-level table as the document a record carries: one key per decision, in the order written."""
        return {entry.decision: entry.to_document() for entry in self.decisions}


@dataclass(frozen=True)
class ReconciliationToleranceConfiguration:
    """One pair's tolerances of `[reconciliation]`: a table value and a series recomputation agree when
    `|table - series| <= atol + rtol * |series|`.

    Both are required and carry no default: the tolerance is a statement of how closely two computations of one number
    must agree, and a run that did not state it has no such statement to publish.

    Not established: that the tolerance suits the statistic; the operator chooses it.
    """

    rtol: float
    """The relative tolerance: a finite number at least 0."""

    atol: float
    """The absolute tolerance, in the table's unit: a finite number at least 0."""

    def __post_init__(self) -> None:
        """Refuse a tolerance that is not a finite number at least 0, and hold both as floats."""
        object.__setattr__(self, "rtol", _tolerance_value(self.rtol, "reconciliation.rtol"))
        object.__setattr__(self, "atol", _tolerance_value(self.atol, "reconciliation.atol"))

    def to_document(self) -> dict[str, object]:
        """Return the tolerances as the document a record carries."""
        return {"rtol": self.rtol, "atol": self.atol}


@dataclass(frozen=True)
class ReconciliationConfiguration:
    """The `[reconciliation]` table: one `ReconciliationToleranceConfiguration` for each registered reconciliation pair.

    The pairs are the ones `boundary_condition_output/reconciliation.toml` registers, so the table names every one of
    them and no other: a pair left out would be compared under a tolerance nobody chose, and a name the registry does not
    hold configures a comparison nothing makes.

    Not established: that the pair names are the ones a later registry holds; a pair added to the registry refuses every
    file that does not yet state it.
    """

    tolerances: Mapping[str, ReconciliationToleranceConfiguration]
    """Registered pair name to its tolerances, read-only."""

    def __post_init__(self) -> None:
        """Refuse a value that is not a table of tolerances, an unregistered pair and a registered pair left out."""
        if not isinstance(self.tolerances, Mapping):
            raise MainConfigurationError(
                f"field 'reconciliation' is {self.tolerances!r}: it is a table mapping each registered pair to its "
                "tolerances, and a value of another kind states none"
            )
        registered = registered_pair_names()
        unregistered = sorted(set(self.tolerances) - set(registered))
        if unregistered:
            raise MainConfigurationError(
                f"field 'reconciliation' names {unregistered}, which no reconciliation pair is registered under: "
                f"the registered pairs are {list(registered)}"
            )
        missing = [pair for pair in registered if pair not in self.tolerances]
        if missing:
            raise MainConfigurationError(
                f"field 'reconciliation' states no tolerances for {missing}: every registered pair "
                f"({list(registered)}) needs an rtol and an atol, and there is no default"
            )
        for pair, entry in self.tolerances.items():
            if not isinstance(entry, ReconciliationToleranceConfiguration):
                raise MainConfigurationError(
                    f"field 'reconciliation.{pair}' is {entry!r}: each pair's tolerances are a "
                    "ReconciliationToleranceConfiguration, so a value of another kind states none"
                )
        object.__setattr__(self, "tolerances", MappingProxyType({pair: self.tolerances[pair] for pair in registered}))

    def to_document(self) -> dict[str, object]:
        """Return the table as the document a record carries: one sub-table per pair, in registry order."""
        return {pair: entry.to_document() for pair, entry in self.tolerances.items()}


@dataclass(frozen=True)
class EventFrequencyAssessmentConfiguration:
    """The `[event_frequency_assessment]` table: the return-period declaration and the fit settings.

    The table the membership declaration rests on. Which statistic carries a return period is a property the run
    declares, so `members` holds one flag per modelled statistic and this module holds no list of statistic
    names. The declaration has two halves and neither stands alone: `methods` fits the durations, so a
    statistic it fits with no `members` flag is a modelled statistic whose membership the run never stated,
    and a member with no `methods` entry is one the run declares and then fits nothing.
    `pot_thresholds` completes the peaks-over-threshold side, because that fit samples the candidates above
    a level and a thresholdless fit fits nothing.

    What this type asks is the form's: a boolean is a boolean, a duration is non-empty text, a method name is
    one of `FIT_METHODS`. It does not establish that a family name, a measure id or a level is one the fit
    library can use, that the statistics named are the ones the run's selection methods model, or that a
    threshold lies inside the sample; those are the fit library's, the selection's and the sample's questions.
    """

    members: Mapping[str, bool]
    """The return-period set: one flag per modelled statistic, keyed by the statistic's identifier."""

    methods: Mapping[str, Mapping[str, tuple[str, ...]]]
    """Each modelled statistic's durations, each naming a non-empty subset of `FIT_METHODS`."""

    plotting_convention: tuple[float, float]
    """The `(alpha, beta)` plotting-position convention, each at least 0 and below 1; stated, never defaulted."""

    min_valid_replicate_share: float
    """The share of replicates an interval needs, above 0 and at most 1; REQUIRED, so no interval publishes on a share nobody set."""

    pot_thresholds: Mapping[str, Mapping[str, float]] = field(default_factory=dict)
    """The level each peaks-over-threshold duration is fitted above; REQUIRED for every such duration."""

    families: Mapping[str, tuple[str, ...]] | None = None
    """The candidate family names per fit method, or `None` for the fit library's own default set."""

    am_year_rule: str = _DEFAULT_AM_YEAR_RULE
    """How a record year without a value enters the annual-maxima fit: one of `AM_YEAR_RULES`."""

    estimator: str = _DEFAULT_ESTIMATOR
    """Which estimator fits the distribution: one of `ESTIMATORS`; `lmoments` takes no censoring."""

    interval_method: str = _DEFAULT_INTERVAL_METHOD
    """Which bootstrap draws the interval: one of `INTERVAL_METHODS`."""

    bootstrap_replicates: int = _DEFAULT_BOOTSTRAP_REPLICATES
    """How many replicates the interval draws: a positive integer, `1999` when absent."""

    ranking_measure: str = _DEFAULT_RANKING_MEASURE
    """The goodness-of-fit measure the candidate families are ranked on, as the measure registry names it."""

    target_return_periods: tuple[float, ...] | None = None
    """The positive return periods the target intervals are evaluated at, or `None` when absent; an active labelling row requires it."""

    interval_forms: tuple[str, ...] = INTERVAL_FORM_NAMES
    """The interval forms the run publishes, an ordered subset of `INTERVAL_FORM_NAMES`; every form when absent."""

    pre_refactor_duplicate_values_max_return: bool | None = None
    """Whether the legacy assignment admits duplicate values up to a maximum return; Read by the pre-refactor side of a univariate pair; absent is refused by the active labelling row."""

    pre_refactor_interval_alpha: float | None = None
    """The legacy interval's two-sided alpha, strictly above 0 and below 1; Read by the pre-refactor side of a univariate pair; absent is refused by the active labelling row."""

    pre_refactor_bootstrap_samples: int | None = None
    """The legacy bootstrap's resample count, a positive integer; Read by the pre-refactor side of a univariate pair; absent is refused by the active labelling row."""

    multivariate_max_subset_size: int = _DEFAULT_MULTIVARIATE_MAX_SUBSET_SIZE
    """The largest subset of the class's member statistics the joint query combines: an integer at least 2, `3` when absent."""

    joint_query_points: int = _DEFAULT_JOINT_QUERY_POINTS
    """The number of joint draws one point query makes: an integer at least 1, `1000000` when absent."""

    joint_query_replicates: int = _DEFAULT_JOINT_QUERY_REPLICATES
    """The number of replicate query draws one joint estimate makes: an integer at least `MIN_REPLICATES` (8), `8` when absent."""

    joint_query_replicate_points: int = _DEFAULT_JOINT_QUERY_REPLICATE_POINTS
    """The number of joint draws each replicate query makes: an integer at least 1, `10000` when absent."""

    multivariate_bootstrap_replicates: int = _DEFAULT_MULTIVARIATE_BOOTSTRAP_REPLICATES
    """The number of record-year bootstrap replicates the multivariate interval draws: an integer at least 1, `199` when absent."""

    multivariate_draw_budget: int = _DEFAULT_MULTIVARIATE_DRAW_BUDGET
    """The most joint vectors one run may draw: an integer at least 1, `100000000000` when absent."""

    multivariate_marginal_source: str = _DEFAULT_MULTIVARIATE_MARGINAL_SOURCE
    """The registry value selecting the marginal source: non-empty text, `accepted-marginal` when absent."""

    multivariate_interval_method: str = _DEFAULT_MULTIVARIATE_INTERVAL_METHOD
    """The registry value selecting the interval method: non-empty text, `record_year_bootstrap` when absent."""

    multivariate_subset_rule: str = _DEFAULT_MULTIVARIATE_SUBSET_RULE
    """The registry value selecting the subset rule: non-empty text, `size-range` when absent."""

    multivariate_unresolved_policy: str = _DEFAULT_MULTIVARIATE_UNRESOLVED_POLICY
    """The registry value selecting the unresolved-count policy: non-empty text, `report` when absent."""

    multivariate_rate_record: str = _DEFAULT_MULTIVARIATE_RATE_RECORD
    """The registry value selecting the annualising record: non-empty text, `observed` when absent."""

    def __post_init__(self) -> None:
        """Refuse a declaration whose halves disagree, and a value outside the form its field takes."""
        members = _member_flags_value(self.members)
        methods = _method_schedule_value(self.methods)
        thresholds = _pot_thresholds_value(self.pot_thresholds)
        for statistic in methods:
            if statistic not in members:
                raise MainConfigurationError(
                    f"field 'event_frequency_assessment.methods' fits the statistic {statistic!r} that field "
                    "'event_frequency_assessment.members' holds no entry for: whether a statistic carries a "
                    "return period is declared, so a statistic this run fits states its membership; add "
                    f"members.{statistic} to the table"
                )
        for statistic, flagged in members.items():
            if flagged and statistic not in methods:
                raise MainConfigurationError(
                    f"field 'event_frequency_assessment.members' marks {statistic!r} a member and field "
                    "'event_frequency_assessment.methods' names no duration for it: a member with no method is "
                    f"fitted at no duration, so the run declares and fits nothing; add a methods.{statistic} "
                    "table or flag it false"
                )
        for statistic, durations in methods.items():
            for duration, names in durations.items():
                if "peaks_over_threshold" in names and duration not in thresholds.get(statistic, {}):
                    raise MainConfigurationError(
                        "field 'event_frequency_assessment.pot_thresholds' holds no threshold for "
                        f"'{statistic}.{duration}', which field 'event_frequency_assessment.methods' fits by "
                        "peaks over threshold: that fit samples the candidates above a level, so the run "
                        "states the level it samples above"
                    )
        for statistic, durations in thresholds.items():
            for duration in durations:
                if statistic not in methods or duration not in methods[statistic]:
                    raise MainConfigurationError(
                        "field 'event_frequency_assessment.pot_thresholds' names the fit "
                        f"'{statistic}.{duration}', which field 'event_frequency_assessment.methods' makes at "
                        "no duration: a threshold for a fit the run never makes is a setting nothing reads"
                    )
        object.__setattr__(self, "members", members)
        object.__setattr__(self, "methods", methods)
        object.__setattr__(self, "pot_thresholds", thresholds)
        if self.families is not None:
            object.__setattr__(self, "families", _families_value(self.families))
        object.__setattr__(self, "plotting_convention", _plotting_convention_value(self.plotting_convention))
        _share_value(self.min_valid_replicate_share, "event_frequency_assessment.min_valid_replicate_share")
        _closed_value(self.am_year_rule, AM_YEAR_RULES, "event_frequency_assessment.am_year_rule")
        _closed_value(self.estimator, ESTIMATORS, "event_frequency_assessment.estimator")
        _closed_value(self.interval_method, INTERVAL_METHODS, "event_frequency_assessment.interval_method")
        _positive_integer_value(self.bootstrap_replicates, "event_frequency_assessment.bootstrap_replicates")
        _text_value(self.ranking_measure, "event_frequency_assessment.ranking_measure")
        if self.target_return_periods is not None:
            object.__setattr__(
                self,
                "target_return_periods",
                _positive_number_sequence_value(
                    self.target_return_periods, "event_frequency_assessment.target_return_periods"
                ),
            )
        object.__setattr__(self, "interval_forms", _interval_forms_value(self.interval_forms))
        if self.pre_refactor_duplicate_values_max_return is not None:
            _boolean_value(
                self.pre_refactor_duplicate_values_max_return,
                "event_frequency_assessment.pre_refactor_duplicate_values_max_return",
            )
        if self.pre_refactor_interval_alpha is not None:
            object.__setattr__(
                self,
                "pre_refactor_interval_alpha",
                _open_unit_number_value(
                    self.pre_refactor_interval_alpha, "event_frequency_assessment.pre_refactor_interval_alpha"
                ),
            )
        if self.pre_refactor_bootstrap_samples is not None:
            _positive_integer_value(
                self.pre_refactor_bootstrap_samples, "event_frequency_assessment.pre_refactor_bootstrap_samples"
            )
        _integer_at_least_value(
            self.multivariate_max_subset_size,
            _MIN_MULTIVARIATE_MAX_SUBSET_SIZE,
            "event_frequency_assessment.multivariate_max_subset_size",
        )
        _integer_at_least_value(
            self.joint_query_points,
            _MIN_JOINT_QUERY_POINTS,
            "event_frequency_assessment.joint_query_points",
        )
        _integer_at_least_value(
            self.joint_query_replicates,
            _MIN_JOINT_QUERY_REPLICATES,
            "event_frequency_assessment.joint_query_replicates",
        )
        _integer_at_least_value(
            self.joint_query_replicate_points,
            _MIN_JOINT_QUERY_REPLICATE_POINTS,
            "event_frequency_assessment.joint_query_replicate_points",
        )
        _integer_at_least_value(
            self.multivariate_bootstrap_replicates,
            _MIN_MULTIVARIATE_BOOTSTRAP_REPLICATES,
            "event_frequency_assessment.multivariate_bootstrap_replicates",
        )
        _integer_at_least_value(
            self.multivariate_draw_budget,
            _MIN_MULTIVARIATE_DRAW_BUDGET,
            "event_frequency_assessment.multivariate_draw_budget",
        )
        _text_value(
            self.multivariate_marginal_source,
            "event_frequency_assessment.multivariate_marginal_source",
        )
        _text_value(
            self.multivariate_interval_method,
            "event_frequency_assessment.multivariate_interval_method",
        )
        _text_value(
            self.multivariate_subset_rule,
            "event_frequency_assessment.multivariate_subset_rule",
        )
        _text_value(
            self.multivariate_unresolved_policy,
            "event_frequency_assessment.multivariate_unresolved_policy",
        )
        _text_value(
            self.multivariate_rate_record,
            "event_frequency_assessment.multivariate_rate_record",
        )

    def to_document(self) -> dict[str, object]:
        """Return this table as the document the run-start record carries; every field is written."""
        document: dict[str, object] = {
            "members": dict(self.members),
            "methods": {
                statistic: {duration: list(names) for duration, names in durations.items()}
                for statistic, durations in self.methods.items()
            },
            "pot_thresholds": {statistic: dict(durations) for statistic, durations in self.pot_thresholds.items()},
            "families": (
                None if self.families is None else {method: list(names) for method, names in self.families.items()}
            ),
            "am_year_rule": self.am_year_rule,
            "estimator": self.estimator,
            "interval_method": self.interval_method,
            "bootstrap_replicates": self.bootstrap_replicates,
            "min_valid_replicate_share": self.min_valid_replicate_share,
            "plotting_convention": list(self.plotting_convention),
            "ranking_measure": self.ranking_measure,
            "target_return_periods": (None if self.target_return_periods is None else list(self.target_return_periods)),
            "interval_forms": list(self.interval_forms),
            "pre_refactor_duplicate_values_max_return": self.pre_refactor_duplicate_values_max_return,
            "pre_refactor_interval_alpha": self.pre_refactor_interval_alpha,
            "pre_refactor_bootstrap_samples": self.pre_refactor_bootstrap_samples,
            "multivariate_max_subset_size": self.multivariate_max_subset_size,
            "joint_query_points": self.joint_query_points,
            "joint_query_replicates": self.joint_query_replicates,
            "joint_query_replicate_points": self.joint_query_replicate_points,
            "multivariate_bootstrap_replicates": self.multivariate_bootstrap_replicates,
            "multivariate_draw_budget": self.multivariate_draw_budget,
            "multivariate_marginal_source": self.multivariate_marginal_source,
            "multivariate_interval_method": self.multivariate_interval_method,
            "multivariate_subset_rule": self.multivariate_subset_rule,
            "multivariate_unresolved_policy": self.multivariate_unresolved_policy,
            "multivariate_rate_record": self.multivariate_rate_record,
        }
        return document


@dataclass(frozen=True)
class AssemblyProductConfiguration:
    """One product of `[observed_record_assembly.products]`: which legacy file it is, its rank and where the estate binds it.

    `resolved_path` and `sha256` are PREPARED fields: the pre-run step writes the absolute path the path key resolves
    to and the digest of that file's bytes into the run-start record's copy of the table, so the pre-selection body
    reads only the record. A main configuration file that states either is refused when it is loaded.
    """

    legacy_product: str
    """The text of one `LegacyProduct` value; the assembly system checks it against that closed set."""

    priority: int
    """The priority rank, a positive integer; rank 1 is merged first, and two products of one run never share a rank."""

    path_key: str
    """The logical path key text the estate's binding document resolves, parsed as a `PathKey`."""

    resolved_path: str | None = None
    """The absolute path the key resolved to at preparation, or `None` before preparation."""

    sha256: str | None = None
    """The hex digest of the resolved file's bytes at preparation, or `None` before preparation."""

    def __post_init__(self) -> None:
        """Refuse a rank that is not a positive integer, text fields that are not text and a path key that does not parse."""
        _text_value(self.legacy_product, "observed_record_assembly.products.legacy_product")
        _positive_integer_value(self.priority, "observed_record_assembly.products.priority")
        _text_value(self.path_key, "observed_record_assembly.products.path_key")
        try:
            PathKey.parse(self.path_key)
        except PathResolutionError as error:
            raise MainConfigurationError(
                f"field 'observed_record_assembly.products.path_key' is {self.path_key!r}: {error}"
            ) from error
        for name in ("resolved_path", "sha256"):
            value = getattr(self, name)
            if value is not None:
                _text_value(value, f"observed_record_assembly.products.{name}")

    def to_document(self) -> dict[str, object]:
        """Return this entry as the run-start record carries it; the two prepared fields are written once they are set."""
        document: dict[str, object] = {
            "legacy_product": self.legacy_product,
            "priority": self.priority,
            "path_key": self.path_key,
        }
        if self.resolved_path is not None:
            document["resolved_path"] = self.resolved_path
        if self.sha256 is not None:
            document["sha256"] = self.sha256
        return document


@dataclass(frozen=True)
class ObservedRecordAssemblyConfiguration:
    """The `[observed_record_assembly]` table: the licence's draw settings and the products the record is assembled from.

    OPTIONAL, like the other compute-system tables a run may not exercise. Every field is required when the table is
    present and none has a default, because a draw count or a level nobody chose changes what the licence rejects.
    The three rows `observed_record_pre_selection`, `observed_record_licence` and `observed_record_assembly` declare
    it as their configuration table, so a change to any field changes those rows' fingerprints.

    Not established: that a legacy product named here is the product the file at its path holds. The adaptor of that
    product reads the file and refuses a form it does not recognise.
    """

    n_bootstrap: int
    """The number of bootstrap resamples of each two-sample comparison; a positive integer."""

    n_per_sample: int
    """The number of rows each resample draws from each sample; a positive integer."""

    alpha: float
    """The significance level of every test of the licence; strictly between 0 and 1."""

    products: Mapping[str, AssemblyProductConfiguration]
    """One entry per product key, in the order the file states them; at least one."""

    def __post_init__(self) -> None:
        """Refuse a count that is not a positive integer, a level outside (0, 1), and an empty, repeated-rank or unnamed product set."""
        _positive_integer_value(self.n_bootstrap, "observed_record_assembly.n_bootstrap")
        _positive_integer_value(self.n_per_sample, "observed_record_assembly.n_per_sample")
        _open_unit_number_value(self.alpha, "observed_record_assembly.alpha")
        if not isinstance(self.products, Mapping) or not self.products:
            raise MainConfigurationError(
                f"field 'observed_record_assembly.products' is {self.products!r}: it is a non-empty table of one "
                "entry per product, and a record assembled from no product has nothing to merge"
            )
        ranks: dict[int, str] = {}
        for key, product in self.products.items():
            _text_value(key, "observed_record_assembly.products key")
            if not isinstance(product, AssemblyProductConfiguration):
                raise MainConfigurationError(
                    f"field 'observed_record_assembly.products.{key}' is {product!r}: each product is an "
                    "AssemblyProductConfiguration, so a value of another kind states no product"
                )
            if product.priority in ranks:
                raise MainConfigurationError(
                    f"field 'observed_record_assembly.products' gives {ranks[product.priority]!r} and {key!r} the "
                    f"priority {product.priority}: the merge orders products by rank, so a shared rank leaves "
                    "their order unstated"
                )
            ranks[product.priority] = key

    def to_document(self) -> dict[str, object]:
        """Return this table as the document the run-start record and the provenance file carry."""
        return {
            "n_bootstrap": self.n_bootstrap,
            "n_per_sample": self.n_per_sample,
            "alpha": self.alpha,
            "products": {key: product.to_document() for key, product in self.products.items()},
        }


@dataclass(frozen=True)
class ComputeSystemTables:
    """Every compute-system table of one run, as the single value each reader of the run passes on.

    One type rather than a field per system, because three readers carry the same set: the configuration
    returns it, the run-start record stores it and the end-of-run provenance file names it by value. A
    table a later system adds is a field here, and each reader's document grows by one key with no second
    place to state which systems the run was prepared with.

    The document form is one level of nesting — each table under its own name, its fields beneath it —
    so `to_document` and `from_document` are inverses and a record reads back into the value the run was
    prepared with. `from_document` takes its caller's `where` text, because a refusal from a record has
    to say which file or record was read, exactly as `SeedOrigin.from_document` does for the seed origin.

    Not established: that a table's fields are all the fields its owning system's rule reads. This type
    states the set of tables and their forms at the tree they were written against; a later field of a
    system's table is that system's plan's change, and this module refuses the unnamed key until then.
    """

    marginal_distribution_fitting: MarginalDistributionFittingConfiguration
    event_occurrence_modelling: EventOccurrenceModellingConfiguration
    timeseries_synthesis: TimeseriesSynthesisConfiguration | None = None
    event_frequency_assessment: EventFrequencyAssessmentConfiguration | None = None
    combined_event_identification: Mapping[str, object] | None = None
    generator_validation: GeneratorValidationConfiguration | None = None
    reconciliation: ReconciliationConfiguration | None = None
    observed_record_assembly: ObservedRecordAssemblyConfiguration | None = None
    monte_carlo_design_storms: Mapping[str, object] | None = None
    dependence_modelling: DependenceModellingConfiguration = field(default_factory=DependenceModellingConfiguration)

    def to_document(self) -> dict[str, object]:
        """Return the tables as a one-level document mapping each table's name to its own fields.

        An optional table the run did not carry is not written, so the record of a run without it is the record
        the form had before the table existed. `dependence_modelling` is not written where its grid is the legacy
        one, which is what a record without the table reads back as.
        """
        document: dict[str, object] = {
            "marginal_distribution_fitting": self.marginal_distribution_fitting.to_document(),
            "event_occurrence_modelling": self.event_occurrence_modelling.to_document(),
        }
        if self.timeseries_synthesis is not None:
            document["timeseries_synthesis"] = self.timeseries_synthesis.to_document()
        if self.event_frequency_assessment is not None:
            document["event_frequency_assessment"] = self.event_frequency_assessment.to_document()
        if self.combined_event_identification is not None:
            document["combined_event_identification"] = dict(self.combined_event_identification)
        if self.generator_validation is not None:
            document["generator_validation"] = self.generator_validation.to_document()
        if self.reconciliation is not None:
            document["reconciliation"] = self.reconciliation.to_document()
        if self.observed_record_assembly is not None:
            document["observed_record_assembly"] = self.observed_record_assembly.to_document()
        if self.monte_carlo_design_storms is not None:
            document["monte_carlo_design_storms"] = dict(self.monte_carlo_design_storms)
        if self.dependence_modelling.candidate_grid != LEGACY_CANDIDATE_GRID:
            document["dependence_modelling"] = self.dependence_modelling.to_document()
        return document

    @classmethod
    def from_document(cls, document: Mapping[str, object], where: str) -> ComputeSystemTables:
        """Return the tables `document` carries, refusing a table it omits or a key the form does not name.

        `where` names where the document was read — a record's path or a record's own name — and every
        refusal here carries it, because the reader that holds a table of the wrong shape has to know
        which record to repair.
        """
        known = (*_COMPUTE_SYSTEM_TABLE_KEYS, *_OPTIONAL_COMPUTE_SYSTEM_TABLE_KEYS)
        for key in document:
            if key not in known:
                raise MainConfigurationError(
                    f"{where} carries the compute-system key {key!r}: the tables are exactly "
                    f"{', '.join(repr(name) for name in known)}, so a key this form does "
                    "not name is a setting its writer believes is live while nothing reads it"
                )

        declared_tables: dict[str, Mapping[str, object]] = {}
        for name in _COMPUTE_SYSTEM_TABLE_KEYS:
            declared = document.get(name)
            if declared is None:
                raise MainConfigurationError(
                    f"{where} carries no {name!r} table: a run prepared under this form names "
                    "that system's values, so a record without them cannot say what the run was prepared with"
                )
            if not isinstance(declared, Mapping):
                raise MainConfigurationError(
                    f"{where} carries {name!r} as {declared!r}: it is a table of the fields "
                    "the form names for it, and a value of another kind carries no field this reader can read"
                )
            declared_tables[name] = declared

        optional_declared: dict[str, Mapping[str, object]] = {}
        for name in _OPTIONAL_COMPUTE_SYSTEM_TABLE_KEYS:
            if name not in document:
                continue
            declared_optional = document[name]
            if not isinstance(declared_optional, Mapping):
                raise MainConfigurationError(
                    f"{where} carries {name!r} as {declared_optional!r}: it is a table of the fields the form "
                    "names for it, and a value of another kind carries no field this reader can read"
                )
            optional_declared[name] = declared_optional

        try:
            return cls(
                marginal_distribution_fitting=_marginal_distribution_fitting_value(
                    declared_tables["marginal_distribution_fitting"]
                ),
                event_occurrence_modelling=_event_occurrence_modelling_value(
                    declared_tables["event_occurrence_modelling"]
                ),
                timeseries_synthesis=(
                    _timeseries_synthesis_value(optional_declared["timeseries_synthesis"])
                    if "timeseries_synthesis" in optional_declared
                    else None
                ),
                event_frequency_assessment=(
                    _event_frequency_assessment_value(optional_declared["event_frequency_assessment"])
                    if "event_frequency_assessment" in optional_declared
                    else None
                ),
                combined_event_identification=(
                    dict(optional_declared["combined_event_identification"])
                    if "combined_event_identification" in optional_declared
                    else None
                ),
                generator_validation=(
                    _generator_validation_value(optional_declared["generator_validation"])
                    if "generator_validation" in optional_declared
                    else None
                ),
                reconciliation=(
                    _reconciliation_value(optional_declared["reconciliation"])
                    if "reconciliation" in optional_declared
                    else None
                ),
                observed_record_assembly=(
                    _observed_record_assembly_value(optional_declared["observed_record_assembly"], prepared=True)
                    if "observed_record_assembly" in optional_declared
                    else None
                ),
                monte_carlo_design_storms=(
                    _monte_carlo_design_storms_value(optional_declared["monte_carlo_design_storms"])
                    if "monte_carlo_design_storms" in optional_declared
                    else None
                ),
                dependence_modelling=(
                    _dependence_modelling_value(optional_declared["dependence_modelling"])
                    if "dependence_modelling" in optional_declared
                    else DependenceModellingConfiguration()
                ),
            )
        except MainConfigurationError as error:
            raise MainConfigurationError(f"{where}: {error}") from error


@dataclass(frozen=True)
class MainConfiguration:
    """One validated run configuration: where the estate is, what the project is, and how to launch.

    Frozen, so a configuration a caller has validated cannot be mutated into one the run never
    checked.

    `seed` is the run's one source of randomness and is required for that reason: every drawing rule
    derives its generator from it, so a default would be a stream no operator chose and no output
    record could reproduce. The two toggle values are OPTIONAL, and their absent state runs every
    pair's current side. `side_selection` is the one place they become the selector a run reads,
    so the conversion from file values to a run's choice is stated once.

    `marginal_distribution_fitting` is required and carries no default, for the reason the loader
    refuses a file without it: every run that continues past its checkpoint runs that system's rule and
    a resumed run reads the same file, so a hand-built configuration cannot hold a state the loader
    would refuse. `compute_system_tables` is the one accessor that packages it for the run-start record
    and the provenance file, so neither reader parses a document to obtain it.

    THE CONSTRUCTOR TAKES THE VALIDATED VALUES, and the DOCUMENT's key space belongs to `load`. That
    split is deliberate and it is what makes the refusals reachable from two directions. This type
    checks every VALUE it is handed — the version literal, an absolute estate root, a relative
    binding path, the project's two segments, the mode, and which fields that mode requires — so a
    hand-built instance is validated at construction and not only on a file read. A key the form does
    not name, and a field the file omits, are properties of a DOCUMENT rather than of a value, so
    they are refused where a document exists: in `load`. The residual is stated rather than papered
    over: an instance built directly cannot be carrying an unnamed key, because it has no document to
    carry one.

    `judgement` defaults to the empty table and `local`/`slurm` to absent, which are the values a
    configuration that omits those tables has. Which table a mode requires is checked here, in one
    place, so no caller has to remember it.

    Not established: that the values a file carries name a machine and an estate that exist. The
    resolver and the step that reads the estate ask that question, and this type asks the form's.
    """

    rule: str
    """The version literal this form is written against: exactly `main-configuration:1`.

    It is compared as an exact literal and is never parsed or migrated. A file declaring another
    value was written against another form, so it is refused rather than read optimistically.
    """

    estate_root: str
    """The absolute path of this machine's estate directory.

    A relative value is refused, because it would resolve against whatever working directory the run
    happens to start in, so the same configuration would name different estates on two invocations.

    Not established: that the path exists on this machine. The step that reads the estate asks that
    question, and this type asks the form's.
    """

    bindings: str
    """The path of this machine's binding document, relative to `estate_root`.

    The two fields compose into one location, so an absolute value is refused: it would carry a
    second, uncomposed statement of where the estate is.

    Not established: that the document exists beneath the root. Resolving a path key is
    `path_resolver`'s act, and the step that reads the estate asks that question.
    """

    project: str
    """The project this run works on: `domain.project`, exactly two dotted segments.

    The segment rules are the path-key grammar's and the reserved middle segment is refused, so this
    project's path keys are built from the value rather than respelled by a caller.

    Not established: that the estate holds this project. The step that reads the estate asks that
    question, and this type asks the form's.
    """

    mode: str
    """How the run is launched: one of `MODES`.

    A mode selects a launch binding and changes no computation. It also decides which of the table
    fields this configuration requires.
    """

    seed: int
    """The run's one seed: a non-negative integer, and REQUIRED, with no default.

    Every drawing rule derives its generator from it, so a default would be a stream no operator chose
    and the run's record would name a seed no file holds. One seed serves the whole run because each
    rule's stream is derived from this value together with the rule's own name and the job's wildcard
    values, so two jobs of one wildcarded rule draw different numbers.

    Not established: that a value yields numbers a reader can reproduce elsewhere. Reproducing a draw
    is the computing systems' question, and this type asks the form's.
    """

    marginal_distribution_fitting: MarginalDistributionFittingConfiguration
    """The `[marginal_distribution_fitting]` table: the fitting system's run-level values, REQUIRED in the file.

    The first compute-system table. A run without it is refused at load, naming the field, because the
    fitting rule reads these values before any selection exists and a default would be a setting no
    operator chose.

    Not established: that the fitting rule reads them. That rule belongs to the fitting system's plan.
    """

    event_occurrence_modelling: EventOccurrenceModellingConfiguration
    """The `[event_occurrence_modelling]` table: the occurrence system's run-level values, REQUIRED in the file.

    The second compute-system table. A run without it is refused at load, naming the field, because the
    occurrence rules read these values before any selection exists and a default would be a setting no
    operator chose.

    Not established: that the occurrence rules read them. Those rules belong to that system's plan.
    """

    pre_refactor_method: bool = False
    """Whether every registered pair runs its legacy side; `False` by default, which runs each pair's current side.

    A pair holds two implementations of one behaviour under one identity, and this flag is the
    run-wide choice between them. It is OPTIONAL, and the absent state calls no legacy code.

    Not established: that a pair's legacy side still behaves as the code it replaces. Whether a pair
    declares a side, and what that side does, is the pair registry's question.
    """

    pre_refactor_pairs: Mapping[str, str] = field(default_factory=dict)
    """The `[pre_refactor_pairs]` table: the side each pair it names runs, overriding `pre_refactor_method` for that pair.

    OPTIONAL, and empty by default, so a run that names no pair runs the run-wide choice for every
    pair. Each entry maps a pair identifier to `pre_refactor` or `current`; a value outside those two
    is refused at load, naming the field in the configuration's own spelling
    `pre_refactor_pairs.{pair}`.

    Not established: that a pair named here is registered. The registry fills as modules are imported,
    so the table is held read-only here and `require_registered_pairs` refuses an unknown name once
    the registry is full.
    """

    judgement: JudgementConfiguration = field(default_factory=JudgementConfiguration)
    """The `[judgement]` table, or the empty table when the file omits it; no mode requires it."""

    local: LocalConfiguration | None = None
    """The `[local]` table, absent unless the file carries one; required when `mode` is `local`."""

    slurm: SlurmConfiguration | None = None
    """The `[slurm]` table, absent unless the file carries one; required by both HPC modes."""

    version_stacking: VersionStackingConfiguration = field(default_factory=VersionStackingConfiguration)
    """The `[version_stacking]` table, or the default table when the file omits it; no mode requires it."""

    dependence_modelling: DependenceModellingConfiguration = field(default_factory=DependenceModellingConfiguration)
    """The `[dependence_modelling]` table, or the default table (the legacy grid of 48 settings) when the file omits it."""

    timeseries_synthesis: TimeseriesSynthesisConfiguration | None = None
    """The `[timeseries_synthesis]` table, or `None` when the file omits it; the system's own preflight requires it for a run that exercises the system."""

    event_frequency_assessment: EventFrequencyAssessmentConfiguration | None = None
    """The `[event_frequency_assessment]` table, or `None` when the file omits it; a run that fits no return period names none of its decisions."""

    combined_event_identification: Mapping[str, object] | None = None
    """The `[combined_event_identification]` table as the mapping the file states, or `None` when the file omits it; the system's own reader checks its keys."""

    generator_validation: GeneratorValidationConfiguration | None = None
    """The `[generator_validation]` table, or `None` when the file omits it; the system's own preflight requires it for a run that exercises the system."""

    reconciliation: ReconciliationConfiguration | None = None
    """The `[reconciliation]` table, or `None` when the file omits it; a file that names `[timeseries_synthesis]` must carry it."""

    observed_record_assembly: ObservedRecordAssemblyConfiguration | None = None
    """The `[observed_record_assembly]` table, or `None` when the file omits it; a run that assembles no record names none of its values."""

    monte_carlo_design_storms: Mapping[str, object] | None = None
    """The `[monte_carlo_design_storms]` table: the design source the run selects, its keys and the coordinates of the synthesis route, or `None` when the file omits it; a run that configures no design-storm target names none."""

    def __post_init__(self) -> None:
        """Refuse a value outside the form, then the fields the chosen mode requires but this one omits."""
        if self.rule != MAIN_CONFIGURATION_RULE:
            raise MainConfigurationError(
                f"field 'rule' is {self.rule!r}: a run configuration must declare rule = "
                f"{MAIN_CONFIGURATION_RULE!r}, the version header that makes a later change to the "
                "configuration's fields loud rather than silently misread by an older loader; a "
                "DIFFERENT value names a file written against another form, which is regenerated "
                "rather than edited"
            )

        _text_value(self.estate_root, "estate_root")
        if not PurePath(self.estate_root).is_absolute():
            raise MainConfigurationError(
                f"field 'estate_root' is {self.estate_root!r}, which is not absolute: a relative root "
                "resolves against whatever working directory the run happens to start in, so the same "
                "configuration would name different estates on two invocations; give the absolute path "
                "of this machine's estate directory"
            )

        _text_value(self.bindings, "bindings")
        if PurePath(self.bindings).is_absolute():
            raise MainConfigurationError(
                f"field 'bindings' is {self.bindings!r}, which is absolute: the field is the path of "
                "this machine's binding document RELATIVE to estate_root, so the two fields compose "
                "into one location — an absolute value would carry a second, uncomposed statement of "
                "where the estate is; give the path beneath the root"
            )

        self._validated_project()

        _non_negative_integer_value(self.seed, "seed")

        _text_value(self.mode, "mode")
        if self.mode not in MODES:
            raise MainConfigurationError(
                f"field 'mode' is {self.mode!r}: the form names exactly "
                f"{', '.join(repr(name) for name in MODES)}, because a mode selects a launch binding "
                "and this code holds no other"
            )

        self._validated_tables()
        self._validated_toggle()
        self._validated_mode_requirements()

    def _validated_toggle(self) -> None:
        """Refuse a toggle value outside the two sides a pair runs, then hold the overrides read-only.

        `SideSelection` checks a side's spelling too, but it cannot name the FIELD the operator wrote,
        and it cannot check whether a pair is registered at all, because the registry fills as modules
        are imported. So a value is checked here, where the field's own spelling is available, and the
        registration is checked by `require_registered_pairs`, after the registry has been filled.
        """
        _boolean_value(self.pre_refactor_method, "pre_refactor_method")
        if not isinstance(self.pre_refactor_pairs, Mapping):
            raise MainConfigurationError(
                f"field 'pre_refactor_pairs' is {self.pre_refactor_pairs!r}: it is a table mapping a pair's "
                "identifier to the side the run calls for it, and a value of another kind names no pair"
            )
        overrides = _pair_overrides(self.pre_refactor_pairs)
        _refuse_route_pair_override(overrides, self.timeseries_synthesis)
        object.__setattr__(self, "pre_refactor_pairs", MappingProxyType(overrides))

    def side_selection(self) -> SideSelection:
        """Return the side each pair runs, from the operator's toggle and from each route field.

        The run-wide value becomes the selector's default and each named pair overrides it, so the
        absent state of both values is the empty override over the current side: a run that asks for no
        legacy code calls none. Each route field then contributes one derived override for its pair, and
        only while the registry holds that pair: the side record refuses an override for a pair nobody
        registered, and no function of either side exists for a pair nobody registered, so deriving one
        for an unregistered pair would refuse every run at its end-of-run step. The operator cannot
        state a route pair's side in `[pre_refactor_pairs]` as well, because construction refuses it.

        This is the only place the configuration's spelling becomes the selector's, so no consumer
        respells the choice or reads one of the keys directly.
        """
        default_side = pairs.PRE_REFACTOR if self.pre_refactor_method else pairs.CURRENT
        populate_pair_registry()
        registered = pairs.registered_pairs()
        derived = {
            pair: ROUTE_SIDES[getattr(self.marginal_distribution_fitting, field_name)]
            for field_name, pair in ROUTE_PAIRS.items()
            if pair in registered
        }
        if self.timeseries_synthesis is not None:
            derived.update(
                (pair, side) for pair, side in self.timeseries_synthesis.pair_sides().items() if pair in registered
            )
        return SideSelection(default_side=default_side, per_pair={**derived, **self.pre_refactor_pairs})

    def compute_system_tables(self) -> ComputeSystemTables:
        """Return the compute-system tables this configuration carries, as the one value the record stores.

        The run-start record and the provenance file carry the same set, and each reads it here rather
        than parsing the configuration file a second time: a second parse is a second read of a file the
        operator may have edited since preparation, which is the defect this accessor exists to remove.
        """
        return ComputeSystemTables(
            marginal_distribution_fitting=self.marginal_distribution_fitting,
            event_occurrence_modelling=self.event_occurrence_modelling,
            timeseries_synthesis=self.timeseries_synthesis,
            event_frequency_assessment=self.event_frequency_assessment,
            combined_event_identification=self.combined_event_identification,
            generator_validation=self.generator_validation,
            reconciliation=self.reconciliation,
            observed_record_assembly=self.observed_record_assembly,
            monte_carlo_design_storms=self.monte_carlo_design_storms,
            dependence_modelling=self.dependence_modelling,
        )

    def _validated_project(self) -> None:
        """Refuse a project spelling that is not two path-key segments, or that names the reserved one.

        The segment rules are the path-key grammar's, so the probe constructs a `PathKey` and lets it
        refuse a charset violation or the reserved middle segment; only the segment COUNT is decided
        here, because a `PathKey` cannot state a two-segment spelling.
        """
        _text_value(self.project, "project")
        segments = self.project.split(".")
        if len(segments) != _PROJECT_SEGMENT_COUNT:
            raise MainConfigurationError(
                f"field 'project' is {self.project!r}: a project is 'domain.project', exactly two dotted "
                "segments naming one estate domain and one project inside it, so the configuration can "
                "build this project's path keys from it"
            )
        try:
            PathKey(domain=segments[0], project=segments[1], kind=_PROJECT_PROBE_KIND)
        except PathResolutionError as error:
            raise MainConfigurationError(f"field 'project' is {self.project!r}: {error}") from error

    def _validated_tables(self) -> None:
        """Refuse a nested table that is not the table type this form names."""
        if not isinstance(self.event_occurrence_modelling, EventOccurrenceModellingConfiguration):
            raise MainConfigurationError(
                f"field 'event_occurrence_modelling' is {self.event_occurrence_modelling!r}: the form's "
                "[event_occurrence_modelling] table is an EventOccurrenceModellingConfiguration, so a value "
                "of another kind carries settings nothing reads"
            )
        if not isinstance(self.marginal_distribution_fitting, MarginalDistributionFittingConfiguration):
            raise MainConfigurationError(
                f"field 'marginal_distribution_fitting' is {self.marginal_distribution_fitting!r}: the form's "
                "[marginal_distribution_fitting] table is a MarginalDistributionFittingConfiguration, so a value "
                "of another kind carries settings nothing reads"
            )
        if self.timeseries_synthesis is not None and not isinstance(
            self.timeseries_synthesis, TimeseriesSynthesisConfiguration
        ):
            raise MainConfigurationError(
                f"field 'timeseries_synthesis' is {self.timeseries_synthesis!r}: the form's [timeseries_synthesis] "
                "table is a TimeseriesSynthesisConfiguration, so a value of another kind carries settings nothing reads"
            )
        if self.event_frequency_assessment is not None and not isinstance(
            self.event_frequency_assessment, EventFrequencyAssessmentConfiguration
        ):
            raise MainConfigurationError(
                f"field 'event_frequency_assessment' is {self.event_frequency_assessment!r}: the form's "
                "[event_frequency_assessment] table is an EventFrequencyAssessmentConfiguration, so a value "
                "of another kind carries settings nothing reads"
            )
        if self.combined_event_identification is not None and not isinstance(
            self.combined_event_identification, Mapping
        ):
            raise MainConfigurationError(
                f"field 'combined_event_identification' is {self.combined_event_identification!r}: the form's "
                "[combined_event_identification] table is a mapping of the variables' event definitions, so a value "
                "of another kind carries settings nothing reads"
            )
        if self.generator_validation is not None and not isinstance(
            self.generator_validation, GeneratorValidationConfiguration
        ):
            raise MainConfigurationError(
                f"field 'generator_validation' is {self.generator_validation!r}: the form's [generator_validation] "
                "table is a GeneratorValidationConfiguration, so a value of another kind carries settings nothing reads"
            )
        if self.reconciliation is not None and not isinstance(self.reconciliation, ReconciliationConfiguration):
            raise MainConfigurationError(
                f"field 'reconciliation' is {self.reconciliation!r}: the form's [reconciliation] table is a "
                "ReconciliationConfiguration, so a value of another kind carries settings nothing reads"
            )
        if self.observed_record_assembly is not None and not isinstance(
            self.observed_record_assembly, ObservedRecordAssemblyConfiguration
        ):
            raise MainConfigurationError(
                f"field 'observed_record_assembly' is {self.observed_record_assembly!r}: the form's "
                "[observed_record_assembly] table is an ObservedRecordAssemblyConfiguration, so a value of another "
                "kind carries settings nothing reads"
            )
        if not isinstance(self.judgement, JudgementConfiguration):
            raise MainConfigurationError(
                f"field 'judgement' is {self.judgement!r}: the form's [judgement] table is a "
                "JudgementConfiguration, so a value of another kind carries settings nothing reads"
            )
        if self.local is not None and not isinstance(self.local, LocalConfiguration):
            raise MainConfigurationError(
                f"field 'local' is {self.local!r}: the form's [local] table is a LocalConfiguration, so "
                "a value of another kind carries settings nothing reads"
            )
        if self.slurm is not None and not isinstance(self.slurm, SlurmConfiguration):
            raise MainConfigurationError(
                f"field 'slurm' is {self.slurm!r}: the form's [slurm] table is a SlurmConfiguration, so "
                "a value of another kind carries settings nothing reads"
            )
        if not isinstance(self.dependence_modelling, DependenceModellingConfiguration):
            raise MainConfigurationError(
                f"field 'dependence_modelling' is {self.dependence_modelling!r}: the form's [dependence_modelling] "
                "table is a DependenceModellingConfiguration, so a value of another kind carries settings "
                "nothing reads"
            )
        if not isinstance(self.version_stacking, VersionStackingConfiguration):
            raise MainConfigurationError(
                f"field 'version_stacking' is {self.version_stacking!r}: the form's [version_stacking] table is "
                "a VersionStackingConfiguration, so a value of another kind carries settings nothing reads"
            )

    def _validated_mode_requirements(self) -> None:
        """Refuse a mode whose own table, or whose own field, the configuration omits.

        This is one method rather than a check inside each branch because the requirement is one
        property: the mode names the fields it reads, and a configuration in that mode that omits one
        of them is a run that would fail later with a value it invented. Each refusal names the field
        in the configuration's own spelling.
        """
        if self.mode == "local":
            if self.local is None:
                raise MainConfigurationError(
                    "field 'local.cores' is absent: mode 'local' reads it to bound the jobs this "
                    "machine schedules, so a local run must carry a [local] table with a positive "
                    "integer cores"
                )
        else:
            if self.slurm is None:
                raise MainConfigurationError(
                    "field 'slurm.partition' is absent: an HPC mode reads the [slurm] table's partition and "
                    f"account, so mode {self.mode!r} must carry that table"
                )
            if self.mode == "batch_job" and self.slurm.jobs is None:
                raise MainConfigurationError(
                    "field 'slurm.jobs' is absent: mode 'batch_job' submits one job per rule and reads this "
                    "field as the engine's job limit, so the [slurm] table must carry a positive integer jobs"
                )
            if self.mode == "batch_job" and self.slurm.engine is None:
                raise MainConfigurationError(
                    "field 'slurm.engine' is absent: mode 'batch_job' runs the engine as a job of its own and "
                    "reads this table for its request, so the [slurm] table must carry a [slurm.engine] table "
                    "with cpus, memory_mb and time_minutes"
                )
            if self.mode == "1_job_many_srun_tasks" and self.slurm.allocation is None:
                raise MainConfigurationError(
                    "field 'slurm.allocation' is absent: mode '1_job_many_srun_tasks' runs every job inside "
                    "one allocation and reads this table for the allocation's size and the engine's share, so "
                    "the [slurm] table must carry a [slurm.allocation] table with cpus, memory_mb, "
                    "time_minutes, engine_cpus and engine_memory_mb"
                )
        if self.slurm is not None and self.slurm.default is None:
            raise MainConfigurationError(
                "field 'slurm.default' is absent: a [slurm] table states the default request every row "
                "takes, so the table must carry a [slurm.default] table with cpus, memory_mb and time_minutes"
            )

    def path_key(self, kind: str) -> PathKey:
        """Return this project's path key of `kind`, refused by the key grammar if `kind` has no spelling.

        This is the one place the configuration's project becomes a key, so a consumer of one of the
        three fixed kinds never respells `domain.project.kind` itself and a malformed kind is refused
        where it is written rather than at the first lookup.
        """
        return PathKey.parse(f"{self.project}.{kind}")

    def path_keys(self) -> tuple[PathKey, ...]:
        """Return the three fixed path keys this project reads, in the order `PATH_KEY_KINDS` states."""
        return tuple(self.path_key(kind) for kind in PATH_KEY_KINDS)

    @classmethod
    def load(cls, path: str | Path, *, run_definition: str | Path | None = None) -> MainConfiguration:
        """Read the configuration file at `path` and return it validated.

        The argument is REQUIRED and there is no default, for the reason the binding loader gives about
        its own path: a default would be a toolkit-side well-known location, so an unconfigured run
        would read whatever ships in the wheel instead of failing loudly, and the refusal would name no
        file.

        A file that is not valid TOML is refused HERE, because a document must parse before an object
        exists to carry the remaining checks. Every other refusal is raised by this class and re-raised
        with this path attached, under the SAME class, so a caller that catches `MainConfigurationError`
        still catches it after loading and every message names both the field and the file.

        Deliberately NOT wrapped: an unreadable path. `Path.read_text` raises the operating system's
        error, which already names the file an operator must fix, and this form's refusal set has no row
        for it. A file that is not UTF-8 text IS refused here, under this module's class and with the
        path, because the interpreter's `UnicodeDecodeError` names a byte offset and a codec and no
        file — so a caller catching this class would miss it, and the operator would be told where a
        byte sits rather than which configuration to repair.

        `run_definition` is read in place of the file a run entry's `run` pointer names, which is how a
        proposed run definition is checked before it replaces that file. A `path` that is no run entry
        has no pointer to replace and ignores it.
        """
        document_path = Path(path)

        try:
            text = document_path.read_text(encoding="utf-8")
        except UnicodeDecodeError as error:
            raise MainConfigurationError(
                f"main configuration {document_path} is not UTF-8 text, so there is nothing to read: {error}"
            ) from error

        try:
            document = tomllib.loads(text)
        except tomllib.TOMLDecodeError as error:
            raise MainConfigurationError(
                f"main configuration {document_path} is not valid TOML, so there is nothing to read: {error}"
            ) from error

        try:
            if document.get("rule") == RUN_ENTRY_RULE:
                document = _composed_run_entry(document, document_path, run_definition)
            return cls._from_document(document)
        except MainConfigurationError as error:
            raise MainConfigurationError(f"main configuration {document_path}: {error}") from error

    @classmethod
    def _from_document(cls, document: Mapping[str, object]) -> MainConfiguration:
        """Build the configuration from a parsed document, refusing the key space this form does not name."""
        _require_named_keys(document, _TOP_LEVEL_KEYS, label="top level")
        configuration = cls(
            rule=_required_text(document, "rule", "rule"),
            estate_root=_required_text(document, "estate_root", "estate_root"),
            bindings=_required_text(document, "bindings", "bindings"),
            project=_required_text(document, "project", "project"),
            mode=_required_text(document, "mode", "mode"),
            seed=_required_seed(document),
            marginal_distribution_fitting=_marginal_distribution_fitting_configuration(document),
            event_occurrence_modelling=_event_occurrence_modelling_configuration(document),
            judgement=_judgement_configuration(document),
            local=_local_configuration(document),
            slurm=_slurm_configuration(document),
            version_stacking=_version_stacking_configuration(document),
            dependence_modelling=_dependence_modelling_configuration(document),
            timeseries_synthesis=_timeseries_synthesis_configuration(document),
            event_frequency_assessment=_event_frequency_assessment_configuration(document),
            combined_event_identification=_table(
                document, "combined_event_identification", "combined_event_identification"
            ),
            generator_validation=_generator_validation_configuration(document),
            reconciliation=_reconciliation_configuration(document),
            observed_record_assembly=_observed_record_assembly_configuration(document),
            monte_carlo_design_storms=_monte_carlo_design_storms_value(
                _table(document, "monte_carlo_design_storms", "monte_carlo_design_storms")
            ),
            pre_refactor_method=_optional_boolean(document, "pre_refactor_method", "pre_refactor_method"),
            pre_refactor_pairs=_pre_refactor_pairs(document),
        )
        if configuration.timeseries_synthesis is not None and configuration.reconciliation is None:
            raise MainConfigurationError(
                "field 'reconciliation' is absent: a run that names [timeseries_synthesis] publishes its series "
                "under the reconciliation gate, which reads one rtol and one atol for each registered pair "
                f"({list(registered_pair_names())}) and has no default"
            )
        return configuration


def run_values_file(path: str | Path) -> Path:
    """The file that states the run's values and tables for the configuration `path`.

    A run entry holds only pointers, so its values are in the run definition it names; any other
    configuration states its own, and `path` is returned. A reader or editor of one table of the
    resolved configuration as written uses this file.
    """
    configuration_path = Path(path)
    document = tomllib.loads(configuration_path.read_text(encoding="utf-8"))
    if document.get("rule") != RUN_ENTRY_RULE:
        return configuration_path
    return (configuration_path.resolve().parent / _entry_pointer(document, "run")).resolve()


def _composed_run_entry(
    entry: Mapping[str, object], entry_path: Path, run_definition: str | Path | None = None
) -> dict[str, object]:
    """The `main-configuration:1` mapping a `run-entry:1` document composes, refused if its files disagree.

    The entry holds only three relative pointers: `estate`, the estate root relative to the entry's own
    directory, `machine`, the machine file relative to the estate root, and `run`, the run definition
    relative to the entry's directory. Each is refused when empty or absolute, so no entry holds a
    machine value and no tracked file holds an absolute estate path. The two pointed-at files are read
    here and each is held to its own closed key set: a key one holds that belongs to the other is
    refused naming the file that holds it, so a value is never stated in both.

    The composition binds the run to the entry's own project BEFORE any declaration is read. The
    entry's directory is `{domain}/{project}/machines`, so the run definition's `project` must be
    `{domain}.{project}`, and the machine file's binding of that project's `project_directory` must be
    the entry's project directory. The revision gate reads `toolkit_revision.toml` from the bound
    directory, so without the second check a project with no declaration could read another project's.
    The root comes from the file the operator named and from nothing ambient.
    """
    for key in entry:
        if key not in _RUN_ENTRY_KEYS:
            raise MainConfigurationError(
                f"run entry carries the key {key!r}: a run entry is exactly "
                f"{', '.join(repr(name) for name in _RUN_ENTRY_KEYS)}, so a key this form does not name "
                "is a value its writer believes is live while nothing reads it, and a machine value "
                "belongs in the machine file"
            )
    estate = _entry_pointer(entry, "estate")
    machine = _entry_pointer(entry, "machine")
    run = _entry_pointer(entry, "run")

    entry_directory = entry_path.resolve().parent
    if entry_directory.name != _MACHINES_DIRECTORY:
        raise MainConfigurationError(
            f"a run entry lives in its project's '{_MACHINES_DIRECTORY}' directory, so the project it "
            f"belongs to is that directory's parent; this entry's directory is named {entry_directory.name!r}"
        )
    project_directory = entry_directory.parent
    estate_root = (entry_directory / estate).resolve()
    machine_path = estate_root / machine
    run_path = (entry_directory / run).resolve() if run_definition is None else Path(run_definition)

    machine_document = _pointed_document(machine_path, "machine file")
    run_document = _pointed_document(run_path, "run definition")
    _refuse_foreign_keys(
        machine_document,
        (MACHINE_RULE, MACHINE_KEYS, _RUN_DEFINITION_KEYS),
        machine_path,
        ("machine file", "run definition"),
    )
    _refuse_foreign_keys(
        run_document,
        (RUN_DEFINITION_RULE, _RUN_DEFINITION_KEYS, _MACHINE_VALUE_KEYS),
        run_path,
        ("run definition", "machine file"),
    )

    project = run_document.get("project")
    if not isinstance(project, str):
        raise MainConfigurationError(
            f"run definition {run_path}: field 'project' is {project!r}, and a run definition names its "
            "project as text '{domain}.{project}'"
        )
    try:
        entry_project: str | None = ".".join(project_directory.relative_to(estate_root).parts)
    except ValueError:
        entry_project = None
    if entry_project != project:
        where = (
            f"the estate's {entry_project!r}"
            if entry_project is not None
            else f"not beneath the estate root {estate_root}"
        )
        raise MainConfigurationError(
            f"run definition {run_path}: field 'project' is {project!r}, but this entry's project "
            f"directory {project_directory} is {where}, and an entry may only run its own project's definition"
        )

    try:
        bound = resolve(PathKey.parse(f"{project}.project_directory"), load_bindings(machine_path), machine_path)
    except PathResolutionError as error:
        raise MainConfigurationError(f"machine file {machine_path}: {error}") from error
    if bound.resolve() != project_directory:
        raise MainConfigurationError(
            f"machine file {machine_path}: its binding of '{project}.project_directory' is {bound}, but "
            f"this entry's project directory is {project_directory}; a machine file binding another "
            "project's directory would make the revision gate read that project's declaration"
        )

    composed: dict[str, object] = {
        "rule": MAIN_CONFIGURATION_RULE,
        "estate_root": str(estate_root),
        "bindings": machine,
    }
    composed.update((key, value) for key, value in run_document.items() if key != "rule")
    composed.update((key, machine_document[key]) for key in _MACHINE_VALUE_KEYS if key in machine_document)
    return composed


def _entry_pointer(entry: Mapping[str, object], key: str) -> str:
    """The relative pointer the run entry's `key` holds, refused if it is absent, empty or absolute."""
    value = entry.get(key)
    if not isinstance(value, str) or not value.strip():
        raise MainConfigurationError(
            f"run entry field {key!r} is {value!r}: it must be non-empty text, a path relative to "
            f"{'the estate root' if key == 'machine' else 'the entry'}"
        )
    if PurePath(value).is_absolute():
        raise MainConfigurationError(
            f"run entry field {key!r} is {value!r}, which is absolute: the entry holds only relative "
            "pointers, so that no tracked file holds an absolute path and moving an estate edits nothing"
        )
    return value


def _pointed_document(path: Path, role: str) -> dict[str, object]:
    """The TOML document at `path`, refused naming the file if it is absent, not UTF-8 text or not TOML."""
    if not path.is_file():
        raise MainConfigurationError(f"{role} {path} does not exist, and the run entry points at it")
    try:
        return tomllib.loads(path.read_text(encoding="utf-8"))
    except UnicodeDecodeError as error:
        raise MainConfigurationError(
            f"{role} {path} is not UTF-8 text, so there is nothing to read: {error}"
        ) from error
    except tomllib.TOMLDecodeError as error:
        raise MainConfigurationError(
            f"{role} {path} is not valid TOML, so there is nothing to read: {error}"
        ) from error


def _refuse_foreign_keys(
    document: Mapping[str, object],
    form: tuple[str, tuple[str, ...], tuple[str, ...]],
    path: Path,
    roles: tuple[str, str],
) -> None:
    """Refuse a pointed-at file whose rule is not its form's or that holds a key outside the form's key set.

    `form` is the file's rule, its own closed key set and the other file's keys; `roles` names the file
    and the other file. A key the OTHER file owns is refused with that fact stated, because the repair is
    to move the value rather than delete it; any other key is one the form does not name.
    """
    rule, own_keys, other_keys = form
    role, other_role = roles
    if document.get("rule") != rule:
        raise MainConfigurationError(
            f"{role} {path}: its rule is {document.get('rule')!r}, and a {role} here must declare rule = {rule!r}"
        )
    for key in document:
        if key in own_keys:
            continue
        if key in other_keys:
            raise MainConfigurationError(
                f"{role} {path} holds the key {key!r}, which belongs to the {other_role}: a value is "
                "stated in one file only, so move it there"
            )
        raise MainConfigurationError(
            f"{role} {path} carries the key {key!r}: a {role} is exactly "
            f"{', '.join(repr(name) for name in own_keys)}, so a key this form does not name is a value "
            "its writer believes is live while nothing reads it"
        )


def _event_frequency_assessment_configuration(
    document: Mapping[str, object],
) -> EventFrequencyAssessmentConfiguration | None:
    """Return the `[event_frequency_assessment]` table as a configuration, or `None` when the file omits it.

    The table is OPTIONAL for the reason `[timeseries_synthesis]` is: a run that fits no return period
    names none of this system's decisions, and the system's own preflight requires the table of a run that
    does exercise it. That split is what keeps the absence meaningful — an absent table is a run with no
    return period, never a run whose settings defaulted to something nobody chose.
    """
    declared = _table(document, "event_frequency_assessment", "event_frequency_assessment")
    if declared is None:
        return None
    return _event_frequency_assessment_value(declared)


def _event_frequency_assessment_value(
    table: Mapping[str, object],
) -> EventFrequencyAssessmentConfiguration:
    """Return one `[event_frequency_assessment]` table as a configuration, refusing an unnamed or absent field.

    The four required fields are required because each is a statement only the operator can make: which
    statistics carry a return period, which durations they are fitted at, the share of replicates an
    interval needs, and the plotting-position convention. The remaining keys default to the value the
    design rules for them, and the loader writes the default into the value so the run-start record
    carries the choice the run made rather than an absence a reader would have to re-default.
    """
    _require_named_keys(table, _EVENT_FREQUENCY_ASSESSMENT_KEYS, label="'event_frequency_assessment' table")
    for key in _EVENT_FREQUENCY_ASSESSMENT_REQUIRED_KEYS:
        if key not in table:
            raise MainConfigurationError(
                f"field 'event_frequency_assessment.{key}' is absent: this file is the one statement of the "
                "run's configuration, so a key it omits is one the fit rule cannot read, and the table is "
                "written whole or not at all"
            )
    return EventFrequencyAssessmentConfiguration(
        members=cast("Mapping[str, bool]", table["members"]),
        methods=cast("Mapping[str, Mapping[str, tuple[str, ...]]]", table["methods"]),
        plotting_convention=cast("tuple[float, float]", table["plotting_convention"]),
        min_valid_replicate_share=cast("float", table["min_valid_replicate_share"]),
        pot_thresholds=cast("Mapping[str, Mapping[str, float]]", table.get("pot_thresholds", {})),
        families=cast("Mapping[str, tuple[str, ...]] | None", table.get("families")),
        am_year_rule=cast("str", table.get("am_year_rule", _DEFAULT_AM_YEAR_RULE)),
        estimator=cast("str", table.get("estimator", _DEFAULT_ESTIMATOR)),
        interval_method=cast("str", table.get("interval_method", _DEFAULT_INTERVAL_METHOD)),
        bootstrap_replicates=cast("int", table.get("bootstrap_replicates", _DEFAULT_BOOTSTRAP_REPLICATES)),
        ranking_measure=cast("str", table.get("ranking_measure", _DEFAULT_RANKING_MEASURE)),
        target_return_periods=cast("tuple[float, ...] | None", table.get("target_return_periods")),
        interval_forms=cast("tuple[str, ...]", table.get("interval_forms", INTERVAL_FORM_NAMES)),
        pre_refactor_duplicate_values_max_return=cast(
            "bool | None", table.get("pre_refactor_duplicate_values_max_return")
        ),
        pre_refactor_interval_alpha=cast("float | None", table.get("pre_refactor_interval_alpha")),
        pre_refactor_bootstrap_samples=cast("int | None", table.get("pre_refactor_bootstrap_samples")),
        multivariate_max_subset_size=cast(
            "int", table.get("multivariate_max_subset_size", _DEFAULT_MULTIVARIATE_MAX_SUBSET_SIZE)
        ),
        joint_query_points=cast("int", table.get("joint_query_points", _DEFAULT_JOINT_QUERY_POINTS)),
        joint_query_replicates=cast("int", table.get("joint_query_replicates", _DEFAULT_JOINT_QUERY_REPLICATES)),
        joint_query_replicate_points=cast(
            "int", table.get("joint_query_replicate_points", _DEFAULT_JOINT_QUERY_REPLICATE_POINTS)
        ),
        multivariate_bootstrap_replicates=cast(
            "int",
            table.get("multivariate_bootstrap_replicates", _DEFAULT_MULTIVARIATE_BOOTSTRAP_REPLICATES),
        ),
        multivariate_draw_budget=cast("int", table.get("multivariate_draw_budget", _DEFAULT_MULTIVARIATE_DRAW_BUDGET)),
        multivariate_marginal_source=cast(
            "str", table.get("multivariate_marginal_source", _DEFAULT_MULTIVARIATE_MARGINAL_SOURCE)
        ),
        multivariate_interval_method=cast(
            "str", table.get("multivariate_interval_method", _DEFAULT_MULTIVARIATE_INTERVAL_METHOD)
        ),
        multivariate_subset_rule=cast("str", table.get("multivariate_subset_rule", _DEFAULT_MULTIVARIATE_SUBSET_RULE)),
        multivariate_unresolved_policy=cast(
            "str", table.get("multivariate_unresolved_policy", _DEFAULT_MULTIVARIATE_UNRESOLVED_POLICY)
        ),
        multivariate_rate_record=cast("str", table.get("multivariate_rate_record", _DEFAULT_MULTIVARIATE_RATE_RECORD)),
    )


def _text_value(value: object, field_name: str) -> str:
    """Return `value` as non-empty text, refusing anything else under `field_name` in the configuration's spelling."""
    if not isinstance(value, str) or not value.strip():
        raise MainConfigurationError(
            f"field {field_name!r} is {value!r}: it is non-empty text, and a value of another kind or an "
            "empty one carries no setting the run can read"
        )
    return value


def _positive_integer_value(value: object, field_name: str) -> int:
    """Return `value` as a positive integer, refusing anything else under `field_name` in the configuration's spelling.

    A boolean is refused BEFORE the integer test because `bool` is an `int` subclass here: `True` is
    `1`, so a bare integer check would admit `cores = true` as a core count of one.
    """
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise MainConfigurationError(
            f"field {field_name!r} is {value!r}: it is a positive integer — at least 1 — and a boolean, a "
            "text value, a float or a number below one is not a limit any scheduler can honour"
        )
    return value


def _integer_at_least_value(value: object, minimum: int, field_name: str) -> int:
    """Return `value` as an integer at least `minimum`, refusing a boolean, another kind or a value below it.

    A boolean is refused BEFORE the integer test because `bool` is an `int` subclass here: `True` is `1`,
    so a bare integer check would admit a boolean as a draw count or subset size.
    """
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        raise MainConfigurationError(
            f"field {field_name!r} is {value!r}: it is an integer at least {minimum}, and a boolean, a "
            f"text value, a float or a number below {minimum} names a setting outside the range the form states"
        )
    return value


def _member_flags_value(value: object) -> Mapping[str, bool]:
    """Return `value` as statistic to boolean, refusing an empty table, a foreign key and a non-boolean flag."""
    if isinstance(value, str) or not isinstance(value, Mapping):
        raise MainConfigurationError(
            f"field 'event_frequency_assessment.members' is {value!r}: it is a table mapping each modelled "
            "statistic to whether it carries a return period, and a value of another kind declares no membership"
        )
    if not value:
        raise MainConfigurationError(
            "field 'event_frequency_assessment.members' is empty: the table is the return-period set, so a "
            "table naming no statistic declares no membership and the fit rule has nothing to fit; name each "
            "modelled statistic and whether it carries a return period"
        )
    flags: dict[str, bool] = {}
    for statistic, flagged in value.items():
        if not isinstance(statistic, str) or not statistic.strip():
            raise MainConfigurationError(
                f"field 'event_frequency_assessment.members' carries the key {statistic!r}: a statistic is "
                "identified by non-empty text, so a flag filed under any other key declares the membership of "
                "no statistic"
            )
        flags[statistic] = _boolean_value(flagged, f"event_frequency_assessment.members.{statistic}")
    return MappingProxyType(flags)


def _method_schedule_value(value: object) -> Mapping[str, Mapping[str, tuple[str, ...]]]:
    """Return `value` as statistic to duration to a non-empty subset of `FIT_METHODS`, refusing another shape.

    A duration's list is the fits the run makes at it, so an empty list is refused: it configures a duration
    nothing fits, which is a statement the run cannot mean. A repeated method is refused for the same reason
    the fit publishes one result per method and duration.
    """
    if isinstance(value, str) or not isinstance(value, Mapping):
        raise MainConfigurationError(
            f"field 'event_frequency_assessment.methods' is {value!r}: it is a table keyed by statistic and "
            "then by duration, each naming the fits that duration takes"
        )
    schedule: dict[str, Mapping[str, tuple[str, ...]]] = {}
    for statistic, durations in value.items():
        if not isinstance(statistic, str) or not statistic.strip():
            raise MainConfigurationError(
                f"field 'event_frequency_assessment.methods' carries the key {statistic!r}: the table is keyed "
                "by a statistic named as non-empty text"
            )
        if isinstance(durations, str) or not isinstance(durations, Mapping):
            raise MainConfigurationError(
                f"field 'event_frequency_assessment.methods.{statistic}' is {durations!r}: it is a table keyed "
                "by duration, each naming the fits that duration takes"
            )
        written: dict[str, tuple[str, ...]] = {}
        for duration, names in durations.items():
            where = f"event_frequency_assessment.methods.{statistic}.{duration}"
            if not isinstance(duration, str) or not duration.strip():
                raise MainConfigurationError(
                    f"field 'event_frequency_assessment.methods.{statistic}' carries the key {duration!r}: a "
                    "duration is identified by non-empty text"
                )
            if isinstance(names, str) or not isinstance(names, list | tuple):
                raise MainConfigurationError(
                    f"field {where!r} is {names!r}: it is the list of fits this duration takes, each one of "
                    f"{', '.join(repr(name) for name in FIT_METHODS)}"
                )
            chosen = tuple(names)
            if not chosen:
                raise MainConfigurationError(
                    f"field {where!r} is empty: a duration this table names is fitted by at least one method, "
                    "so an empty list configures a duration nothing fits"
                )
            for index, name in enumerate(chosen):
                _closed_value(name, FIT_METHODS, f"{where} entry {index}")
                if name in chosen[:index]:
                    raise MainConfigurationError(
                        f"field {where!r} entry {index} repeats {name!r}: one fit per method and duration is "
                        "published, so a repeated method names two fits the results cannot tell apart"
                    )
            written[duration] = chosen
        schedule[statistic] = MappingProxyType(written)
    if not schedule:
        raise MainConfigurationError(
            "field 'event_frequency_assessment.methods' is empty: a member is fitted at the durations this "
            "table names, so a table with none fits nothing the members declare"
        )
    return MappingProxyType(schedule)


def _pot_thresholds_value(value: object) -> Mapping[str, Mapping[str, float]]:
    """Return `value` as statistic to duration to a finite level, refusing another shape."""
    if isinstance(value, str) or not isinstance(value, Mapping):
        raise MainConfigurationError(
            f"field 'event_frequency_assessment.pot_thresholds' is {value!r}: it is a table keyed by statistic "
            "and then by duration, each naming the level that duration is fitted above"
        )
    thresholds: dict[str, Mapping[str, float]] = {}
    for statistic, durations in value.items():
        if not isinstance(statistic, str) or not statistic.strip():
            raise MainConfigurationError(
                f"field 'event_frequency_assessment.pot_thresholds' carries the key {statistic!r}: the table is "
                "keyed by a statistic named as non-empty text"
            )
        if isinstance(durations, str) or not isinstance(durations, Mapping):
            raise MainConfigurationError(
                f"field 'event_frequency_assessment.pot_thresholds.{statistic}' is {durations!r}: it is a table "
                "keyed by duration, each naming that duration's threshold"
            )
        written: dict[str, float] = {}
        for duration, level in durations.items():
            where = f"event_frequency_assessment.pot_thresholds.{statistic}.{duration}"
            if not isinstance(duration, str) or not duration.strip():
                raise MainConfigurationError(
                    f"field 'event_frequency_assessment.pot_thresholds.{statistic}' carries the key "
                    f"{duration!r}: a duration is identified by non-empty text"
                )
            written[duration] = _finite_number_value(level, where)
        thresholds[statistic] = MappingProxyType(written)
    return MappingProxyType(thresholds)


def _families_value(value: object) -> Mapping[str, tuple[str, ...]]:
    """Return `value` as fit method to the candidate families it compares, refusing another shape.

    The names are the fit library's: this module holds no list of families, so a name it does not know is
    carried and refused there, where the families are the ones a distribution can be built from.
    """
    if isinstance(value, str) or not isinstance(value, Mapping):
        raise MainConfigurationError(
            f"field 'event_frequency_assessment.families' is {value!r}: it is a table keyed by fit method, "
            "each naming the candidate families that method compares"
        )
    named: dict[str, tuple[str, ...]] = {}
    for method, names in value.items():
        _closed_value(method, FIT_METHODS, "event_frequency_assessment.families")
        if isinstance(names, str) or not isinstance(names, list | tuple):
            raise MainConfigurationError(
                f"field 'event_frequency_assessment.families.{method}' is {names!r}: it is the list of "
                "candidate families the fit compares"
            )
        chosen = tuple(names)
        if not chosen:
            raise MainConfigurationError(
                f"field 'event_frequency_assessment.families.{method}' is empty: the list names the families "
                "this method compares, so an empty list configures a fit that ranks nothing"
            )
        for index, name in enumerate(chosen):
            if not isinstance(name, str) or not name.strip():
                raise MainConfigurationError(
                    f"field 'event_frequency_assessment.families.{method}' entry {index} is {name!r}: a family "
                    "is identified by non-empty text"
                )
            if name in chosen[:index]:
                raise MainConfigurationError(
                    f"field 'event_frequency_assessment.families.{method}' entry {index} repeats {name!r}: a "
                    "repeated family is fitted and ranked twice under one name"
                )
        named[method] = chosen
    return MappingProxyType(named)


def _plotting_convention_value(value: object) -> tuple[float, float]:
    """Return `value` as the `(alpha, beta)` convention, refusing anything but two numbers in `[0, 1)`.

    The pair is the empirical comparison's plotting positions, so each offset lies in the unit interval: a
    value outside it shifts every position off the axis the comparison is drawn on.
    """
    if isinstance(value, str) or not isinstance(value, list | tuple) or len(value) != 2:
        raise MainConfigurationError(
            f"field 'event_frequency_assessment.plotting_convention' is {value!r}: it is two numbers, alpha "
            "and beta, each at least 0 and below 1, naming the plotting positions the comparisons use"
        )
    convention: list[float] = []
    for index, entry in enumerate(value):
        if isinstance(entry, bool) or not isinstance(entry, int | float):
            raise MainConfigurationError(
                f"field 'event_frequency_assessment.plotting_convention' entry {index} is {entry!r}: alpha and "
                "beta are numbers, and a boolean or a text value names no position"
            )
        number = float(entry)
        if not 0.0 <= number < 1.0:
            raise MainConfigurationError(
                f"field 'event_frequency_assessment.plotting_convention' entry {index} is {entry!r}: a "
                "plotting position's offset is at least 0 and below 1, so a value outside that range names a "
                "convention no sample admits"
            )
        convention.append(number)
    return (convention[0], convention[1])


def _share_value(value: object, field_name: str) -> float:
    """Return `value` as a share above 0 and at most 1, refusing a boolean, text or an out-of-range number."""
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise MainConfigurationError(
            f"field {field_name!r} is {value!r}: it is the share of replicates an interval needs, a number "
            "above 0 and at most 1"
        )
    share = float(value)
    if not 0.0 < share <= 1.0:
        raise MainConfigurationError(
            f"field {field_name!r} is {value!r}: a share is above 0 and at most 1, so a value outside that "
            "range names no share of the replicates drawn"
        )
    return share


def _finite_number_value(value: object, field_name: str) -> float:
    """Return `value` as a finite number, refusing a boolean, text or a non-finite value."""
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise MainConfigurationError(
            f"field {field_name!r} is {value!r}: it is a number, and a boolean or a text value names no level"
        )
    number = float(value)
    if not math.isfinite(number):
        raise MainConfigurationError(
            f"field {field_name!r} is {value!r}: a level is a finite number, so an infinite or NaN value names "
            "no threshold a sample can lie above"
        )
    return number


def _name_list_value(value: object, field_name: str) -> tuple[str, ...]:
    """Return `value` as a tuple of non-empty rule names, refusing a non-list or a non-text entry under `field_name`."""
    if isinstance(value, str) or not isinstance(value, list | tuple):
        raise MainConfigurationError(
            f"field {field_name!r} is {value!r}: it is a list of rule names, and a value of another kind "
            "names no rule to rebuild"
        )
    for index, name in enumerate(value):
        if not isinstance(name, str) or not name.strip():
            raise MainConfigurationError(
                f"field {field_name!r} entry {index} is {name!r}: a rule is named by non-empty text"
            )
    return tuple(value)


def _boolean_value(value: object, field_name: str) -> bool:
    """Return `value` as a boolean, refusing anything else under `field_name` in the configuration's spelling."""
    if not isinstance(value, bool):
        raise MainConfigurationError(
            f"field {field_name!r} is {value!r}: it is true or false, and a value of another kind names neither choice"
        )
    return value


def _closed_value(value: object, names: tuple[str, ...], field_name: str) -> str:
    """Return `value` as one of `names`, naming the field and the whole set when it is not.

    The set is part of the refusal because the operator writes the value into a file they cannot see
    from inside the toolkit: naming the defect without the values the form admits would leave them
    guessing at the spelling, which is the one thing a closed set can state.
    """
    if not isinstance(value, str) or value not in names:
        raise MainConfigurationError(
            f"field {field_name!r} is {value!r}: the form names exactly "
            f"{', '.join(repr(name) for name in names)}, because the value selects which of them the run calls"
        )
    return value


def _positive_number_sequence_value(value: object, field_name: str) -> tuple[float, ...]:
    """Return `value` as an ordered tuple of finite positive numbers, refusing any other shape or entry."""
    if isinstance(value, str) or not isinstance(value, list | tuple):
        raise MainConfigurationError(
            f"field {field_name!r} is {value!r}: it is a list of positive return periods, each a number above 0"
        )
    periods: list[float] = []
    for index, entry in enumerate(value):
        if isinstance(entry, bool) or not isinstance(entry, int | float):
            raise MainConfigurationError(
                f"field {field_name!r} entry {index} is {entry!r}: a return period is a number above 0, and a "
                "boolean or a text value names no period"
            )
        number = float(entry)
        if not math.isfinite(number) or number <= 0.0:
            raise MainConfigurationError(
                f"field {field_name!r} entry {index} is {entry!r}: a return period is a finite number above 0"
            )
        periods.append(number)
    return tuple(periods)


def _open_unit_number_value(value: object, field_name: str) -> float:
    """Return `value` as a finite number strictly above 0 and below 1, refusing anything else under `field_name`."""
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise MainConfigurationError(
            f"field {field_name!r} is {value!r}: it is a number strictly above 0 and below 1, the two-sided "
            "interval's alpha"
        )
    number = float(value)
    if not math.isfinite(number) or not 0.0 < number < 1.0:
        raise MainConfigurationError(
            f"field {field_name!r} is {value!r}: it is a number strictly above 0 and below 1, the two-sided "
            "interval's alpha"
        )
    return number


def _interval_forms_value(value: object) -> tuple[str, ...]:
    """Return `value` as an ordered subset of `INTERVAL_FORM_NAMES`, refusing a repeat or an unknown name."""
    field_name = "event_frequency_assessment.interval_forms"
    if isinstance(value, str) or not isinstance(value, list | tuple):
        raise MainConfigurationError(
            f"field {field_name!r} is {value!r}: it is the list of interval forms the run publishes, each one of "
            f"{', '.join(repr(name) for name in INTERVAL_FORM_NAMES)}"
        )
    forms = tuple(value)
    for index, name in enumerate(forms):
        _closed_value(name, INTERVAL_FORM_NAMES, f"{field_name} entry {index}")
        if name in forms[:index]:
            raise MainConfigurationError(
                f"field {field_name!r} entry {index} repeats {name!r}: each form is published once, so a repeated "
                "name publishes one form twice"
            )
    return forms


def _pvalue_thresholds_value(value: object, field_name: str) -> tuple[float, float]:
    """Return `value` as two numbers strictly inside `(0, 1)` and strictly increasing, refusing anything else under `field_name`.

    A boolean is refused before the number test for the reason `_positive_integer_value` gives: `True`
    is `1`, and a threshold nobody wrote as a number is not a threshold. The order matters as much as
    the range — the first value is the level below which a fit is accepted and the second the level
    above which it is rejected — so a pair whose first is not less than its second accepts no fit at
    any p-value, and admitting it would let a run calibrate nothing while looking configured.
    """
    if isinstance(value, str) or not isinstance(value, list | tuple) or len(value) != 2:
        raise MainConfigurationError(
            f"field {field_name!r} is {value!r}: it is a list of exactly two numbers — the acceptance "
            "threshold first and the rejection threshold second — and a value of another shape names no "
            "pair of thresholds"
        )
    first, second = value
    for item in (first, second):
        if isinstance(item, bool) or not isinstance(item, int | float) or not 0 < item < 1:
            raise MainConfigurationError(
                f"field {field_name!r} is {value!r}: each threshold is a number strictly between 0 and 1, "
                "and a boolean, a text value or a value outside that interval accepts no fit"
            )
    if not first < second:
        raise MainConfigurationError(
            f"field {field_name!r} is {value!r}: the first threshold is the level below which a fit is "
            "accepted and the second the level above which it is rejected, so the first is strictly less "
            "than the second; equal or reversed thresholds accept no fit"
        )
    return (float(first), float(second))


def _require_named_keys(table: Mapping[str, object], names: tuple[str, ...], *, label: str) -> None:
    """Refuse a key this form does not name, in `label`'s own spelling of where it was found."""
    for key in table:
        if key not in names:
            raise MainConfigurationError(
                f"the run configuration's {label} carries the key {key!r}: the form names exactly "
                f"{', '.join(repr(name) for name in names)}, so a key this form does not name is a "
                "setting its writer believes is live while nothing reads it; remove the key, or move its "
                "value under a key the form names"
            )


def _required_text(table: Mapping[str, object], key: str, label: str) -> str:
    """Return the text `table` carries at `key`, refusing its absence or a non-text value under `label`."""
    if key not in table:
        raise MainConfigurationError(
            f"field {label!r} is absent: this file is the only place the run's configuration is stated, so "
            "a field it omits is one the run cannot read"
        )
    return _text_value(table[key], label)


def _optional_text(table: Mapping[str, object], key: str, label: str) -> str | None:
    """Return the text `table` carries at `key`, or `None` when absent; refuse a non-text value under `label`."""
    if key not in table:
        return None
    return _text_value(table[key], label)


def _required_integer(table: Mapping[str, object], key: str, label: str) -> int:
    """Return the integer `table` carries at `key`, refusing its absence or a non-integer under `label`."""
    if key not in table:
        raise MainConfigurationError(
            f"field {label!r} is absent: this file is the only place the run's configuration is stated, so "
            "a field it omits is one the run cannot read"
        )
    return _integer_value(table[key], label)


def _optional_integer(table: Mapping[str, object], key: str, label: str) -> int | None:
    """Return the integer `table` carries at `key`, or `None` when absent; refuse a non-integer under `label`."""
    if key not in table:
        return None
    return _integer_value(table[key], label)


def _integer_value(value: object, label: str) -> int:
    """Return `value` as an integer, refusing a boolean or a value of another kind under `label`."""
    if isinstance(value, bool) or not isinstance(value, int):
        raise MainConfigurationError(
            f"field {label!r} is {value!r}: it is an integer, and a boolean or a text value names no "
            "setting the run can read"
        )
    return value


def _non_negative_integer_value(value: object, field_name: str) -> int:
    """Return `value` as a non-negative integer, refusing a boolean or a negative number under `field_name`.

    Zero is admitted and is a seed in its own right: it is the one value whose stream an operator can
    name without looking one up, so refusing it would refuse a choice the form states. A boolean is
    refused BEFORE the integer test for the reason `_positive_integer_value` gives: `True` is `1`, and a
    seed nobody wrote as a number is not a choice.
    """
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise MainConfigurationError(
            f"field {field_name!r} is {value!r}: it is a non-negative integer — zero or more — and a boolean, "
            "a text value, a float or a negative number names no stream a run can derive its draws from"
        )
    return value


def _required_seed(table: Mapping[str, object]) -> int:
    """Return the run's `seed`, refusing its absence or a value that is not a non-negative integer.

    The absence has its own refusal because a seed is the one field of this form whose default would be
    a lie: the run would still draw, from a value its operator never chose, and the record of what it
    computed would name a seed no file holds.
    """
    if "seed" not in table:
        raise MainConfigurationError(
            "field 'seed' is absent: every draw a run makes is derived from this one value, so a configuration "
            "that omits it states no stream its outputs could be reproduced from; add seed = the non-negative "
            "integer this run should draw from"
        )
    return _non_negative_integer_value(table["seed"], "seed")


def _optional_boolean(table: Mapping[str, object], key: str, label: str) -> bool:
    """Return the boolean `table` carries at `key`, or `False` when absent; refuse a non-boolean under `label`."""
    if key not in table:
        return False
    return _boolean_value(table[key], label)


def _side_value(value: object, pair: str) -> str:
    """Return `value` as one of the two sides a pair runs, refusing anything else under `pre_refactor_pairs.{pair}`."""
    if value not in pairs.SIDES:
        raise MainConfigurationError(
            f"field 'pre_refactor_pairs.{pair}' is {value!r}: a pair runs one of "
            f"{', '.join(repr(side) for side in pairs.SIDES)}, and a value of another kind selects no "
            "function of the pair"
        )
    return cast("str", value)


def _pair_overrides(table: Mapping[str, object]) -> Mapping[str, str]:
    """Return `table` as pair identifier to side, refusing a key that is not non-empty text and a side outside the two."""
    overrides: dict[str, str] = {}
    for pair, side in table.items():
        if not isinstance(pair, str) or not pair.strip():
            raise MainConfigurationError(
                f"field 'pre_refactor_pairs' carries the key {pair!r}: a pair is identified by non-empty text, "
                "so an override filed under any other key selects the side of no pair"
            )
        overrides[pair] = _side_value(side, pair)
    return overrides


def _pre_refactor_pairs(document: Mapping[str, object]) -> Mapping[str, str]:
    """Return the `[pre_refactor_pairs]` table as pair identifier to side, or the empty table when it is absent.

    The table's keys are pair identifiers, which are an OPEN domain — a compute system's later plan
    registers a pair — so they are not held to a closed key set the way a fixed table's keys are; each
    value is checked against the two sides, and each pair's registration by `require_registered_pairs`.
    """
    declared = _table(document, "pre_refactor_pairs", "pre_refactor_pairs")
    if declared is None:
        return {}
    return _pair_overrides(declared)


def _table(table: Mapping[str, object], key: str, label: str) -> Mapping[str, object] | None:
    """Return the table `table` carries at `key`, or `None` when absent; refuse a non-table under `label`."""
    if key not in table:
        return None
    value = table[key]
    if not isinstance(value, dict):
        raise MainConfigurationError(
            f"field {label!r} is {value!r}: it is a table of the fields the form names for it, and a value "
            "of another kind carries no field this loader can read"
        )
    return value


def _monte_carlo_design_storms_value(table: Mapping[str, object] | None) -> Mapping[str, object] | None:
    """Return the `[monte_carlo_design_storms]` table as a mapping, refused by the design-source registry, or `None` when absent."""
    if table is None:
        return None
    from multidriver_swg.monte_carlo_design_storms.design_source import DesignSourceError, check_table

    try:
        check_table(table)
    except DesignSourceError as error:
        raise MainConfigurationError(str(error)) from error
    return dict(table)


def _judgement_configuration(document: Mapping[str, object]) -> JudgementConfiguration:
    """Return the `[judgement]` table as a configuration, or the empty table when it is absent."""
    declared = _table(document, "judgement", "judgement")
    if declared is None:
        return JudgementConfiguration()
    _require_named_keys(declared, _JUDGEMENT_KEYS, label="'judgement' table")
    return JudgementConfiguration(
        automatic_selection=_optional_text(declared, "automatic_selection", "judgement.automatic_selection"),
        review=_optional_boolean(declared, "review", "judgement.review"),
    )


def _local_configuration(document: Mapping[str, object]) -> LocalConfiguration | None:
    """Return the `[local]` table as a configuration, or `None` when it is absent."""
    declared = _table(document, "local", "local")
    if declared is None:
        return None
    _require_named_keys(declared, _LOCAL_KEYS, label="'local' table")
    return LocalConfiguration(cores=_required_integer(declared, "cores", "local.cores"))


def _slurm_configuration(document: Mapping[str, object]) -> SlurmConfiguration | None:
    """Return the `[slurm]` table as a configuration, or `None` when it is absent.

    The two connection fields are required whenever the table is present, whatever the mode: the
    table's own form names them, and a local run that does not read them omits the table rather than
    writing part of it. The request tables stay optional here, and their nested keys are checked
    against closed sets as this one is, because whether one is required is `MainConfiguration`'s
    question — it is the only type that knows the mode.
    """
    declared = _table(document, "slurm", "slurm")
    if declared is None:
        return None
    _require_named_keys(declared, _SLURM_KEYS, label="'slurm' table")
    return SlurmConfiguration(
        partition=_required_text(declared, "partition", "slurm.partition"),
        account=_required_text(declared, "account", "slurm.account"),
        jobs=_optional_integer(declared, "jobs", "slurm.jobs"),
        default=_optional_resource_request(declared, "default", "slurm.default"),
        rows=_slurm_rows(declared),
        allocation=_allocation_configuration(declared),
        engine=_optional_resource_request(declared, "engine", "slurm.engine"),
    )


def _optional_resource_request(declared: Mapping[str, object], key: str, label: str) -> ResourceRequest | None:
    """Return the request table at `key` as a `ResourceRequest`, or `None` when it is absent.

    The table names exactly the three request fields, each required and a positive integer; an
    unnamed key is refused in `label`'s own spelling, as a key of the outer table is.
    """
    table = _table(declared, key, label)
    if table is None:
        return None
    _require_named_keys(table, _RESOURCE_REQUEST_KEYS, label=f"'{label}' table")
    values: dict[str, int] = {}
    for name in _RESOURCE_REQUEST_KEYS:
        if name not in table:
            raise MainConfigurationError(
                f"field {label + '.' + name!r} is absent: a request table states cpus, memory_mb and "
                "time_minutes, and a field it omits is one the run cannot read"
            )
        values[name] = _positive_integer_value(table[name], f"{label}.{name}")
    return ResourceRequest(**values)


def _slurm_rows(declared: Mapping[str, object]) -> Mapping[str, ResourceOverride]:
    """Return the `[slurm.rows]` table as row name to `ResourceOverride`, or the empty mapping when absent.

    Each entry is a table holding any subset of the three request fields, each present value a
    positive integer. A row NAME is an OPEN domain here because the workflow graph lives in another
    module, so whether each names a row of the run's rule table is the pre-run step's question.
    """
    table = _table(declared, "rows", "slurm.rows")
    if table is None:
        return {}
    rows: dict[str, ResourceOverride] = {}
    for row_name, entry in table.items():
        if not isinstance(row_name, str) or not row_name.strip():
            raise MainConfigurationError(
                f"field 'slurm.rows' carries the row name {row_name!r}: a row name is non-empty text"
            )
        label = f"slurm.rows.{row_name}"
        if not isinstance(entry, Mapping):
            raise MainConfigurationError(
                f"field {label!r} is {entry!r}: it is a table of the request fields the row overrides"
            )
        _require_named_keys(entry, _RESOURCE_REQUEST_KEYS, label=f"'{label}' table")
        fields: dict[str, int] = {}
        for name in _RESOURCE_REQUEST_KEYS:
            if name in entry:
                fields[name] = _positive_integer_value(entry[name], f"{label}.{name}")
        rows[row_name] = ResourceOverride(**fields)
    return rows


def _allocation_configuration(declared: Mapping[str, object]) -> AllocationConfiguration | None:
    """Return the `[slurm.allocation]` table as an `AllocationConfiguration`, or `None` when absent.

    The table names the one-allocation job's size and the share kept for the engine, all five
    required; the size fields must leave a positive remainder after the share, which the value's own
    check refuses.
    """
    table = _table(declared, "allocation", "slurm.allocation")
    if table is None:
        return None
    _require_named_keys(table, _ALLOCATION_KEYS, label="'slurm.allocation' table")
    values: dict[str, int] = {}
    for name in _ALLOCATION_KEYS:
        if name not in table:
            raise MainConfigurationError(
                f"field 'slurm.allocation.{name}' is absent: the allocation table states cpus, memory_mb, "
                "time_minutes, engine_cpus and engine_memory_mb, and a field it omits is one the mode "
                "cannot launch without"
            )
        values[name] = _positive_integer_value(table[name], f"slurm.allocation.{name}")
    return AllocationConfiguration(**values)


def _version_stacking_configuration(document: Mapping[str, object]) -> VersionStackingConfiguration:
    """Return the `[version_stacking]` table as a configuration, or the default table when it is absent."""
    declared = _table(document, "version_stacking", "version_stacking")
    if declared is None:
        return VersionStackingConfiguration()
    _require_named_keys(declared, _VERSION_STACKING_KEYS, label="'version_stacking' table")
    return VersionStackingConfiguration(
        rerun_rules=_name_list_value(declared.get("rerun_rules", ()), "version_stacking.rerun_rules"),
        allow_mixed_versions=_boolean_value(
            declared.get("allow_mixed_versions", False), "version_stacking.allow_mixed_versions"
        ),
    )


def _dependence_modelling_configuration(document: Mapping[str, object]) -> DependenceModellingConfiguration:
    """Return the `[dependence_modelling]` table as a configuration, or the default table when it is absent."""
    declared = _table(document, "dependence_modelling", "dependence_modelling")
    return DependenceModellingConfiguration() if declared is None else _dependence_modelling_value(declared)


def _dependence_modelling_value(declared: Mapping[str, object]) -> DependenceModellingConfiguration:
    """Return one `[dependence_modelling]` table as a configuration, refusing an unnamed key or a malformed grid."""
    _require_named_keys(declared, _DEPENDENCE_MODELLING_KEYS, label="'dependence_modelling' table")
    if "candidate_grid" not in declared:
        return DependenceModellingConfiguration()
    entries = declared["candidate_grid"]
    if not isinstance(entries, list):
        raise MainConfigurationError(
            f"field 'dependence_modelling.candidate_grid' is {entries!r}: it is an array of tables, one per "
            "setting, each naming selection_criterion, parametric_method, tree_criterion and select_trunc_lvl"
        )
    return DependenceModellingConfiguration(
        candidate_grid=tuple(_candidate_setting(entry, index) for index, entry in enumerate(entries))
    )


def _candidate_setting(entry: object, index: int) -> FitSetting:
    """Return one `candidate_grid` entry as a `FitSetting`, refusing a malformed table under its own position."""
    where = f"dependence_modelling.candidate_grid entry {index}"
    if not isinstance(entry, dict):
        raise MainConfigurationError(f"field '{where}' is {entry!r}: it is a table of fit-setting controls")
    _require_named_keys(entry, _CANDIDATE_SETTING_KEYS, label=f"'{where}' table")
    for key in _CANDIDATE_SETTING_REQUIRED_KEYS:
        if key not in entry:
            raise MainConfigurationError(
                f"field '{where}.{key}' is absent: a setting names {', '.join(_CANDIDATE_SETTING_REQUIRED_KEYS)}"
            )
    conditioning = entry.get("conditioning_set", [])
    if not isinstance(conditioning, list):
        raise MainConfigurationError(
            f"field '{where}.conditioning_set' is {conditioning!r}: it is an ordered array of statistic names"
        )
    try:
        return FitSetting(
            selection_criterion=entry["selection_criterion"],
            parametric_method=entry["parametric_method"],
            tree_criterion=entry["tree_criterion"],
            select_trunc_lvl=entry["select_trunc_lvl"],
            conditioning_set=tuple(conditioning),
        )
    except SelectionArtifactError as error:
        raise MainConfigurationError(f"field '{where}': {error}") from error


def _marginal_distribution_fitting_configuration(
    document: Mapping[str, object],
) -> MarginalDistributionFittingConfiguration:
    """Return the `[marginal_distribution_fitting]` table as a configuration, refusing its absence.

    The absence has its own refusal because the table is not an optional setting: every run that
    continues past its checkpoint runs the fitting system's rule and a resumed run reads the same file,
    so a configuration without it cannot start the run, and the operator's repair is to add the table
    rather than to delete a key.
    """
    declared = _table(document, "marginal_distribution_fitting", "marginal_distribution_fitting")
    if declared is None:
        raise MainConfigurationError(
            "field 'marginal_distribution_fitting' is absent: every run that continues past its checkpoint "
            "runs that system's rule and a resumed run reads the same file, so a configuration without the "
            "table names no fit metric set, no calibration and no acceptance thresholds; add a "
            "[marginal_distribution_fitting] table with fit_metric_set, gof_pvalue_calibration and "
            "pvalue_thresholds"
        )
    return _marginal_distribution_fitting_value(declared)


def _marginal_distribution_fitting_value(
    table: Mapping[str, object],
) -> MarginalDistributionFittingConfiguration:
    """Return one `[marginal_distribution_fitting]` table as a configuration, refusing an unnamed field.

    The three required fields are checked for presence here, because a value's own type cannot state
    that a document omitted it; the fields' values are checked by the type they are handed to, which is
    the same code a directly constructed table runs.
    """
    _require_named_keys(table, _MARGINAL_DISTRIBUTION_FITTING_KEYS, label="'marginal_distribution_fitting' table")
    for key in ("fit_metric_set", "gof_pvalue_calibration", "pvalue_thresholds"):
        if key not in table:
            raise MainConfigurationError(
                f"field 'marginal_distribution_fitting.{key}' is absent: this file is the only place the run's "
                "configuration is stated, so a field it omits is one the run cannot read"
            )
    return MarginalDistributionFittingConfiguration(
        fit_metric_set=cast("str", table["fit_metric_set"]),
        gof_pvalue_calibration=cast("str", table["gof_pvalue_calibration"]),
        pvalue_thresholds=cast("tuple[float, float]", table["pvalue_thresholds"]),
        bootstrap_replicates=cast("int", table.get("bootstrap_replicates", _DEFAULT_BOOTSTRAP_REPLICATES)),
        calibration_finalists=cast("int | None", table.get("calibration_finalists")),
    )


def _event_occurrence_modelling_configuration(document: Mapping[str, object]) -> EventOccurrenceModellingConfiguration:
    """Return the `[event_occurrence_modelling]` table as a configuration, refusing its absence.

    The absence has its own refusal because the table is not an optional setting: the occurrence rules
    read these values in every run that reaches the marginals stage, so the operator's repair is to add
    the table rather than to delete a key.
    """
    declared = _table(document, "event_occurrence_modelling", "event_occurrence_modelling")
    if declared is None:
        raise MainConfigurationError(
            "field 'event_occurrence_modelling' is absent: the occurrence system's rules read the record "
            "year, the synthetic-year count, the reserve and the draw limit, so a configuration without the "
            "table names none of them; add an [event_occurrence_modelling] table with year_start, "
            "missing_day_limit, synthetic_years, reserve and draw_limit"
        )
    return _event_occurrence_modelling_value(declared)


def _event_occurrence_modelling_value(table: Mapping[str, object]) -> EventOccurrenceModellingConfiguration:
    """Return one `[event_occurrence_modelling]` table as a configuration, refusing an unnamed or absent field.

    `count_route` is checked as text only, because this package imports no compute system; the
    run-preparation step checks the name against the system's registry.
    """
    _require_named_keys(table, _EVENT_OCCURRENCE_MODELLING_KEYS, label="'event_occurrence_modelling' table")
    for key in ("year_start", "missing_day_limit", "synthetic_years", "reserve", "draw_limit"):
        if key not in table:
            raise MainConfigurationError(
                f"field 'event_occurrence_modelling.{key}' is absent: this file is the only place the run's "
                "configuration is stated, so a field it omits is one the run cannot read"
            )
    return EventOccurrenceModellingConfiguration(
        year_start=cast("str", table["year_start"]),
        missing_day_limit=cast("int", table["missing_day_limit"]),
        synthetic_years=cast("int", table["synthetic_years"]),
        reserve=cast("int | float", table["reserve"]),
        draw_limit=cast("int", table["draw_limit"]),
        count_route=cast("str | None", table.get("count_route")),
    )


def _year_start_value(value: object, field_name: str) -> str:
    """Return `value` as an `MM-DD` month-day that exists in every year, refusing anything else under `field_name`.

    `02-29` is refused by name: a record year starting on it would not exist in a common year.
    """
    if not isinstance(value, str) or _MONTH_DAY.fullmatch(value) is None:
        raise MainConfigurationError(
            f"field {field_name!r} is {value!r}: it is a month and day written MM-DD, such as '01-01'"
        )
    if value == "02-29":
        raise MainConfigurationError(
            f"field {field_name!r} is {value!r}: a record year cannot start on 29 February, which a common year "
            "does not hold; choose another month-day"
        )
    try:
        datetime.date(2001, int(value[:2]), int(value[3:]))
    except ValueError as error:
        raise MainConfigurationError(
            f"field {field_name!r} is {value!r}: it is a month and day written MM-DD, and this one does not exist"
        ) from error
    return value


def _reserve_value(value: object, field_name: str) -> int | float:
    """Return `value` as a finite number at least 0, refusing a boolean, a negative or non-finite number and any other kind."""
    if (
        isinstance(value, bool)
        or not isinstance(value, int | float)
        or (isinstance(value, float) and not math.isfinite(value))
        or value < 0
    ):
        raise MainConfigurationError(
            f"field {field_name!r} is {value!r}: it is a finite number of at least 0, the fraction of candidates "
            "drawn beyond the slots a type needs"
        )
    return value


def _refuse_route_pair_override(
    overrides: Mapping[str, str], timeseries_synthesis: TimeseriesSynthesisConfiguration | None = None
) -> None:
    """Refuse an override naming a pair one of the route fields already decides.

    A route field IS its pair's side override, so an entry naming the same pair would state one choice
    twice: the derivation would compute a side from the field and the table would name another, and
    which of the two a run used would depend on the order they were read. Construction refuses the
    entry here, where the field the operator wrote is known, and names both statements so the repair is
    to delete one of them. A `[timeseries_synthesis]` decision with a legacy route decides its pair the
    same way, whichever route it selects.
    """
    for field_name, pair in ROUTE_PAIRS.items():
        if pair in overrides:
            raise MainConfigurationError(
                f"field 'pre_refactor_pairs.{pair}' names the pair the route field "
                f"'marginal_distribution_fitting.{field_name}' already decides: that field states this pair's "
                "side, so a run sets it there alone; remove this entry"
            )
    if timeseries_synthesis is None:
        return
    for entry in timeseries_synthesis.decisions:
        legacy = TIMESERIES_SYNTHESIS_LEGACY_ROUTES.get(entry.decision)
        if legacy is not None and legacy[1] in overrides:
            raise MainConfigurationError(
                f"field 'pre_refactor_pairs.{legacy[1]}' names the pair the route field "
                f"'timeseries_synthesis.{entry.decision}.route' already decides: that field states this pair's "
                "side, so a run sets it there alone; remove this entry"
            )


def _timeseries_synthesis_configuration(document: Mapping[str, object]) -> TimeseriesSynthesisConfiguration | None:
    """Return the `[timeseries_synthesis]` table as a configuration, or `None` when the file omits it."""
    declared = _table(document, "timeseries_synthesis", "timeseries_synthesis")
    if declared is None:
        return None
    return _timeseries_synthesis_value(declared)


def _timeseries_synthesis_value(table: Mapping[str, object]) -> TimeseriesSynthesisConfiguration:
    """Return one `[timeseries_synthesis]` table as a configuration, refusing an unnamed decision or a sub-table of the wrong shape.

    Each decision's sub-table requires its `route`, because the form gives no default, and takes its
    `parameters` table as empty when absent. `lag_supply` takes `methods` and no route.
    """
    _require_named_keys(table, _TIMESERIES_SYNTHESIS_KEYS, label="'timeseries_synthesis' table")
    decisions: list[TimeseriesSynthesisDecisionConfiguration] = []
    lag_supply_methods: tuple[str, ...] | None = None
    diagnostic_record = False
    vertical_datum: str | None = None
    tidal_epoch: str | None = None
    for name, sub_table in table.items():
        if name == "diagnostic_record":
            if not isinstance(sub_table, bool):
                raise MainConfigurationError(
                    f"field 'timeseries_synthesis.diagnostic_record' is {sub_table!r}: it is a boolean"
                )
            diagnostic_record = sub_table
            continue
        if name in ("vertical_datum", "tidal_epoch"):
            if not isinstance(sub_table, str) or not sub_table.strip():
                raise MainConfigurationError(
                    f"field 'timeseries_synthesis.{name}' is {sub_table!r}: it is non-empty text"
                )
            if name == "vertical_datum":
                vertical_datum = sub_table
            else:
                tidal_epoch = sub_table
            continue
        if not isinstance(sub_table, Mapping):
            raise MainConfigurationError(
                f"field 'timeseries_synthesis.{name}' is {sub_table!r}: it is a table of the fields the form names "
                "for a decision, and a value of another kind selects nothing"
            )
        if name == _TIMESERIES_SYNTHESIS_LAG_SUPPLY:
            _require_named_keys(sub_table, ("methods",), label="'timeseries_synthesis.lag_supply' table")
            if "methods" not in sub_table:
                raise MainConfigurationError(
                    "field 'timeseries_synthesis.lag_supply.methods' is absent: the lag-supply decision is the "
                    "ordered list of lag methods, so a table that names it states the list"
                )
            lag_supply_methods = _lag_methods_value(sub_table["methods"], "timeseries_synthesis.lag_supply.methods")
            continue
        _require_named_keys(
            sub_table, _TIMESERIES_SYNTHESIS_DECISION_KEYS, label=f"'timeseries_synthesis.{name}' table"
        )
        if "route" not in sub_table:
            raise MainConfigurationError(
                f"field 'timeseries_synthesis.{name}.route' is absent: a decision has no default route, so a "
                "table that names the decision states the route it selects"
            )
        decisions.append(
            TimeseriesSynthesisDecisionConfiguration(
                decision=name,
                route=cast("str", sub_table["route"]),
                parameters=cast("Mapping[str, object]", sub_table.get("parameters", {})),
            )
        )
    return TimeseriesSynthesisConfiguration(
        decisions=tuple(decisions),
        lag_supply_methods=lag_supply_methods,
        diagnostic_record=diagnostic_record,
        vertical_datum=vertical_datum,
        tidal_epoch=tidal_epoch,
    )


def _generator_validation_configuration(
    document: Mapping[str, object],
) -> GeneratorValidationConfiguration | None:
    """Return the `[generator_validation]` table as a configuration, or `None` when the file omits it.

    The table is OPTIONAL for the reason `[timeseries_synthesis]` is: a run that does not exercise the system
    names none of its decisions, and the system's own preflight requires the table of a run that does.
    """
    declared = _table(document, "generator_validation", "generator_validation")
    if declared is None:
        return None
    return _generator_validation_value(declared)


def _generator_validation_value(table: Mapping[str, object]) -> GeneratorValidationConfiguration:
    """Return one `[generator_validation]` table as a configuration, refusing an unnamed key or an unregistered route name.

    Each key's value is either the selected route's name or a table of `route` and optional `settings`. Route
    names are checked against generator-validation's own registries by name only; the settings stay raw for
    `generator_validation.routes.resolve_routes` to validate. `tau_statistic` is required and an omitted key is
    refused naming the decision and its registered routes. A key whose decision has no registry yet is refused
    as unregistered.
    """
    _require_named_keys(table, _GENERATOR_VALIDATION_KEYS, label="'generator_validation' table")
    if "tau_statistic" not in table:
        from multidriver_swg.generator_validation.routes import registered_route_names

        names = registered_route_names("tau_statistic")
        raise MainConfigurationError(
            "field 'generator_validation.tau_statistic' is absent: the decision "
            "'generator-validation.tau-statistic' requires an explicit selection, and its registered routes are "
            + ", ".join(repr(name) for name in names)
        )
    decisions: list[GeneratorValidationDecisionConfiguration] = []
    for key, declared in table.items():
        route, settings = _generator_validation_route_value(key, declared)
        decisions.append(GeneratorValidationDecisionConfiguration(decision=key, route=route, settings=settings))
    return GeneratorValidationConfiguration(decisions=tuple(decisions))


def _generator_validation_route_value(key: str, declared: object) -> tuple[str, Mapping[str, object]]:
    """Return the `(route name, raw settings)` one decision's entry states, checking the route name against its registry."""
    if isinstance(declared, str):
        route = _text_value(declared, f"generator_validation.{key}")
        settings: Mapping[str, object] = {}
    elif isinstance(declared, Mapping):
        _require_named_keys(declared, _GENERATOR_VALIDATION_ENTRY_KEYS, label=f"'generator_validation.{key}' table")
        if "route" not in declared:
            raise MainConfigurationError(
                f"field 'generator_validation.{key}.route' is absent: a decision states the route it selects"
            )
        route = _required_text(declared, "route", f"generator_validation.{key}.route")
        settings_value = declared.get("settings", {})
        if not isinstance(settings_value, Mapping):
            raise MainConfigurationError(
                f"field 'generator_validation.{key}.settings' is {settings_value!r}: it is a table of named settings"
            )
        settings = cast("Mapping[str, object]", settings_value)
    else:
        raise MainConfigurationError(
            f"field 'generator_validation.{key}' is {declared!r}: it is a route name or a table of 'route' and 'settings'"
        )
    _require_registered_generator_validation_route(key, route)
    return route, settings


def _require_registered_generator_validation_route(key: str, route: str) -> None:
    """Refuse a route name the generator-validation registries do not hold for `key`, by name only.

    The system's registry is imported here rather than at module import: this package is imported before the
    compute systems, and the import direction a compute system's registry relies on runs from the system to
    `run_configuration.routes` and not back through this module's import time.
    """
    from multidriver_swg.generator_validation.routes import (
        DECISIONS_BY_KEY,
        RouteSelectionError,
        registered_route_names,
    )

    decision = DECISIONS_BY_KEY.get(key)
    try:
        names = registered_route_names(key)
    except RouteSelectionError as error:
        raise MainConfigurationError(f"field 'generator_validation.{key}' is {route!r}: {error}") from error
    if route not in names:
        raise MainConfigurationError(
            f"field 'generator_validation.{key}' names the route {route!r}, which decision {decision!r} does not "
            f"register: the registered routes are {', '.join(repr(name) for name in names)}"
        )


def _tolerance_value(value: object, field_name: str) -> float:
    """Return `value` as a finite number at least 0, refusing a boolean, text, a negative or a non-finite value."""
    number = _finite_number_value(value, field_name)
    if number < 0:
        raise MainConfigurationError(
            f"field '{field_name}' is {value!r}: a tolerance is a distance, so it is at least 0"
        )
    return number


def _reconciliation_configuration(document: Mapping[str, object]) -> ReconciliationConfiguration | None:
    """Return the `[reconciliation]` table as a configuration, or `None` when the file omits it.

    `MainConfiguration._from_document` refuses a file that names `[timeseries_synthesis]` and omits this table, once
    every other field has been read.
    """
    declared = _table(document, "reconciliation", "reconciliation")
    return None if declared is None else _reconciliation_value(declared)


def _reconciliation_value(table: Mapping[str, object]) -> ReconciliationConfiguration:
    """Return one `[reconciliation]` table as a configuration, refusing an unregistered pair, a missing pair or tolerance."""
    registered = registered_pair_names()
    tolerances: dict[str, ReconciliationToleranceConfiguration] = {}
    for pair, entry in table.items():
        if pair not in registered:
            raise MainConfigurationError(
                f"field 'reconciliation.{pair}' names no registered reconciliation pair: the registered pairs are "
                f"{list(registered)}"
            )
        if not isinstance(entry, Mapping):
            raise MainConfigurationError(
                f"field 'reconciliation.{pair}' is {entry!r}: it is a table stating rtol and atol, and a value of "
                "another kind states neither"
            )
        _require_named_keys(entry, ("rtol", "atol"), label=f"reconciliation.{pair}")
        for key in ("rtol", "atol"):
            if key not in entry:
                raise MainConfigurationError(
                    f"field 'reconciliation.{pair}.{key}' is absent: each pair states both tolerances and neither has a default"
                )
        tolerances[pair] = ReconciliationToleranceConfiguration(
            rtol=_tolerance_value(entry["rtol"], f"reconciliation.{pair}.rtol"),
            atol=_tolerance_value(entry["atol"], f"reconciliation.{pair}.atol"),
        )
    return ReconciliationConfiguration(tolerances)


_OBSERVED_RECORD_ASSEMBLY_KEYS = ("n_bootstrap", "n_per_sample", "alpha", "products")
_ASSEMBLY_PRODUCT_KEYS = ("legacy_product", "priority", "path_key")
_ASSEMBLY_PREPARED_KEYS = ("resolved_path", "sha256")


def _observed_record_assembly_configuration(
    document: Mapping[str, object],
) -> ObservedRecordAssemblyConfiguration | None:
    """Return the `[observed_record_assembly]` table of a configuration file as a configuration, or `None` when it omits it."""
    declared = _table(document, "observed_record_assembly", "observed_record_assembly")
    return None if declared is None else _observed_record_assembly_value(declared, prepared=False)


def _observed_record_assembly_value(
    table: Mapping[str, object], *, prepared: bool
) -> ObservedRecordAssemblyConfiguration:
    """Return one `[observed_record_assembly]` table as a configuration, refusing an unnamed or absent field.

    `prepared` says whether the table is the run-start record's copy, which may carry each product's two prepared
    fields, or a configuration file's, which may not: a file that states `resolved_path` or `sha256` is refused,
    because the pre-run step is the one place that resolves a path and digests a file.
    """
    _require_named_keys(table, _OBSERVED_RECORD_ASSEMBLY_KEYS, label="'observed_record_assembly' table")
    for key in _OBSERVED_RECORD_ASSEMBLY_KEYS:
        if key not in table:
            raise MainConfigurationError(
                f"field 'observed_record_assembly.{key}' is absent: this file is the only place the run's "
                "configuration is stated, so a field it omits is one the run cannot read"
            )
    declared = table["products"]
    if not isinstance(declared, Mapping):
        raise MainConfigurationError(
            f"field 'observed_record_assembly.products' is {declared!r}: it is a table of one entry per product"
        )
    allowed = (*_ASSEMBLY_PRODUCT_KEYS, *_ASSEMBLY_PREPARED_KEYS) if prepared else _ASSEMBLY_PRODUCT_KEYS
    products: dict[str, AssemblyProductConfiguration] = {}
    for key, entry in declared.items():
        if not isinstance(entry, Mapping):
            raise MainConfigurationError(
                f"field 'observed_record_assembly.products.{key}' is {entry!r}: it is a table stating "
                "legacy_product, priority and path_key"
            )
        for name in entry:
            if name in _ASSEMBLY_PREPARED_KEYS and not prepared:
                raise MainConfigurationError(
                    f"field 'observed_record_assembly.products.{key}.{name}' is stated in the configuration: the "
                    "pre-run step writes it into the run-start record, so a file that states it names a value "
                    "the run would overwrite or trust unchecked"
                )
        _require_named_keys(entry, allowed, label=f"'observed_record_assembly.products.{key}' table")
        for name in _ASSEMBLY_PRODUCT_KEYS:
            if name not in entry:
                raise MainConfigurationError(
                    f"field 'observed_record_assembly.products.{key}.{name}' is absent: every product states "
                    "its legacy product, its priority and its path key, and none has a default"
                )
        products[key] = AssemblyProductConfiguration(
            legacy_product=cast("str", entry["legacy_product"]),
            priority=cast("int", entry["priority"]),
            path_key=cast("str", entry["path_key"]),
            resolved_path=cast("str | None", entry.get("resolved_path")),
            sha256=cast("str | None", entry.get("sha256")),
        )
    return ObservedRecordAssemblyConfiguration(
        n_bootstrap=cast("int", table["n_bootstrap"]),
        n_per_sample=cast("int", table["n_per_sample"]),
        alpha=cast("float", table["alpha"]),
        products=products,
    )


def _lag_methods_value(value: object, field_name: str) -> tuple[str, ...]:
    """Return `value` as a non-empty ordered list of distinct non-empty method names, refusing anything else under `field_name`."""
    if isinstance(value, str) or not isinstance(value, list | tuple) or not value:
        raise MainConfigurationError(
            f"field {field_name!r} is {value!r}: it is a non-empty list of lag method names in the order they are tried"
        )
    for index, name in enumerate(value):
        if not isinstance(name, str) or not name.strip():
            raise MainConfigurationError(
                f"field {field_name!r} entry {index} is {name!r}: a lag method is named by non-empty text"
            )
    if len(set(value)) != len(value):
        raise MainConfigurationError(
            f"field {field_name!r} is {list(value)!r}: a method named twice is tried twice in one order, so each "
            "method appears once"
        )
    return tuple(value)


def _parameter_table_value(value: object, field_name: str) -> Mapping[str, object]:
    """Return `value` as a read-only table of parameter names to plain values or one-level tables of them, refusing anything else under `field_name`."""
    if not isinstance(value, Mapping):
        raise MainConfigurationError(
            f"field {field_name!r} is {value!r}: it is a table of the parameters the selected route declares"
        )
    held: dict[str, object] = {}
    for name, item in value.items():
        if not isinstance(name, str) or not name.strip():
            raise MainConfigurationError(
                f"field {field_name!r} carries the key {name!r}: a parameter is named by non-empty text"
            )
        label = f"{field_name}.{name}"
        if isinstance(item, Mapping):
            held[name] = _parameter_subtable(item, label)
        elif isinstance(item, list | tuple):
            held[name] = tuple(_parameter_scalar(entry, f"{label}[{index}]") for index, entry in enumerate(item))
        else:
            held[name] = _parameter_scalar(item, label)
    return MappingProxyType(held)


class _FrozenTable(dict[str, bool | int | float | str]):
    """A `dict` that refuses every mutation: a held table-valued parameter is immutable yet is a `dict` to a route's declared-type check."""

    def _refuse(self, *args: object, **kwargs: object) -> None:
        raise TypeError("a held route parameter table is read-only")

    __setitem__ = __delitem__ = __ior__ = _refuse  # type: ignore[assignment]
    clear = pop = popitem = setdefault = update = _refuse  # type: ignore[assignment]


def _parameter_subtable(value: Mapping[object, object], field_name: str) -> Mapping[str, bool | int | float | str]:
    """Return `value` as a read-only table of non-empty text keys to plain scalars, one level deep, refusing anything else under `field_name`."""
    held: dict[str, bool | int | float | str] = {}
    for key, item in value.items():
        if not isinstance(key, str) or not key.strip():
            raise MainConfigurationError(
                f"field {field_name!r} carries the key {key!r}: a table-valued parameter names each entry by non-empty text"
            )
        held[key] = _parameter_scalar(item, f"{field_name}.{key}")
    return _FrozenTable(held)


def _parameter_scalar(value: object, field_name: str) -> bool | int | float | str:
    """Return `value` as a boolean, finite number or text, refusing anything else under `field_name`."""
    if isinstance(value, bool | int | str) or (isinstance(value, float) and math.isfinite(value)):
        return value
    raise MainConfigurationError(
        f"field {field_name!r} is {value!r}: a parameter is a boolean, a finite number, text or a list of those"
    )


def populate_pair_registry() -> None:
    """Import every module of this package, so each module carrying a pair decorator registers its pair.

    The domain of modules that can register a pair is OPEN — a compute system's later work adds a
    module — so a list of the ones that register today is an enumeration over an open domain, held
    true only until the next system registers one. A walk of the package is the property itself: every
    pair a run could select is registered before a side is chosen for it. Importing a module that
    registers nothing does nothing, and every module of this package imports without an argument, a
    machine value or a network read.

    A module that carries no decorator is imported and forgotten, so the one effect of a call is the
    registry it fills, and a second call imports nothing again.
    """
    for module in pkgutil.walk_packages(multidriver_swg.__path__, prefix=f"{multidriver_swg.__name__}."):
        importlib.import_module(module.name)


def require_registered_pairs(selection: SideSelection) -> None:
    """Fill the pair registry, then refuse each override that names a pair the registry does not hold.

    `SideSelection` refuses a side outside the two when it is built, and cannot refuse an unregistered
    pair there: the registry fills as modules are imported, so it may be empty at that moment. This
    call is where registration is checked, after the walk has filled the registry, and each refusal
    names the field the operator wrote — `pre_refactor_pairs.{pair}` — so a misspelt identifier is
    repaired where it sits. An override the registry does not hold would otherwise leave the run
    calling the default side for the pair its author meant to switch, and reporting that it had
    switched it.
    """
    populate_pair_registry()
    registered = pairs.registered_pairs()
    for pair in sorted(selection.per_pair):
        if pair not in registered:
            raise MainConfigurationError(
                f"field 'pre_refactor_pairs.{pair}' names no registered pair: the registry holds "
                f"{', '.join(repr(name) for name in sorted(registered)) or 'no pair'}, so an override for a "
                "pair that does not exist would select the side of nothing"
            )
