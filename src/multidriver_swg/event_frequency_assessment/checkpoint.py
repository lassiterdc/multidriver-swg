"""The fit row's checkpoint reader: which fitted statistics the run's selection has not yet ruled on.

`event_frequency_fit` is the run's second checkpoint, and `fit_checkpoint_reader` is the function its row names. After
the row has written `exceedance_fits.json` the workflow hands the reader that file and the run's selection, and the
reader answers the fitted statistics and durations the selection holds no frequency choice for; a non-empty answer
stops the run before the rows that read the fits, and a resumed run whose selection gained the choice continues.

ONLY THE STATISTICS THE RUN'S SELECTION METHODS READ ARE ASKED FOR. A fit the configured methods never read as a level
needs no choice before the next checkpoint, so it stops nothing. The reader finds the methods the way the fit body
does: the run directory is two levels above the artifact, its run-start record carries the
`[combined_event_identification]` table, and each variable's configured method states, through its registration, the
statistics it reads. A run whose methods read no fitted level, or that carries no such table, stops for nothing here.
`lacking_selections` is the same decision over a read set given explicitly.

The artifact states exactly the statistics and durations the run fitted, and which methods fitted each. A statistic is
lacking when the selection records no family for it, when it is fitted by both methods and the selection names
neither, when the selection names a method the statistic is not fitted by, or when the family the selection names is
not the family the selected fit used. A run that fitted no statistic, which is every run prepared without an
`[event_frequency_assessment]` table, lacks nothing.

An entry is `"{statistic}.{duration}"` in the spelling the selection's `frequency` table keys by, such as
`trailing_mean.24h`. The selection names a method with a hyphen (`annual-maxima`) where the artifact names it with an
underscore (`annual_maxima`), so the reader maps one to the other in one place.

Not established: that the family a selection names is one the configuration's candidate set holds, since the artifact
states the family each fit used and nothing about the candidates the run did not fit.
"""

from __future__ import annotations

from collections.abc import Collection, Iterator, Mapping
from pathlib import Path

from multidriver_swg.combined_event_identification import (
    COMBINATION_RULES,
    INTERVAL_ROUTES,
    RAIN_METHODS,
    SURGE_METHODS,
    UNMODELLED_COUNT_ROUTES,
)
from multidriver_swg.combined_event_identification.configuration import (
    RAIN,
    SURGE,
    EventDefinitionConfiguration,
    read_configuration,
)
from multidriver_swg.combined_event_identification.statistics import (
    PEAK,
    TRAILING_MEAN,
    WINDOW_DEPTH,
    StatisticKey,
    frequency_address,
)
from multidriver_swg.event_frequency_assessment import artifact
from multidriver_swg.event_frequency_assessment.artifact import FitRecord
from multidriver_swg.run_configuration.main_configuration import ComputeSystemTables
from multidriver_swg.run_configuration.selection_artifact import FrequencySelection, SelectionArtifact
from multidriver_swg.workflow.graph import rule_named
from multidriver_swg.workflow.run_start import RUN_START_FILE, read_run_start

__all__ = ["fit_checkpoint_reader", "lacking_selections", "read_event_definitions"]

# The row that labels events. A run that builds it reads a choice for every fitted statistic.
_LABELLING_RULE = "event_frequency_labelling"


class _Modelled(Collection[StatisticKey]):
    """The statistics one variable's selection method may declare: the fitted ones and those no fit is needed for.

    A method whose threshold is a fitted level (the multi-duration return-period method reads `trailing_mean@{duration}`)
    needs the fit to model that statistic at that duration, so those keys are held explicitly. A method whose
    threshold is configured or counted from the observed events (rain's `single_duration` reads `window_depth@{duration}`,
    surge's `peak_threshold` and `annual_rate` read `peak`) resolves its criterion with no fit, so every key of the
    statistic names in `event_measured` is held whatever its duration. Iteration yields the fitted keys, the ones
    a refusal can name.
    """

    def __init__(self, fitted: Collection[StatisticKey], event_measured: Collection[str]) -> None:
        self._fitted = frozenset(fitted)
        self._event_measured = frozenset(event_measured)

    def __contains__(self, key: object) -> bool:
        return key in self._fitted or (isinstance(key, StatisticKey) and key.name in self._event_measured)

    def __iter__(self) -> Iterator[StatisticKey]:
        return iter(self._fitted)

    def __len__(self) -> int:
        return len(self._fitted)


# The statistics each variable's selection methods threshold without a fit: rain's `single_duration` over the depth of
# its window, and surge's two methods over the peak. The fit never models these, so naming them keeps a configuration
# whose methods are valid from being refused for the lack of a fit that is not needed.
_EVENT_MEASURED = {RAIN: (WINDOW_DEPTH,), SURGE: (PEAK,)}


def read_event_definitions(tables: ComputeSystemTables) -> EventDefinitionConfiguration | None:
    """Read the run's `[combined_event_identification]` table with the registries and modelled statistics of the run.

    This is the one place the run builds the arguments `read_configuration` takes beyond the table, so the pre-run
    check, the fit row and the checkpoint reader cannot read one table under different registries. `modelled` is what
    the run's selection methods may declare: for each variable, the trailing mean at every duration its
    `[event_frequency_assessment]` `methods` fits (a run with no such table fits none), and the statistics that variable's
    methods threshold from a configured level or an observed count, which need no fit. A method declaring a fitted
    statistic the run does not fit is refused. Returns `None` when the run states no event definitions.
    """
    table = tables.combined_event_identification
    if table is None:
        return None
    fit = tables.event_frequency_assessment
    modelled = {
        variable: _Modelled(
            (
                StatisticKey(TRAILING_MEAN, duration)
                for duration in ({} if fit is None or not fit.members.get(variable) else fit.methods.get(variable, {}))
            ),
            _EVENT_MEASURED[variable],
        )
        for variable in (RAIN, SURGE)
    }
    return read_configuration(
        table,
        rain_methods=RAIN_METHODS,
        surge_methods=SURGE_METHODS,
        combination_rules=COMBINATION_RULES,
        interval_routes=INTERVAL_ROUTES,
        unmodelled_count_routes=UNMODELLED_COUNT_ROUTES,
        modelled=modelled,
    )


def fit_checkpoint_reader(path: Path, selection: SelectionArtifact | None) -> tuple[str, ...]:
    """Return the fitted `"{statistic}.{duration}"` entries the selection holds no usable frequency choice for.

    `path` is the fit row's `exceedance_fits.json` and `selection` is the run's selection, or `None` when the run has
    none. The run-start record two levels above `path` decides which statistics are asked for: every fitted one when
    the run's targets label events, otherwise those the run's methods read. The entries are returned in the artifact's
    statistic order, and an empty result is the run continuing past the checkpoint.
    """
    run_start = read_run_start(Path(path).parent.parent / RUN_START_FILE)
    labelling = rule_named(_LABELLING_RULE).name
    if any(target.split("/", 1)[0] == labelling for target in run_start.targets):
        return lacking_selections(path, selection)
    return lacking_selections(path, selection, _read_statistics(run_start.compute_system_tables))


def lacking_selections(
    path: Path, selection: SelectionArtifact | None, read: Collection[StatisticKey] | None = None
) -> tuple[str, ...]:
    """Return the fitted entries in `read` the selection holds no usable frequency choice for.

    A fitted statistic outside `read` is never lacking. With no `read` set every fitted statistic is asked for.
    """
    fitted = artifact.read(path)
    lacking: list[str] = []
    for key in sorted(fitted.fits, key=str):
        if read is not None and key not in read:
            continue
        name, duration = frequency_address(key)
        choice = None if selection is None else selection.frequency_selection(name, duration)
        if choice is None or _chosen(choice, fitted.fits[key]) is None:
            lacking.append(f"{name}.{duration}")
    return tuple(lacking)


def _read_statistics(tables: ComputeSystemTables) -> frozenset[StatisticKey]:
    """The statistics the run's configured selection methods read, from the run's compute-system tables."""
    configuration = read_event_definitions(tables)
    if configuration is None:
        return frozenset()
    read: set[StatisticKey] = set()
    for methods, name, parameters in (
        (RAIN_METHODS, configuration.rain_method, configuration.rain_method_parameters),
        (SURGE_METHODS, configuration.surge_method, configuration.surge_method_parameters),
    ):
        if name is not None and name in parameters:
            read.update(methods.method(name).statistics(parameters[name]))
    return frozenset(read)


def _chosen(choice: FrequencySelection, by_method: Mapping[str, FitRecord]) -> FitRecord | None:
    """The fit `choice` selects, or `None` when the choice selects no fit the artifact holds.

    A statistic fitted by one method is selected by its family alone; one fitted by both needs the method named. A
    method the choice names must be one the statistic was fitted by, and the family must be the one that fit used.
    """
    if choice.method is None:
        if len(by_method) != 1:
            return None
        record = next(iter(by_method.values()))
    else:
        record = by_method.get(choice.method.replace("-", "_"))
        if record is None:
            return None
    return record if record.family == choice.family else None
