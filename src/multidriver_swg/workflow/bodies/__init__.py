"""The run's row bodies: one module per rule body, each registered by `multidriver_swg.workflow.rule_bodies`.

A body reads the files its row declares and the settings its row declares, calls the published function of the
owning system, and writes the files its row declares (DR-5). `declared_settings` is the one route to a row's
settings and choices: it refuses any table, key, selection part or pair the row does not declare (DR-6).
"""

from multidriver_swg.workflow.bodies.dependence_modelling import dependence_modelling_body
from multidriver_swg.workflow.bodies.settings import (
    DeclaredSettings,
    PairSideError,
    SettingsError,
    UndeclaredSettingError,
    declared_settings,
)
from multidriver_swg.workflow.bodies.timeseries_synthesis import timeseries_synthesis_body

__all__ = [
    "DeclaredSettings",
    "PairSideError",
    "SettingsError",
    "UndeclaredSettingError",
    "declared_settings",
    "dependence_modelling_body",
    "timeseries_synthesis_body",
]
