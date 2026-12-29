"""The settings and choices a row body may read, resolved from the declarations its row states.

A row declares what it reads beyond its file inputs: `configuration_table` (its own compute-system table),
`optional_configuration_tables` (other systems' tables read as a whole), `configuration_reads` (named foreign
keys), `selection_parts` (parts of the run's selection document) and `side_pairs` (method pairs whose side it
calls). `declared_settings(context)` resolves those declarations against the run-start record the engine's
working directory holds and returns a `DeclaredSettings`.

A row sees ONLY what it declares (DR-6): asking for an undeclared table, key, selection part or method pair
raises `UndeclaredSettingError` naming the ask, the rule and what the rule declares. A declared setting the run
cannot supply raises `SettingsError` naming the setting and the record's state. A declared pair whose selected
side cannot run raises `PairSideError` naming the pair and the reason.
"""

from __future__ import annotations

import tomllib
from collections.abc import Callable, Mapping
from dataclasses import fields
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING

from multidriver_swg.dispatch import UnknownPairError, UnregisteredSideError, function_for, side_for
from multidriver_swg.run_configuration.selection_artifact import SelectionArtifact, load_selection
from multidriver_swg.workflow.graph import RuleSpec, rule_named
from multidriver_swg.workflow.run_start import RUN_START_FILE, RunStart, read_run_start

if TYPE_CHECKING:
    from multidriver_swg.workflow.rule_bodies import RuleContext

# The SelectionArtifact field that carries the value of each selection part a row may declare.
_SELECTION_ATTRIBUTES = {
    "selection": "fits",
    "dependence": "dependence",
    "copula_input": "copula_input",
    "frequency": "frequency",
    "lag_supports": "lag_supports",
    "pooling": "pooling",
}


class SettingsError(ValueError):
    """A setting a row body asks for that its row does not declare, or that the run cannot supply."""


class UndeclaredSettingError(SettingsError):
    """A row body asked for a table, key, selection part or method pair its row does not declare."""


class PairSideError(SettingsError):
    """The side a run selects for a declared method pair cannot run, with the pair and the reason named."""


class DeclaredSettings:
    """The settings and choices one row declares, resolved from one run-start record.

    `rule`, `seed` and `run` are the row's own declaration and the run's record. `table` and `key` resolve the
    compute-system tables; `selection` resolves a declared part of the selection document; `pair_side` and
    `function` resolve a declared method pair's selected side.
    """

    def __init__(self, rule: RuleSpec, run: RunStart) -> None:
        self._rule = rule
        self._run = run
        self._tables: Mapping[str, object] = _table_document(run)
        self._selection: SelectionArtifact | None = None
        self._selection_document: Mapping[str, object] | None = None
        self._selection_loaded = False

    @property
    def rule(self) -> RuleSpec:
        """The row whose declarations this object enforces."""
        return self._rule

    @property
    def run(self) -> RunStart:
        """The run-start record the settings are resolved from."""
        return self._run

    @property
    def seed(self) -> int:
        """The run's seed, which every row's fingerprint digests."""
        return self._run.seed

    def table(self, name: str) -> Mapping[str, object] | None:
        """The fields of the declared configuration table `name`, or `None` for an absent optional table.

        The row's own `configuration_table` must be carried by the run; a declared optional table that the run
        was prepared without resolves to `None`, which is itself the value the row's fingerprint digests.
        """
        if name == self._rule.configuration_table:
            value = self._tables.get(name)
            if not isinstance(value, Mapping):
                raise SettingsError(
                    f"rule {self._rule.name!r} reads its table {name!r}, which the run does not carry: the run "
                    f"was prepared with {self._prepared_tables()}"
                )
            return value
        if name in self._rule.optional_configuration_tables:
            value = self._tables.get(name)
            return value if isinstance(value, Mapping) else None
        declared = [
            item for item in (self._rule.configuration_table, *self._rule.optional_configuration_tables) if item
        ]
        if any(read.partition(".")[0] == name for read in self._rule.configuration_reads):
            detail = f"it declares only named keys of {name!r} and not the whole table"
        else:
            detail = f"it declares the tables {', '.join(map(repr, declared)) or 'none'}"
        raise UndeclaredSettingError(
            f"rule {self._rule.name!r} asks for the configuration table {name!r}, which its row does not declare; "
            f"{detail}"
        )

    def key(self, name: str) -> object:
        """The value of the configuration key `name`, written `"{table}.{key}"`.

        A key is declared by `configuration_reads`, or belongs to a table the row declares as a whole
        (`configuration_table` or `optional_configuration_tables`). A table the row names only through a
        foreign key declaration declares those keys alone.
        """
        table_name, dot, key_name = name.partition(".")
        if not dot or not table_name or not key_name or "." in key_name:
            raise SettingsError(
                f"configuration key {name!r} is not written '{{table}}.{{key}}': it names one table and one key"
            )
        foreign = name in self._rule.configuration_reads
        whole_table = (
            table_name == self._rule.configuration_table or table_name in self._rule.optional_configuration_tables
        )
        if not foreign and not whole_table:
            raises = self._rule.configuration_reads
            raise UndeclaredSettingError(
                f"rule {self._rule.name!r} asks for the configuration key {name!r}, which its row does not "
                f"declare; it declares the read(s) {', '.join(map(repr, raises)) or 'none'} and the table(s) "
                f"{', '.join(map(repr, [item for item in (self._rule.configuration_table, *self._rule.optional_configuration_tables) if item])) or 'none'}"
            )
        table = self._tables.get(table_name)
        if not isinstance(table, Mapping):
            raise SettingsError(
                f"rule {self._rule.name!r} asks for {name!r}, and the run carries no {table_name!r} table: the "
                f"run was prepared with {self._prepared_tables()}"
            )
        if key_name not in table:
            raise SettingsError(
                f"rule {self._rule.name!r} asks for {name!r}, and the run's {table_name!r} table holds no "
                f"{key_name!r}: it holds {', '.join(map(repr, sorted(table)))}"
            )
        return table[key_name]

    def selection(self, part: str) -> object:
        """The declared part `part` of the run's selection document, validated by its loader.

        The value is the loader's own typed value for the part: `selection` is the marginal fit identifiers,
        `dependence` the `DependenceSelection` entries, `copula_input` the `CopulaInput` or `None`, `frequency`
        the frequency choices, `lag_supports` the lag-support requests, `pooling` the pooling rulings and
        `statistics` each event class's recorded statistic identifiers.
        """
        if part not in self._rule.selection_parts:
            raise UndeclaredSettingError(
                f"rule {self._rule.name!r} asks for the selection part {part!r}, which its row does not declare; "
                f"it declares the part(s) {', '.join(map(repr, self._rule.selection_parts)) or 'none'}"
            )
        artifact, document = self._selection_artifact()
        if part == "statistics":
            raw = document.get("statistics", {})
            if not isinstance(raw, Mapping):
                raise SettingsError(
                    f"selection document {self._run.selection!r} holds a 'statistics' value that is not a table"
                )
            return MappingProxyType({name: tuple(values) for name, values in raw.items()})
        attribute = _SELECTION_ATTRIBUTES.get(part)
        if attribute is None:
            raise UndeclaredSettingError(
                f"selection part {part!r} is not one the selection document carries; the parts are "
                f"{', '.join(map(repr, sorted((*_SELECTION_ATTRIBUTES, 'statistics'))))}"
            )
        return getattr(artifact, attribute)

    def pair_side(self, pair: str) -> str:
        """The side the run selects for the declared method pair `pair`."""
        self._require_pair(pair)
        return side_for(pair, self._run.side_selection)

    def function(self, pair: str) -> Callable[..., object]:
        """The registered function of the side the run selects for the declared method pair `pair`.

        A pair whose selected side is not registered raises `PairSideError` naming the pair, the selected side
        and the reason; the other side is never used instead.
        """
        self._require_pair(pair)
        side = side_for(pair, self._run.side_selection)
        try:
            return function_for(pair, self._run.side_selection)
        except (UnknownPairError, UnregisteredSideError) as error:
            raise PairSideError(f"pair {pair!r}: the run selects side {side!r}, which cannot run: {error}") from error

    def _require_pair(self, pair: str) -> None:
        if pair not in self._rule.side_pairs:
            raise UndeclaredSettingError(
                f"rule {self._rule.name!r} asks for the method pair {pair!r}, which its row does not declare; it "
                f"declares the pair(s) {', '.join(map(repr, self._rule.side_pairs)) or 'none'}"
            )

    def _selection_artifact(self) -> tuple[SelectionArtifact, Mapping[str, object]]:
        if not self._selection_loaded:
            if self._run.selection is None:
                raise SettingsError(
                    f"rule {self._rule.name!r} declares a part of the selection document, and the run records no "
                    "selection document to read it from"
                )
            path = Path(self._run.selection)
            self._selection = load_selection(path)
            self._selection_document = tomllib.loads(path.read_text(encoding="utf-8"))
            self._selection_loaded = True
        assert self._selection is not None and self._selection_document is not None
        return self._selection, self._selection_document

    def _prepared_tables(self) -> str:
        return ", ".join(map(repr, sorted(self._tables))) or "no table"


def _table_document(run: RunStart) -> Mapping[str, object]:
    """Every compute-system table the run carries, as one document keyed by table name.

    The typed tables are read rather than the run-start record's written document, so a table at its default
    value (the legacy dependence-modelling grid, which the document omits) is still carried here as the value
    the run was prepared with; a table absent from the record is still absent here.
    """
    tables = run.compute_system_tables
    document: dict[str, object] = {}
    for entry in fields(tables):
        value = getattr(tables, entry.name)
        if value is None:
            continue
        if hasattr(value, "to_document"):
            document[entry.name] = value.to_document()
        elif isinstance(value, Mapping):
            document[entry.name] = dict(value)
        else:
            raise SettingsError(
                f"the run-start record's compute-system table {entry.name!r} is {value!r}, which is not a table"
            )
    return document


def declared_settings(context: RuleContext) -> DeclaredSettings:
    """Return the settings `context.rule_name`'s row declares, resolved from the run-start record.

    The run-start record is the one the engine's working directory holds, read from the directory above the row's
    first output path, as the other row bodies read it. A row that declares an undeclared ask is refused when it
    asks, naming the table, key, selection part or pair.
    """
    rule = rule_named(context.rule_name)
    if not context.outputs:
        raise SettingsError(
            f"rule {context.rule_name!r} was handed no output path, so the directory holding the run-start "
            "record cannot be resolved"
        )
    run = read_run_start(context.outputs[0].parent.parent / RUN_START_FILE)
    return DeclaredSettings(rule, run)


__all__ = [
    "DeclaredSettings",
    "PairSideError",
    "SettingsError",
    "UndeclaredSettingError",
    "declared_settings",
]
