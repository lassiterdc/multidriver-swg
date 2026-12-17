"""Review checks of the compute-system table, its refusals, the route side override and the document round trip."""

from __future__ import annotations

import dataclasses
import json
import math
from pathlib import Path

import pytest

from multidriver_swg import pairs
from multidriver_swg.run_configuration import main_configuration as mc
from multidriver_swg.run_configuration.main_configuration import (
    MAIN_CONFIGURATION_RULE,
    ComputeSystemTables,
    MainConfiguration,
    MainConfigurationError,
    MarginalDistributionFittingConfiguration,
)

FMS = "marginal-distribution-fitting.fit-metric-set"
GPC = "marginal-distribution-fitting.gof-pvalue-calibration"
PAGE = Path(__file__).resolve().parents[1] / "docs" / "main-configuration.md"

BASE = (
    'rule = "{rule}"\nestate_root = "/estate"\nbindings = "b.toml"\nproject = "a.b"\n'
    'mode = "local"\nseed = 1\n{extra_top}\n[local]\ncores = 2\n{tables}\n'
)


def _file(tmp_path: Path, tables: str = "", extra_top: str = "") -> Path:
    path = tmp_path / "c.toml"
    path.write_text(BASE.format(rule=MAIN_CONFIGURATION_RULE, tables=tables, extra_top=extra_top), encoding="utf-8")
    return path


_EOM = mc.EventOccurrenceModellingConfiguration(
    year_start="01-01", missing_day_limit=10, synthetic_years=1000, reserve=0.5, draw_limit=1000000
)
_EOM_TEXT = (
    '\n[event_occurrence_modelling]\nyear_start = "01-01"\nmissing_day_limit = 10\nsynthetic_years = 1000\n'
    "reserve = 0.5\ndraw_limit = 1000000\n"
)


def _tables() -> ComputeSystemTables:
    return ComputeSystemTables(marginal_distribution_fitting=_direct(), event_occurrence_modelling=_EOM)


def _mdf(body: str) -> str:
    return _EOM_TEXT + "\n[marginal_distribution_fitting]\n" + body + "\n"


REQUIRED = (
    'fit_metric_set = "legacy-scales"\ngof_pvalue_calibration = "legacy-screen"\npvalue_thresholds = [0.05, 0.1]\n'
)


def _refusal(tmp_path: Path, tables: str, extra_top: str = "") -> str:
    path = _file(tmp_path, tables, extra_top)
    with pytest.raises(MainConfigurationError) as caught:
        MainConfiguration.load(path)
    assert str(path) in str(caught.value)
    return str(caught.value)


def _direct(**kw: object) -> MarginalDistributionFittingConfiguration:
    args: dict[str, object] = {
        "fit_metric_set": "legacy-scales",
        "gof_pvalue_calibration": "legacy-screen",
        "pvalue_thresholds": (0.05, 0.1),
    }
    args.update(kw)
    return MarginalDistributionFittingConfiguration(**args)  # type: ignore[arg-type]


def _config(table: MarginalDistributionFittingConfiguration, **kw: object) -> MainConfiguration:
    return MainConfiguration(
        rule=MAIN_CONFIGURATION_RULE,
        estate_root="/estate",
        bindings="b.toml",
        project="a.b",
        mode="local",
        seed=1,
        marginal_distribution_fitting=table,
        event_occurrence_modelling=_EOM,
        local=mc.LocalConfiguration(cores=2),
        **kw,  # type: ignore[arg-type]
    )


def test_required_three_load_with_defaults_written_into_the_value(tmp_path: Path) -> None:
    loaded = MainConfiguration.load(_file(tmp_path, _mdf(REQUIRED)))
    table = loaded.marginal_distribution_fitting
    assert table.bootstrap_replicates == 1999
    assert table.calibration_finalists is None
    assert table.pvalue_thresholds == (0.05, 0.1)
    # the defaults are in the document form too
    document = loaded.compute_system_tables().to_document()["marginal_distribution_fitting"]
    assert document["bootstrap_replicates"] == 1999  # type: ignore[index]
    assert document["calibration_finalists"] is None  # type: ignore[index]


def test_missing_table_and_empty_table_name_table_and_file(tmp_path: Path) -> None:
    message = _refusal(tmp_path, "")
    assert "marginal_distribution_fitting" in message
    empty = _refusal(tmp_path, _mdf(""))
    assert "marginal_distribution_fitting" in empty


@pytest.mark.parametrize("missing", ["fit_metric_set", "gof_pvalue_calibration", "pvalue_thresholds"])
def test_each_required_field_absence_is_refused_by_name(tmp_path: Path, missing: str) -> None:
    body = "".join(line + "\n" for line in REQUIRED.splitlines() if not line.startswith(missing))
    assert missing in _refusal(tmp_path, _mdf(body))


def test_key_outside_the_five_is_refused_naming_it(tmp_path: Path) -> None:
    assert "bootstrap_replicate" in _refusal(tmp_path, _mdf(REQUIRED + "bootstrap_replicate = 3\n"))


@pytest.mark.parametrize(
    ("line", "field"),
    [
        ('fit_metric_set = "legacy"', "fit_metric_set"),
        ("fit_metric_set = 1", "fit_metric_set"),
        ('gof_pvalue_calibration = "parametric"', "gof_pvalue_calibration"),
        ("pvalue_thresholds = [0.05, 0.05]", "pvalue_thresholds"),
        ("pvalue_thresholds = [0.1, 0.05]", "pvalue_thresholds"),
        ("pvalue_thresholds = [0.0, 0.5]", "pvalue_thresholds"),
        ("pvalue_thresholds = [0.5, 1.0]", "pvalue_thresholds"),
        ("pvalue_thresholds = [0.05]", "pvalue_thresholds"),
        ("pvalue_thresholds = [0.05, 0.1, 0.2]", "pvalue_thresholds"),
        ("pvalue_thresholds = [true, 0.5]", "pvalue_thresholds"),
        ("pvalue_thresholds = [0.1, true]", "pvalue_thresholds"),
        ('pvalue_thresholds = "0.05,0.1"', "pvalue_thresholds"),
        ("pvalue_thresholds = [nan, 0.5]", "pvalue_thresholds"),
        ("pvalue_thresholds = [0.1, inf]", "pvalue_thresholds"),
        ("bootstrap_replicates = 0", "bootstrap_replicates"),
        ("bootstrap_replicates = true", "bootstrap_replicates"),
        ("bootstrap_replicates = 1999.0", "bootstrap_replicates"),
        ('bootstrap_replicates = "1999"', "bootstrap_replicates"),
        ("calibration_finalists = true", "calibration_finalists"),
        ("calibration_finalists = 0", "calibration_finalists"),
        ("calibration_finalists = 2.5", "calibration_finalists"),
    ],
)
def test_value_rules_refuse_naming_the_qualified_field(tmp_path: Path, line: str, field: str) -> None:
    key = line.split("=")[0].strip()
    body = "".join(item + "\n" for item in REQUIRED.splitlines() if not item.startswith(key)) + line + "\n"
    message = _refusal(tmp_path, _mdf(body))
    assert f"marginal_distribution_fitting.{field}" in message


def test_closed_set_refusals_name_both_values() -> None:
    with pytest.raises(MainConfigurationError) as caught:
        _direct(fit_metric_set="legacy")
    assert "legacy-scales" in str(caught.value) and "real-space-likelihood" in str(caught.value)
    with pytest.raises(MainConfigurationError) as caught:
        _direct(gof_pvalue_calibration="x")
    assert "legacy-screen" in str(caught.value) and "parametric-bootstrap" in str(caught.value)


def test_main_configuration_without_the_table_is_a_type_error() -> None:
    with pytest.raises(TypeError):
        MainConfiguration(  # type: ignore[call-arg]
            rule=MAIN_CONFIGURATION_RULE,
            estate_root="/estate",
            bindings="b.toml",
            project="a.b",
            mode="local",
            seed=1,
            local=mc.LocalConfiguration(cores=2),
        )
    fields = {f.name: f for f in dataclasses.fields(MainConfiguration)}
    order = list(fields)
    assert order.index("marginal_distribution_fitting") == order.index("seed") + 1
    f = fields["marginal_distribution_fitting"]
    assert f.default is dataclasses.MISSING and f.default_factory is dataclasses.MISSING
    g = fields["event_occurrence_modelling"]
    assert order.index("event_occurrence_modelling") == order.index("marginal_distribution_fitting") + 1
    assert g.default is dataclasses.MISSING and g.default_factory is dataclasses.MISSING


def test_direct_construction_normalises_list_thresholds_and_refuses_nan() -> None:
    assert _direct(pvalue_thresholds=[0.05, 0.1]) == _direct(pvalue_thresholds=(0.05, 0.1))
    with pytest.raises(MainConfigurationError):
        _direct(pvalue_thresholds=(math.nan, 0.5))
    with pytest.raises(MainConfigurationError):
        _direct(bootstrap_replicates=True)  # type: ignore[arg-type]
    with pytest.raises(MainConfigurationError):
        _direct(calibration_finalists=False)  # type: ignore[arg-type]


@pytest.fixture
def registry(monkeypatch: pytest.MonkeyPatch):
    """Replace the registry the derivation reads, so no pair is registered process-wide."""

    def install(*identifiers: str) -> None:
        held = {identifier: {"pre_refactor": print, "current": print} for identifier in identifiers}
        monkeypatch.setattr(pairs, "registered_pairs", lambda: dict(held))

    return install


@pytest.mark.parametrize(
    ("fit", "gof", "fit_side", "gof_side"),
    [
        ("legacy-scales", "parametric-bootstrap", "pre_refactor", "current"),
        ("real-space-likelihood", "legacy-screen", "current", "pre_refactor"),
    ],
)
def test_derivation_for_registered_pairs_overrides_the_run_wide_value(
    registry, fit: str, gof: str, fit_side: str, gof_side: str
) -> None:
    registry(FMS, GPC)
    for run_wide in (True, False):
        selection = _config(
            _direct(fit_metric_set=fit, gof_pvalue_calibration=gof), pre_refactor_method=run_wide
        ).side_selection()
        assert selection.per_pair[FMS] == fit_side
        assert selection.per_pair[GPC] == gof_side
        assert selection.default_side == ("pre_refactor" if run_wide else "current")


def test_derivation_adds_only_a_registered_pair_and_keeps_operator_overrides(registry) -> None:
    registry("other.pair", FMS)
    selection = _config(_direct(), pre_refactor_pairs={"other.pair": "pre_refactor"}).side_selection()
    assert dict(selection.per_pair) == {FMS: "pre_refactor", "other.pair": "pre_refactor"}
    registry("other.pair")
    selection = _config(_direct(), pre_refactor_pairs={"other.pair": "pre_refactor"}).side_selection()
    assert dict(selection.per_pair) == {"other.pair": "pre_refactor"}


def test_real_registry_holds_both_route_pairs_so_the_derived_selection_names_them_and_side_record_builds() -> None:
    from multidriver_swg.pairs import registered_pairs
    from multidriver_swg.side_record import side_record

    selection = _config(_direct()).side_selection()
    assert {FMS, GPC} <= set(registered_pairs())
    assert {FMS, GPC} <= set(selection.per_pair)
    side_record(selection)


@pytest.mark.parametrize(("pair", "field"), [(FMS, "fit_metric_set"), (GPC, "gof_pvalue_calibration")])
def test_pre_refactor_pairs_naming_a_route_pair_is_refused_on_both_routes(
    tmp_path: Path, pair: str, field: str
) -> None:
    with pytest.raises(MainConfigurationError) as caught:
        _config(_direct(), pre_refactor_pairs={pair: "current"})
    assert f"pre_refactor_pairs.{pair}" in str(caught.value)
    assert f"marginal_distribution_fitting.{field}" in str(caught.value)
    # through a file, with the pair unregistered, the route refusal and not the unregistered-pair one
    message = _refusal(tmp_path, _mdf(REQUIRED) + f'\n[pre_refactor_pairs]\n"{pair}" = "current"\n')
    assert f"marginal_distribution_fitting.{field}" in message


def test_route_maps_state_the_ruled_identifiers_and_sides() -> None:
    assert dict(mc.ROUTE_PAIRS) == {"fit_metric_set": FMS, "gof_pvalue_calibration": GPC}
    assert dict(mc.ROUTE_SIDES) == {
        "legacy-scales": "pre_refactor",
        "legacy-screen": "pre_refactor",
        "real-space-likelihood": "current",
        "parametric-bootstrap": "current",
    }
    assert mc.FIT_METRIC_SETS == ("legacy-scales", "real-space-likelihood")
    assert mc.GOF_PVALUE_CALIBRATIONS == ("legacy-screen", "parametric-bootstrap")


def test_round_trip_through_json_and_equality() -> None:
    tables = _config(_direct(bootstrap_replicates=7, calibration_finalists=3)).compute_system_tables()
    assert ComputeSystemTables.from_document(tables.to_document(), "r") == tables
    assert ComputeSystemTables.from_document(json.loads(json.dumps(tables.to_document())), "r") == tables
    assert tables != _config(_direct()).compute_system_tables()


@pytest.mark.parametrize(
    "document",
    [
        {},
        {"marginal_distribution_fitting": None},
        {"marginal_distribution_fitting": "x"},
        {"marginal_distribution_fitting": _direct().__dict__ | {"pvalue_thresholds": [0.05, 0.1]}, "extra": 1},
        {"marginal_distribution_fitting": {"fit_metric_set": "legacy-scales"}},
        {
            "marginal_distribution_fitting": {
                **_tables().to_document()["marginal_distribution_fitting"],
                "zzz": 1,
            }
        },  # type: ignore[dict-item]
    ],
)
def test_from_document_refuses_naming_where(document: dict[str, object]) -> None:
    with pytest.raises(MainConfigurationError) as caught:
        ComputeSystemTables.from_document(document, "WHERE-TEXT")
    assert "WHERE-TEXT" in str(caught.value)


def test_from_document_names_the_unknown_key_and_missing_table() -> None:
    with pytest.raises(MainConfigurationError, match="extra"):
        ComputeSystemTables.from_document({"extra": 1, **_tables().to_document()}, "w")
    with pytest.raises(MainConfigurationError, match="marginal_distribution_fitting"):
        ComputeSystemTables.from_document({}, "w")


def test_package_exports_and_page() -> None:
    import multidriver_swg.run_configuration as package

    assert "ComputeSystemTables" in package.__all__ and "MarginalDistributionFittingConfiguration" in package.__all__
    page = PAGE.read_text(encoding="utf-8")
    for word in (
        "marginal_distribution_fitting",
        "fit_metric_set",
        "gof_pvalue_calibration",
        "pvalue_thresholds",
        "bootstrap_replicates",
        "calibration_finalists",
        "1999",
        "legacy-scales",
        "parametric-bootstrap",
    ):
        assert word in page, word
    assert mc.MAIN_CONFIGURATION_RULE == "main-configuration:1"
