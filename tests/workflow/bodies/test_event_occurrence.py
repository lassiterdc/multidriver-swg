"""The `event_occurrence_counts` and `event_occurrence_candidates` row bodies: their records, slots, pools and pages.

The expectations are written from the approved criterion: the observed counts match the event set, the slots match
the simulated counts, each pool holds the type's slots and the reserve, two runs with one seed write equal files, and
changing one type's reserve leaves the others' pools unchanged.
"""

from __future__ import annotations

import json
import math
import tempfile
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import pytest
import pyvinecopulib as pv
from scipy.stats import rankdata

import multidriver_swg.dependence_modelling.artifact as artifact_module
from multidriver_swg import pairs
from multidriver_swg.combined_event_identification.configuration import RAIN, SURGE
from multidriver_swg.combined_event_identification.criterion import Pair, write_criterion
from multidriver_swg.combined_event_identification.event_set import (
    EventSetDocument,
    EventSetEvent,
    read_event_set,
    write_event_set,
)
from multidriver_swg.combined_event_identification.predicates import simulated_type
from multidriver_swg.combined_event_identification.statistics import StatisticKey
from multidriver_swg.dependence_modelling.artifact import JointModelArtifact
from multidriver_swg.dependence_modelling.fit import read_joint_models
from multidriver_swg.dispatch import SideSelection
from multidriver_swg.event_frequency_assessment.multivariate import marginal_maps
from multidriver_swg.event_occurrence_modelling import (
    CandidatePool,
    read_candidate_pools,
    read_occurrence_record,
    read_rejected_draws,
    read_slot_table,
    slot_table,
    supply_candidates,
    write_slot_table,
)
from multidriver_swg.event_occurrence_modelling.candidate_supply import event_statistics_comparison
from multidriver_swg.run_configuration.main_configuration import (
    ComputeSystemTables,
    EventOccurrenceModellingConfiguration,
    MarginalDistributionFittingConfiguration,
    populate_pair_registry,
)
from multidriver_swg.run_configuration.provenance import ImplementationIdentity
from multidriver_swg.run_configuration.seed_propagation import seed_keyring
from multidriver_swg.workflow.bodies.event_occurrence import (
    OccurrenceRowError,
    _comparison_chart,
    _comparison_figure,
    _label_predicate,
    _typing_labeller,
)
from multidriver_swg.workflow.graph import rule_named
from multidriver_swg.workflow.rule_bodies import RuleContext, body_for
from multidriver_swg.workflow.run_start import RUN_START_FILE, RunStart

COUNTS_RULE = "event_occurrence_counts"
CANDIDATES_RULE = "event_occurrence_candidates"
SIMULATED_COUNTS_PAIR = "event-occurrence-modelling.simulated-counts"
EVENT_NUMBERING_PAIR = "event-occurrence-modelling.event-numbering"
EVENT_RATE_PAIR = "event-occurrence-modelling.event-rate"
CANDIDATE_KEEP_PAIR = "event-occurrence-modelling.candidate-keep"
SIMULATED_TYPE_PAIR = "combined-event-identification.simulated-type"

MODEL_STATISTICS = {
    "rain": ("window_depth_24h", "peak"),
    "surge": ("peak", "trailing_mean_24h"),
    "combined": ("rain_window_depth_24h", "surge_peak"),
}
SLOTS = pd.DataFrame(
    {
        "event_type": ["rain", "rain", "rain", "surge", "surge", "combined", "combined", "combined"],
        "year": [0, 0, 1, 0, 1, 0, 1, 2],
        "event_number": [1, 2, 1, 1, 1, 1, 1, 1],
    }
)
RESERVE = 0.5


@pytest.fixture(autouse=True, scope="module")
def _registered_pairs() -> None:
    """Fill the pair registry as a run's preparation does."""
    populate_pair_registry()


def _record(
    root: Path,
    *,
    reserve: float = RESERVE,
    synthetic_years: int = 4,
    draw_limit: int = 5000,
    seed: int = 7,
    side_selection: SideSelection | None = None,
) -> None:
    root.mkdir(parents=True, exist_ok=True)
    RunStart(
        main_configuration=str(root / "run.toml"),
        targets=(f"{COUNTS_RULE}/observed_occurrence.json",),
        selection=None,
        judgement="present",
        compute_system_tables=ComputeSystemTables(
            marginal_distribution_fitting=MarginalDistributionFittingConfiguration(
                fit_metric_set="legacy-scales",
                gof_pvalue_calibration="legacy-screen",
                pvalue_thresholds=(0.05, 0.1),
            ),
            event_occurrence_modelling=EventOccurrenceModellingConfiguration(
                year_start="01-01",
                missing_day_limit=400,
                synthetic_years=synthetic_years,
                count_route=None,
                reserve=reserve,
                draw_limit=draw_limit,
            ),
        ),
        seed=seed,
        side_selection=side_selection or SideSelection(),
        stub_graph=True,
    ).write(root / RUN_START_FILE)


def _context(root: Path, rule: str, inputs: tuple[Path, ...]) -> RuleContext:
    row = rule_named(rule)
    return RuleContext(
        rule_name=rule,
        system=row.system,
        inputs=inputs,
        outputs=tuple(root / rule / name for name in row.outputs),
        identity=ImplementationIdentity(row.system, "test", "0", ()),
    )


# ---------------------------------------------------------------------------------------------------------------
# The counts row
# ---------------------------------------------------------------------------------------------------------------


def _event_set_inputs(
    root: Path,
    *,
    covered_days: pd.DatetimeIndex | None = None,
    rainfall_days: pd.DatetimeIndex | None = None,
    water_level_days: pd.DatetimeIndex | None = None,
) -> tuple[Path, Path]:
    days = pd.date_range("2001-01-01", "2002-12-31").difference(pd.date_range("2001-12-25", "2002-01-03"))
    covered = days if covered_days is None else covered_days
    rainfall = covered if rainfall_days is None else rainfall_days
    water_level = covered if water_level_days is None else water_level_days
    record = root / "observed_record.json"
    record.write_text(
        json.dumps(
            {
                "covered_day_calendar": [day.date().isoformat() for day in covered],
                "rainfall_day_calendar": [day.date().isoformat() for day in rainfall],
                "water_level_day_calendar": [day.date().isoformat() for day in water_level],
            }
        ),
        encoding="utf-8",
    )
    events = (
        EventSetEvent("rain-1", "rain", {"peak": 0.5}, start="2001-03-04T00:00:00"),
        EventSetEvent("rain-2", "rain", {"peak": 0.8}, start="2001-08-09T00:00:00"),
        EventSetEvent("surge-1", "surge", {"peak": 1.1}, start="2001-08-09T06:00:00"),
        EventSetEvent("combined-1", "combined", {"rain_peak": 0.9}, start="2002-05-06T12:00:00"),
    )
    event_set = root / "event_set.json"
    write_event_set(event_set, EventSetDocument(events=events))
    return record, event_set


def test_observed_counts_match_the_event_set_and_slots_match_the_simulated_counts(tmp_path: Path) -> None:
    """Observed counts are the event set's events by type and record year; the slot table is the simulated counts' slots.

    Class: the two records and the slot table of the row. Killed by: counting an event in another year, using the
    observed counts for slots, or dropping a type.
    """
    _record(tmp_path)
    inputs = _event_set_inputs(tmp_path)
    context = _context(tmp_path, COUNTS_RULE, inputs)

    origin = body_for(COUNTS_RULE).run(context)

    rule_dir = tmp_path / COUNTS_RULE
    observed = read_occurrence_record(rule_dir / "observed_occurrence.json")
    assert observed.kind == "observed"
    assert observed.year_count == 2
    assert observed.counts["rain"].tolist() == [2, 0]
    assert observed.counts["surge"].tolist() == [1, 0]
    assert observed.counts["combined"].tolist() == [0, 1]
    assert observed.counts["any"].tolist() == [3, 1]
    simulated = read_occurrence_record(rule_dir / "simulated_occurrence.json")
    assert simulated.kind == "simulated"
    assert simulated.year_count == 4
    slots = read_slot_table(rule_dir / "event_slots.json")
    assert slots.equals(slot_table(simulated))
    for event_type in ("rain", "surge", "combined"):
        assert (slots["event_type"] == event_type).sum() == int(simulated.counts[event_type].sum())
    page = (rule_dir / "occurrence_figures.html").read_text(encoding="utf-8")
    assert "<svg" in page and "Observed event rates" in page
    assert origin is not None


def test_observed_uncovered_rainfall_and_water_level_days_come_from_their_own_calendars(tmp_path: Path) -> None:
    """The observed record reads all three calendars, so rainfall and water-level uncovered counts differ from the joint.

    Class: the three covered-day calendars of observed_record.json. Killed by: filling all three calendar columns
    from the joint calendar, which makes both component uncovered counts equal the joint count.
    """
    _record(tmp_path)
    span = pd.date_range("2001-01-01", "2001-12-31")
    rainfall_gap = pd.date_range("2001-02-01", "2001-02-05")
    water_level_gap = pd.date_range("2001-03-01", "2001-03-03")
    rainfall = span.difference(rainfall_gap)
    water_level = span.difference(water_level_gap)
    covered = rainfall.intersection(water_level)
    record, event_set = _event_set_inputs(
        tmp_path,
        covered_days=covered,
        rainfall_days=rainfall,
        water_level_days=water_level,
    )

    body_for(COUNTS_RULE).run(_context(tmp_path, COUNTS_RULE, (record, event_set)))

    observed = read_occurrence_record(tmp_path / COUNTS_RULE / "observed_occurrence.json")
    assert observed.year_count == 1
    row = observed.counts.iloc[0]
    assert (
        row["uncovered_days"],
        row["uncovered_rainfall_days"],
        row["uncovered_water_level_days"],
    ) == (8, 5, 3)


def test_the_pre_refactor_count_side_draws_the_legacy_year_count_and_returns_no_origin(tmp_path: Path) -> None:
    """The legacy count side draws ceil(1.5 x synthetic_years) years under the legacy literal seed.

    Class: the `simulated-counts` side selection. Killed by: calling the current side regardless, or refusing the
    legacy record at the configured-year check.
    """
    selection = SideSelection(per_pair={SIMULATED_COUNTS_PAIR: pairs.PRE_REFACTOR})
    _record(tmp_path, synthetic_years=4, side_selection=selection)
    inputs = _event_set_inputs(tmp_path)

    origin = body_for(COUNTS_RULE).run(_context(tmp_path, COUNTS_RULE, inputs))

    simulated = read_occurrence_record(tmp_path / COUNTS_RULE / "simulated_occurrence.json")
    assert simulated.year_count == math.ceil(1.5 * 4)
    assert origin is None
    slots = read_slot_table(tmp_path / COUNTS_RULE / "event_slots.json")
    assert len(slots) == int(simulated.counts[["rain", "surge", "combined"]].to_numpy().sum())


def test_the_pre_refactor_numbering_and_rate_sides_supply_the_slot_order_and_rate_of_the_page(
    tmp_path: Path,
) -> None:
    """The legacy numbering orders the slot rows by event id and the legacy rate divides by the covered days over 365.

    Class: the `event-numbering` and `event-rate` side selections. Killed by: calling the current side regardless.
    """
    from multidriver_swg.event_occurrence_modelling import legacy_event_ids

    selection = SideSelection(per_pair={EVENT_NUMBERING_PAIR: pairs.PRE_REFACTOR, EVENT_RATE_PAIR: pairs.PRE_REFACTOR})
    _record(tmp_path, synthetic_years=4, side_selection=selection)

    body_for(COUNTS_RULE).run(_context(tmp_path, COUNTS_RULE, _event_set_inputs(tmp_path)))

    simulated = read_occurrence_record(tmp_path / COUNTS_RULE / "simulated_occurrence.json")
    slots = read_slot_table(tmp_path / COUNTS_RULE / "event_slots.json")
    expected = legacy_event_ids(simulated).loc[:, ["event_type", "year", "event_number"]].reset_index(drop=True)
    assert slots.equals(expected)
    observed = read_occurrence_record(tmp_path / COUNTS_RULE / "observed_occurrence.json")
    assert observed.covered_days == 720
    legacy_rate = float(observed.counts["rain"].sum()) / (observed.covered_days / 365)
    page = (tmp_path / COUNTS_RULE / "occurrence_figures.html").read_text(encoding="utf-8")
    assert f"{legacy_rate:.6g}" in page


def test_two_counts_runs_with_one_seed_write_equal_files(tmp_path: Path) -> None:
    """Two runs with one seed write byte-identical records, slot table and figure page.

    Class: the run seed's determinism. Killed by: drawing from global state, or embedding a path or a date.
    """
    roots = [tmp_path / "one", tmp_path / "two"]
    for root in roots:
        _record(root, seed=13)
        body_for(COUNTS_RULE).run(_context(root, COUNTS_RULE, _event_set_inputs(root)))

    for name in (
        "observed_occurrence.json",
        "simulated_occurrence.json",
        "event_slots.json",
        "occurrence_figures.html",
    ):
        first = (roots[0] / COUNTS_RULE / name).read_bytes()
        second = (roots[1] / COUNTS_RULE / name).read_bytes()
        assert first and first == second, name


def test_a_zero_byte_input_leaves_the_declared_outputs_empty(tmp_path: Path) -> None:
    """A zero-byte upstream input is an upstream stub: every declared output is written empty and no origin returned."""
    _record(tmp_path)
    record, event_set = _event_set_inputs(tmp_path)
    record.write_bytes(b"")
    context = _context(tmp_path, COUNTS_RULE, (record, event_set))

    assert body_for(COUNTS_RULE).run(context) is None

    for name in (
        "observed_occurrence.json",
        "simulated_occurrence.json",
        "event_slots.json",
        "occurrence_figures.html",
    ):
        assert (tmp_path / COUNTS_RULE / name).read_bytes() == b"", name


def test_a_pair_side_with_no_registered_function_is_refused_naming_the_pair(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A selected old side that is not registered stops the body naming the pair and the reason.

    Class: DR-5's refusal of a pair that cannot run its old side. Killed by: falling back to the current side.
    """
    selection = SideSelection(per_pair={SIMULATED_COUNTS_PAIR: pairs.PRE_REFACTOR})
    _record(tmp_path, side_selection=selection)
    inputs = _event_set_inputs(tmp_path)
    registry = pairs.registered_pairs()
    del registry[SIMULATED_COUNTS_PAIR][pairs.PRE_REFACTOR]
    monkeypatch.setattr(pairs, "registered_pairs", lambda: registry)

    with pytest.raises(ValueError, match=SIMULATED_COUNTS_PAIR):
        body_for(COUNTS_RULE).run(_context(tmp_path, COUNTS_RULE, inputs))


# ---------------------------------------------------------------------------------------------------------------
# The candidates row
# ---------------------------------------------------------------------------------------------------------------


def _joint_model_document(event_class: str, statistics: tuple[str, ...], seed: int) -> dict[str, Any]:
    """The written artifact document of a fitted vine on `statistics`."""
    raw = np.random.default_rng(seed).uniform(size=(150, len(statistics)))
    for column in range(1, len(statistics)):
        raw[:, column] = (raw[:, 0] + raw[:, column]) / 2.0
    table = np.column_stack([rankdata(column) / (len(column) + 1) for column in raw.T])
    vine = pv.Vinecop.from_data(table, controls=pv.FitControlsVinecop(num_threads=1))
    artifact = JointModelArtifact(
        event_class=event_class,
        statistics=statistics,
        fit_setting={},
        fit_controls={},
        fit_threads=1,
        model=json.loads(vine.to_json()),
    )
    with tempfile.TemporaryDirectory() as folder:
        path = Path(folder) / "artifact.json"
        artifact_module.write(path, artifact)
        return json.loads(path.read_text(encoding="utf-8"))


def _accepted_entry(event_class: str, statistic: str) -> dict[str, Any]:
    """The accepted-marginals entry of one statistic: a standard normal with the identity chain."""
    return {
        "fit_identifier": f"{event_class}.{statistic}.norm.identity",
        "family": "norm",
        "parameters": [0.0, 1.0],
        "chain": ["identity"],
        "chain_constants": {},
        "bound": None,
        "m_out": 0.0,
    }


def _criterion_pair(name: str, duration: str | None) -> Pair:
    return Pair(statistic=StatisticKey(name, duration), threshold=0.0, source="configured")


def _candidates_inputs(root: Path) -> tuple[Path, ...]:
    slot_path = root / "event_slots.json"
    write_slot_table(SLOTS, slot_path)
    joint_path = root / "joint_model.json"
    documents = {
        event_class: _joint_model_document(event_class, statistics, seed=index)
        for index, (event_class, statistics) in enumerate(sorted(MODEL_STATISTICS.items()))
    }
    joint_path.write_bytes(artifact_module.serialise(documents).encode("utf-8"))
    accepted_path = root / "accepted_marginals.json"
    accepted_path.write_text(
        json.dumps(
            {
                "classes": {
                    event_class: {
                        "accepted": {statistic: _accepted_entry(event_class, statistic) for statistic in statistics}
                    }
                    for event_class, statistics in MODEL_STATISTICS.items()
                }
            }
        ),
        encoding="utf-8",
    )
    rain_criterion = _criterion_pair("window_depth", "24h")
    surge_criterion = _criterion_pair("peak", None)
    events = (
        EventSetEvent("rain-1", "rain", {"window_depth_24h": 1.0, "peak": 0.5}, start="2001-01-02T00:00:00"),
        EventSetEvent("rain-2", "rain", {"window_depth_24h": 1.5, "peak": 0.7}, start="2001-02-03T00:00:00"),
        EventSetEvent("rain-3", "rain", {"window_depth_24h": 2.0, "peak": 0.9}, start="2001-03-04T00:00:00"),
        EventSetEvent("surge-1", "surge", {"peak": 1.0, "trailing_mean_24h": 0.2}, start="2001-01-05T00:00:00"),
        EventSetEvent("surge-2", "surge", {"peak": 1.3, "trailing_mean_24h": 0.3}, start="2001-02-06T00:00:00"),
        EventSetEvent("surge-3", "surge", {"peak": 1.7, "trailing_mean_24h": 0.4}, start="2001-03-07T00:00:00"),
        EventSetEvent(
            "combined-1", "combined", {"rain_window_depth_24h": 1.2, "surge_peak": 0.8}, start="2001-01-08T00:00:00"
        ),
        EventSetEvent(
            "combined-2", "combined", {"rain_window_depth_24h": 1.8, "surge_peak": 1.1}, start="2001-02-09T00:00:00"
        ),
        EventSetEvent(
            "combined-3", "combined", {"rain_window_depth_24h": 2.4, "surge_peak": 1.4}, start="2001-03-10T00:00:00"
        ),
    )
    event_set_path = root / "event_set.json"
    write_event_set(
        event_set_path,
        EventSetDocument(
            events=events,
            criterion={RAIN: write_criterion(rain_criterion), SURGE: write_criterion(surge_criterion)},
            predicates={
                "observed": {"surge_peak_ft": 2.5, "rain_depth_mm": 40.0},
                "simulated": {
                    RAIN: write_criterion(rain_criterion),
                    SURGE: write_criterion(surge_criterion),
                },
            },
        ),
    )
    return slot_path, joint_path, accepted_path, event_set_path


def test_candidate_pools_hold_each_types_slots_and_reserve(tmp_path: Path) -> None:
    """Each type's pool holds ceil(slots * (1 + reserve)) kept vectors, typed as that type, and the counts add up.

    Class: the candidate pool, the rejected counts and the slot counts. Killed by: a pool short of its reserve, a
    kept vector of another type, or dropped rejected counts.
    """
    _record(tmp_path)
    context = _context(tmp_path, CANDIDATES_RULE, _candidates_inputs(tmp_path))

    origin = body_for(CANDIDATES_RULE).run(context)

    rule_dir = tmp_path / CANDIDATES_RULE
    pools = read_candidate_pools(rule_dir / "candidate_pools.json")
    assert set(pools) == set(MODEL_STATISTICS)
    for event_type, pool in pools.items():
        slot_count = int((SLOTS["event_type"] == event_type).sum())
        assert len(pool.vectors) == math.ceil(slot_count * (1 + RESERVE))
        assert pool.vectors.columns.tolist() == list(MODEL_STATISTICS[event_type])
        assert not pool.vectors.isna().any().any()
        assert pool.drawn == len(pool.vectors) + pool.invalid + pool.other_type
    combined = pools["combined"].vectors
    assert (combined["rain_window_depth_24h"] >= 0.0).all()
    assert (combined["surge_peak"] >= 0.0).all()
    rejected = read_rejected_draws(rule_dir / "rejected_draws.json")
    assert set(rejected) == set(MODEL_STATISTICS)
    for event_type, record in rejected.items():
        pool = pools[event_type]
        assert (record.event_type, record.drawn, record.invalid, record.other_type) == (
            event_type,
            pool.drawn,
            pool.invalid,
            pool.other_type,
        )
        assert list(record.vectors.columns) == list(MODEL_STATISTICS[event_type])
    page = (rule_dir / "candidate_figures.html").read_text(encoding="utf-8")
    assert "<svg" in page
    assert origin is not None


def test_rejected_draws_carry_the_rejected_vectors_with_their_counts(tmp_path: Path) -> None:
    """rejected_draws.json holds the rejected vectors, the invalid and other-type rows their counts name.

    Class: the rejected vectors of each type's candidate pool. Killed by: writing an empty vectors table with only
    the rejected counts.
    """
    _record(tmp_path)
    body_for(CANDIDATES_RULE).run(_context(tmp_path, CANDIDATES_RULE, _candidates_inputs(tmp_path)))

    rule_dir = tmp_path / CANDIDATES_RULE
    pools = read_candidate_pools(rule_dir / "candidate_pools.json")
    rejected = read_rejected_draws(rule_dir / "rejected_draws.json")
    for event_type, pool in pools.items():
        record = rejected[event_type]
        invalid_rows = record.vectors.isna().any(axis=1)
        assert list(record.vectors.columns) == list(MODEL_STATISTICS[event_type])
        assert len(record.vectors) == pool.invalid + pool.other_type
        assert int(invalid_rows.sum()) == pool.invalid
        assert int((~invalid_rows).sum()) == pool.other_type
    assert sum(len(record.vectors) for record in rejected.values()) > 0


def test_two_candidates_runs_with_one_seed_write_equal_files(tmp_path: Path) -> None:
    """Two candidate runs with one seed write byte-identical pools, rejected counts and figure page.

    Class: the per-type stream and the figures' determinism. Killed by: a draw from global state, or a page date.
    """
    roots = [tmp_path / "one", tmp_path / "two"]
    for root in roots:
        _record(root, seed=11)
        body_for(CANDIDATES_RULE).run(_context(root, CANDIDATES_RULE, _candidates_inputs(root)))

    for name in ("candidate_pools.json", "rejected_draws.json", "candidate_figures.html"):
        first = (roots[0] / CANDIDATES_RULE / name).read_bytes()
        second = (roots[1] / CANDIDATES_RULE / name).read_bytes()
        assert first and first == second, name


def test_changing_one_types_reserve_leaves_the_others_pools_unchanged(tmp_path: Path) -> None:
    """A per-type reserve moves only that type's pool: each type draws from its own keyed stream.

    Class: reserve independence. Killed by: one shared stream or one total draw count for all the types.
    """
    _record(tmp_path)
    _candidates_inputs(tmp_path)
    slots = read_slot_table(tmp_path / "event_slots.json")
    models = {name: read_joint_models(tmp_path / "joint_model.json")[name] for name in ("rain", "surge")}
    accepted = json.loads((tmp_path / "accepted_marginals.json").read_text(encoding="utf-8"))
    read_event_set(tmp_path / "event_set.json")
    criteria = (
        Pair(statistic=StatisticKey("window_depth", "24h"), threshold=0.0, source="configured"),
        Pair(statistic=StatisticKey("peak"), threshold=0.0, source="configured"),
    )

    def supply(reserves: dict[str, float]) -> dict[str, Any]:
        keyring = seed_keyring(7, CANDIDATES_RULE, {})
        pools: dict[str, Any] = {}
        for event_type in ("rain", "surge"):
            artifact = models[event_type]
            maps = marginal_maps(accepted, event_type).maps
            predicate = _label_predicate(
                _typing_labeller(simulated_type, None, event_type, artifact.statistics, *criteria)
            )
            pools.update(supply_candidates({event_type: artifact}, maps, predicate, slots, reserves, 5000, keyring))
        return pools

    first = supply({"rain": 0.5, "surge": 0.5})
    second = supply({"rain": 3.0, "surge": 0.5})
    assert len(first["rain"].vectors) != len(second["rain"].vectors)
    assert first["surge"].vectors.equals(second["surge"].vectors)
    assert first["surge"].drawn == second["surge"].drawn


def test_a_slot_type_the_joint_models_do_not_hold_is_refused_naming_the_type(tmp_path: Path) -> None:
    """A slot type with no joint model gets no pool, so the candidates row refuses naming each such type.

    Class: every slot of the slot table gets a pool. Killed by: drawing pools for the modelled classes alone and
    returning success with the unmodelled type's slots dropped.
    """
    _record(tmp_path)
    inputs = _candidates_inputs(tmp_path)
    extra = pd.DataFrame({"event_type": ["surge"], "year": [3], "event_number": [1]})
    write_slot_table(pd.concat([SLOTS, extra], ignore_index=True), inputs[0])
    joint = inputs[1]
    document = json.loads(joint.read_text(encoding="utf-8"))
    classes = document.get("classes", document)
    del classes["surge"]
    joint.write_bytes(artifact_module.serialise(classes).encode("utf-8"))
    context = _context(tmp_path, CANDIDATES_RULE, inputs)

    with pytest.raises(OccurrenceRowError, match="surge"):
        body_for(CANDIDATES_RULE).run(context)

    for name in ("candidate_pools.json", "rejected_draws.json", "candidate_figures.html"):
        assert not (tmp_path / CANDIDATES_RULE / name).exists(), name


def test_the_comparison_figure_marks_the_event_threshold_and_not_the_test_p_values() -> None:
    """A vertical line on a statistic's axis stands at the event threshold; a two-sample test is panel text.

    Class: the comparison figure's marks. Killed by: drawing the chart's `test` rows, whose position is a p-value,
    as vertical lines in place of the `threshold` row.
    """
    observed = pd.DataFrame({"surge_peak_ft": np.linspace(2.6, 6.0, 12)})
    simulated = pd.DataFrame({"surge_peak_ft": np.linspace(2.7, 5.5, 25)})
    chart = event_statistics_comparison("surge", observed, simulated, ["surge_peak_ft"], 2.5, 40.0)
    assert (chart["element"] == "test").any()

    figure = _comparison_figure(chart, ["surge_peak_ft"])

    marked = [float(line.get_xdata()[0]) for line in figure.axes[0].lines if line.get_linestyle() == ":"]
    assert marked == [2.5]


def test_the_comparison_chart_marks_the_surge_threshold_of_a_models_surge_peak_column() -> None:
    """A surge class's `peak` column is passed under `surge_peak_ft`, so the chart draws its surge threshold line.

    Class: the comparison chart of a real joint model. Killed by: passing the joint model's own column names
    unchanged, where the chart function produces no threshold row.
    """
    events = tuple(
        EventSetEvent(
            f"surge-{position}",
            "surge",
            {"peak": peak, "trailing_mean_24h": 0.2 + 0.1 * position},
            start=f"2001-0{position + 1}-05T00:00:00",
        )
        for position, peak in enumerate((1.0, 1.3, 1.7))
    )
    document = EventSetDocument(events=events, predicates={"observed": {"surge_peak_ft": 2.5, "rain_depth_mm": 40.0}})
    artifact = JointModelArtifact("surge", ("peak", "trailing_mean_24h"), {}, {}, 1, {})
    vectors = pd.DataFrame({"peak": np.linspace(2.7, 5.5, 25), "trailing_mean_24h": np.linspace(0.1, 0.5, 25)})
    pool = CandidatePool("surge", vectors, 25, 0, 0)

    figure = _comparison_chart("surge", document, pool, artifact, (2.5, 40.0))

    assert figure is not None
    marked = [float(line.get_xdata()[0]) for line in figure.axes[0].lines if line.get_linestyle() == ":"]
    assert marked == [2.5]


def test_the_legacy_keep_and_typing_label_by_the_smallest_observed_values_and_admit_other_types(tmp_path: Path) -> None:
    """Both old sides run: the thresholds are the smallest observed rain depth and surge peak, here 1.0 each, and the
    legacy rain filter drops only the draws typed both.

    Class: the pre-refactor sides of the candidates row. Killed by: running the current side under either selection,
    or keeping only the rain-typed draws.
    """
    selection = SideSelection(
        per_pair={CANDIDATE_KEEP_PAIR: pairs.PRE_REFACTOR, SIMULATED_TYPE_PAIR: pairs.PRE_REFACTOR}
    )
    _record(tmp_path, side_selection=selection)

    body_for(CANDIDATES_RULE).run(_context(tmp_path, CANDIDATES_RULE, _candidates_inputs(tmp_path)))

    pools = read_candidate_pools(tmp_path / CANDIDATES_RULE / "candidate_pools.json")
    rain = pools["rain"].vectors
    wet, high = rain["window_depth_24h"] >= 1.0, rain["peak"] >= 1.0
    assert not (wet & high).any()
    assert (~wet & ~high).any()
    combined = pools["combined"].vectors
    assert (combined["rain_window_depth_24h"] >= 1.0).all() and (combined["surge_peak"] >= 1.0).all()


def test_a_zero_byte_candidates_input_leaves_the_declared_outputs_empty(tmp_path: Path) -> None:
    """A zero-byte upstream input leaves the candidate row's three outputs empty and returns no origin."""
    _record(tmp_path)
    inputs = _candidates_inputs(tmp_path)
    inputs[0].write_bytes(b"")
    context = _context(tmp_path, CANDIDATES_RULE, inputs)

    assert body_for(CANDIDATES_RULE).run(context) is None

    for name in ("candidate_pools.json", "rejected_draws.json", "candidate_figures.html"):
        assert (tmp_path / CANDIDATES_RULE / name).read_bytes() == b"", name
