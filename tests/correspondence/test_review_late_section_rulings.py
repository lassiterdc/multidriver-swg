"""Review check: every late-section ledger row equals its row of the approved unit-rulings table.

EXPECTED is a copy of the 75 rows of the approved table, one tuple per row:
(key, disposition, scope, reason, commented-out runs as (lines, treatment) pairs). The approved tables
part has sha256 8176c694e63a82faa0f5d27db58fc3c635c11c66496526d32a8afc242498ed6a. The ledger files under
test are compared against this copy and never used to build it.
"""

import tomllib
from pathlib import Path

import pytest

pytestmark = pytest.mark.state_check

SCOPE_ID = "event-frequency-assessment/3ee5d80f"
LEDGER_DIR = Path(__file__).parent / "ledger"
LATE_FILES = ("d0_computing_event_statistic_probabilities", "__utils", "__inputs")
LATE_LEGACY = tuple(f"{name}.py" for name in LATE_FILES)

EXPECTED = [
    (
        "d0_computing_event_statistic_probabilities.py:1-86",
        "discard",
        "",
        "Notebook setup: opens source datasets and mappings and sets script-local state; required inputs become explicit arguments of the consuming units; not ported.",
        [],
    ),
    (
        "d0_computing_event_statistic_probabilities.py:87-115",
        "discard",
        "",
        "Notebook driver cell around a call of compute_univariate_event_return_periods (__utils.py:1940-1998), whose computation is ruled on its own row; the cell's prompts, caches and exports are not ported.",
        [],
    ),
    (
        "d0_computing_event_statistic_probabilities.py:116-150",
        "discard",
        "",
        "Notebook driver cell around a call of compute_all_multivariate_return_period_combinations (__utils.py:2127-2211), whose computation is ruled on its own row; the cell's prompts, caches and exports are not ported.",
        [],
    ),
    (
        "d0_computing_event_statistic_probabilities.py:151-195",
        "discard",
        "",
        "Notebook driver cell around a call of bs_samp_of_univar_event_return_period (__utils.py:2023-2126), whose computation is ruled on its own row; the cell's prompts, caches and exports are not ported.",
        [],
    ),
    (
        "d0_computing_event_statistic_probabilities.py:196-236",
        "discard",
        "",
        "Notebook driver cell around a call of bs_samp_of_multivar_event_return_period (__utils.py:2212-2339), whose computation is ruled on its own row; the cell's prompts, caches and exports are not ported.",
        [],
    ),
    (
        "d0_computing_event_statistic_probabilities.py:237-262",
        "discard",
        "",
        "Notebook driver cell around a call of analyze_bootstrapped_samples (__utils.py:2432-2496), whose computation is ruled on its own row; the cell's prompts, caches and exports are not ported.",
        [],
    ),
    (
        "d0_computing_event_statistic_probabilities.py:263-372",
        "discard",
        "",
        "Replaced in the accepted flood design by external realizations generated and simulated per target; subsetting a compound ensemble by event number is prohibited there; not ported.",
        [],
    ),
    (
        "d0_computing_event_statistic_probabilities.py:373-463",
        "discard",
        "",
        "Exploratory plots of the dropped candidate table; no flood or other consumer; not ported.",
        [],
    ),
    (
        "__utils.py:1-51",
        "discard",
        "",
        "The import cell supplies the utility namespace; new modules declare their own imports and no standalone computation is ported.",
        [],
    ),
    (
        "__utils.py:52-401",
        "discard",
        "",
        "the flood project's own legacy, already ported there (the approved class rationale, not a per-function port attestation)",
        [("86-88", "discarded with the unit"), ("90-93", "discarded with the unit")],
    ),
    (
        "__utils.py:402-406",
        "discard",
        "",
        "the flood project's own legacy, already ported there (the approved class rationale, not a per-function port attestation)",
        [],
    ),
    (
        "__utils.py:407-414",
        "discard",
        "",
        "the flood project's own legacy, already ported there (the approved class rationale, not a per-function port attestation)",
        [],
    ),
    (
        "__utils.py:415-437",
        "discard",
        "",
        "the flood project's own legacy, already ported there (the approved class rationale, not a per-function port attestation)",
        [],
    ),
    (
        "__utils.py:438-465",
        "discard",
        "",
        "the flood project's own legacy, already ported there (the approved class rationale, not a per-function port attestation)",
        [],
    ),
    (
        "__utils.py:466-516",
        "discard",
        "",
        "the flood project's own legacy, already ported there (the approved class rationale, not a per-function port attestation)",
        [],
    ),
    (
        "__utils.py:517-532",
        "discard",
        "",
        "the flood project's own legacy, already ported there (the approved class rationale, not a per-function port attestation)",
        [],
    ),
    (
        "__utils.py:533-567",
        "discard",
        "",
        "the flood project's own legacy, already ported there (the approved class rationale, not a per-function port attestation)",
        [],
    ),
    (
        "__utils.py:568-601",
        "discard",
        "",
        "the flood project's own legacy, already ported there (the approved class rationale, not a per-function port attestation)",
        [],
    ),
    (
        "__utils.py:602-710",
        "discard",
        "",
        "the flood project's own legacy, already ported there (the approved class rationale, not a per-function port attestation)",
        [],
    ),
    (
        "__utils.py:711-759",
        "discard",
        "",
        "the flood project's own legacy, already ported there (the approved class rationale, not a per-function port attestation)",
        [],
    ),
    (
        "__utils.py:760-766",
        "discard",
        "",
        "the flood project's own legacy, already ported there (the approved class rationale, not a per-function port attestation)",
        [],
    ),
    (
        "__utils.py:767-777",
        "discard",
        "",
        "the flood project's own legacy, already ported there (the approved class rationale, not a per-function port attestation)",
        [],
    ),
    (
        "__utils.py:778-817",
        "discard",
        "",
        "the flood project's own legacy, already ported there (the approved class rationale, not a per-function port attestation)",
        [],
    ),
    (
        "__utils.py:818-844",
        "discard",
        "",
        "the flood project's own legacy, already ported there (the approved class rationale, not a per-function port attestation)",
        [],
    ),
    (
        "__utils.py:845-859",
        "discard",
        "",
        "the flood project's own legacy, already ported there (the approved class rationale, not a per-function port attestation)",
        [],
    ),
    (
        "__utils.py:860-906",
        "discard",
        "",
        "the flood project's own legacy, already ported there (the approved class rationale, not a per-function port attestation)",
        [],
    ),
    (
        "__utils.py:907-938",
        "discard",
        "",
        "the flood project's own legacy, already ported there (the approved class rationale, not a per-function port attestation)",
        [],
    ),
    (
        "__utils.py:939-964",
        "discard",
        "",
        "the flood project's own legacy, already ported there (the approved class rationale, not a per-function port attestation)",
        [],
    ),
    (
        "__utils.py:965-981",
        "discard",
        "",
        "the flood project's own legacy, already ported there (the approved class rationale, not a per-function port attestation)",
        [],
    ),
    (
        "__utils.py:982-985",
        "discard",
        "",
        "the flood project's own legacy, already ported there (the approved class rationale, not a per-function port attestation)",
        [],
    ),
    (
        "__utils.py:986-998",
        "discard",
        "",
        "the flood project's own legacy, already ported there (the approved class rationale, not a per-function port attestation)",
        [],
    ),
    (
        "__utils.py:999-1062",
        "discard",
        "",
        "the flood project's own legacy, already ported there (the approved class rationale, not a per-function port attestation)",
        [],
    ),
    (
        "__utils.py:1063-1105",
        "discard",
        "",
        "Execution is fresh-only under keyed draws (event-frequency-assessment ADR-10); the restart index and deletion prompts have no replacement.",  # planning-ref-ok: approved reason text, verbatim
        [],
    ),
    (
        "__utils.py:1106-1275",
        "discard",
        "",
        "the flood project's own legacy, already ported there (the approved class rationale, not a per-function port attestation)",
        [],
    ),
    (
        "__utils.py:1276-1287",
        "discard",
        "",
        "the flood project's own legacy, already ported there (the approved class rationale, not a per-function port attestation)",
        [],
    ),
    (
        "__utils.py:1288-1304",
        "discard",
        "",
        "the flood project's own legacy, already ported there (the approved class rationale, not a per-function port attestation)",
        [],
    ),
    (
        "__utils.py:1305-1358",
        "discard",
        "",
        "the flood project's own legacy, already ported there (the approved class rationale, not a per-function port attestation)",
        [],
    ),
    (
        "__utils.py:1359-1411",
        "discard",
        "",
        "Builds compressor and coordinate encodings for the legacy Zarr writer; no frequency result.",
        [("1369-1371", "discarded with the unit")],
    ),
    (
        "__utils.py:1412-1512",
        "scope-in",
        "event-frequency-assessment/3ee5d80f",
        "Computes plotting positions and handles missing values before annualisation; keep the empirical reference behavior, not commented debugging runs. Replacement: exact plotting positions on a fixed array with explicit alpha and beta; a separate missing-value fixture if that arm is claimed.",
        [
            ("1414-1418", "not ported"),
            ("1431-1433", "not ported"),
            ("1436-1441", "not ported"),
            ("1443-1445", "not ported"),
            ("1458-1462", "not ported"),
            ("1464-1466", "not ported"),
        ],
    ),
    (
        "__utils.py:1513-1525",
        "scope-in",
        "event-frequency-assessment/3ee5d80f",
        "Converts empirical positions to years using year and event counts; shared by the univariate and multivariate reference calculations. Replacement: exact conversion with fixed positions, event and year counts and clipping inputs.",
        [],
    ),
    (
        "__utils.py:1526-1541",
        "discard",
        "",
        "the flood project's own legacy, already ported there (the approved class rationale, not a per-function port attestation)",
        [],
    ),
    (
        "__utils.py:1542-1584",
        "discard",
        "",
        "the flood project's own legacy, already ported there (the approved class rationale, not a per-function port attestation)",
        [],
    ),
    (
        "__utils.py:1585-1605",
        "discard",
        "",
        "Retries deleting a legacy store; the destination writer owns its storage lifecycle.",
        [],
    ),
    (
        "__utils.py:1606-1610",
        "discard",
        "",
        "the flood project's own legacy, already ported there (the approved class rationale, not a per-function port attestation)",
        [],
    ),
    (
        "__utils.py:1611-1618",
        "discard",
        "",
        "the flood project's own legacy, already ported there (the approved class rationale, not a per-function port attestation)",
        [],
    ),
    (
        "__utils.py:1619-1658",
        "discard",
        "",
        "the flood project's own legacy, already ported there (the approved class rationale, not a per-function port attestation)",
        [],
    ),
    (
        "__utils.py:1659-1891",
        "discard",
        "",
        "the flood project's own legacy, already ported there (the approved class rationale, not a per-function port attestation)",
        [],
    ),
    (
        "__utils.py:1892-1903",
        "discard",
        "",
        "the flood project's own legacy, already ported there (the approved class rationale, not a per-function port attestation)",
        [],
    ),
    (
        "__utils.py:1904-1915",
        "scope-in",
        "event-frequency-assessment/3ee5d80f",
        "Shortens rainfall statistic names to combination keys consumed by the multivariate calculation; retain identifier correspondence, not a standalone plotting feature. Replacement: exact normalisation of a named rainfall key.",
        [],
    ),
    (
        "__utils.py:1916-1939",
        "scope-in",
        "event-frequency-assessment/3ee5d80f",
        "Preserves event indices and wraps rank assignment and optional tie handling; the placement of the shared arithmetic remains with the owning design. Replacement: exact series result on a fixed series with explicit n_years, alpha, beta and tie switch, observing remapped indices and ties.",
        [],
    ),
    (
        "__utils.py:1940-1998",
        "scope-in",
        "event-frequency-assessment/3ee5d80f",
        "Produces empirical weather return periods for rolling rainfall depths and peak water level, not flood impacts. Replacement: exact assignment on a synthetic event time series with a pinned synthetic-year count and configured durations, or a declared precomputed-statistics seam that does not claim the rolling derivation.",
        [],
    ),
    (
        "__utils.py:1999-2008",
        "discard",
        "",
        "the flood project's own legacy, already ported there (the approved class rationale, not a per-function port attestation)",
        [],
    ),
    (
        "__utils.py:2009-2022",
        "discard",
        "",
        "the flood project's own legacy, already ported there (the approved class rationale, not a per-function port attestation)",
        [],
    ),
    (
        "__utils.py:2023-2126",
        "scope-in",
        "event-frequency-assessment/3ee5d80f",
        "Resamples synthetic years and compares selected event statistics to the original univariate return periods; the random draw has no explicit seed. Replacement: same-seed exact recompute with numpy's global state restored and a generator-switch negative control; target input and original tables frozen.",
        [],
    ),
    (
        "__utils.py:2127-2211",
        "scope-in",
        "event-frequency-assessment/3ee5d80f",
        "Builds rain/water-level combinations; cannot complete with populated inputs because n_years is unbound (DR-7 register, M-3). Replacement: NameError for the name n_years at the first combination call, on aligned NA-free inputs with a valid rainfall statistic and max_waterlevel_m (the NA guard at 2138-2141 exits first otherwise).",
        [("2135-2137", "not ported")],
    ),
    (
        "__utils.py:2212-2339",
        "scope-in",
        "event-frequency-assessment/3ee5d80f",
        "Draws synthetic years without an explicit seed and calls the broken combination helper before producing results; the draw can occur but the normal recomputation cannot complete. Replacement: legacy draw seam only: three calls, each preceded immediately by its own np.random.seed, with seeds s1, s2, s1 in that order; the frames captured at the call on line 2243 equal the expected post-selection subsets E1, E2 and E1 on a stated fixture (E1 different from E2), so the repeated s1 observation equals the first exactly and a call-history-dependent seam fails; numpy's global state is restored after the test, and a generator-switch negative control fails; not a sampler-output or modern draw-law test.",
        [],
    ),
    (
        "__utils.py:2340-2387",
        "scope-in",
        "event-frequency-assessment/3ee5d80f",
        "Maps formulation/statistic keys to the underlying weather statistic values for the interval summary; the shared mapping is retained. Replacement: exact value lookup for the interval's associated-value output, with a distinguishable rain and water-level lookup.",
        [],
    ),
    (
        "__utils.py:2388-2431",
        "discard",
        "",
        "Present in the flood project as the translated callable for the same interval filter; no flood caller; covered by the flood class entry.",
        [],
    ),
    (
        "__utils.py:2432-2496",
        "scope-in",
        "event-frequency-assessment/3ee5d80f",
        "Computes uncertainty quantiles from replicate return periods and associates weather statistics; legacy file reads are not the calculation. Replacement: exact legacy interval aggregation on fixed inputs exercising de-duplication and linear quantiles over bs_id.",
        [],
    ),
    (
        "__utils.py:2497-2508",
        "scope-in",
        "event-frequency-assessment/3ee5d80f",
        "Computes the rank term for the AND formulation; the helper is implemented but the pinned d0 combination path is blocked before its invocation. Replacement: exact AND rank term on fixed samples and alpha, beta, with rows that distinguish any from all; an isolated legacy oracle only, bound apart from the modern-port integration pair and not equated to the current fitted AND probability.",
        [],
    ),
    (
        "__utils.py:2509-2519",
        "scope-in",
        "event-frequency-assessment/3ee5d80f",
        "Computes the rank term for the OR formulation; the helper is implemented but the pinned d0 combination path is blocked before its invocation. Replacement: exact OR rank term on a mixed exceedance fixture with fixed alpha, beta; an isolated legacy oracle only, bound apart from the modern-port integration pair and the current joint query.",
        [],
    ),
    (
        "__utils.py:2520-2573",
        "scope-in",
        "event-frequency-assessment/3ee5d80f",
        "Uses the AND/OR rank terms for per-event assessment and annualises them; its direct d0 import is unused and the combination path is blocked before calling it. Replacement: exact isolated AND/OR arithmetic on fixed samples with explicit n_years and settings; this isolated legacy oracle is bound apart from the modern-port integration that ADR-9 registers as the pre-refactor side, and its result is neither modern sampler output nor its draw law.",  # planning-ref-ok: approved reason text, verbatim
        [],
    ),
    (
        "__utils.py:2574-2592",
        "scope-in",
        "event-frequency-assessment/3ee5d80f",
        "Ranks the weather statistic, computes empirical probabilities and annualises by the exposure and event counts. Replacement: exact frame including the original index, with explicit settings.",
        [],
    ),
    (
        "__utils.py:2593-2611",
        "discard",
        "",
        "the flood project's own legacy, already ported there (the approved class rationale, not a per-function port attestation)",
        [],
    ),
    (
        "__utils.py:2612-2750",
        "discard",
        "",
        "the flood project's own legacy, already ported there (the approved class rationale, not a per-function port attestation)",
        [("2688-2690", "discarded with the unit")],
    ),
    (
        "__utils.py:2751-2758",
        "discard",
        "",
        "the flood project's own legacy, already ported there (the approved class rationale, not a per-function port attestation)",
        [],
    ),
    (
        "__utils.py:2759-2784",
        "discard",
        "",
        "the flood project's own legacy, already ported there (the approved class rationale, not a per-function port attestation)",
        [],
    ),
    (
        "__utils.py:2785-2788",
        "discard",
        "",
        "the flood project's own legacy, already ported there (the approved class rationale, not a per-function port attestation)",
        [],
    ),
    (
        "__utils.py:2789-2806",
        "discard",
        "",
        "the flood project's own legacy, already ported there (the approved class rationale, not a per-function port attestation)",
        [],
    ),
    (
        "__utils.py:2807-2819",
        "discard",
        "",
        "the flood project's own legacy, already ported there (the approved class rationale, not a per-function port attestation)",
        [],
    ),
    (
        "__utils.py:2820-2915",
        "discard",
        "",
        "the flood project's own legacy, already ported there (the approved class rationale, not a per-function port attestation)",
        [],
    ),
    (
        "__utils.py:2916-3054",
        "discard",
        "",
        "the flood project's own legacy, already ported there (the approved class rationale, not a per-function port attestation)",
        [],
    ),
    (
        "__utils.py:3055-3062",
        "discard",
        "",
        "the flood project's own legacy, already ported there (the approved class rationale, not a per-function port attestation)",
        [],
    ),
    (
        "__utils.py:3063-3072",
        "discard",
        "",
        "the flood project's own legacy, already ported there (the approved class rationale, not a per-function port attestation)",
        [],
    ),
    (
        "__inputs.py:1-369",
        "discard",
        "",
        "Mixed path bindings, mkdir side effects and numeric settings. Do not port the notebook configuration as a unit; retain assessment parameters with their consuming units and resolve paths through run configuration.",
        [],
    ),
]


def _late_ledger_rows() -> list[dict]:
    rows = []
    for name in LATE_FILES:
        rows += tomllib.loads((LEDGER_DIR / f"{name}.toml").read_text(encoding="utf-8")).get("row", [])
    return rows


def _all_ledger_keys_of_late_files() -> list[str]:
    keys = []
    for path in sorted(LEDGER_DIR.glob("*.toml")):
        for row in tomllib.loads(path.read_text(encoding="utf-8")).get("row", []):
            if str(row.get("key", "")).split(":", 1)[0] in LATE_LEGACY:
                keys.append(row["key"])
    return keys


def test_the_expected_copy_has_75_distinct_keys_and_the_ruled_counts():
    assert len(EXPECTED) == 75
    assert len({e[0] for e in EXPECTED}) == 75
    assert sum(e[1] == "scope-in" for e in EXPECTED) == 14
    assert sum(e[1] == "discard" for e in EXPECTED) == 61
    assert all(e[2] == (SCOPE_ID if e[1] == "scope-in" else "") for e in EXPECTED)


def test_exactly_one_ledger_row_per_approved_key_and_no_other_late_key():
    table_keys = [e[0] for e in EXPECTED]
    ledger_keys = [r["key"] for r in _late_ledger_rows()]
    assert sorted(ledger_keys) == sorted(table_keys)
    assert sorted(_all_ledger_keys_of_late_files()) == sorted(table_keys)


def test_every_late_row_equals_its_approved_row_field_by_field():
    got = {row["key"]: row for row in _late_ledger_rows()}
    bad = []
    for key, disposition, scope, reason, want in EXPECTED:
        x = got[key]
        if x.get("disposition") != disposition:
            bad.append(f"{key}: disposition {x.get('disposition')!r}, approved {disposition!r}")
        if x.get("reason") != reason:
            bad.append(f"{key}: reason differs from the approved text")
        if (x.get("scope") or "") != scope:
            bad.append(f"{key}: scope {x.get('scope')!r}, approved {scope!r}")
        runs = [(d.get("lines"), d.get("treatment")) for d in x.get("commented_out_runs", [])]
        if runs != want:
            bad.append(f"{key}: runs {runs}, approved {want}")
        extra = set(x) - {"key", "disposition", "reason", "scope", "commented_out_runs"}
        if extra:
            bad.append(f"{key}: unexpected fields {sorted(extra)}")
    assert not bad, "\n".join(bad)


def test_fourteen_scope_in_rows_cite_the_scope_identifier_and_the_rest_are_discards():
    rows = _late_ledger_rows()
    scope_in = [r for r in rows if r["disposition"] == "scope-in"]
    assert len(scope_in) == 14
    assert all(r.get("scope") == SCOPE_ID for r in scope_in)
    others = [r for r in rows if r["disposition"] != "scope-in"]
    assert len(others) == 61
    assert all(r["disposition"] == "discard" and not r.get("scope") for r in others)


@pytest.mark.parametrize("name", LATE_FILES)
def test_each_late_file_declares_its_legacy_file_and_only_its_own_keys(name):
    data = tomllib.loads((LEDGER_DIR / f"{name}.toml").read_text(encoding="utf-8"))
    assert data["legacy_file"] == f"{name}.py"
    assert all(r["key"].startswith(f"{name}.py:") for r in data["row"])


def test_every_scope_in_late_key_has_a_stored_copy_and_a_record_row_that_the_check_accepts():
    from tests.correspondence import extraction, extraction_check, generate_extractions, ledger

    root = extraction_check.REPO_ROOT
    late_keys = [row["key"] for row in _late_ledger_rows() if row["disposition"] == "scope-in"]
    assert len(late_keys) == 14
    rows, record_findings = extraction_check._read_record(root)
    assert record_findings == []
    by_range = {(r["file"], r["first"], r["last"]): r for r in rows}
    missing = []
    for key in late_keys:
        assert ledger.KEY_RE.match(key)
        for file, first, last in generate_extractions._ranges(key):
            row = by_range.get((file, first, last))
            if row is None:
                missing.append(f"{key}: no record row for {file}:{first}-{last}")
                continue
            expected_path = extraction.stored_path(row["section"], file, first, last)
            if row["path"] != expected_path:
                missing.append(f"{key}: record path {row['path']!r} is not {expected_path!r}")
            elif not (root / expected_path).is_file():
                missing.append(f"{key}: stored copy {expected_path} is absent")
            elif not (root / expected_path).read_bytes():
                missing.append(f"{key}: stored copy {expected_path} is empty")
    assert not missing, "\n".join(missing)
    for key in late_keys:
        assert extraction_check.extraction_findings(root, unit=key) == [], key
    assert extraction_check.extraction_findings(root) == []
