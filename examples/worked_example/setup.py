#!/usr/bin/env python3
"""Prepare a directory OUTSIDE the clone to run the worked example.

    python examples/worked_example/setup.py {destination}

The example brings its own inputs, so this step writes everything a run reads from the destination it is given: the
five generated record tables beneath the project directory (written from the fixed seed and checked against the
committed `SHA256SUMS`), the binding document that resolves the run's path keys, the main configuration, the
committed selection, the design-storm list and the revision declaration the run's gate compares with the checkout
that runs it.  Nothing is written inside the clone.

Three inputs are refused rather than half-prepared, each naming what it refused: a destination inside the clone (the
run's gate reads the checkout's own commit and cleanliness, so a run output there would be a checkout the gate sees as
dirty), a destination whose absolute path carries `$` or `{` (a shell or a template would rewrite it), and generated
tables whose bytes differ from the digests the repository records for them.
"""

from __future__ import annotations

import argparse
import importlib.util
import shutil
import sys
from pathlib import Path
from typing import Final

# A reader runs this step from a clean clone that need not have the toolkit installed, so the clone's `src` comes
# first on the path before the package is imported.
_CLONE_SOURCE = Path(__file__).resolve().parents[2] / "src"
if str(_CLONE_SOURCE) not in sys.path:
    sys.path.insert(0, str(_CLONE_SOURCE))

from multidriver_swg.run_configuration.revision_gate import (  # noqa: E402
    REVISION_RULE,
    running_package_directory,
    running_revision,
)

PROJECT: Final = "example.tutorial"

# The layout beneath the destination.  The project directory holds what the run reads of the project, the run output
# is the engine's working directory, and the selection and fixture live beneath the project directory.
PROJECT_DIRECTORY: Final = Path("projects") / "example"
RUN_OUTPUT: Final = Path("run")
SELECTION: Final = PROJECT_DIRECTORY / "selection.toml"
FIXTURE_DIRECTORY: Final = PROJECT_DIRECTORY / "fixture"
BINDINGS_DOCUMENT: Final = Path("config") / "paths.toml"
CONFIGURATION: Final = Path("config") / "run.toml"
# The storm list the design-storm targets name, beside the configuration, which names it by a relative path.
STORM_LIST: Final = Path("config") / "design_storm_list.json"
REVISION_DECLARATION: Final = PROJECT_DIRECTORY / "toolkit_revision.toml"

# The one seed the example's configuration names.  Every draw a run makes is derived from it.
SEED: Final = 1

# The characters a shell or a template would rewrite.
UNEXPANDABLE_CHARACTERS: Final = ("$", "{")

# The identifiers of the example's two return-level fits, which the run's `exceedance_fits.json` states.  They follow
# from the generated record and the configuration below, so a change to either gives new ones.
RAIN_FIT: Final = "f6821de7cde70e2902722ff9a5257af5472c00e8dc5288b4f2cf44822bb86fc2"
SURGE_FIT: Final = "719e59d7a87b5c9e2643a4528eb03e32860a83a981ebe6ba24030e9cb861909e"

# The product keys bound in the binding document and named by the configuration's assembly table, in priority order.
PRODUCTS: Final = (
    ("radar_rainfall", "radar_rainfall.csv", 1),
    ("gridded_rainfall", "gridded_rainfall.csv", 2),
    ("gauge_rainfall", "gauge_rainfall.csv", 3),
    ("water_level_6min", "water_level_6min.csv", 4),
    ("water_level_hourly", "water_level_hourly.csv", 5),
)

# The products the example's configuration assembles the record from: the two hourly ones, the coarsest the record
# holds, so that the example's run stays short.
CONFIGURED_PRODUCTS: Final = (
    ("gridded_rainfall", "gridded_rainfall.csv", 1),
    ("water_level_hourly", "water_level_hourly.csv", 2),
)

# The worked example repository's own fixture directory (digests and licence) and its committed selection.
EXAMPLE_DIRECTORY: Final = Path(__file__).resolve().parent
REPOSITORY_FIXTURE: Final = EXAMPLE_DIRECTORY / "fixture"
SELECTION_SOURCE: Final = EXAMPLE_DIRECTORY / "selection.toml"
STORM_LIST_SOURCE: Final = EXAMPLE_DIRECTORY / "design_storm_list.json"
GENERATOR: Final = EXAMPLE_DIRECTORY / "generate_fixture.py"


class SetupRefusalError(Exception):
    """A destination or a fixture this step cannot prepare from, naming what it refused."""


def _generator():
    """The sibling generator module, loaded by path so this step runs from any directory."""
    spec = importlib.util.spec_from_file_location("worked_example_generate_fixture", GENERATOR)
    if spec is None or spec.loader is None:
        raise SetupRefusalError(f"the fixture generator {GENERATOR} is not a readable module file")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def clone_root() -> Path:
    """The checkout holding the toolkit this step executes: the package directory's grandparent."""
    package = running_package_directory()
    return package.parent.parent


def destination_from(argument: str) -> Path:
    """The absolute destination `argument` names, refused when a shell or a template would rewrite it."""
    given = Path(argument).expanduser()
    absolute = given if given.is_absolute() else Path.cwd() / given
    for character in UNEXPANDABLE_CHARACTERS:
        if character in str(absolute):
            raise SetupRefusalError(
                f"the destination {str(absolute)!r} carries {character!r}, which a shell or a template would "
                "rewrite before the run read it; pass a directory whose path holds no such character"
            )
    return absolute


def require_outside_the_clone(destination: Path) -> None:
    """Refuse a destination inside the clone, naming the checkout and the destination."""
    clone = clone_root().resolve()
    resolved = destination.resolve()
    if resolved == clone or clone in resolved.parents:
        raise SetupRefusalError(
            f"the destination {resolved} resolves inside the clone {clone}: the run's gate reads the "
            "checkout's own commit and cleanliness, and a run output inside it would leave the checkout "
            "it executes gated as dirty; pass a directory outside the clone"
        )


def _check_generated_fixture(generator, fixture: Path) -> None:
    """Refuse generated tables whose bytes differ from the repository's recorded digests."""
    sums = REPOSITORY_FIXTURE / "SHA256SUMS"
    expected_numpy = generator.numpy_version_in(sums)
    if expected_numpy != generator.np.__version__:
        raise SetupRefusalError(
            f"the committed {sums} records numpy {expected_numpy!r} and this interpreter runs numpy "
            f"{generator.np.__version__!r}: the record's bytes were drawn with that version, so the tables would "
            "not be the bytes the digests name"
        )
    differing = generator.check_digests(fixture, sums_path=sums)
    if differing:
        raise SetupRefusalError(
            f"the generated table {differing[0]!r} does not match the digest {sums} records for it: the example's "
            "inputs are the bytes its digests name, so changed bytes are refused rather than run"
        )


def _write(path: Path, text: str) -> Path:
    """Write `text` to `path`, creating its directory, and return `path`."""
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


def _bindings_text(destination: Path) -> str:
    """The binding document resolving every path key a run of the example asks for."""
    lines = [
        'rule = "path-bindings:1"',
        "",
        "[paths]",
        f'"{PROJECT}.project_directory" = "{destination / PROJECT_DIRECTORY}"',
        f'"{PROJECT}.run_output" = "{destination / RUN_OUTPUT}"',
        f'"{PROJECT}.selection" = "{destination / SELECTION}"',
    ]
    for name, filename, _priority in PRODUCTS:
        lines.append(f'"{PROJECT}.{name}" = "{destination / FIXTURE_DIRECTORY / filename}"')
    return "\n".join(lines) + "\n"


def _configuration_text(destination: Path) -> str:
    """The complete main configuration the example's run reads."""
    lines = [
        'rule = "main-configuration:1"',
        f'estate_root = "{destination}"',
        f'bindings = "{BINDINGS_DOCUMENT}"',
        f'project = "{PROJECT}"',
        'mode = "local"',
        f"seed = {SEED}",
        "",
        "[local]",
        "cores = 4",
        "",
        "[marginal_distribution_fitting]",
        'fit_metric_set = "real-space-likelihood"',
        'gof_pvalue_calibration = "parametric-bootstrap"',
        "pvalue_thresholds = [0.05, 0.1]",
        "bootstrap_replicates = 19",
        # Only this many candidates of lowest BIC are calibrated.  Several of the generated record's likelihoods are
        # unbounded, and which of those fits converge differs between processors, so a selected fit's BIC rank does
        # too: the count stays well above the ranks the committed selection's fits take.
        "calibration_finalists = 8",
        "",
        "[event_occurrence_modelling]",
        'year_start = "01-01"',
        "missing_day_limit = 10",
        "synthetic_years = 3",
        "reserve = 0.5",
        "draw_limit = 1000000",
        "",
        "[event_frequency_assessment]",
        "members = { rain = true, surge = true }",
        'methods = { rain = { 24h = ["annual_maxima"] }, surge = { 2min = ["annual_maxima"] } }',
        "plotting_convention = [0.44, 0.44]",
        "min_valid_replicate_share = 0.5",
        "target_return_periods = [2.0, 5.0]",
        "bootstrap_replicates = 19",
        "multivariate_max_subset_size = 2",
        "joint_query_points = 100",
        "joint_query_replicates = 8",
        "joint_query_replicate_points = 10",
        "multivariate_bootstrap_replicates = 5",
        "multivariate_draw_budget = 60000",
        "",
        "[combined_event_identification.rain]",
        'separation = "12h"',
        "inactive_level = 0.0",
        'missing_step = "inactive"',
        'long_event = { treatment = "none" }',
        'method = "multi_duration_return_period"',
        "",
        "[combined_event_identification.rain.methods.multi_duration_return_period]",
        'durations = ["24h"]',
        "return_period = 1.2",
        "candidate_floor = 12.7",
        "",
        "[combined_event_identification.rain.methods.multi_duration_return_period.threshold_sources]",
        '"trailing_mean@24h" = "fitted"',
        "",
        "[combined_event_identification.surge]",
        'separation = "12h"',
        "inactive_level = 0.0",
        'missing_step = "inactive"',
        'long_event = { treatment = "none" }',
        'method = "multi_duration_return_period"',
        "",
        "[combined_event_identification.surge.methods.multi_duration_return_period]",
        # A design target's surge statistic is the peak or a mean over one step of the surge record, which is two
        # minutes, so surge is selected and fitted over two minutes.
        'durations = ["2min"]',
        "return_period = 1.2",
        "candidate_floor = 0.5",
        "",
        "[combined_event_identification.surge.methods.multi_duration_return_period.threshold_sources]",
        '"trailing_mean@2min" = "fitted"',
        "",
        "[combined_event_identification.combination]",
        'rule = "time_step_overlap"',
        "",
        "[combined_event_identification.commensurability]",
        'interval = "exact"',
        "confidence_level = 0.95",
        'unmodelled_count = "re_resolve"',
        "",
        "[combined_event_identification.exclusions]",
        "percent_missing = 10",
        "",
        "[observed_record_assembly]",
        "n_bootstrap = 8",
        "n_per_sample = 5",
        "alpha = 0.05",
    ]
    for name, _filename, priority in CONFIGURED_PRODUCTS:
        lines.extend(
            [
                "",
                f"[observed_record_assembly.products.{name}]",
                f'legacy_product = "{name}"',
                f"priority = {priority}",
                f'path_key = "{PROJECT}.{name}"',
            ]
        )
    lines.extend(
        [
            "",
            "[[dependence_modelling.candidate_grid]]",
            'selection_criterion = "aic"',
            'parametric_method = "mle"',
            'tree_criterion = "tau"',
            "select_trunc_lvl = true",
            "",
            "[reconciliation.rain_depth]",
            "rtol = 0.01",
            "atol = 0.01",
            "",
            "[reconciliation.peak_surge]",
            "rtol = 0.01",
            "atol = 0.01",
            "",
            "[generator_validation]",
            'tau_statistic = "kendall_tau_b"',
            'tau_report = "monte_carlo_p_value"',
            'two_sample_battery = "legacy_seven"',
            'reuse_qualification = "descriptive"',
            'series_acceptance = "no_bound"',
            "",
            "[timeseries_synthesis]",
            'vertical_datum = "NAVD88"',
            'tidal_epoch = "1983-2001"',
            "diagnostic_record = false",
            "",
            "[timeseries_synthesis.donor]",
            'route = "one_event_both_drivers"',
            "parameters = { n_neighbors = 1 }",
            "",
            "[timeseries_synthesis.rainfall]",
            'route = "single_multiplier"',
            "",
            "[timeseries_synthesis.ntr]",
            'route = "additive_offset"',
            "",
            "[timeseries_synthesis.lag_supply]",
            'methods = ["donor_event_peak_lag", "rain_donor_event_peak_lag"]',
            "",
            "[timeseries_synthesis.lag_measurement]",
            'route = "instantaneous_peak"',
            "",
            "[timeseries_synthesis.lag_truncation]",
            'route = "no_truncation"',
            "",
            "[timeseries_synthesis.tide]",
            'route = "legacy_recent_years"',
            "parameters = { recent_years = 1, shift_window_hours = 0.0 }",
            "",
            "[timeseries_synthesis.window]",
            'route = "configured_single_rule"',
            "parameters = { pre_rain_buffer_hours = 0.0, post_rain_buffer_hours = 0.0, peak_buffer_hours = 1.0, significant_pulse_fraction = 0.5 }",
            "",
            "[timeseries_synthesis.acceptance_policy]",
            'route = "current_three_checks"',
            "parameters = { attempt_limit = 3, rtol = 0.05, atol = 0.05, max_length_hours = 100.0, outside_event_type = false, lag_out_of_bound = false, lag_bound_hours = 24.0 }",
        ]
    )
    lines.extend(_design_storm_lines())
    return "\n".join(lines) + "\n"


def _design_storm_lines() -> list[str]:
    """The design-storm table: rain under a fixed and under a drawn pattern, and rain with surge from a rescaled storm."""
    rain, surge = "trailing_mean@24h", "trailing_mean@2min"
    lines = [
        "",
        "[monte_carlo_design_storms]",
        f'composition_catalog = "{STORM_LIST.name}"',
        "coordinates = [",
        f'  {{ statistic = "{rain}", unit = "mm/h", role = "rain_mean", driver = "rain", duration_hours = 24.0 }},',
        f'  {{ statistic = "{surge}", unit = "ft", role = "surge_peak", driver = "ntr", duration_hours = {2 / 60} }},',
        "]",
    ]
    for drawn in (False, True):
        lines.extend(
            [
                "",
                "[[monte_carlo_design_storms.targets]]",
                'formulation = "MCDS-U"',
                *(['temporal_structure = "pattern_draw"'] if drawn else []),
                "return_period = 5.0",
                f'statistics = ["{rain}"]',
                "realizations = 2",
                f'fits = {{ "{rain}" = "{RAIN_FIT}" }}',
                'synthesis = { entry = "type_ii" }',
            ]
        )
    lines.extend(
        [
            "",
            "[[monte_carlo_design_storms.targets]]",
            'formulation = "MCDS-AND"',
            'target_definition = "componentwise_marginal_levels"',
            'temporal_structure = "observed_event_rescaling"',
            'donor_index = "observed_donor_index"',
            "return_period = 5.0",
            f'statistics = ["{rain}", "{surge}"]',
            "realizations = 3",
            f'fits = {{ "{rain}" = "{RAIN_FIT}", "{surge}" = "{SURGE_FIT}" }}',
        ]
    )
    return lines


def _revision_text() -> str:
    """The declaration of the commit that runs the example, read from the running package."""
    return f'rule = "{REVISION_RULE}"\ncommit = "{running_revision()}"\n'


def prepare(destination: Path, generator=None) -> list[Path]:
    """Write the tables, bindings, run output, fixture copy, selection, storm list, revision and configuration."""
    module = _generator() if generator is None else generator
    run_output = destination / RUN_OUTPUT
    fixture = destination / FIXTURE_DIRECTORY
    written = [*module.write_tables(fixture)]
    _check_generated_fixture(module, fixture)
    shutil.copy2(REPOSITORY_FIXTURE / "SHA256SUMS", fixture / "SHA256SUMS")
    shutil.copy2(REPOSITORY_FIXTURE / "LICENCE", fixture / "LICENCE")
    written.extend([fixture / "SHA256SUMS", fixture / "LICENCE"])
    written.extend(
        [
            _write(destination / BINDINGS_DOCUMENT, _bindings_text(destination)),
            _write(destination / REVISION_DECLARATION, _revision_text()),
            _write(destination / SELECTION, SELECTION_SOURCE.read_text(encoding="utf-8")),
            _write(destination / STORM_LIST, STORM_LIST_SOURCE.read_text(encoding="utf-8")),
            _write(destination / CONFIGURATION, _configuration_text(destination)),
        ]
    )
    run_output.mkdir(parents=True, exist_ok=True)
    written.append(run_output)
    written.append(fixture)
    return written


def _parse_arguments(argv: list[str] | None) -> argparse.Namespace:
    """The destination to prepare, which must be given."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("destination", help="the absolute or relative directory to prepare, outside the clone")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """Prepare the destination, printing every path written, or refuse and return the refusal band."""
    arguments = _parse_arguments(argv)
    try:
        destination = destination_from(arguments.destination)
        require_outside_the_clone(destination)
        written = prepare(destination)
    except SetupRefusalError as refusal:
        print(f"refused: {refusal}", file=sys.stderr)
        return 2
    for path in written:
        print(path)
    return 0


if __name__ == "__main__":
    sys.exit(main())
