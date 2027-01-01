"""Review checks for the attempt lifecycle: names, exclusive fences, shared script and quoted paths."""

from __future__ import annotations

import re
from pathlib import Path

import pytest

import multidriver_swg.workflow.attempt as attempt
import multidriver_swg.workflow.modes as modes
from multidriver_swg.run_configuration.main_configuration import (
    AllocationConfiguration,
    EventOccurrenceModellingConfiguration,
    MainConfiguration,
    MarginalDistributionFittingConfiguration,
    ResourceRequest,
    SlurmConfiguration,
)


def _configuration(mode: str) -> MainConfiguration:
    return MainConfiguration(
        rule="main-configuration:1",
        estate_root="/estate",
        bindings="config/paths.toml",
        project="smoke.run",
        mode=mode,
        seed=1,
        marginal_distribution_fitting=MarginalDistributionFittingConfiguration(
            fit_metric_set="legacy-scales",
            gof_pvalue_calibration="legacy-screen",
            pvalue_thresholds=(0.05, 0.1),
        ),
        event_occurrence_modelling=EventOccurrenceModellingConfiguration(
            year_start="01-01",
            missing_day_limit=10,
            synthetic_years=1000,
            reserve=0.5,
            draw_limit=1000000,
        ),
        slurm=SlurmConfiguration(
            partition="standard",
            account="allocation",
            jobs=4 if mode == "batch_job" else None,
            default=ResourceRequest(cpus=1, memory_mb=1000, time_minutes=10),
            engine=ResourceRequest(cpus=1, memory_mb=1000, time_minutes=5),
            allocation=AllocationConfiguration(
                cpus=2, memory_mb=4000, time_minutes=10, engine_cpus=1, engine_memory_mb=1000
            ),
        ),
    )


def test_a_new_identity_is_the_prefix_and_twelve_hexadecimal_characters() -> None:
    identities = {attempt.new_identity() for _ in range(50)}
    assert len(identities) == 50
    assert all(re.fullmatch(r"mswg[0-9a-f]{12}", identity) for identity in identities)


def test_a_claim_is_exclusive_and_never_replaced(tmp_path: Path) -> None:
    first = attempt.claim_attempt(tmp_path, "1_job_many_srun_tasks", number=1)
    with pytest.raises(attempt.AttemptRefusedError):
        attempt.claim_attempt(tmp_path, "1_job_many_srun_tasks", number=1)
    assert attempt.current_claim(tmp_path) == first
    assert (tmp_path / "claims" / "1.json").read_text(encoding="utf-8").startswith("{")


def test_both_cluster_modes_share_one_attempt_script_and_quote_their_paths(tmp_path: Path) -> None:
    scripts = []
    for mode in ("batch_job", "1_job_many_srun_tasks"):
        script = modes.attempt_batch_script(
            _configuration(mode),
            identity="mswg0123456789ab",
            number=2,
            snakefile="/checkout/src/multidriver_swg/workflow/Snakefile",
            run_output=str(tmp_path / "My Drive (run)"),
            log_path=str(tmp_path / "My Drive (run)" / "attempts" / "mswg0123456789ab" / "engine.log"),
        )
        assert "multidriver_swg.workflow.attempt run-engine" in script
        assert "#SBATCH --job-name=mswg0123456789ab" in script
        assert f"--run-output {__import__('shlex').quote(str(tmp_path / 'My Drive (run)'))}" in script
        scripts.append(script)
    assert scripts[0].splitlines()[1:] != scripts[1].splitlines()[1:]
    assert "export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MKL_NUM_THREADS=1" in scripts[0]
