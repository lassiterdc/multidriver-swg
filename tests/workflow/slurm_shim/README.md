# The SLURM shim

Six executables that stand in for the cluster's commands, including `scancel`, so the three launch bindings and the run lifecycle can be exercised on a laptop. Each reproduces a measured arm rather than an idealised behaviour: the spike's arms for the
submission's two shapes, and — for the three commands the driver executor polls while a batch job runs — the
shapes that executor's own code reads, measured against the executor plugin this environment installs.

| Command | What it reproduces | Knobs |
|---|---|---|
| `sbatch` | `--parsable`: the id on standard output once a job exists. WITH `--wait` it runs the script or `--wrap` payload and returns that exit code; WITHOUT it (the shape the driver executor submits) it starts the payload in the background and returns 0, as a scheduler does. A refused submission prints nothing and exits 1. It gives each submission its own id, honours `--output` (expanding `%j`, `%A` and `%a`; destination `--output`, then `SHIM_JOB_OUTPUT`, then `/dev/null`), resolves a relative SCRIPT path where the submitter stood before `--chdir` moves the job, and applies `--chdir` to both payload shapes, waiting or not. Its state file is one line, `<state> <exit code>`: RUNNING 0 while the payload runs, COMPLETED 0 on exit 0 and FAILED <code> on a non-zero exit, which is the spike's exit-2 arm. Options it parses and leaves as documented no-ops: the resource and accounting ones the driver passes (`-A`, `-p`, `-t`, `--mem`, `--ntasks`, `--cpus-per-task`, `--export=ALL`, `--comment`), because a payload this stand-in runs on this host in the caller's environment is changed by none of them | `SHIM_SBATCH_REFUSE`, `SHIM_JOB_ID`, `SHIM_JOB_OUTPUT`, `SHIM_STATE_DIR`, `SHIM_CALL_RECORD` |
| `sacct` | the pipe-separated row the caller's `--format` list asks for, filtering by `-j`/`--jobs` job numbers and by exact `--name`. With `SHIM_STATE_DIR` set it answers only the recorded jobs, one row each, carrying the job's state and exit code as `<code>:0`; without it the fixed knob row answers. Knobs: `SHIM_SACCT_STATE`, `SHIM_SACCT_EXIT`, `SHIM_SACCT_EMPTY`, `SHIM_SACCT_FAIL=1`, `SHIM_QUERY_FAIL=1`, `SHIM_SACCT_DELAY`, `SHIM_CALL_RECORD` |
| `scancel` | cancels the jobs matching a job number list or exact `--name`, kills each live payload's process tree and marks the job `CANCELLED 0`; a job of another run is untouched. Knobs: `SHIM_CANCEL_FAIL=1`, `SHIM_STATE_DIR`, `SHIM_CALL_RECORD` |
| `sacctmgr` | the account validation the executor plugin runs before its first submission: one account per line, no second column | `SHIM_ACCOUNT_REFUSE` |
| `srun` | consumes its own options and runs the command that follows with every one of the command's arguments intact, as a real `srun` does; a version with none. The value-taking options are a table of the short and long forms this toolkit's invocations use, the ones the executor plugin's job-step call writes in its separate form, and the ones a cluster passes that way — an option on it takes the word after it, every other dashed word is a FLAG and takes nothing (`-l` and `-u`, `--label` and `--unbuffered`, are flags and are absent), the `--opt=value` form takes nothing more, and `--` or the first non-option word starts the command. The first form kept only the words that did not start with a dash, which cut the engine's job line at `python -m snakemake`; a closed list of a few value-taking options ran another option's value as the command | `SHIM_CALL_RECORD` |
| `squeue` | asked for a `--format` list it prints one row per job `sbatch` recorded, filtering by `--jobs`/`-j` job numbers and by exact `--name`, erroring on a single `--jobs` id the controller has purged, with `%j` carrying the recorded job name; asked for no format it prints a header and no rows. Knobs: `SHIM_PURGE_FINISHED=1`, `SHIM_SQUEUE_STATE`, `SHIM_SQUEUE_EMPTY=1`, `SHIM_SQUEUE_FAIL=1`, `SHIM_QUERY_FAIL=1`, `SHIM_SQUEUE_DELAY`, `SHIM_STATE_DIR`, `SHIM_CALL_RECORD` |

The arms are the spike's: a refused partition gives `exit 1` with empty standard output, and an accepted
script that exits 2 gives its job id on standard output and `exit 2`. Those two outputs are what the band
classifier reads, so the shim's job is to reproduce them faithfully and nothing else.

`SHIM_CALL_RECORD` is the one knob every command carries: with it set, each invocation appends its own name
and arguments to that file before doing anything, so a test can prove which commands the driver asked for and
in what shape. `SHIM_STATE_DIR` names where a submission records its state and its payload's exit code; it
defaults to `${TMPDIR:-/tmp}/slurm_shim_state`, and a test that asks about jobs sets its own.
`tests/method_attribution/test_attribution_engine.py` is the end-to-end proof that a `batch_job` run finishes
through these five commands: the driver submits each rule with `sbatch`, the payload runs the engine's job line
through `srun`, and the driver reads the job's state from `squeue`.

The `srun` table is deliberately the set of value-taking options this toolkit's own invocations use — read from
`workflow/modes.py`, `workflow/cli.py`, the executor plugin's job-step call and the tests that drive them —
plus the long options a cluster passes in the separate form. It is not a copy of srun's whole option set, and
the stand-in's job is to run the batch binding to the end, not to reimplement srun; a flag the table does not
name runs as the command, so a name added to the table must be one that really takes a value.
