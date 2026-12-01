# Usage

Start a run with the console command and one main configuration file:

```bash
multidriver-swg /path/to/run_configuration.toml
```

The command can also be started without a console script: `python -m multidriver_swg.workflow CONFIG`.
`--help` prints the usage line and `--version` prints the distribution name and version. The configuration
is the only argument; every engine option is set by the command.

The main configuration's fields, its mode and the estate it names are documented in
[Main Configuration](main-configuration.md), and the binding document it points at in
[Estate Bindings](estate-bindings.md).

## The public surface

Import the package and print the public surface it declares:

```python
import multidriver_swg

# the eleven modules and subpackages the package publishes
print(multidriver_swg.__all__)
# ['combined_event_identification', 'conformance', 'dispatch', 'divergence_ledger', 'divergence_report', 'method_attribution', 'observed_record_assembly', 'pairs', 'run_configuration', 'side_record', 'workflow']
```

## Exit status

Every ending of the command is one of three bands:

| Band | Meaning |
|---|---|
| `0` | The engine ran and the run completed. |
| `3` | The engine started and the run did not complete: a failed rule, a graph-start refusal raised after the engine began, an accepted submission whose job exited non-zero, or an interrupt. |
| `2` | The command refused to start: a usage error, an invalid configuration, a failed pre-run check (the binding document, the revision gate or the selection artifact), a submission the scheduler refused (no job id on its standard output), a script that cannot be written, or no importable engine. |

A script that reads the status can therefore tell "nothing ran" from "the run failed" without parsing a
message.

An interrupt is band 3: `Ctrl-C`, or the same signal sent to the command alone, reaches the engine, which is
asked to shut down; the command waits for it, then for its jobs, and returns band 3 with one line. A second
interrupt stops the wait and terminates the run's processes. No interrupt ends with a traceback.

## Modes

The configuration's `mode` selects how the run is launched; it changes no rule and no output.

| Mode | What it does | Fields it reads |
|---|---|---|
| `local` | The engine runs on this machine. | `[local] cores` |
| `batch_job` | The engine runs on the host the command runs on and submits one scheduler job per rule. | `[slurm] partition`, `account`, `time_minutes`, `jobs` |
| `1_job_many_srun_tasks` | The command writes `engine_batch.sh` into the run output and submits it with `sbatch --wait --parsable`; the engine runs every rule inside that one allocation. The submission's own output decides the band: no job id is band 2, a job id with exit 0 is band 0, and a job id with any non-zero exit — 2 included — is band 3. | `[slurm] partition`, `account`, `time_minutes`, `cpus_per_task` |

Every value a mode reads comes from the configuration. No mode reads an environment variable, a hostname or
a value from the allocation it happens to run in.

On a shared login node, export the three thread guards before starting a run, or let the command set them
where they are unset: `OPENBLAS_NUM_THREADS=1`, `OMP_NUM_THREADS=1` and `MKL_NUM_THREADS=1`. The engine
imports `numpy`, which otherwise starts one thread per core, and a login node that limits the process count
can refuse to start the engine at all.

## The run's report

A rule's declared output can also be a REPORT ITEM: an artifact the run's report shows, under a heading the
rule names. The citation section of the method-attribution rule is the run's one report item today, under
the heading `Citation`.

An item is a file a browser displays — `.html` or an image (`.svg`, `.png`, `.jpg`, `.jpeg`, `.gif`) — so a
figure or a table meant to be read in the page is written in one of those forms. A file the page cannot
display is refused where the item is declared rather than appearing as a download button, and an item that
names a file its rule does not declare is refused for the same reason: the engine flags a rule's output,
so an item is always one of that rule's own declared outputs.

The report itself is the engine's, built after a successful run from the outputs the rules flag; the command
does not build it and a failed run produces none.

## The end-of-run record

Every completed run ends with one directory in its run output, `end_of_run/record`. It is the run's closing
artifact: the run's `all` target ends with it, the rule that writes it waits on every other target, and
nothing waits on it, so a run that finishes has it and a run that fails does not.

Inside it, `provenance.json` says what produced the run. It names every system whose output the run's closing
rule waits on, the implementation, code version and third-party package versions each of them wrote beside its
outputs, the rules that ran in this invocation, and which side of each registered pair the run selected. A
run that stopped early names only the systems of the targets it built. The list of systems is cumulative: an
output left from an earlier invocation counts its producer, so a re-run that rebuilt one step still names
every producer, and only the list of rules that ran in this invocation is smaller. The record is refused,
and the run fails, when a producer left no identity or one that names another system, and when one system's
rules left identities that differ (see
[Rebuilding chosen rules at a new toolkit commit](#rebuilding-chosen-rules-at-a-new-toolkit-commit)).
Two identities differ when their implementation, their code version or their package versions differ, so a
system whose rules ran under different installed versions of the libraries it declares is refused as mixed
on the same ground as one whose rules ran at two commits.
It also lists the identity of every producing rule and the systems whose rules differ. Its `seeds` table
holds each drawing rule's seed origin — the run seed, the rule's spawn key, the job's wildcard values and
the bit generator's class name — keyed by the rule, which is what a later run replays that rule's stream
from. A rule that draws nothing records no origin, and every rule of the shipped graph is a stub, so a run
of it carries an empty table.

When the run used the legacy side of a registered pair, the record carries the divergence report: a text
file (`divergence_report.txt`) and an HTML rendering of the same text (`divergence_report.html`). The HTML
file is the run's report item for the divergence, so a report built after such a run shows it under
`Divergence report`. A run whose every pair ran its current side diverged from nothing, so its record holds
neither file and the report shows no divergence item.

The record directory is the rule's declared output, so a second invocation that finds every target up to
date does not rewrite it.

## A run that stops after the licence

The run's rule table holds one checkpoint, the licence rule of the observed-record system. After the licence
has been written, the run reads it together with the run's selection: when the licence requires a pooling
ruling for a statistic — it names each requirement as an event class and a statistic, written
`{event_class}.{statistic}` — and the selection document holds no ruling under that statistic, the run ends
after the licence with its report and its end-of-run record and exits 0. A run with no selection document at
all holds no ruling either, so a licence that requires one stops it as well. The rules that lie downstream of
the licence do not run, and the method-attribution rule still does, so the report keeps its citation section
and `provenance.json` names exactly the systems whose rules ran.

The ruling is keyed by the statistic alone and is the pooling decision a person records in the selection
document's `pooling` table, with the decision's own text and who wrote it. A fit is not a ruling: a fit says
which model was chosen, while the licence decides whether the samples a later stage needs may be pooled at
all, so a document holding the fit and no ruling still stops the run. A document may hold rulings alone,
with no selection beside it, and a run started on one records the judgement as kept and builds the rules
that read no selection.

To continue, add the missing ruling to the selection document and run the command again on the same output;
a run that had no document can start from one holding the rulings alone, because a ruling needs no selection
beside it. The second run builds the merge rule and every rule after it and does not run the rules before
the licence again. The shipped graph's licence requires nothing, so a run of the shipped graph never stops.

## Rebuilding chosen rules at a new toolkit commit

A run at a new toolkit commit rebuilds only the rules whose text changed; a commit that changes only code a
rule calls rebuilds nothing, and every output the run keeps carries the commit it was built at. To rebuild
chosen rules at the running commit and keep the others, add a `[version_stacking]` table to the main
configuration:

```toml
[version_stacking]
rerun_rules = ["observed_record_assembly"]
allow_mixed_versions = true
```

`rerun_rules` names rules of the workflow; the command passes them to the engine as rules to rebuild, in
every mode, and the rules downstream of them rebuild too. A name the workflow does not hold is refused
before anything starts, naming the rules it holds. The list is read at every run, so a rule left in it is
rebuilt again by every later run until it is removed.

A system can own several rules, and rebuilding some of them leaves that system with outputs from two
commits. By default the run is refused at its end, naming two of the system's rules, their identity files
and `allow_mixed_versions`: one identity cannot name outputs two builds produced. An identity is the
implementation, the code version and the installed versions of the third-party distributions the system
declares, so rules that differ in package versions alone are refused on the same ground. Setting
`allow_mixed_versions = true` admits the run. `provenance.json` then lists the identity of every producing
rule beside the systems that are mixed, and its entry for each system is the identity of that system's rule
that comes last in the rule table. Two commits are compatible only if you say so by setting it: the toolkit
records what was kept and what was rebuilt and judges nothing. Rules of different systems may differ in
version without the setting, because each system's identity comes from its own rules.

## A run left locked by an interrupted engine

A killed engine leaves lock files that hold only file names, so nothing can tell whether an engine is still
running. The next invocation refuses with band 3 and prints the recourse; the command never unlocks on its
own. If no engine is running, release the lock with the printed invocation, which is:

```bash
python -m snakemake --snakefile <the package's Snakefile> --directory <the run output> \
    --profile none --workflow-profile none --unlock
```

The path printed by the command carries the installed workflow file and the run output filled in, with every
path quoted for a shell, so it can be pasted as it stands.

The allocation mode keeps the same recourse: its script writes this attempt's scheduler and engine output
into a log in the run output named for that attempt, and the command reads that log — never an earlier
attempt's — to find the engine's lock refusal before printing the invocation above.
