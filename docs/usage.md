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

# the twenty-two modules and subpackages the package publishes
print(multidriver_swg.__all__)
# ['archive_form', 'boundary_condition_output', 'combined_event_identification', 'conformance', 'dependence_modelling', 'dispatch', 'divergence_ledger', 'divergence_report', 'event_frequency_assessment', 'event_occurrence_modelling', 'generator_validation', 'interactive_decision_support', 'marginal_distribution_fitting', 'method_attribution', 'monte_carlo_design_storms', 'observed_record_assembly', 'pairs', 'run_configuration', 'side_record', 'timeseries_synthesis', 'workers', 'workflow']
```

`workers` is the helper that runs the parts of one row in parallel processes.

## Exit status

Every ending of the command is one of four bands:

| Band | Meaning |
|---|---|
| `0` | The engine ran and the run completed. |
| `4` | The engine's own job was submitted and its end is not known yet; `status` reports the attempt's condition. |
| `3` | The engine started and the run did not complete: a failed rule, a graph-start refusal raised after the engine began, a submission that made no answer, or an interrupt. |
| `2` | The command refused to start: a usage error, an invalid configuration, a failed pre-run check (the binding document, the revision gate or the selection artifact), a blocked attempt condition, a submission the scheduler refused (no job id on its standard output), a script that cannot be written, or no importable engine. |

A script that reads the status can therefore tell "nothing ran", "the run failed" and "the run was submitted"
apart without parsing a message.

An interrupt is band 3: `Ctrl-C`, or the same signal sent to the command alone, reaches the engine, which is
asked to shut down; the command waits for it, then for its jobs, and returns band 3 with one line. A second
interrupt stops the wait and terminates the run's processes. No interrupt ends with a traceback.

## Modes

The configuration's `mode` selects how the run is launched; it changes no rule and no output.

| Mode | What it does | Fields it reads |
|---|---|---|
| `local` | The engine runs on this machine and the command waits for it. | `[local] cores` |
| `batch_job` | The command claims the output for one attempt, writes the attempt's record and batch script under `attempts/{identity}/`, submits the engine's own small scheduler job with `sbatch --parsable`, and returns band 4. The engine inside that job submits each rule as a separate scheduler job. | `[slurm] partition`, `account`, `jobs`; `[slurm.default]`, `[slurm.rows.{row}]` and `[slurm.engine]` |
| `1_job_many_srun_tasks` | The command claims the output for one attempt, writes the attempt's record and batch script under `attempts/{identity}/`, submits the engine's own job with `sbatch --parsable`, and returns band 4. The engine runs every rule with its local executor inside that one allocation; the mode starts no `srun` task. | `[slurm] partition`, `account`; `[slurm.default]` and `[slurm.rows.{row}]`; `[slurm.allocation]` |

Under both cluster modes the command returns after the scheduler accepts the engine's job, printing the
attempt's identity, the job number, the log path and the `status` command. The engine job wins its run fence
before writing the shared run-start record and rebuild list, clears a stale engine lock and launches the
engine; after the engine ends it writes the attempt's `ended.json`.

`[slurm.default]` states the CPU, memory and time request every row takes, and `[slurm.rows.{row}]`
overrides any of the three for a named row; each row runs with that request as its `threads`,
`mem_mb` and `runtime`, and its row runner writes what the engine granted into
`{row}/granted.json`. In the one-allocation mode the engine runs over the allocation less the share
kept for it, a row only starts when its request fits beside the rows already running, and a row that
passes its time is ended with its workers. In `batch_job` the request becomes the row's scheduler
job request. Changing a request rebuilds nothing.

Every value a mode reads comes from the configuration. No mode reads an environment variable, a hostname or
a value from the allocation it happens to run in.

On a shared login node, export the three thread guards before starting a run, or let the command set them
where they are unset: `OPENBLAS_NUM_THREADS=1`, `OMP_NUM_THREADS=1` and `MKL_NUM_THREADS=1`. The engine
imports `numpy`, which otherwise starts one thread per core, and a login node that limits the process count
can refuse to start the engine at all.

## Rows on several CPUs

One row is split into units of work and runs its units through `multidriver_swg.workers.map_units`:
`marginal_distribution_fitting` into one unit per event type, statistic and candidate distribution. With one
CPU a split row runs the units in its own process in unit order; with several CPUs it runs them in worker
processes with one numerical-library thread each and returns the results in the same order. A unit that raises
ends the row, and the row writes its files only after every unit returns. Each unit draws from its own
generator, so a row gives equal outputs on one and on several CPUs. The CPUs a row is granted come from its
request (see `[slurm.default]` and `[slurm.rows.{row}]` above) and appear in `{row}/granted.json` and
`resource_use.json`; every other row runs in one process.

## Finding, stopping and restarting a run

`multidriver-swg status CONFIG` prints the condition of the current attempt: one of `unknown`, `running`,
`waiting`, `completed`, `ended at a judgement`, `stopped` or `failed`. It also prints each job of the attempt
that is queued or running. It exits 0 for a known condition and 2 for `unknown`.

`multidriver-swg stop CONFIG` closes the attempt's fences, cancels the engine's job first and then the
attempt's other jobs found by number and by name, and does not touch a job of another run. It exits 0 when
the condition is then `stopped`, `completed` or `ended at a judgement`, and 2 otherwise.

A run whose last attempt ended (`completed`, `ended at a judgement`, `stopped` or `failed`) can be started
again with the same command: finished files are kept, unfinished files are rebuilt with `--rerun-incomplete`,
and the engine job clears a stale engine lock. A start is refused while the current attempt is `unknown`,
`running` or `waiting`.

An unanswered submission stays `unknown` until it is resolved. Neither a closed run fence, a stop mark nor
elapsed time answers it. Resolution happens only on the login node named in the attempt's claim: run `stop`
there after the starting command has ended. `stop` on another login node prints `unknown` and names the host
to use, and a later `status`, `stop` or start still finds `unknown` until that host resolves it.

The run output holds the numbered claims under `claims/` and each attempt's record, script, log, submission
answer and ending under `attempts/{identity}/`; claims are never moved or deleted.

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
does not build it and a failed run produces none. The report is written as `report.zip` in the run output, because
the decision views are directories; extract the archive and open its `report.html`.

## The selection document

`load_selection` reads `modelled-selection:4`. A document holding a marginal `selection` also
requires `[copula_input]`, with `copula_input_values = "fitted-marginal"` or `"rank"` and no
default route. Its optional positive `m_out_bound_per_n` defaults to `0.5`; `m_out_bound(n)`
returns that value divided by a positive integer sample size.

The joint model of each event class is one `[[dependence]]` entry. The entry names the controls the
vine library selects the model under, not the model it selected:

| Field | Holds |
| --- | --- |
| `event_class` | the class the entry fits, one segment of letters, digits, `_` or `-` |
| `marginals` | an ordered array of at least two distinct fit identifiers the `selection` holds for that class |
| `fit_setting` | one table of the controls below |

`fit_setting` carries four required keys, each from a closed set, and one optional key:
`selection_criterion` (`loglik`, `aic` or `bic`), `parametric_method` (`mle` or `itau`),
`tree_criterion` (`tau`, `hoeffd`, `rho` or `mcor`), `select_trunc_lvl` (`true` or `false`) and the
optional ordered `conditioning_set` of distinct statistic names, empty by default. A non-empty
`conditioning_set` is refused beside `select_trunc_lvl = true`, because the library conditions only on
an untruncated vine. A value outside its set is refused with the set named, and an entry carrying a
retired field of the earlier entry form is refused naming the one `fit_setting` table that replaces it.

`SelectionArtifact.readiness` says how much of a selection a document holds: `none` for rulings
(and frequency choices) alone, `marginals` for a `selection` with its `[copula_input]` and no
`dependence`, and `complete` for both. A `dependence` block with no `selection` is refused.

The readiness decides which graph rows a run builds. Each row needs a stage of the selection, and is built
when the document holds at least that stage and every row that writes a file it reads is built too. A
document that names an automatic-selection procedure is refused. Each row of the table below lists the rows
its readiness adds to the row before it, and a document at readiness `complete` builds all eighteen rows:

| Readiness | Rows built |
| --- | --- |
| readiness `none` | `observed_record_pre_selection`, `per_source_event_selection`, `observed_record_licence`, `observed_record_assembly`, `event_frequency_fit`, the design branch (`monte_carlo_design_storms`, `timeseries_synthesis_design`, `boundary_condition_output_design`) and `method_attribution` |
| readiness `marginals` | adds `combined_event_identification`, `marginal_distribution_fitting`, `event_occurrence_modelling`, `interactive_decision_support`, `marginal_acceptance` and `dependence_diagnostics`, so the diagnostics of each candidate setting can be read before a joint fit setting is chosen |
| readiness `complete` | adds `dependence_modelling`, `timeseries_synthesis`, `event_frequency_labelling`, `boundary_condition_output`, `generator_validation` |

The run-start record names the state as its judgement: `kept-absent` at readiness `none`,
`marginals-selected` at `marginals` and `present` at `complete`.

Frequency choices are independent of marginal selection, keyed by statistic and duration:

```toml
[frequency.trailing_mean.24h]
family = "genextreme"
method = "annual-maxima"  # optional; alternatively "peaks-over-threshold"
```

The variable (`rain` or `surge`) is not part of the name: the run's `[event_frequency_assessment]` table states which
variable is fitted at each duration. A run that labels events needs a choice for every fitted statistic.

Each statistic, duration and family is one segment of letters, digits, `_` or `-`, not a quoted
flat dotted key. `frequency_selection(statistic, duration)` returns a frozen choice or `None`;
`holds_frequency` reports whether any choice exists. The stamp must name an identity whenever
the document holds marginal fits or frequency choices, and the stamp origins require `extensions`.
A frequency-only document holds no marginal selection: preparation records its path and
`kept-absent`, with the shortened targets including event-frequency assessment.

The two earlier forms are still read where their meaning is unchanged. `modelled-selection:3` is read
only with neither a `selection` nor a `dependence` block, a frequency-only document keeping its
choices; a `:3` document with a `dependence` block is refused, naming the reselection of the joint fit
as a `fit_setting` entry through the selection session (no setting is inferred from the old fields),
and a `:3` document with a `selection` is refused naming the `:4` form. `modelled-selection:2` is read
only without a marginal `selection`, with its original five top-level keys and four-key seed origins;
a `:2` marginal selection is refused naming the missing `copula_input.copula_input_values`, and a `:2`
document with a `dependence` block is refused like a `:3` one. `:1` remains refused naming the
selection session.

## The design-storm table

A run that samples design storms names its design in the run configuration's `[monte_carlo_design_storms]` table, and the run's rule table is built from it: the sampler row reads what the configured targets read (the marginal fits, the occurrence record, the donor index under `observed_event_rescaling`, and one `{identifier}.json` file per copula that `dependence_modelling` publishes), and the synthesis and publisher rows follow it. The synthesis row composes a storm for each design vector the sampler hands on and writes `design_storm_forcing.nc` and `design_storm_synthesis_statistics.nc`; under `observed_event_rescaling` it also reads the observed record, the predicted tide, the donor index and the event set. The publisher row writes `design_storm_catalog.nc`. A target that hands on no vector is published as incomplete. A configuration without the table builds the design-less graph, whose sampler row reads nothing and writes its three files empty.

The table's `source` names a registered design source (`inline` when omitted); a key the source does not read is refused at load.

| source | reads | the design is |
| --- | --- | --- |
| `inline` | `selections`, `targets` | the table's own `selections` and `targets` |
| `file` | `path` | the `selections` and `targets` of a JSON or TOML file; a relative path is read from the configuration's directory |

A change to the design, a design file's content or the coordinates rebuilds the three design rows on the next run. A change to the storm list or to a file it names rebuilds the synthesis row and the catalog, and not the sampler.

`composition_catalog` names the JSON storm list that storms are composed from; a relative path is read from the configuration's directory. A target's `synthesis` table takes one key, `entry`: the storm-list entry its storms are made from. A target that rescales an observed storm names no entry and needs both a rain and a surge statistic. The routes for rain, surge, lag, tide, window and acceptance are those of `[timeseries_synthesis]`, which the run must carry. The start of a run refuses, together and before any job, a storm list or a file it names that cannot be read, a target without the entry it needs, an entry no target names, and an entry that needs a mean-sea-level series (a sampled tide, or a level relative to a sea-level scenario).

A target names its fits by identifier, which is known only after the fit row has run: `exceedance_fits.json` states it.

A further source is added by registering a `DesignSource` (a name, the keys it reads, a check and a load function) in `monte_carlo_design_storms.design_source`; no other module changes.

Every source also accepts `coordinates`: one entry per statistic naming its `unit`, the synthesis route's `role` and `driver` (`rain` or `ntr`), and optionally `duration_hours` and `quantity`. The vector contract binds each target coordinate to these, and no upstream row states them. What a configured run can sample today is bounded by what the workflow produces:

- A univariate target (`MCDS-U`) with no companions is sampled from the stored fit it names in `exceedance_fits.json`. The statistic is written as the fit's own key (`window_mean@24h`, or `peak`), in `statistics`, `fits` and `coordinates`; an identifier that names a fit of another statistic is refused.
- A joint target (`MCDS-OR`, `MCDS-AND`) or a target with companions is refused by name: it reads a per-event margin, and the stored fits are annual-basis laws. Its copula files are also written empty, because `dependence_modelling` computes nothing yet.
- A target that reads a timing copula is refused by name: no row writes a lag statistic's fitted quantile function.

## The end-of-run record

Every completed run ends with one directory in its run output, `end_of_run/record`. It is the run's closing
artifact: the run's `all` target ends with it, the rule that writes it waits on every other target, and
nothing waits on it, so a run that finishes has it and a run that fails does not.

Inside it, `provenance.json` says what produced the run. It names every system whose output the run's closing
rule waits on, the implementation, code version and third-party package versions each of them wrote beside its
outputs, the rules that ran in this invocation, and which side of each registered pair the run selected. It
also names the compute-system tables the run was prepared with, in its `inputs` entry, copied whole from the
run-start record: a table's values are what the run's jobs read, so the file states the values the run started
with even when the configuration file has been edited since the run was prepared.
A run that stopped early names only the systems of the targets it built. The list of systems is cumulative: an
output left from an earlier invocation counts its producer, so a re-run that rebuilt one step still names
every producer, and only the list of rules that ran in this invocation is smaller. The record is refused,
and the run fails, when a producer left no identity or one that names another system, and when one system's
rules left identities that differ (see
[Rebuilding chosen rules at a new toolkit commit](#rebuilding-chosen-rules-at-a-new-toolkit-commit)).
Two identities differ when their implementation, their code version or their package versions differ, so a
system whose rules ran under different installed versions of the libraries it declares is refused as mixed
on the same ground as one whose rules ran at two commits.
It also lists the identity of every producing rule and the systems whose rules differ. Its `seeds` table
holds each drawing rule's seed origin — the run seed, the rule's spawn key, the job's wildcard values,
the bit generator's class name and the object-stream `extensions` in construction order — keyed by the
rule. A job builds one `seed_keyring`, draws through its `generator` and its `object_generator(identifier)`,
then persists `origin()` after constructing its object streams. Repeating an identifier in that job is
refused; distinct identifiers with colliding digests are admitted.
A rule that draws nothing records no origin, and every rule of the shipped graph is a stub, so a run
of it carries an empty table. Identity form `implementation-identity:3` and provenance form
`end-of-run-provenance:4` require the five-key origin; old identity files must be rebuilt through
a version-stacking rerun, and old provenance through the end-of-run step. Only a
`modelled-selection:2` stamp reads the older four-key origin.

When the run used the legacy side of a registered pair, the record carries the divergence report: a text
file (`divergence_report.txt`) and an HTML rendering of the same text (`divergence_report.html`). The HTML
file is the run's report item for the divergence, so a report built after such a run shows it under
`Divergence report`. A run whose every pair ran its current side diverged from nothing, so its record holds
neither file and the report shows no divergence item.

The record directory is the rule's declared output, so a second invocation that finds every target up to
date does not rewrite it.

## The run's two stopping points

The rule table marks two rows as stopping points: the licence rule of the observed-record system, and the fit
rule of the event-frequency system, which runs once the merge has written the observed record and before any
event set exists. Each of those rows names a reader — the function its owning system publishes, written
`{module}:{function}` — and a reader takes the artifact its row wrote and the run's selection and answers the
entries the selection lacks. Both shipped rows name one stub reader, and a stub document requires nothing, so
a run of the shipped graph never stops at either.

After the licence has been written, the run asks the licence's reader. When the licence requires a pooling
ruling for a statistic — it names each requirement as an event class and a statistic, written
`{event_class}.{statistic}` — and the selection document holds no ruling under that statistic, the run ends
after the licence with its report and its end-of-run record and exits 0. The rules that lie downstream of the
licence do not run, and the method-attribution rule still does, so the report keeps its citation section and
`provenance.json` names exactly the systems whose rules ran.

At the fit, the run asks the fit's reader the same question about the fitted exceedance curves: a fit whose
statistic the document holds no ruling for ends the run after `event_frequency_fit`, with its report and its
end-of-run record and exit 0, before the event set exists. The rules downstream of the fit do not run, and the
two rows before it are not run again.

The ruling is keyed by the statistic alone and is the pooling decision a person records in the selection
document's `pooling` table, with the decision's own text and who wrote it. A fit is not a ruling: a fit says
which model was chosen, while a stopping point decides whether the samples a later stage needs may be pooled
at all, so a document holding the fit and no ruling still stops the run there.

A run with no selection document at all holds no ruling either, so it builds the rows before the final
selection — the four rows up to the merge, the fit, and the method-attribution rule — and stops: nothing that
reads the selection runs. A document may hold rulings alone, with no selection beside it, and a run started
on one records the judgement as kept and builds the same rows.

To continue, add the missing ruling to the selection document and run the command again on the same output;
the resumed run continues from where the first stopped, building the rows after that stopping point and not
running the rows up to it again. A run that had no document can start from one holding the rulings alone,
because a ruling needs no selection beside it.

## Reviewing each judgement before it is consumed

`[judgement] review = true` turns a review stop on; it is off by default. While it is on, the rows that write
a judgement's evidence are checkpoints as well, and after each has run the workflow compares the sha256 of
that evidence with the confirmation records the apply command left in the selection document's
`stamp.inputs`, one per address of that judgement. A missing or different record for any needed address cuts
the rows that use the judgement's choice and everything made from them, while the judgement's page stays in
the report. A row that makes a judgement's own evidence is not cut by that judgement, and judgements whose
evidence is ready together stop together. A judgement chosen by an automatic procedure is not reviewed, and an
address whose choice the run does not need asks for no confirmation. A run with the review on and no selection
document is refused before the start.

To confirm a judgement, apply its choice again on the evidence the run has built: the apply command records the
evidence digests beside the choice, and the next start continues from that judgement. Applying another choice
changes it. Rebuilding an evidence row during a start changes its digest, so a confirmation made on earlier
evidence stops the run at that judgement in the same start. The review setting is in the run-start record and
in no row's fingerprint, so turning it on or off rebuilds nothing.

## Rebuilding chosen rules at a new toolkit commit

A run at a new toolkit commit rebuilds only the rules whose text changed; a commit that changes only code a
rule calls rebuilds nothing, and every output the run keeps carries the commit it was built at. The
`[version_stacking]` table is documented, with every other field of the run configuration and the mode it
selects, in [Main Configuration](main-configuration.md).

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

`timeseries_synthesis` now builds the run inputs from the published observed record, tide, donor index, event set,
joint model, slots, candidate pools and reached lag supports, composes each candidate donor unit through the
synthesis attempt, and writes `synthetic_forcing.nc`, `synthesis_statistics.nc` and, when `diagnostic_record` is on,
`synthesis_diagnostic.nc`.
