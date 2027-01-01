# Main Configuration

A run needs machine-specific facts: which estate directory it reads, which binding document names
this machine's paths, which project it works on, how it should be launched, and how many cores or
which scheduler account it may use. None of those may live in a tracked toolkit file — a value
written into the public repository publishes a private layout and bakes one machine into every
other machine's copy — so they live in a **run configuration**: one file, held by the estate,
supplied to the run by path.

Nothing in the toolkit creates this file, chooses its location or supplies a default. The loader is
`MainConfiguration.load(path)`, and a run that is given no path has no configuration at all.

This page is the contract that file must satisfy, and the operator step that creates it. It sits
beside [Estate Bindings](estate-bindings.md), which covers the document a boundary of the file
points at.

## Where the file lives

One file per machine and project. A second machine adds its own file and edits none of the others,
and a second project on the same machine adds its own file too, so no two runs share a mutable
configuration.

The file is the estate's, so its location is the estate's choice and its filename is the only place
a machine name appears in it: the configuration carries no machine field, for the same reason the
binding document carries none — a field would be a second statement of one fact, and no surface
could compare the two without the toolkit adopting the estate's naming convention.

The estate's own rule binds every tracked path it adds, so the commit that adds a run configuration
also adds its row to the estate's layout table. Creating the file and declaring it are one act.

## The fields

The file is one TOML document. Its top level holds the six required fields below, plus two optional
values that choose which side of each registered pair a run calls, plus up to six tables. A field or
table the form does not name is refused rather than ignored.

::: multidriver_swg.run_configuration.main_configuration.MainConfiguration
    options:
      members:
        - rule
        - estate_root
        - bindings
        - project
        - mode
        - seed
        - marginal_distribution_fitting
        - event_occurrence_modelling
        - pre_refactor_method
        - pre_refactor_pairs
        - judgement
        - local
        - slurm
        - version_stacking
        - dependence_modelling
        - timeseries_synthesis
        - event_frequency_assessment
        - combined_event_identification
        - observed_record_assembly
        - reconciliation
        - generator_validation
        - monte_carlo_design_storms

::: multidriver_swg.run_configuration.main_configuration.MarginalDistributionFittingConfiguration
    options:
      members:
        - fit_metric_set
        - gof_pvalue_calibration
        - pvalue_thresholds
        - bootstrap_replicates
        - calibration_finalists

::: multidriver_swg.run_configuration.main_configuration.JudgementConfiguration
    options:
      members:
        - automatic_selection
        - review

::: multidriver_swg.run_configuration.main_configuration.LocalConfiguration
    options:
      members:
        - cores

::: multidriver_swg.run_configuration.main_configuration.SlurmConfiguration
    options:
      members:
        - partition
        - account
        - jobs
        - default
        - rows
        - allocation
        - engine

::: multidriver_swg.run_configuration.main_configuration.VersionStackingConfiguration
    options:
      members:
        - rerun_rules
        - allow_mixed_versions

::: multidriver_swg.run_configuration.main_configuration.DependenceModellingConfiguration
    options:
      members:
        - candidate_grid

Two properties of that table are worth stating rather than leaving to be inferred.

**A table, once present, carries its own connection fields and a default request.** `[slurm]` names
`partition` and `account` as the scheduler connection, and `[slurm.default]` names the `cpus`,
`memory_mb` and `time_minutes` request every row takes, so a `[slurm]` table that is present at all
must carry both, whatever the mode. A local run that does not read them omits the table instead of
writing part of it.

**Each HPC mode names the tables it reads.** `[slurm.engine]` is the engine job's own request
(`cpus`, `memory_mb`, `time_minutes`) and `jobs` is its job limit; both are required by `batch_job`,
which submits one job per rule. `[slurm.allocation]` states the size of the one-allocation job
(`cpus`, `memory_mb`, `time_minutes`) and the share kept for the engine (`engine_cpus`,
`engine_memory_mb`), and is required by `1_job_many_srun_tasks`. Both request tables may be present
in either HPC mode and are validated when they are.

`[slurm.rows.{row}]` states any of `cpus`, `memory_mb` and `time_minutes` again for a named row, and
the named value wins field by field over `[slurm.default]`. The graph states only whether a row can
use several CPUs: a row that cannot takes one CPU under the default, a named request of several CPUs
for it is refused before the start, and a row name the graph does not hold is refused before the
start. In the one-allocation mode a request larger than the allocation less the engine's share is
refused before the start. The request becomes each row's `threads`, `mem_mb` and `runtime`; in the
one-allocation mode the engine runs with `--cores` and `--resources mem_mb` of the allocation less
its share, a row that passes its time is ended with its workers, and the row runner writes what the
engine granted into `{row}/granted.json` in every mode. Changing a request rebuilds nothing, because
no request is among the settings a row reads.

A positive integer is at least `1`, and a TOML boolean is not one: `cores = true` is refused, not
read as `1`. Text fields are refused when empty.

**The seed has no default.** `seed` is the one field of this form a run cannot go without, so it is
required rather than defaulted: a default would let a run draw from a stream its operator never chose,
and the record of what it computed would name a seed no file holds.

## The threshold sweep table

A run counts each source's events at several candidate thresholds, so the threshold in force can be judged against
others. The optional `[combined_event_identification.threshold_sweep]` table states the candidates: `rain` in
millimetres and `surge` in feet, each a non-empty list of finite numbers without repeats.

```toml
[combined_event_identification.threshold_sweep]
rain = [40.0, 45.0, 50.0, 55.0, 60.0]
surge = [3.5, 3.175, 2.85, 2.525, 2.2]
```

An absent key takes the values shown, and the configured threshold is always a candidate beside them. A variable whose
method states no threshold, such as a count or return-period method, is left out of the sweep. On the pre-refactor side,
a source has no count at a candidate threshold where the legacy selection cannot produce one: where the rain selection
stops without finding a start time for an event, or the surge selection stops with an `IndexError`, as on a record that
opens or ends above its event limit. A rain source also has no count at a threshold at or below a burst that opens the
record with no dry stretch before it, where the legacy selection can run without finishing. It can also end before it
picks that burst, as when it stops after cutting an event longer than its 48-hour event limit down to that limit, so
this leaves out some thresholds it would count.

## The run's seed

Every random value a run produces is fixed by one number, and `seed` states it. A rule does not read
the field itself: it asks the toolkit for a generator built from `seed`, the rule's own name and the
job's wildcard values, so two jobs of one wildcarded rule draw different streams and a rule's stream is
the same on any machine and in any later run that states the same seed.

`seed` is a non-negative integer. Zero is admitted and is a seed in its own right, the one value an
operator can name without looking one up; a negative number, a boolean and a text value are refused.

## The pre-refactor toggle

Some rules have two forms: the form that replaced a legacy function, and the legacy function itself.
The toolkit registers each such pair under a stable identifier, and a run may ask for the legacy side
of some of them, to reproduce an earlier result or to measure the two forms against each other.

- `pre_refactor_method = true` runs the legacy side of every registered pair.
- Each key of `[pre_refactor_pairs]` names one registered pair and states the side that pair runs.
  `"pre_refactor"` is the legacy side and `"current"` is its replacement, and the pair's entry
  overrides the run-wide value.
- With both absent, every pair runs its current side, so a run that asks for no legacy code calls none.

A side outside those two is refused naming `pre_refactor_pairs.{pair}`. A key naming a pair the toolkit
does not register is refused once the registry has been filled, at the same field, because an override
for a pair that does not exist would otherwise leave the run calling the side it meant to switch away
from while reporting that it had switched it.

The registered pairs are an open set: a computing system adds one as it replaces a legacy function.
The configuration's keys are checked against what the toolkit registers, never against a list written
on this page.

## The compute-system table

`[marginal_distribution_fitting]` is a **compute-system table**: a top-level table holding the run-level
values one compute system's rule reads before any selection exists. The values cannot live in the
selection document, which a run may not have written yet, and they may not live in the toolkit, because
a value written into the code is a setting no operator chose. The table is required and is refused by
name when it is absent: every run that continues past its checkpoint runs that system's rule, and a
resumed run reads the same file.

The table's name is the system's identifier with each hyphen written as an underscore, so a second
compute system adds a table of its own and edits this one not at all. `[event_occurrence_modelling]` is
the second, and it is required in the same way.

`fit_metric_set`, `gof_pvalue_calibration` and `pvalue_thresholds` are required. A route value outside
its set is refused naming the field and both values the form admits; a threshold pair is refused unless
each value is strictly between `0` and `1` and the first is strictly less than the second.
`bootstrap_replicates` is a positive integer and is `1999` when absent, and `calibration_finalists` is a
positive integer whose absence means every candidate is calibrated rather than a count nobody wrote.
The loader writes both defaults into the value, so the run-start record and the provenance file carry
the numbers the run actually used.

**The two route fields are also the side overrides of their pairs.** `legacy-scales` and
`legacy-screen` name their pair's `pre_refactor` side, `real-space-likelihood` and
`parametric-bootstrap` its `current` side, and the pre-run step derives each pair's side from the field
for the pair the toolkit registers under `marginal-distribution-fitting.fit-metric-set` and the one it
registers under `marginal-distribution-fitting.gof-pvalue-calibration`. A pair's side is therefore
stated once — by its route field, or by `[pre_refactor_pairs]`, never both: an entry of
`[pre_refactor_pairs]` naming either pair is refused, naming the entry and the field that already
decides it. While the toolkit registers no function under either identifier, the route value still
reaches the run's record by value and selects no side, because an override for an unregistered pair
would refuse the run at its end-of-run step.

`[event_occurrence_modelling]` holds the values the occurrence system's rules read: `year_start`, the
month and day a record year starts, written `MM-DD`, with `02-29` and a month-day that does not exist
refused; `missing_day_limit`, `synthetic_years` and `draw_limit`, each a positive integer; and `reserve`,
a finite number of at least `0`. `count_route` is optional text naming the count route, and its absence
means the system's default route; the loader checks only that it is text, and the run preparation
refuses a name the system does not register. The run-start record and the provenance file carry the
whole table by value.

## The version literal

`rule` is compared as an exact literal and is never parsed or migrated. A file declaring another
value was written against another form, and reading it optimistically is the silent misread the
header exists to prevent: adding a field to a later form must make an older file loud rather than
quietly drop the field it does not carry.

The form keeps the literal `main-configuration:1` while `seed`, `pre_refactor_method`,
`[pre_refactor_pairs]`, `[version_stacking]`, `[dependence_modelling]`, `[marginal_distribution_fitting]` and `[event_occurrence_modelling]` join it, because
none of them changes what an existing key means: a file that predates them is refused for its missing
`seed` or its missing `[marginal_distribution_fitting]` table, either of which names the field and the
repair, rather than by a header telling the operator to regenerate a file whose other values are right.

## The modes

A mode selects **how the run is launched**; it changes no computation.

- `local` — the engine runs on this machine with `cores` workers.
- `batch_job` — the command submits the engine's own scheduler job, whose request is `[slurm.engine]`;
  inside it the engine submits one scheduler job per rule, bounded by `jobs`.
- `1_job_many_srun_tasks` — the command submits the engine's own job, whose request is
  `[slurm.allocation]`, and the engine runs every job inside that one allocation, over the allocation's
  CPUs and memory less the engine's share.

Every per-machine value a mode reads comes from this file. A mode reads none from the environment,
the hostname or the allocation it happens to run in.

## The three fixed path keys

The toolkit fixes three path keys for a project, and the configuration's `project` field is what
builds them:

| Key | What it names |
|---|---|
| `{project}.run_output` | the engine's working directory: the directory a run writes its outputs, report and end-of-run record beneath |
| `{project}.project_directory` | the estate's `{domain}/{project}/` directory, where the project's own files live |
| `{project}.selection` | the file holding the run's recorded model selection, which may not exist yet |

Each resolves through the machine's binding document, so no value for any of the three appears in
this file, in a tracked toolkit file, or in the source. A key the binding document does not bind is
refused at lookup, naming both the document and the keys it does bind.

## The declared revision

The commit a run must execute is declared by the project, in a separate file in the project
directory:

```toml
rule = "toolkit-revision:1"
commit = "{forty lowercase hexadecimal characters}"
tag = "{the release name the commit was reached by}"
```

| Field | Form | Required |
|---|---|---|
| `rule` | the literal `toolkit-revision:1` | always |
| `commit` | exactly forty lowercase hexadecimal characters | always |
| `tag` | non-empty text | no |

**The commit governs.** `tag` is carried so an operator can see which named release a commit
belonged to, and it is never compared: a tag is a movable name and a commit is not. A tag field the
form does not name is refused, so a mistyped key cannot sit in the file looking effective.

Before a run computes anything, three checks compare the executing toolkit against that declaration:

1. the running package belongs to a git checkout, and that checkout's own source tree is the
   directory the package was imported from. An installed copy inside some unrelated repository fails
   here even though `git rev-parse --show-toplevel` succeeds inside it;
2. the checkout's full commit equals the declared `commit`;
3. the checkout's working tree is clean. A tracked edit changes a module and an untracked file the
   checkout's ignore rules do not cover can add one, so both count. Ignored files — a virtual
   environment, a build directory — do not.

A run that fails any of the three does not start.

## What the file refuses

Every row below stops the configuration from being read at all, and every refusal names the field in
the configuration's own spelling (`slurm.partition`, not `partition`) and the file it read. A
partially-read configuration would leave the run holding a mixture of checked and unchecked values,
so the only safe report is a halt.

| Refused when | Why |
|---|---|
| The file is not valid TOML | There is nothing to read. |
| A key the form does not name, at the top level or inside a named table | A setting its writer believes is live while nothing reads it. |
| `rule` is absent or is not `main-configuration:1` | The version header is what makes a later change to the form loud. |
| `estate_root` is absent, empty or not absolute | A relative root resolves against whatever working directory a run happens to start in. |
| `bindings` is absent, empty or absolute | The field composes with `estate_root`; an absolute value carries a second, uncomposed statement of where the estate is. |
| `project` is absent, empty, is not exactly two dotted segments, carries a character outside the key charset, or names the reserved `shared` project | The project is what the three fixed path keys are built from. |
| `mode` is absent or is not one of the three named modes | A mode selects a launch binding, and no other binding exists. |
| The table or field the chosen mode reads is absent | The run would otherwise fail later with a value nothing supplied. |
| A limit is not a positive integer, or a text field is empty | A scheduler cannot honour a boolean, a text value or a number below one as a limit. |
| `seed` is absent, is negative, or is not an integer | Every draw a run makes derives from this one value, so a run without it draws from a stream nobody chose. |
| The `[marginal_distribution_fitting]` table is absent | Every run that continues past its checkpoint runs that system's rule, and a resumed run reads the same file. |
| The `[event_occurrence_modelling]` table is absent, or one of its five required fields is | The occurrence rules read these values in every run that reaches the marginals stage, so a default would be a setting no operator chose. |
| `year_start` is not a real `MM-DD` month-day, or is `02-29` | A record year that starts on a day a common year does not hold would not exist in most years. |
| `missing_day_limit`, `synthetic_years` or `draw_limit` is not a positive integer, or `reserve` is not a finite number of at least `0`, or `count_route` is not text | A limit no rule can honour names no run, and a route that is not text names no registry entry. |
| `[event_occurrence_modelling]` carries a key the form does not name | A setting its writer believes is live while nothing reads it. |
| A route value is outside the two its field names | The value selects which of the two forms the run calls, so a third value selects neither. |
| `pvalue_thresholds` is not exactly two numbers, each strictly between `0` and `1`, the first less than the second | The pair are the levels below which a fit is accepted and above which it is rejected, so no other pair accepts a fit. |
| `bootstrap_replicates` is not a positive integer, or `calibration_finalists` is present and is not one | A replicate count no rule can draw with names no bootstrap, and a finalist count below one calibrates nothing. |
| `[marginal_distribution_fitting]` carries a key the form does not name | A setting its writer believes is live while nothing reads it. |
| A `[pre_refactor_pairs]` entry names one of the two route pairs | The route field already states that pair's side, and two statements of one choice would let one of them win silently. |
| `pre_refactor_method` is present but is not `true` or `false` | The field states a choice, and a value of another kind is no choice. |
| A `[pre_refactor_pairs]` side is neither `pre_refactor` nor `current` | A pair has exactly two sides, so a third value selects no function. |
| A `[pre_refactor_pairs]` key names no pair the toolkit registers | The override would switch nothing while the run reported it had switched it. |
| `[version_stacking] rerun_rules` is not a list of non-empty rule names, or `allow_mixed_versions` is not `true` or `false` | A rule is named by non-empty text, and a flag that is not a boolean names neither choice. |
| `[dependence_modelling] candidate_grid` is empty, repeats a setting, or holds an entry that is not a table of the four fit controls with an in-set value | An empty grid compares nothing, and a repeated setting would be fitted and tested twice for one model. |
| `[judgement] automatic_selection` is present but is not non-empty text | It names a procedure, so an empty name names nothing. |
| `[judgement] review` is present but is not `true` or `false` | It turns the review stop on or off, so a value of another kind selects neither. |

The revision declaration refuses the same two shape defects — a file that is not TOML, and a key or
`rule` the form does not name — plus a `commit` that is not forty lowercase hexadecimal characters
and a `tag` that is present but empty.

## The entry form

The file above states every value in one place, so a second machine repeats the values it shares with
the first. The **entry form** states each value once, in the file that varies with it, and the loader
composes the file above from three of them. `MainConfiguration.load(path)` reads the form from the file's
`rule`: `main-configuration:1` is read as described above, and `run-entry:1` is composed.

| File | Form | Holds | Lives at |
|---|---|---|---|
| Machine file | `machine:1` | `mode`, `[local]`, `[slurm]` and a `[bindings]` table that is a complete `path-bindings:1` document | one per machine, in the estate |
| Run definition | `run-definition:1` | every other value the form names, including `project` and `seed` | `{domain}/{project}/run.toml` |
| Run entry | `run-entry:1` | three relative pointers and nothing else | `{domain}/{project}/machines/{machine}.toml` |

The entry's three keys are `estate`, the estate root relative to the entry's own directory; `machine`,
the machine file relative to the estate root; and `run`, the run definition relative to the entry's
directory. Each is refused when empty or absolute, so no tracked file holds an absolute estate path and
moving an estate edits nothing. The command's one argument is the entry's path, and the root comes from
that file and from nothing ambient. The machine file holds no estate root: it is refused as carrying a key
outside its closed set.

A machine's value that is not a binding (`mode`, `[local]`, `[slurm]`) lives in the machine file, and a
run value lives in the run definition. A key one file holds that belongs to the other is refused naming the
file that holds it, so a value is never stated twice. The loader reads the machine file's bindings through
`load_bindings`, which accepts a `machine:1` file as well as a `path-bindings:1` one and passes only the
`[bindings]` table to the resolver, so every reader of bindings is unchanged.

The composition binds the run to the entry's own project before any declaration is read. It is refused,
naming the file, when the run definition's `project` is not `{domain}.{project}` of the entry's directory
relative to the estate root, or when the machine file binds `{project}.project_directory` to any
directory but the entry's own project directory, or binds it nowhere. The revision gate reads
`toolkit_revision.toml` from that bound directory, so a project without a declaration cannot read
another project's.

```toml
# {domain}/{project}/machines/{machine}.toml
rule = "run-entry:1"
estate = "{the estate root, relative to this file}"
machine = "{the machine file, relative to the estate root}"
run = "{the run definition, relative to this file}"
```

A second machine adds its machine file and one entry per project it runs, and copies no value.

## The operator step

1. **Locate the estate root** on this machine.

2. **Create the configuration file** wherever the estate keeps this machine's run configurations,
   and write the fields above. The skeleton below is the shape, with every value a placeholder
   rather than a value.

3. **Create the binding document** the `bindings` field names, beneath the estate root, following
   [Estate Bindings](estate-bindings.md).

4. **Declare the new files in the estate repository, in the same commit.** The estate's layout rule
   cannot see a file that is undeclared inside a directory that already has a row, so an undeclared
   configuration is invisible to the estate's own test and the omission is silent.

5. **Declare the revision** the run must execute, in the project's `toolkit_revision.toml`, and
   check the toolkit out at exactly that commit with a clean tree before starting.

A second machine repeats steps 2 to 5 with its own values and edits no other machine's file.

## A skeleton

Every value is a placeholder. The `[slurm]` table and the tables its HPC modes require are shown; a
`local` run writes `[local]` instead, and an HPC run writes the request tables its own mode reads.

```toml
rule = "main-configuration:1"
estate_root = "{the absolute path of this machine's estate directory}"
bindings = "{the binding document's path, relative to estate_root}"
project = "{domain}.{project}"
mode = "{local | batch_job | 1_job_many_srun_tasks}"
seed = {a non-negative integer}
pre_refactor_method = {true or false, or omit the key}

[marginal_distribution_fitting]
fit_metric_set = "{legacy-scales | real-space-likelihood}"
gof_pvalue_calibration = "{legacy-screen | parametric-bootstrap}"
pvalue_thresholds = [{a number strictly between 0 and 1}, {a strictly larger one}]
bootstrap_replicates = {a positive integer, or omit the key}
calibration_finalists = {a positive integer, or omit the key}

[event_occurrence_modelling]
year_start = "{MM-DD, not 02-29}"
missing_day_limit = {a positive integer}
synthetic_years = {a positive integer}
reserve = {a number of at least 0}
draw_limit = {a positive integer}
count_route = "{a count route name, or omit the key}"

[judgement]
automatic_selection = "{the procedure name, or omit this table}"
review = {true or false, default false}

[local]
cores = {a positive integer, for mode = "local"}

[slurm]
partition = "{the partition name}"
account = "{the account the jobs bill to}"
jobs = {a positive integer, for mode = "batch_job"}

[slurm.default]
cpus = {a positive integer}
memory_mb = {a positive integer, megabytes}
time_minutes = {a positive integer, minutes}

[slurm.rows.{a graph row name}]
cpus = {a positive integer, only for a row that can use several CPUs}
memory_mb = {a positive integer, megabytes}
time_minutes = {a positive integer, minutes}

[slurm.allocation]
cpus = {a positive integer, the allocation's CPUs}
memory_mb = {a positive integer, the allocation's megabytes}
time_minutes = {a positive integer, the allocation's minutes}
engine_cpus = {a positive integer less than cpus, kept for the engine}
engine_memory_mb = {a positive integer less than memory_mb, kept for the engine}

[slurm.engine]
cpus = {a positive integer}
memory_mb = {a positive integer, megabytes}
time_minutes = {a positive integer, minutes}

[pre_refactor_pairs]
"{a registered pair identifier}" = "{pre_refactor | current}"

[version_stacking]
rerun_rules = ["{a rule name to rebuild}"]
allow_mixed_versions = {true or false}

[[dependence_modelling.candidate_grid]]
selection_criterion = "{loglik | aic | bic}"
parametric_method = "{mle | itau}"
tree_criterion = "{tau | hoeffd | rho | mcor}"
select_trunc_lvl = {true or false}
conditioning_set = ["{a statistic name, only with select_trunc_lvl = false}"]
```

The `[[dependence_modelling.candidate_grid]]` entries are optional as a whole: omit the table to compare
the legacy grid of 48 settings, or write one entry per setting to compare.

## The timeseries-synthesis row settings

`[timeseries_synthesis]` also carries three scalar settings beside its decision tables. `diagnostic_record`
(a boolean, off when absent) writes `synthesis_diagnostic.nc` beside the row's two outputs and removes an old
diagnostic file when it is off. `vertical_datum` and `tidal_epoch` are non-empty text, required when the row
runs, and are carried on the row's published water-level variables.
