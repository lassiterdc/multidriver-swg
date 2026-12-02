# Tutorial

This tutorial runs the worked example from a clean clone to the record the run closes with. It needs a
clone of the toolkit and Python, and no estate, no private data and no configuration of your own. If the
toolkit is not installed yet, follow [Installation](installation.md) first.

The example reads a fixture of 5<!-- corpus-number: fixture-tables --> small rainfall and water-level
tables that ships beside it, and it writes everything it produces into one destination directory, so a
run of it can be deleted without touching the clone.

## Prepare the destination outside the clone

Run the setup step from the root of your clone, naming the directory to prepare. The directory has to
be outside the clone, because the run's gate reads the clone's own cleanliness: a run prepared inside
it would refuse on the files the example itself wrote.

<!-- corpus-run -->
```bash
python examples/worked_example/setup.py ../example
```

The step writes the main configuration, the binding document that resolves the project's three path
keys, the run output directory, a copy of the fixture beneath the project directory, and the revision
declaration naming the commit that runs it, printing every path it writes. It refuses a destination
inside the clone, a destination whose absolute path carries a shell placeholder, and a fixture whose
bytes no longer match the digests recorded beside it, naming what it refused.

The configuration it writes names one seed, 1<!-- corpus-number: run-seed -->, and every draw a run
makes is derived from that seed, so a run of the example replays exactly.

## Run the example

The configuration is the command's only argument:

<!-- corpus-run -->
```bash
python -m multidriver_swg.workflow ../example/config/run.toml
```

The command prints the engine's progress and ends in one of three bands: 0<!-- corpus-number: exit-completed -->
when the run completed, 3<!-- corpus-number: exit-engine-failed --> when the engine started and the run
did not complete, and 2<!-- corpus-number: exit-refused --> when the command refused to start. A
completed run of the example ends in the first band. The same command is installed as
`multidriver-swg`, so `multidriver-swg ../example/config/run.toml` runs this configuration too once the
toolkit is installed. The configuration's fields are covered in
[Main Configuration](main-configuration.md), and the document it points at in
[Estate Bindings](estate-bindings.md).

## Read the end-of-run record

A completed run ends with one directory in its run output, `../example/run/end_of_run/record`. Its
`provenance.json` names every system whose output the run used and every rule that ran in this
invocation, with the identity each producing rule left beside its outputs. This example has no selection
and stops before final selection, running 6<!-- corpus-number: invocation-rules --> rules over
4<!-- corpus-number: executed-systems --> systems. Its record names only the systems of the targets it built.

The run output also holds `run_start.json`, the configuration the run started with, and `report.html`,
the report the engine built from the outputs its rules flagged as report items. Deleting the
destination removes the record with everything else, and the next run of the same configuration
rebuilds whatever the destination no longer holds.

<!-- corpus-value: fixture-tables = python3 -c 'import pathlib; print(len(list(pathlib.Path("../example/projects/example/fixture").glob("*.csv"))))' -->
<!-- corpus-value: run-seed = python3 -c 'import json; print(json.load(open("../example/run/run_start.json"))["seed"])' -->
<!-- corpus-value: invocation-rules = python3 -c 'import json; print(len(json.load(open("../example/run/end_of_run/record/provenance.json"))["invocation_rules"]))' -->
<!-- corpus-value: executed-systems = python3 -c 'import json; print(len(json.load(open("../example/run/end_of_run/record/provenance.json"))["exercised_systems"]))' -->
<!-- corpus-value: exit-completed = python3 -c 'from multidriver_swg.workflow.cli import EXIT_COMPLETED; print(EXIT_COMPLETED)' -->
<!-- corpus-value: exit-engine-failed = python3 -c 'from multidriver_swg.workflow.cli import EXIT_ENGINE_FAILED; print(EXIT_ENGINE_FAILED)' -->
<!-- corpus-value: exit-refused = python3 -c 'from multidriver_swg.workflow.cli import EXIT_REFUSED; print(EXIT_REFUSED)' -->
