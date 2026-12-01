# Contributing

## Set up the environment

[docs/installation.md](docs/installation.md) creates the environment and installs the package in
editable mode, with the extra that builds the documentation. Use that install for every change you
make here: the test suite and the documentation build both run from it.

## One `HISTORY.md` entry per change

`HISTORY.md` is the changelog a reader of a release reads, so a change is not finished until it is
written there. One change adds one bullet, and the bullet goes under `## [Unreleased]`, never under
a released version:

- `### Added` holds a change that adds something: a behaviour, a command, a page, a test, a file.
- `### Removed` holds a change that takes something away, and the bullet names what went and what
  stands in its place.

Write the bullet for a reader who has not opened the diff: what the toolkit does now that it did
not do before, in the present tense, naming the file, command or function the change is about.

## Build the documentation before you push

The site is built with `--strict`, so a warning is a failure rather than a line in the log: a link
to a page that does not exist, an anchor that resolves to nothing, or a reference a plugin cannot
read stops the build.

```bash
python -m mkdocs build --strict
```

An exit status of 0 is the only passing result. Fix the page or `mkdocs.yml` that the warning names;
do not silence the warning.
