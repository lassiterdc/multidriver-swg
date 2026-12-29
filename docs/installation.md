# Installation

The toolkit installs two ways, and the route you take depends on what you want to do with it. Install the
released library to use the package from your own code: a project imports `multidriver_swg` and calls it.
Clone the repository at a released commit to run the worked example, because a run refuses a package
installed from a wheel and a checkout whose status is not empty, so the clone is the only checkout a run
accepts.

{toolkit_version_notice}

Both routes need Python 3.12 or newer, and the clone route needs `git`. The two routes are alternatives, so
follow the one you want: each creates its own virtual environment named `.venv`, the library route's in the
directory you run it from and the clone route's inside the clone.

## Install the released library

Create the environment, activate it, and install the release into it. The install names the version, so an
environment you rebuild later installs the version this page was built from.

<!-- corpus-run -->
```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install "multidriver-swg=={toolkit_version}"
```

The package's runtime dependencies — `numpy`, `pandas`, `matplotlib`, `scipy`, `scikit-learn`, `pyvinecopulib`, `snakemake`, `lmoments3`, `xarray`, `netCDF4`, `zarr`, `tomlkit`, `jsonschema`, `joblib` and `threadpoolctl` — install beside it.
`tomlkit` edits a main configuration file in place for the `apply` command and keeps the file's comments and layout.
`joblib` runs the split rows' units in worker processes, and `threadpoolctl` holds the row's own process and each worker to one numerical-library thread.
`lmoments3` supplies the L-moment estimates of the `lmoments` estimator option and is licensed GPL-3.0, which is compatible with this project's AGPL-3.0-or-later license.
The environment then holds the package and the `multidriver-swg` command, which starts a run from one main
configuration file. The activation line is the POSIX shell's; in PowerShell it is
`.venv\Scripts\Activate.ps1`.

## Clone the repository to run the worked example

Clone the released commit and install the clone rather than a copy of it, so the files a run reads are the
files in your clone:

<!-- corpus-run -->
```bash
git clone --branch v{toolkit_version} https://github.com/lassiterdc/multidriver-swg
cd multidriver-swg
python -m venv .venv
source .venv/bin/activate
python -m pip install --editable ".[docs]"
```

The editable install leaves the clone's own files where they are and puts the package on the environment's
path, which is what a run checks for. The `docs` extra installs the site's build tools beside the package,
so the same clone builds the page you are reading with `python -m mkdocs build --strict`. The
[tutorial](tutorial.md) takes the clone from here: it prepares the worked example's destination outside the
clone, runs the example, and reads the record the run closes with. Starting a run from a configuration of
your own is covered in [Usage](usage.md), and the fields a configuration carries in
[Main Configuration](main-configuration.md).
