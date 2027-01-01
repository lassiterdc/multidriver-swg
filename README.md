# Multi-Driver Stochastic Weather Generator

Stochastic weather generator producing multi-driver flood forcing (rainfall + storm surge + tidal phase) by resampling and rescaling historic events to match randomly generated event statistics.

## Installation

```bash
pip install multidriver-swg
```

> **Note**: The only release on PyPI is 0.1.0, uploaded on 2026-03-01. It predates this source tree (version `0.2.0.dev0`) and declares the MIT licence, not the AGPL-3.0-or-later licence described below. To use the code this README describes, install from source as shown in [docs/installation.md](docs/installation.md).

## Quick start

```python
import multidriver_swg
```

The package does not yet contain the weather generator described above. Its public surface is the twenty-two modules and subpackages the root `multidriver_swg.__all__` declares: `archive_form`, `boundary_condition_output`, `combined_event_identification`, `conformance`, `dependence_modelling`, `dispatch`, `divergence_ledger`, `divergence_report`, `event_frequency_assessment`, `event_occurrence_modelling`, `generator_validation`, `interactive_decision_support`, `marginal_distribution_fitting`, `method_attribution`, `monte_carlo_design_storms`, `observed_record_assembly`, `pairs`, `run_configuration`, `side_record`, `timeseries_synthesis`, `workers` and `workflow`. `workers` is the helper that runs the parts of one row in parallel processes. Its two submodules record how new code relates to the pre-refactor scripts, which were removed from the default branch and remain at the tag `legacy-corpus-1` (commit `60fd001892c637d7cbda2d0229e2fac0ae5ccb64`): `multidriver_swg.pairs` pairs each new function with the legacy function it replaces (`pair_side`, `registered_pairs`), and `multidriver_swg.divergence_ledger` reads and checks the record of deliberate departures from legacy behaviour (`load`, `validate`). The subpackage `multidriver_swg.observed_record_assembly` holds the declared form in which a rainfall or water-level record is delivered and the adaptors that put the five legacy files into it (`DeliveredProduct`, `read_legacy_product`, `to_record_units`), and the radar rainfall figure drawn from it. The subpackage `multidriver_swg.dependence_modelling` holds the joint dependence model of each event class: its saved form, fit, draws, diagnostics and the procedure that chooses its fit setting. The subpackage `multidriver_swg.generator_validation` holds the statistical tests the dependence model and the generator's validation share.

## Documentation

The site's pages follow a reader from an install to a run they can read:

- [Installation](docs/installation.md) gives the two routes: install the released library, or clone the repository to run the worked example.
- [Tutorial](docs/tutorial.md) walks the worked example from its setup step to its end-of-run record.
- [Main Configuration](docs/main-configuration.md) documents every field of the run configuration and the mode it selects.
- [API Reference](docs/api.md) lists every name the package publishes.

Full documentation at [ReadTheDocs](https://multidriver-swg.readthedocs.io/).

## Licence

The toolkit is licensed under the GNU Affero General Public License, version 3 or
any later version (AGPL-3.0-or-later; `LICENSE`).
That licence does not cover the MIT-licensed legacy corpora, which were removed
from the default branch and remain in the tree of the tag `legacy-corpus-1`,
commit `60fd001892c637d7cbda2d0229e2fac0ae5ccb64`: `_old_code_to_refactor/` and
`_old_code_to_refactor_flood_frequency/`.
The first corpus's 15 scripts and its `LICENSE` are
byte-identical copies of files of `stormy@c74c8a4`
(<https://github.com/lassiterdc/stormy>); its `README.md` and `NOTICE.md` are
not. One block of
`_old_code_to_refactor/_d_build_water_level_generator.py` is attributed to a third
party, whose notice is `_old_code_to_refactor/NOTICE.md`. Text copied from that
directory into the test tree carries the same MIT notice beside it, in
`tests/correspondence/extractions/LICENSE`, which also records the copyright
line of the flood-frequency corpus's `LICENSE`.

The flood-frequency corpus's three scripts and its `LICENSE` are byte-identical
copies from the revision pinned in the [corpus record](legacy_corpus_record.toml).

## Development

See [docs/installation.md](docs/installation.md) for creating the development environment and installing the package in editable mode.
