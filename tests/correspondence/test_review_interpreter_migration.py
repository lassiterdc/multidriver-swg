"""Reviewer tests of the interpreter migration's judgement of a `rounding` unit (DR-10).

DR-10: the migration exits 1 "when a `rounding` unit's largest move exceeds that unit's own bound, or when a
`rounding` unit's move is not confined to numbers: its structure (leaf paths, shapes, dtypes), its missing-value
pattern or the non-number text of any text leaf differs". Every one of the 12 `rounding` units of the record
stores an `xarray.Dataset`, and the store keeps each variable's dimension names and attrs, the dataset's attrs,
and a data array's coordinates (`value_codec`).
"""

import numpy as np
import pytest
import xarray as xr

from tests.correspondence import compare, reference_values

pytestmark = pytest.mark.state_check

TWELVE_MOVED = float(12.0 + 1000 * np.spacing(12.0))


@pytest.mark.parametrize(
    ("stored", "recomputed"),
    [
        (
            xr.Dataset({"fit": ("sample", [1.0, 2.0])}),
            xr.Dataset({"fit": ("quantile", [1.0, 2.0])}),
        ),
        (
            xr.Dataset({"fit": ("sample", [1.0, 2.0])}, attrs={"distribution": "gev"}),
            xr.Dataset({"fit": ("sample", [1.0, 2.0])}, attrs={"distribution": "gumbel"}),
        ),
        (
            xr.DataArray([1.0], coords={"x": [12.0]}, dims="x"),
            xr.DataArray([1.0], coords={"x": [TWELVE_MOVED]}, dims="x"),
        ),
    ],
    ids=["a variable's dimension renamed", "a dataset attr's text changed", "a coordinate moved 1000 ulp"],
)
def test_a_rounding_unit_whose_exact_move_the_characterisation_cannot_see_is_refused(stored, recomputed):
    """Property: a value `compare.Exact` refuses is never admitted as a `rounding` move with no figure behind it.

    Class: a stored value and a recomputed one that differ only in what `characterise` does not walk (dimension
    names, attrs, a data array's coordinates), judged under a 1 ulp `rounding` entry. Why it is required: the
    record's bound and its "confined to numbers" rule are the only things that keep an unlisted kind of move a
    refusal; a move the characterisation reports as empty passes both vacuously, so a renamed dimension, a
    changed label or a coordinate 1000 ulp away is rewritten into the store as rounding. Killed by: admitting a
    `rounding` unit whose characterisation is empty although the values differ. Second correct implementation:
    walking dims, attrs and coordinates as leaves, or refusing any Exact difference that leaves no figure, passes.
    """
    assert not compare.Exact().admits(stored, recomputed)
    movement = reference_values.characterise(stored, recomputed)
    assert reference_values._judge({"class": "rounding", "bound_ulp": 1}, movement)


def _assert_migration_refuses_structure(tmp_path, monkeypatch, capsys, stored, lift_imports, expression):
    from tests.correspondence import lift, value_codec
    from tests.correspondence.test_reference_values import DECLARATION, RUNNING, _build, _declaration, _entry

    root = _build(tmp_path, monkeypatch)
    declaration_path = root / lift.LIFTS / "sys_a.py"
    declaration_path.write_text(
        lift_imports + "\n" + DECLARATION.format(extra="").replace('ns["y"]', expression),
        encoding="utf-8",
    )
    declaration = _declaration(root)
    descriptor = reference_values.store(declaration, stored)
    payload = descriptor.with_suffix(".npz")
    descriptor.write_text(
        descriptor.read_text(encoding="utf-8").replace(f'python = "{RUNNING}"', 'python = "2.7.1"'),
        encoding="utf-8",
    )
    (root / reference_values.MIGRATION_RECORD).write_text(
        f'source_interpreter = "2.7.1"\ntarget_interpreter = "{RUNNING}"\n\n'
        + _entry("rounding", "bound_ulp = 1").format(system=descriptor.parent.name),
        encoding="utf-8",
    )
    descriptor_before, payload_before = descriptor.read_bytes(), payload.read_bytes()
    assert not compare.Exact().admits(value_codec.decode(payload_before), lift.run_lift(declaration))

    status = reference_values.main(root)
    output = capsys.readouterr().out
    identifies_unit = "mod.py:1-3" in output or descriptor.stem in output
    descriptor_unchanged = descriptor.read_bytes() == descriptor_before
    payload_unchanged = payload.read_bytes() == payload_before
    assert (status, identifies_unit, descriptor_unchanged, payload_unchanged) == (1, True, True, True)


def test_migration_refuses_a_changed_dataset_categorical_dtype(tmp_path, monkeypatch, capsys):
    """A changed set of categories is a changed logical dtype, even if the observed data are identical."""
    import pandas as pd

    stored = xr.Dataset({"fit": ("sample", pd.Categorical(["a", "b"], categories=["a", "b", "c"]))})
    _assert_migration_refuses_structure(
        tmp_path,
        monkeypatch,
        capsys,
        stored,
        "import pandas as pd\nimport xarray as xr",
        'xr.Dataset({"fit": ("sample", pd.Categorical(["a", "b"], categories=["a", "b", "d"]))})',
    )


def test_migration_refuses_a_renamed_series_index(tmp_path, monkeypatch, capsys):
    """Renaming an index is not rounding, even if its labels and all data values are unchanged."""
    import pandas as pd

    stored = pd.Series([1.0], index=pd.Index([0], name="sample"))
    _assert_migration_refuses_structure(
        tmp_path,
        monkeypatch,
        capsys,
        stored,
        "import pandas as pd",
        'pd.Series([1.0], index=pd.Index([0], name="quantile"))',
    )


def test_migration_admits_a_float_index_move_at_its_rounding_bound(tmp_path, monkeypatch, capsys):
    """A one-ULP change to a numeric index value is rounding, not a change in index structure."""
    import pandas as pd

    from tests.correspondence import lift, value_codec
    from tests.correspondence.test_reference_values import DECLARATION, RUNNING, _build, _declaration, _entry

    root = _build(tmp_path, monkeypatch)
    (root / lift.LIFTS / "sys_a.py").write_text(
        "import pandas as pd\n"
        + DECLARATION.format(extra="").replace('ns["y"]', 'pd.Series([1.0], index=pd.Index([12.0], name="sample"))'),
        encoding="utf-8",
    )
    declaration = _declaration(root)
    stored = pd.Series([1.0], index=pd.Index([np.nextafter(12.0, np.inf)], name="sample"))
    descriptor = reference_values.store(declaration, stored)
    descriptor.write_text(
        descriptor.read_text(encoding="utf-8").replace(f'python = "{RUNNING}"', 'python = "2.7.1"'),
        encoding="utf-8",
    )
    (root / reference_values.MIGRATION_RECORD).write_text(
        f'source_interpreter = "2.7.1"\ntarget_interpreter = "{RUNNING}"\n\n'
        + _entry("rounding", "bound_ulp = 1").format(system=descriptor.parent.name),
        encoding="utf-8",
    )
    recomputed = lift.run_lift(declaration)
    assert not compare.Exact().admits(stored, recomputed)

    status = reference_values.main(root)
    assert status == 0, capsys.readouterr().out
    assert f'python = "{RUNNING}"' in descriptor.read_text(encoding="utf-8")
    assert compare.Exact().admits(value_codec.decode(descriptor.with_suffix(".npz").read_bytes()), recomputed)
