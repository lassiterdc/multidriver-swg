"""The configuration page's field reference is rendered from the classes that read the fields.

The page states the form a run configuration file must satisfy, and the code states the same facts
beside each field as an attribute docstring. A hand-kept table repeated those facts, so the two drifted
the first time a field was added to one and not the other; the page now renders one directive per
configuration class, and this module holds that rendering to the code: every class is rendered, each
class's `members:` list is exactly its fields, every listed field carries a description beside it, and
each class's fields are the key set its loader accepts.

The last point keeps the retired table's strongest property. A field documented and not read is an
operator writing a value a run silently ignores, which is the defect the loader's unnamed-key refusal
prevents at the file and the class/key pairing prevents at the page.

Griffe reads the module statically from `src`, so the check never imports the package and never runs
whatever an import would do; the loader's key tuples come from the module itself, because they are the
acceptance the page has to match.
"""

from __future__ import annotations

import re
from pathlib import Path

import griffe

from multidriver_swg.run_configuration import main_configuration

REPOSITORY = Path(__file__).resolve().parents[2]
PAGE = REPOSITORY / "docs" / "main-configuration.md"
SOURCE = REPOSITORY / "src"
MODULE = "multidriver_swg.run_configuration.main_configuration"

# Each class the page renders and the closed key set the loader reads for it. One field list has two
# readers — the directive that renders it and the tuple that admits it — and this map is the pairing
# the page cannot state without the code.
LOADER_KEY_SETS = {
    "MainConfiguration": main_configuration._TOP_LEVEL_KEYS,
    "JudgementConfiguration": main_configuration._JUDGEMENT_KEYS,
    "LocalConfiguration": main_configuration._LOCAL_KEYS,
    "SlurmConfiguration": main_configuration._SLURM_KEYS,
    "MarginalDistributionFittingConfiguration": main_configuration._MARGINAL_DISTRIBUTION_FITTING_KEYS,
    "VersionStackingConfiguration": main_configuration._VERSION_STACKING_KEYS,
    "DependenceModellingConfiguration": main_configuration._DEPENDENCE_MODELLING_KEYS,
}

DIRECTIVE = re.compile(r"^:::\s+(?P<target>\S+)\s*$")
MEMBER_ITEM = re.compile(r"^-\s+(?P<name>[^\s,]+)\s*$")


def _load() -> griffe.Module:
    """Return the configuration module as Griffe reads it from `src`, without importing it."""
    return griffe.load(MODULE, search_paths=[str(SOURCE)], resolve_aliases=False, resolve_external=False)


# The module as Griffe reads it, loaded once when this file is collected. A load parses the module and
# resolves its names, which costs most of a tenth of a second; a test that loaded it again per check
# would spend its budget on the parser and be refused as slow for a reason that is not the check's.
TREE = _load()


def _directive_blocks(text: str) -> list[tuple[str, list[str]]]:
    """Return each directive's target and the indented option lines written beneath it.

    A block runs from its `:::` line to the next directive or the next non-indented line, which is the
    form mkdocstrings documents: options are indented under the directive and a page's prose resumes at
    column zero.
    """
    blocks: list[tuple[str, list[str]]] = []
    collecting = False
    for line in text.splitlines():
        matched = DIRECTIVE.match(line)
        if matched is not None:
            blocks.append((matched.group("target"), []))
            collecting = True
            continue
        if not collecting:
            continue
        if not line.strip():
            continue
        if not line[:1].isspace():
            collecting = False
            continue
        blocks[-1][1].append(line)
    return blocks


def _members(option_lines: list[str]) -> tuple[str, ...]:
    """Return the names a directive's `members:` option lists, in block form or on the option's line."""
    for index, line in enumerate(option_lines):
        if line.strip() != "members:" and not line.strip().startswith("members:"):
            continue
        inline = line.split("members:", 1)[1].strip()
        if inline:
            return tuple(name.strip() for name in inline.strip("[]").split(",") if name.strip())
        indent = len(line) - len(line.lstrip())
        names: list[str] = []
        for option in option_lines[index + 1 :]:
            stripped = option.strip()
            if not stripped:
                continue
            if len(option) - len(option.lstrip()) <= indent:
                break
            matched = MEMBER_ITEM.match(stripped)
            if matched is not None:
                names.append(matched.group("name"))
        return tuple(names)
    return ()


def _rendered_classes() -> dict[str, tuple[str, ...]]:
    """Return each configuration class the page renders, with the field names its directive lists."""
    rendered: dict[str, tuple[str, ...]] = {}
    for target, option_lines in _directive_blocks(PAGE.read_text(encoding="utf-8")):
        if not target.startswith(f"{MODULE}."):
            continue
        rendered[target.rsplit(".", 1)[-1]] = _members(option_lines)
    return rendered


def _field_names(module: griffe.Module, class_name: str) -> list[str]:
    """Return the fields a configuration class declares, read from its annotated attributes."""
    return [name for name, member in module[class_name].members.items() if member.is_attribute]


def test_the_page_renders_every_configuration_class_once():
    """Property: the page carries exactly one directive per configuration class, and no other class.

    Class: REGRESSION — the page carried one hand-written table and no directive before this change, so
    the first assertion reds on that tree. The plausible wrong form is a page that renders only the
    classes whose tables an author remembered.
    Why it is required: a class the page omits has no field reference at all, and a class rendered twice
    shows two field lists an operator has to reconcile.
    Killed by: deleting a directive or pointing one at a class the loader does not read.
    Second correct implementation: the five directives in another order; the comparison is over the set
    of class names, with both counts in the failure message.
    """
    targets = [target for target, _ in _directive_blocks(PAGE.read_text(encoding="utf-8"))]
    rendered = [target.rsplit(".", 1)[-1] for target in targets if target.startswith(f"{MODULE}.")]

    assert sorted(rendered) == sorted(LOADER_KEY_SETS), (
        f"the page renders {len(rendered)} configuration directive(s) "
        f"({', '.join(sorted(rendered))}); the form has {len(LOADER_KEY_SETS)} classes "
        f"({', '.join(sorted(LOADER_KEY_SETS))})"
    )


def test_each_rendered_class_lists_exactly_the_fields_it_declares():
    """Property: each directive's `members:` list names exactly the fields its class declares.

    Class: REGRESSION — the pre-change page carries no directive, so the non-empty guard reds there.
    The plausible wrong form is a list written from the old table, which names a table rather than its
    fields and misses the fields the table spelled inside one row.
    Why it is required: the directive renders only the members it lists, so an omitted field is a
    documented form the page silently drops, and a name the class does not declare renders nothing
    while reading as documented.
    Killed by: adding a field to a class without its list entry, or a list entry naming a name the
    class does not declare.
    Second correct implementation: the same names in another order; the message carries both counts.
    """
    rendered = _rendered_classes()
    assert rendered, "the page renders no configuration class"

    module = TREE
    for class_name, listed in rendered.items():
        fields = _field_names(module, class_name)
        assert len(listed) == len(fields) and set(listed) == set(fields), (
            f"{class_name}: the page lists {len(listed)} field(s) ({', '.join(listed)}); "
            f"the class declares {len(fields)} ({', '.join(fields)})"
        )


def test_every_listed_field_carries_a_description_beside_it():
    """Property: each field a rendered class lists has an attribute docstring in the source.

    Class: REGRESSION — the directive is new, so no field is listed on the pre-change page and the
    non-empty guard reds there. The plausible wrong form is a directive whose list is right and whose
    fields have no docstring, which renders a field name and nothing about it.
    Why it is required: the directive renders the attribute docstring, so a field without one is a row
    of the operator's contract that states no form, no requirement and no reader.
    Killed by: deleting one field's attribute docstring, or moving it back into the class docstring.
    Second correct implementation: any non-empty description; presence is asserted, never wording.
    """
    rendered = _rendered_classes()
    assert rendered, "the page renders no configuration class"

    module = TREE
    undocumented = [
        f"{class_name}.{name}"
        for class_name, listed in rendered.items()
        for name in listed
        if name in module[class_name].members and module[class_name][name].docstring is None
    ]

    assert undocumented == [], f"no description is written beside: {', '.join(undocumented)}"


def test_the_walk_checks_every_field_the_rendered_classes_declare():
    """Property: the walk reaches every field of every rendered class, and the run reports the count.

    Class: REGRESSION — the page renders no class on the pre-change tree, so the declared total is zero
    and the non-empty guard reds there. The plausible wrong form is a walk that counts directive
    targets and never their lists, which reports five checked fields where the classes declare
    twenty-one.
    Why it is required: a completeness check that stops early reads as complete while checking a part,
    so the count it prints is the evidence a reader has that it walked the whole form.
    Killed by: a walk that returns after one class, or that counts a class's fields without reading its
    list.
    Second correct implementation: any walk that reaches every listed class; the total is derived from
    the directives and the classes, never from a literal.
    """
    rendered = _rendered_classes()
    assert rendered, "the page renders no configuration class"

    module = TREE
    checked = 0
    for class_name, listed in rendered.items():
        for name in listed:
            assert name in module[class_name].members, f"{class_name} declares no field named `{name}`"
            checked += 1
    declared = sum(len(_field_names(module, class_name)) for class_name in rendered)

    print(f"{checked} field(s) checked over {len(rendered)} class(es)")
    assert checked >= declared, f"the page lists {checked} field(s); its classes declare {declared}"


def test_each_class_field_set_is_the_loader_key_tuple():
    """Property: the fields a class declares are exactly the keys the loader accepts for it.

    Class: NEW CAPABILITY — the two sides agree today, so there is no pre-change red. The plausible
    wrong implementation is a field added to a class and not to its tuple, or a tuple entry left behind
    by a removed field; the assertion reds under either.
    Why it is required: the loader refuses a key outside its tuple, so a field missing from the tuple is
    a value the page documents and the loader rejects, and a tuple entry with no field is one it accepts
    and then never reads.
    Killed by: changing either side alone.
    Second correct implementation: the same names in any order; each side alone is named in the message.
    """
    module = TREE
    for class_name, keys in LOADER_KEY_SETS.items():
        fields = set(_field_names(module, class_name))
        only_fields = sorted(fields - set(keys))
        only_keys = sorted(set(keys) - fields)
        assert not only_fields and not only_keys, (
            f"{class_name}: fields the loader does not read: {only_fields}; accepted keys with no field: {only_keys}"
        )
