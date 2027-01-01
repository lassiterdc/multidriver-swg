"""The rule table of a run whose configuration names a design: `GRAPH` with the design branch's edges stated from the design.

`graph.GRAPH` is the table for a run that configures no design-storm target: its sampler row reads nothing. `build_graph`
takes a `SamplingConfig` and returns the same table with the branch's edges computed from `resolve_target_reads`:

- the sampler row reads the UNION of the targets' resolved read sets, each read mapped to the artifact that holds it
  (`row.read_artifacts`): the marginal fits, the occurrence record, the observed donor index under `observed_event_rescaling`
  and one copula file per copula identifier;
- a copula file is an output of `dependence_modelling`, which publishes each identifier to a file of its own, so that row
  declares one output per identifier beside its fixed two;
- the synthesis row reads the sampler's vector files and, under `observed_event_rescaling`, the observed record,
  predicted tide, donor index and event set;
- the publisher row reads the five outputs of the branch's other rows and the same union.

A copula identifier that is not a plain file name, or that names an output of the branch, is refused. No generator row is an
ancestor of any row of the branch (`GENERATOR_ROWS`), because the catalog is built from fitted levels and not from a sample.
"""

from __future__ import annotations

from dataclasses import replace

from multidriver_swg.monte_carlo_design_storms import row
from multidriver_swg.monte_carlo_design_storms.sampling_config import SamplingConfig
from multidriver_swg.workflow.graph import GRAPH, GraphLookupError, RuleSpec

DESIGN_SAMPLER_ROW = "monte_carlo_design_storms"
DESIGN_SYNTHESIS_ROW = "timeseries_synthesis_design"
DESIGN_PUBLISHER_ROW = "boundary_condition_output_design"
DESIGN_ROWS = (DESIGN_SAMPLER_ROW, DESIGN_SYNTHESIS_ROW, DESIGN_PUBLISHER_ROW)
DEPENDENCE_ROW = "dependence_modelling"
DONOR_INDEX = row.DONOR_INDEX_ARTIFACT
# Beside the donor index, what a rescaled observed storm is composed from.
RESCALING_READS = ("observed_record.json", "observed_tide.json", "event_set.json")

# The rows whose products are the generator's: they draw synthetic event sets from the joint model.
GENERATOR_ROWS = (
    "event_occurrence_candidates",
    "timeseries_synthesis",
    "event_frequency_labelling",
    "boundary_condition_output",
    "generator_validation",
)


def _plain_file_name(name: str) -> bool:
    return bool(name) and name not in (".", "..") and "/" not in name and "\\" not in name


def build_graph(sampling: SamplingConfig | None) -> tuple[RuleSpec, ...]:
    """Return `GRAPH` with the design branch's edges stated from `sampling`; `GRAPH` itself for `None`."""
    if sampling is None:
        return GRAPH
    rows = {rule.name: rule for rule in GRAPH}
    union = row.read_artifacts(sampling)
    declared = {output for rule in GRAPH for output in rule.outputs}
    fixed_reads = {row.FITS_ARTIFACT, row.OCCURRENCE_ARTIFACT, row.DONOR_INDEX_ARTIFACT}
    copulas = tuple(name for name in union if name not in fixed_reads)
    for name in copulas:
        if not _plain_file_name(name) or name in declared:
            raise GraphLookupError(
                f"the read {name!r} is not a copula file the graph can declare: a copula identifier is a plain file "
                "name that no row's output carries"
            )
    donor = DONOR_INDEX in union
    sampler, synthesis, publisher = (rows[name] for name in DESIGN_ROWS)
    changed = {
        DEPENDENCE_ROW: replace(rows[DEPENDENCE_ROW], outputs=(*rows[DEPENDENCE_ROW].outputs, *copulas)),
        DESIGN_SAMPLER_ROW: replace(sampler, reads=union),
        DESIGN_SYNTHESIS_ROW: replace(
            synthesis, reads=(*synthesis.reads, *((*RESCALING_READS, DONOR_INDEX) if donor else ()))
        ),
        DESIGN_PUBLISHER_ROW: replace(publisher, reads=(*publisher.reads, *union)),
    }
    return tuple(changed.get(rule.name, rule) for rule in GRAPH)


__all__ = ["DESIGN_ROWS", "DESIGN_SAMPLER_ROW", "DONOR_INDEX", "GENERATOR_ROWS", "build_graph"]
