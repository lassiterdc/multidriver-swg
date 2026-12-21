"""The row adapters of the interactive-decision-support system, one module per judgement row.

A judgement row names its adapter as `"{module}:{object}"` in its `adapter` field, and `resolve_adapter` imports it only when
a view body runs. An adapter answers the two methods of `CandidateAdapter`. It may also carry `auxiliary_records`, the
names of input records it reads only to draw figures and that the page does not list as evidence, and `figures(records)`,
the files it draws as a mapping of file name to content, which `write_view` writes under the view's `figures/` directory.
"""
