"""The row adapters of the interactive-decision-support system, one module per judgement row.

A judgement row names its adapter as `"{module}:{object}"` in its `adapter` field, and `resolve_adapter` imports it only when
a view body runs. An adapter answers the two methods of `CandidateAdapter`. It may also carry `auxiliary_records`, the
names of input records it reads only to draw figures and that the page does not list as evidence. An adapter names its
figures through `figure_names` and imports no drawing code: the files are drawn by the row's renderer, which
`resolve_renderer` imports when the view body runs.
"""
