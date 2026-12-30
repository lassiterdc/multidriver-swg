"""How each graph row does its work: split across workers, or in one process, with the measured times.

THE WORK OF A ROW. `SPLIT_ROWS` names every row whose work is split across workers, with its unit of work;
`SPLIT_ROW_TIMINGS` records each split row's measured one-CPU and four-CPU time;
`ONE_PROCESS_ROWS` names every other row with the time the worked example measured and why it runs in one
process. Every row of `GRAPH` is in exactly one of the two, and a split row's body hands its units to
`workers.map_units` with the CPUs `RuleContext.cpus` carries.
"""

from __future__ import annotations

#: The rows split into units of work, keyed by row name, with its unit of work: one part of
#: a row's work that waits for no other part and can go to a worker process.
SPLIT_ROWS: dict[str, str] = {
    "marginal_distribution_fitting": "one event type, statistic and candidate distribution",
}

#: The measured one-CPU and four-CPU times of each split row on the worked example, in seconds.
SPLIT_ROW_TIMINGS: dict[str, str] = {
    "marginal_distribution_fitting": (
        "worked example: 1 CPU 92.58 s (engine benchmark), 4 CPUs 44.06 s (direct row call)"
    ),
}

#: The rows that run in one process, keyed by row name, with the seconds the worked example measured and why
#: splitting does not shorten the row.
ONE_PROCESS_ROWS: dict[str, str] = {
    "observed_record_pre_selection": "measured 4.34 s on the worked example; runs in one process.",
    "per_source_event_selection": "measured 16.74 s on the worked example; runs in one process.",
    "threshold_sweep": "measured 21.99 s on the worked example; runs in one process.",
    "observed_record_licence": "measured 1.61 s on the worked example; runs in one process.",
    "observed_record_assembly": "measured 3.85 s on the worked example; runs in one process.",
    "event_frequency_fit": (
        "measured 0.05 s on the worked example: the example configures no fitted member, so no statistic "
        "and duration is run beside another."
    ),
    "combined_event_identification": "measured 8.61 s on the worked example; runs in one process.",
    "event_occurrence_counts": "measured 1.34 s on the worked example; runs in one process.",
    "marginal_acceptance": "measured 0.06 s on the worked example; runs in one process.",
    "dependence_diagnostics": (
        "measured 21.34 s on the worked example: the event types are independent, but one type's fit settings "
        "draw from one generator in grid order, so parallelising the table unit (one type with one setting) "
        "would change recorded CVM, screen and tau values."
    ),
    "ids_thresholds": "measured 1.21 s on the worked example; runs in one process.",
    "ids_pooling": "measured 0.04 s on the worked example; runs in one process.",
    "ids_exclusion": "measured 0.74 s on the worked example; runs in one process.",
    "ids_statistic_evidence": "measured 0.12 s on the worked example; runs in one process.",
    "ids_statistics": "measured 48.64 s on the worked example; runs in one process.",
    "ids_marginals": "measured 0.40 s on the worked example; runs in one process.",
    "ids_lag_supports": "measured 0.06 s on the worked example; runs in one process.",
    "ids_dependence": "measured 0.40 s on the worked example; runs in one process.",
    "ids_frequency": "measured 0.04 s on the worked example; runs in one process.",
    "selection_summary": "measured 0.03 s on the worked example; runs in one process.",
    "dependence_modelling": "measured 0.07 s on the worked example; runs in one process.",
    "event_occurrence_candidates": (
        "measured 1.28 s on the worked example: the pools are drawn once and worker start-up would cost "
        "more than the draw."
    ),
    "simulated_event_typing": "measured 0.09 s on the worked example; runs in one process.",
    "timeseries_synthesis": (
        "measured 11.15 s on 1 CPU and 16.85 s on 4 CPUs on the worked example (worker start-up exceeds the "
        "small example's compute); splitting did not shorten the row, so it runs in one process."
    ),
    "event_frequency_labelling": ("measured 0.06 s on the worked example: the example has no joint model to label."),
    "boundary_condition_output": "measured 0.35 s on the worked example; runs in one process.",
    "generator_validation": (
        "measured 16.58 s on the worked example: the per-cell streams are independent and map_units keeps "
        "order, but all comparison cells are evaluated in one contributor call inside generator_validation.cells, "
        "which this row does not own, so no per-cell entry point exists to map."
    ),
    "monte_carlo_design_storms": (
        "measured 0.03 s on the worked example: the example configures no design-storm target, so the row "
        "writes its three files empty."
    ),
    "timeseries_synthesis_design": (
        "measured 0.00 s on the worked example: the row is the stub today, so it has no computation to split."
    ),
    "boundary_condition_output_design": (
        "measured 0.00 s on the worked example: the row is the stub today, so it has no computation to split."
    ),
    "method_attribution": "measured 0.20 s on the worked example; runs in one process.",
}
