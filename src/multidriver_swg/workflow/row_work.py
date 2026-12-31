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
    "marginal_distribution_fitting": ("worked example: 1 CPU 174.38 s, 4 CPUs 58.00 s (direct function call)"),
}

#: The rows that run in one process, keyed by row name, with the seconds the worked example measured and why
#: splitting does not shorten the row.
ONE_PROCESS_ROWS: dict[str, str] = {
    "observed_record_pre_selection": "measured 9.95 s on the worked example; runs in one process.",
    "per_source_event_selection": "measured 17.25 s on the worked example; runs in one process.",
    "threshold_sweep": "measured 5.76 s on the worked example; runs in one process.",
    "observed_record_licence": "measured 4.02 s on the worked example; runs in one process.",
    "observed_record_assembly": "measured 9.83 s on the worked example; runs in one process.",
    "event_frequency_fit": "measured 3.97 s on the worked example; runs in one process.",
    "combined_event_identification": "measured 57.68 s on the worked example; runs in one process.",
    "event_occurrence_counts": "measured 2.81 s on the worked example; runs in one process.",
    "marginal_acceptance": "measured 0.08 s on the worked example; runs in one process.",
    "dependence_diagnostics": (
        "measured 11.56 s on the worked example: the event types are independent, but one type's fit settings "
        "draw from one generator in grid order, so parallelising the table unit (one type with one setting) "
        "would change recorded CVM, screen and tau values."
    ),
    "ids_thresholds": "measured 0.04 s on the worked example; runs in one process.",
    "ids_pooling": "measured 0.07 s on the worked example; runs in one process.",
    "ids_exclusion": "measured 0.86 s on the worked example; runs in one process.",
    "ids_statistic_evidence": "measured 0.27 s on the worked example; runs in one process.",
    "ids_statistics": "measured 187.65 s on the worked example; runs in one process.",
    "ids_marginals": "measured 748.15 s on the worked example; runs in one process.",
    "ids_lag_supports": "measured 0.10 s on the worked example; runs in one process.",
    "ids_dependence": "measured 0.55 s on the worked example; runs in one process.",
    "ids_frequency": "measured 1.84 s on the worked example; runs in one process.",
    "selection_summary": "measured 0.04 s on the worked example; runs in one process.",
    "dependence_modelling": "measured 0.04 s on the worked example; runs in one process.",
    "event_occurrence_candidates": (
        "measured 1.53 s on the worked example: the pools are drawn once and worker start-up would cost "
        "more than the draw."
    ),
    "simulated_event_typing": "measured 0.09 s on the worked example; runs in one process.",
    "timeseries_synthesis": (
        "measured 27.43 s on the worked example; runs in one process: an earlier comparison, 11.15 s on 1 CPU "
        "and 16.85 s on 4 CPUs, found that worker start-up exceeds the small example's compute."
    ),
    "event_frequency_labelling": "measured 3.40 s on the worked example; runs in one process.",
    "boundary_condition_output": "measured 0.37 s on the worked example; runs in one process.",
    "generator_validation": (
        "measured 27.20 s on the worked example: the per-cell streams are independent and map_units keeps "
        "order, but all comparison cells are evaluated in one contributor call inside generator_validation.cells, "
        "which this row does not own, so no per-cell entry point exists to map."
    ),
    "monte_carlo_design_storms": "measured 0.03 s on the worked example: three targets and seven design events; runs in one process.",
    "timeseries_synthesis_design": (
        "measured 14.37 s on the worked example: seven design events are composed one after another, in one process."
    ),
    "boundary_condition_output_design": "measured 0.22 s on the worked example; runs in one process.",
    "method_attribution": "measured 1.24 s on the worked example; runs in one process.",
}
