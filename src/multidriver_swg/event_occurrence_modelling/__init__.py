"""The event-occurrence-modelling system: how many events of each type a record year holds, observed and simulated.

Today the package holds the record years of an observed calendar (`record_years`), the occurrence record, its writer,
its reader and its rate (`occurrence_record`), the observed record built from a calendar and an event set, with the
data of the figures that describe the observed events (`observed_occurrence`), the count routes that turn an observed
events fills it (`event_slots`), the one writer and reader of the slot table, the candidate pools and the rejected draws
(`slot_files`), and the candidate supply that draws each slot's vector from its type's joint model and
assigns the accepted ones to the slots (`candidate_supply`). Its public names are the ones `__all__` lists. The distributions its modules import
from outside the toolkit and the standard library are declared in `THIRD_PARTY_PACKAGES`, which a test holds against
these modules' own import statements.
"""

from multidriver_swg.event_occurrence_modelling.candidate_supply import (
    CandidatePool,
    CandidateShortfall,
    assign,
    candidate_pool,
    event_statistics_comparison,
    keep_by_predicate,
    legacy_keep,
    supply_candidates,
    threshold_problems,
)
from multidriver_swg.event_occurrence_modelling.count_routes import (
    DEFAULT_ROUTE,
    ROUTES,
    count_histograms,
    independent_poisson,
    legacy_simulated_counts,
    resample_record_years,
    resolve_route,
    simulate_counts,
)
from multidriver_swg.event_occurrence_modelling.event_slots import (
    CardinalityError,
    check_cardinality,
    legacy_event_ids,
    slot_table,
)
from multidriver_swg.event_occurrence_modelling.observed_occurrence import (
    monthly_occurrence,
    observed_record,
    rolling_occurrence_counts,
    type_shares,
)
from multidriver_swg.event_occurrence_modelling.occurrence_record import (
    OccurrenceRecord,
    OccurrenceRecordError,
    rate,
    rate_over_covered_days,
    read_occurrence_record,
    write_occurrence_record,
)
from multidriver_swg.event_occurrence_modelling.record_years import record_years
from multidriver_swg.event_occurrence_modelling.slot_files import (
    RejectedDraws,
    SlotFileError,
    read_candidate_pools,
    read_rejected_draws,
    read_slot_table,
    write_candidate_pools,
    write_rejected_draws,
    write_slot_table,
)

THIRD_PARTY_PACKAGES: tuple[str, ...] = ("numpy", "pandas", "scipy")

__all__ = [
    "DEFAULT_ROUTE",
    "ROUTES",
    "THIRD_PARTY_PACKAGES",
    "CandidatePool",
    "CandidateShortfall",
    "CardinalityError",
    "OccurrenceRecord",
    "OccurrenceRecordError",
    "RejectedDraws",
    "SlotFileError",
    "assign",
    "candidate_pool",
    "count_histograms",
    "event_statistics_comparison",
    "independent_poisson",
    "keep_by_predicate",
    "legacy_keep",
    "legacy_simulated_counts",
    "check_cardinality",
    "legacy_event_ids",
    "monthly_occurrence",
    "observed_record",
    "rate",
    "rate_over_covered_days",
    "read_candidate_pools",
    "read_occurrence_record",
    "read_rejected_draws",
    "read_slot_table",
    "record_years",
    "resample_record_years",
    "resolve_route",
    "simulate_counts",
    "rolling_occurrence_counts",
    "slot_table",
    "supply_candidates",
    "threshold_problems",
    "type_shares",
    "write_candidate_pools",
    "write_occurrence_record",
    "write_rejected_draws",
    "write_slot_table",
]
