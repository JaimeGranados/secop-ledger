-- One row per day the silver build published: what the run SAYS it did.
-- fct_daily_quality counts the same things from the data while the files exist, and a test
-- compares both. After retention deletes a day's snapshot, this manifest is the record of it.
select
    ingest_date,
    raw_rows,
    snapshot_rows,
    quarantine_rows,
    duplicate_copies_removed,
    conflicting_duplicate_ids,
    flags.flag_value_zero,
    flags.flag_implausible_value,
    flags.flag_implausible_date,
    flags.flag_paid_over_value,
    flags.flag_invoiced_over_value,
    flags.flag_negative_pending,
    flags.flag_end_before_start
from {{ source('silver', 'snapshot_manifests') }}
where filename not like '%.tmp%'
