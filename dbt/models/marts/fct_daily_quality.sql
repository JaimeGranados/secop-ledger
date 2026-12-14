-- One row per CALENDAR day from the first to the last collected day, also the days we missed
-- (collected = false). Answers Q5 ("how dirty is the source every day?") and the pipeline numbers.
--
-- Rule: counts come from the DATA while its files exist. The manifests give what exists nowhere
-- else (the source count(*) at download time, the run time, duplicate copies removed), and they are
-- the record of a day after retention deleted its raw or snapshot files (kept forever, tiny).
-- *_in_files = counted from the files (null after retention); assert_manifests_match_data checks
-- that what each run SAYS it wrote is what is on disk, for every day whose files still exist.
with collector as (
    select * from {{ ref('stg_collector_runs') }}
),

bounds as (
    select min(ingest_date) as first_day, max(ingest_date) as last_day from collector
),

calendar as (
    select d.full_date as day, d.date_key
    from {{ ref('dim_date') }} d, bounds b
    where d.full_date between b.first_day and b.last_day
),

-- Raw Parquet can be ALL gone: the thin cloud lake never downloads it, and on a day that was
-- already collected (collect skips it) no new raw file is written. Then raw_rows comes from the
-- manifests, the same fallback as after retention. Same glob as the source in _sources.yml.
raw_counts as (
{%- if files_exist(env_var('SECOP_DATA_DIR', 'data') ~ '/raw/contracts/ingest_date=*[0-9]/*.parquet') %}
    select
        cast(regexp_extract(filename, 'ingest_date=(\d{4}-\d{2}-\d{2})', 1) as date) as ingest_date,
        count(*) as raw_rows
    from {{ source('raw', 'contracts') }}
    group by 1
{%- else %}
    select cast(null as date) as ingest_date, cast(null as bigint) as raw_rows
    where false
{%- endif %}
),

snapshot_counts as (
    select
        ingest_date,
        count(*) as snapshot_rows,
        count(*) filter (where flag_value_zero) as flag_value_zero,
        count(*) filter (where flag_implausible_value) as flag_implausible_value,
        count(*) filter (where flag_implausible_date) as flag_implausible_date,
        count(*) filter (where flag_paid_over_value) as flag_paid_over_value,
        count(*) filter (where flag_invoiced_over_value) as flag_invoiced_over_value,
        count(*) filter (where flag_negative_pending) as flag_negative_pending,
        count(*) filter (where flag_end_before_start) as flag_end_before_start
    from {{ source('silver', 'contracts_snapshot') }}
    group by 1
),

quarantine_counts as (
    select ingest_date, count(*) as quarantine_rows
    from {{ source('silver', 'contracts_quarantine') }}
    group by 1
),

change_counts as (
    select
        ingest_date,
        count(*) filter (where change_type = 'baseline') as baseline_contracts,
        count(*) filter (where change_type = 'new') as new_contracts,
        count(*) filter (where change_type = 'changed') as changed_contracts,
        count(*) filter (where change_type = 'disappeared') as disappeared_contracts,
        count(*) filter (where change_type = 'changed' and not dated_by_source)
            as changed_not_dated_by_source
    from {{ ref('stg_contract_changes') }}
    group by 1
),

collected_days as (
    select
        ingest_date,
        datediff('day', lag(ingest_date) over (order by ingest_date), ingest_date) - 1
            as missed_days_before
    from collector
)

select
    c.day as ingest_date,
    c.date_key,
    col.ingest_date is not null as collected,
    cd.missed_days_before,

    -- Collector
    col.source_rows,
    coalesce(r.raw_rows, col.raw_rows) as raw_rows,
    r.raw_rows as raw_rows_in_files,
    coalesce(r.raw_rows, col.raw_rows) - col.source_rows as raw_minus_source,
    round(col.download_seconds / 60, 1) as download_minutes,

    -- Silver
    coalesce(s.snapshot_rows, sr.snapshot_rows) as snapshot_rows,
    s.snapshot_rows as snapshot_rows_in_files,
    -- An empty quarantine file has no rows to count: 0 on a built day, unknown (null) on a missed day.
    case when sr.ingest_date is not null then coalesce(q.quarantine_rows, 0) end as quarantine_rows,
    sr.duplicate_copies_removed,
    coalesce(r.raw_rows, col.raw_rows)
        = coalesce(s.snapshot_rows, sr.snapshot_rows) + coalesce(q.quarantine_rows, 0)
          + sr.duplicate_copies_removed as silver_reconciled,
    coalesce(s.flag_value_zero, sr.flag_value_zero) as flag_value_zero,
    coalesce(s.flag_implausible_value, sr.flag_implausible_value) as flag_implausible_value,
    coalesce(s.flag_implausible_date, sr.flag_implausible_date) as flag_implausible_date,
    coalesce(s.flag_paid_over_value, sr.flag_paid_over_value) as flag_paid_over_value,
    coalesce(s.flag_invoiced_over_value, sr.flag_invoiced_over_value) as flag_invoiced_over_value,
    coalesce(s.flag_negative_pending, sr.flag_negative_pending) as flag_negative_pending,
    coalesce(s.flag_end_before_start, sr.flag_end_before_start) as flag_end_before_start,

    -- Changes
    ch.baseline_contracts,
    ch.new_contracts,
    ch.changed_contracts,
    ch.disappeared_contracts,
    ch.changed_not_dated_by_source,
    round(100.0 * ch.changed_not_dated_by_source / nullif(ch.changed_contracts, 0), 1)
        as pct_changes_not_dated_by_source
from calendar c
left join collector col on col.ingest_date = c.day
left join collected_days cd on cd.ingest_date = c.day
left join raw_counts r on r.ingest_date = c.day
left join snapshot_counts s on s.ingest_date = c.day
left join quarantine_counts q on q.ingest_date = c.day
left join {{ ref('stg_silver_runs') }} sr on sr.ingest_date = c.day
left join change_counts ch on ch.ingest_date = c.day
