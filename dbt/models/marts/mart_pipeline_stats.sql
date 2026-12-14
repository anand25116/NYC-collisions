-- What happened to the rows on the way from bronze to gold. Shown on the project page.
with bronze as (
    select count(*) as rows_in_bronze,
           count(distinct _run_id) as ingest_runs,
           max(_ingested_at) as last_ingested_at
    from read_parquet('{{ var("bronze_glob") }}', union_by_name = true)
),
silver as (
    select count(*)                                      as rows_in_silver,
           count_if(had_bad_coordinates)                 as bad_coordinates,
           count_if(latitude is null)                    as missing_location,
           count_if(borough = 'UNKNOWN')                 as missing_borough,
           count_if(contributing_factor = 'Not recorded') as missing_factor,
           count_if(crash_hour is null)                  as missing_time,
           min(crash_date)                               as first_crash_date,
           max(crash_date)                               as last_crash_date
    from {{ ref('stg_crashes') }}
)
select
    bronze.*,
    silver.*,
    rows_in_bronze - rows_in_silver as duplicates_removed
from bronze cross join silver
