-- Gold fact table: one row per collision, ready for BI tools and the marts below.
select * exclude (_ingested_at) from {{ ref('stg_crashes') }}
