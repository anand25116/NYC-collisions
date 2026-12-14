-- Freshness check. NYC publishes with a lag of a few days, so warn after 45 days.
{{ config(severity = 'warn') }}
select max(crash_date) as last_crash_date
from {{ ref('fct_crashes') }}
having max(crash_date) < current_date - interval 45 day
