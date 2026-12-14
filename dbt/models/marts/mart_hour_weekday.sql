-- Crash counts and injury rate by day of week and hour. Feeds the heatmap.
select
    borough,
    crash_dow,
    crash_hour,
    count(*)                    as crashes,
    count_if(is_injury_crash)   as injury_crashes,
    sum(persons_injured)        as persons_injured,
    sum(persons_killed)         as persons_killed
from {{ ref('fct_crashes') }}
where crash_hour between 0 and 23
group by all
