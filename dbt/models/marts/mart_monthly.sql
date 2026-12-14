-- Crashes and casualties per month and borough. Feeds the trend chart.
select
    crash_month,
    borough,
    count(*)                    as crashes,
    count_if(is_injury_crash)   as injury_crashes,
    sum(persons_injured)        as persons_injured,
    sum(persons_killed)         as persons_killed,
    sum(pedestrians_injured)    as pedestrians_injured,
    sum(pedestrians_killed)     as pedestrians_killed,
    sum(cyclists_injured)       as cyclists_injured,
    sum(cyclists_killed)        as cyclists_killed,
    sum(motorists_injured)      as motorists_injured,
    sum(motorists_killed)       as motorists_killed
from {{ ref('fct_crashes') }}
group by all
