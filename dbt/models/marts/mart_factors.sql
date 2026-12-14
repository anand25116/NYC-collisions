-- Contributing factor of the first vehicle, by borough.
select
    borough,
    contributing_factor,
    count(*)                    as crashes,
    count_if(is_injury_crash)   as injury_crashes,
    sum(persons_injured)        as persons_injured,
    sum(persons_killed)         as persons_killed,
    sum(pedestrians_injured + pedestrians_killed) as pedestrian_casualties,
    sum(cyclists_injured + cyclists_killed)       as cyclist_casualties
from {{ ref('fct_crashes') }}
group by all
