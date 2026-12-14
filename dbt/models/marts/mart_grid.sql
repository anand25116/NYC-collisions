-- Crashes snapped to a grid of about 500 m cells. Feeds the map, and keeps the page small:
-- a few thousand cells instead of a million points.
{% set g = var('grid_size') %}
select
    round(floor(latitude / {{ g }}) * {{ g }} + {{ g }} / 2, 4)    as lat,
    round(floor(longitude / {{ g }}) * {{ g }} + {{ g }} / 2, 4)   as lon,
    mode(borough)                                                  as borough,
    count(*)                                                       as crashes,
    count_if(is_injury_crash)                                      as injury_crashes,
    sum(persons_injured)                                           as persons_injured,
    sum(persons_killed)                                            as persons_killed,
    sum(pedestrians_injured + pedestrians_killed)                  as pedestrian_casualties,
    sum(cyclists_injured + cyclists_killed)                        as cyclist_casualties
from {{ ref('fct_crashes') }}
where latitude is not null
group by 1, 2
