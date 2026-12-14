-- Silver layer: one typed, cleaned row per collision.
--
-- Bronze keeps every page of every run, so the same collision_id appears more than once
-- (the ingest lookback re-reads recent days on purpose). We keep the latest ingested copy,
-- since NYPD amends injury counts and factors after the initial report.

{% set bbox = var('nyc_bbox') %}

with bronze as (
    select * from read_parquet('{{ var("bronze_glob") }}', union_by_name = true)
),

latest as (
    select *
    from bronze
    where nullif(trim(collision_id), '') is not null
    qualify row_number() over (
        partition by collision_id order by _ingested_at desc, _run_id desc
    ) = 1
),

typed as (
    select
        -- Text, not a number: NYC switched collision_id from integers to 32-character hashes.
        trim(collision_id)                                              as collision_id,
        cast(left(crash_date, 10) as date)                              as crash_date,
        try_cast(split_part(crash_time, ':', 1) as integer)             as crash_hour,
        nullif(upper(trim(borough)), '')                                as borough_raw,
        nullif(trim(zip_code), '')                                      as zip_code,
        try_cast(latitude as double)                                    as latitude_raw,
        try_cast(longitude as double)                                   as longitude_raw,
        coalesce(try_cast(number_of_persons_injured as integer), 0)     as persons_injured,
        coalesce(try_cast(number_of_persons_killed as integer), 0)      as persons_killed,
        coalesce(try_cast(number_of_pedestrians_injured as integer), 0) as pedestrians_injured,
        coalesce(try_cast(number_of_pedestrians_killed as integer), 0)  as pedestrians_killed,
        coalesce(try_cast(number_of_cyclist_injured as integer), 0)     as cyclists_injured,
        coalesce(try_cast(number_of_cyclist_killed as integer), 0)      as cyclists_killed,
        coalesce(try_cast(number_of_motorist_injured as integer), 0)    as motorists_injured,
        coalesce(try_cast(number_of_motorist_killed as integer), 0)     as motorists_killed,
        nullif(trim(contributing_factor_vehicle_1), '')                 as factor_raw,
        nullif(upper(trim(vehicle_type_code1)), '')                     as vehicle_type_raw,
        _ingested_at
    from latest
)

select
    collision_id,
    crash_date,
    crash_hour,
    -- ISO day of week: 1 = Monday ... 7 = Sunday
    isodow(crash_date)                                                  as crash_dow,
    date_trunc('month', crash_date)::date                               as crash_month,
    coalesce(borough_raw, 'UNKNOWN')                                    as borough,
    zip_code,
    case when latitude_raw between {{ bbox.lat_min }} and {{ bbox.lat_max }}
          and longitude_raw between {{ bbox.lon_min }} and {{ bbox.lon_max }}
         then latitude_raw end                                          as latitude,
    case when latitude_raw between {{ bbox.lat_min }} and {{ bbox.lat_max }}
          and longitude_raw between {{ bbox.lon_min }} and {{ bbox.lon_max }}
         then longitude_raw end                                         as longitude,
    latitude_raw is not null and longitude_raw is not null
        and not (latitude_raw between {{ bbox.lat_min }} and {{ bbox.lat_max }}
             and longitude_raw between {{ bbox.lon_min }} and {{ bbox.lon_max }})
                                                                        as had_bad_coordinates,
    persons_injured,
    persons_killed,
    pedestrians_injured,
    pedestrians_killed,
    cyclists_injured,
    cyclists_killed,
    motorists_injured,
    motorists_killed,
    persons_injured > 0 or persons_killed > 0                           as is_injury_crash,
    -- "Unspecified" is the source's way of saying no factor was recorded.
    case when factor_raw is null or lower(factor_raw) = 'unspecified' then 'Not recorded'
         -- The source has a few spellings of the same factor.
         when lower(factor_raw) in ('illnes', 'illness') then 'Illness'
         when lower(factor_raw) like 'reaction to %vehicle' then 'Reaction to Other Uninvolved Vehicle'
         else factor_raw end                                            as contributing_factor,
    vehicle_type_raw                                                    as vehicle_type,
    _ingested_at
from typed
