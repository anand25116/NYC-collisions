-- What the first vehicle in each crash was, by borough.
-- The source's vehicle_type_code1 is free text with hundreds of spellings ("Sedan", "4 dr sedan",
-- "Station Wagon/Sport Utility Vehicle", "E-Bike", ...), so it is grouped into a few buckets.
-- Order matters: motorcycles are checked before bikes, buses and taxis before trucks and cars.
with typed as (
    select
        *,
        case
            when vehicle_type is null or vehicle_type in ('UNKNOWN', 'UNK', 'UNSPECIFIED', 'OTHER')
                then 'Not recorded'
            when vehicle_type like '%MOTORCYCLE%' or vehicle_type in ('MOTORBIKE', 'DIRT BIKE')
                then 'Motorcycle'
            when vehicle_type like '%BIKE%' or vehicle_type like '%BICYCLE%'
              or vehicle_type like '%SCOOTER%' or vehicle_type like '%MOPED%'
                then 'Bike, e-bike or scooter'
            when vehicle_type like '%BUS%'
                then 'Bus'
            when vehicle_type like '%TAXI%' or vehicle_type like '%LIVERY%'
                then 'Taxi or for-hire'
            when vehicle_type like '%TRUCK%' or vehicle_type like '%VAN%' or vehicle_type like 'PICK%'
              or vehicle_type like '%TRACTOR%' or vehicle_type like '%TRAILER%' or vehicle_type like '%DUMP%'
              or vehicle_type like '%FLAT BED%' or vehicle_type like '%GARBAGE%' or vehicle_type like '%TANKER%'
              or vehicle_type like 'BOX%' or vehicle_type like '%DELIV%' or vehicle_type like '%COMMERCIAL%'
                then 'Truck or van'
            when vehicle_type like '%SEDAN%' or vehicle_type like '%STATION WAGON%'
              or vehicle_type like '%SPORT UTILITY%' or vehicle_type like '%SUV%'
              or vehicle_type in ('PASSENGER VEHICLE', 'CONVERTIBLE') or vehicle_type like '%COUPE%'
              or vehicle_type like '%HATCHBACK%'
                then 'Car or SUV'
            else 'Other'
        end as vehicle_group
    from {{ ref('fct_crashes') }}
)
select
    borough,
    vehicle_group,
    count(*)                                      as crashes,
    count_if(is_injury_crash)                     as injury_crashes,
    sum(persons_injured)                          as persons_injured,
    sum(persons_killed)                           as persons_killed,
    sum(pedestrians_injured + pedestrians_killed) as pedestrian_casualties,
    sum(cyclists_injured + cyclists_killed)       as cyclist_casualties,
    sum(motorists_injured + motorists_killed)     as motorist_casualties
from typed
group by all
