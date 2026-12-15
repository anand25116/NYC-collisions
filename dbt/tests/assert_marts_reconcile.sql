-- Every mart must add up to the fact table. Catches fan-out or dropped rows in aggregations.
with fact as (select count(*) as n, sum(persons_injured) as inj from {{ ref('fct_crashes') }}),
monthly as (select sum(crashes) as n, sum(persons_injured) as inj from {{ ref('mart_monthly') }}),
factors as (select sum(crashes) as n from {{ ref('mart_factors') }}),
vehicles as (select sum(crashes) as n from {{ ref('mart_vehicles') }}),
grid as (select sum(crashes) as n from {{ ref('mart_grid') }}),
located as (select count(*) as n from {{ ref('fct_crashes') }} where latitude is not null)
select 'monthly' as mart from fact, monthly where fact.n <> monthly.n or fact.inj <> monthly.inj
union all
select 'factors' from fact, factors where fact.n <> factors.n
union all
select 'vehicles' from fact, vehicles where fact.n <> vehicles.n
union all
select 'grid' from grid, located where grid.n <> located.n
