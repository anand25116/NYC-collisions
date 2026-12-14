-- An empty fact table means a cleaning rule threw everything away (this happened once, when the
-- source changed collision_id from integers to hashes). Fail instead of publishing a blank page.
select 'fct_crashes is empty' as problem
where not exists (select 1 from {{ ref('fct_crashes') }})
