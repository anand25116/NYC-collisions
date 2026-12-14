-- A crash dated in the future means a parsing bug or a bad source row.
select collision_id, crash_date
from {{ ref('fct_crashes') }}
where crash_date > current_date
