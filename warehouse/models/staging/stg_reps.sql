select
    cast(rep_id as varchar) as rep_id,
    cast(rep_name as varchar) as rep_name,
    cast(hire_year as integer) as hire_year
from {{ source('raw', 'reps') }}
