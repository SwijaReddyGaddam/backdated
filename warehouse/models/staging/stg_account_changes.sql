select
    cast(change_id as varchar) as change_id,
    cast(account_id as varchar) as account_id,
    cast(territory_id as varchar) as territory_id,
    cast(rep_id as varchar) as rep_id,
    cast(segment as varchar) as segment,
    cast(effective_date as date) as effective_date,
    cast(recorded_at as timestamp) as recorded_at,
    cast(batch_id as integer) as batch_id
from {{ source('raw', 'account_changes') }}
where batch_id <= {{ var('max_batch') }}
