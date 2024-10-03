select
    cast(territory_id as varchar) as territory_id,
    cast(territory_name as varchar) as territory_name,
    cast(region as varchar) as region
from {{ source('raw', 'territories') }}
