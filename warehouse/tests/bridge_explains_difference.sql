{# Every territory's as-was vs as-is difference must equal the sum over the accounts that moved. #}
select
    territory_id,
    difference_cents,
    explained_cents
from {{ ref('mart_restatement_bridge') }}
where difference_cents <> explained_cents

union all

select
    'ALL' as territory_id,
    sum(difference_cents),
    sum(explained_cents)
from {{ ref('mart_restatement_bridge') }}
having sum(difference_cents) <> 0 or sum(explained_cents) <> 0
