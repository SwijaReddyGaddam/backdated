{#
  One row per (territory, account) whose revenue sits in a different territory as-was than as-is.
  difference_cents is the amount that account adds to (positive) or removes from (negative) the
  territory's as-is revenue relative to its as-was revenue.
#}
with moved_invoices as (
    select
        f.account_id,
        f.net_amount_cents,
        w.territory_id as as_was_territory_id,
        c.territory_id as as_is_territory_id
    from {{ ref('fct_invoices') }} as f
    inner join {{ ref('dim_account_scd2') }} as w on w.account_sk = f.account_sk_as_was
    inner join {{ ref('dim_account_scd2') }} as c
        on c.account_id = f.account_id and c.is_current
    where w.territory_id <> c.territory_id
)

select
    as_is_territory_id as territory_id,
    account_id,
    'moved_in' as direction,
    sum(net_amount_cents) as difference_cents
from moved_invoices
group by 1, 2

union all

select
    as_was_territory_id as territory_id,
    account_id,
    'moved_out' as direction,
    -sum(net_amount_cents) as difference_cents
from moved_invoices
group by 1, 2
