{#
  Invoices whose revenue the naive (recorded_at) dimension credits to a different territory or
  rep than the effective-dated dimension does.
#}
with joined as (
    select
        f.account_id,
        f.net_amount_cents,
        c.territory_id as correct_territory_id,
        c.rep_id as correct_rep_id,
        coalesce(n.territory_id, 'unknown') as naive_territory_id,
        coalesce(n.rep_id, 'unknown') as naive_rep_id
    from {{ ref('fct_invoices') }} as f
    inner join {{ ref('dim_account_scd2') }} as c on c.account_sk = f.account_sk_as_was
    left join {{ ref('dim_account_naive_snapshot') }} as n
        on n.account_id = f.account_id
        and f.invoice_date >= n.valid_from
        and f.invoice_date < n.valid_to
)

select
    account_id,
    correct_territory_id,
    correct_rep_id,
    naive_territory_id,
    naive_rep_id,
    sum(net_amount_cents) as revenue_cents,
    count(*) as invoice_count
from joined
where correct_territory_id <> naive_territory_id
    or correct_rep_id <> naive_rep_id
group by 1, 2, 3, 4, 5
