select
    d.territory_id,
    d.rep_id,
    date_trunc('month', f.invoice_date) as revenue_month,
    sum(f.net_amount_cents) as revenue_cents,
    count(*) as invoice_count
from {{ ref('fct_invoices') }} as f
inner join {{ ref('dim_account_scd2') }} as d
    on d.account_id = f.account_id
    and d.is_current
group by 1, 2, 3
