{#
  account_sk_as_was is the dimension version valid on the invoice date. Invoices dated before the
  account's first effective date map to the unknown member. account_id is kept for the as-is join.
#}
select
    i.invoice_id,
    i.account_id,
    i.invoice_date,
    i.net_amount_cents,
    coalesce(d.account_sk, {{ unknown_sk() }}) as account_sk_as_was
from {{ ref('stg_invoices') }} as i
left join {{ ref('dim_account_scd2') }} as d
    on d.account_id = i.account_id
    and i.invoice_date >= d.valid_from
    and i.invoice_date < d.valid_to
