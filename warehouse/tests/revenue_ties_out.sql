{# As-was total = as-is total = invoice total, to the cent. Returns a row when they differ. #}
with totals as (
    select
        (select sum(revenue_cents) from {{ ref('mart_revenue_as_was') }}) as as_was_cents,
        (select sum(revenue_cents) from {{ ref('mart_revenue_as_is') }}) as as_is_cents,
        (select sum(net_amount_cents) from {{ ref('stg_invoices') }}) as invoice_cents
)

select *
from totals
where as_was_cents is distinct from invoice_cents
    or as_is_cents is distinct from invoice_cents
