select
    cast(invoice_id as varchar) as invoice_id,
    cast(account_id as varchar) as account_id,
    cast(invoice_date as date) as invoice_date,
    cast(net_amount_cents as bigint) as net_amount_cents
from {{ source('raw', 'invoices') }}
