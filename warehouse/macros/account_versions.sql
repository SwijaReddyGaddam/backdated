{#
  Turns normalised change events into type 2 versions. Validity comes from effective dates:
  valid_from is inclusive, valid_to is the next event's effective date (exclusive) and the
  last version stays open until the open-end date. Shared by the full-refresh and the
  incremental dimension, so the only difference between them is which accounts they rebuild.
#}
{% macro account_versions(events) %}
with spans as (
    select
        account_id,
        territory_id,
        rep_id,
        segment,
        effective_date as valid_from,
        lead(effective_date) over (
            partition by account_id order by effective_date
        ) as next_effective_date,
        row_number() over (
            partition by account_id order by effective_date
        ) as version_no,
        last_batch_id
    from {{ events }}
)

select
    md5(account_id || cast(valid_from as varchar)) as account_sk,
    account_id,
    territory_id,
    rep_id,
    segment,
    valid_from,
    coalesce(next_effective_date, {{ open_end() }}) as valid_to,
    cast(version_no as integer) as version_no,
    next_effective_date is null as is_current,
    last_batch_id
from spans
{% endmacro %}

{# The member that absorbs invoices dated before the account's first effective date. #}
{% macro unknown_member() %}
select
    {{ unknown_sk() }} as account_sk,
    'unknown' as account_id,
    'unknown' as territory_id,
    'unknown' as rep_id,
    'unknown' as segment,
    cast('1900-01-01' as date) as valid_from,
    {{ open_end() }} as valid_to,
    1 as version_no,
    true as is_current,
    0 as last_batch_id
{% endmacro %}
