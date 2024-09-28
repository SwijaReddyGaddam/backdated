{#
  Normalised change events, at most one per account and effective date:
    1. a re-entered change for the same account and effective date keeps the last recorded one;
    2. an event identical to the previous effective state is a no-op and is dropped.
  last_batch_id is the newest batch that touched the account, counted over the raw events so a
  no-op or a superseded entry still marks the account as touched.
#}
with raw as (
    select
        *,
        max(batch_id) over (partition by account_id) as last_batch_id
    from {{ ref('stg_account_changes') }}
),

latest_per_date as (
    select *
    from raw
    qualify row_number() over (
        partition by account_id, effective_date
        order by recorded_at desc, change_id desc
    ) = 1
),

with_previous as (
    select
        *,
        lag(territory_id) over w as prev_territory_id,
        lag(rep_id) over w as prev_rep_id,
        lag(segment) over w as prev_segment
    from latest_per_date
    window w as (partition by account_id order by effective_date)
)

select
    change_id,
    account_id,
    territory_id,
    rep_id,
    segment,
    effective_date,
    recorded_at,
    batch_id,
    last_batch_id
from with_previous
where prev_territory_id is null
    or territory_id is distinct from prev_territory_id
    or rep_id is distinct from prev_rep_id
    or segment is distinct from prev_segment
