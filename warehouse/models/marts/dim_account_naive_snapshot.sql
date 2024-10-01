{#
  What a snapshot-style type 2 does: validity keyed on recorded_at, the moment a change was
  observed, not on the date it took effect. Used only to quantify misattribution.
#}
with ordered as (
    select
        *,
        lag(territory_id) over w as prev_territory_id,
        lag(rep_id) over w as prev_rep_id,
        lag(segment) over w as prev_segment
    from {{ ref('stg_account_changes') }}
    window w as (partition by account_id order by recorded_at, change_id)
),

observed_changes as (
    select *
    from ordered
    where prev_territory_id is null
        or territory_id is distinct from prev_territory_id
        or rep_id is distinct from prev_rep_id
        or segment is distinct from prev_segment
)

select
    account_id,
    territory_id,
    rep_id,
    segment,
    cast(recorded_at as date) as valid_from,
    coalesce(
        cast(lead(recorded_at) over (partition by account_id order by recorded_at, change_id) as date),
        {{ open_end() }}
    ) as valid_to
from observed_changes
