with as_was as (
    select territory_id, sum(revenue_cents) as as_was_cents
    from {{ ref('mart_revenue_as_was') }}
    group by 1
),

as_is as (
    select territory_id, sum(revenue_cents) as as_is_cents
    from {{ ref('mart_revenue_as_is') }}
    group by 1
),

moved as (
    select
        territory_id,
        list(distinct account_id order by account_id) as accounts_moved,
        count(distinct account_id) as accounts_moved_count,
        sum(difference_cents) as explained_cents
    from {{ ref('mart_restatement_bridge_detail') }}
    group by 1
)

select
    coalesce(w.territory_id, i.territory_id) as territory_id,
    coalesce(w.as_was_cents, 0) as as_was_cents,
    coalesce(i.as_is_cents, 0) as as_is_cents,
    coalesce(i.as_is_cents, 0) - coalesce(w.as_was_cents, 0) as difference_cents,
    coalesce(m.accounts_moved_count, 0) as accounts_moved_count,
    coalesce(m.accounts_moved, []::varchar[]) as accounts_moved,
    coalesce(m.explained_cents, 0) as explained_cents
from as_was as w
full outer join as_is as i on i.territory_id = w.territory_id
left join moved as m on m.territory_id = coalesce(w.territory_id, i.territory_id)
