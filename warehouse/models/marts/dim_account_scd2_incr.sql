{#
  Incremental twin of dim_account_scd2. For every new batch it recomputes all versions of the
  accounts that batch touched, from their full event history, and replaces those accounts' rows.
  A backdated change therefore re-splits that account's history and leaves every other account
  alone.
#}
{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key='account_id',
    )
}}

{# Referenced outside the is_incremental() branch so dbt sees the dependency. #}
{% set raw_changes = ref('stg_account_changes') %}

with events as (
    select *
    from {{ ref('int_account_change_events') }}
    {% if is_incremental() %}
    where account_id in (
        select distinct account_id
        from {{ raw_changes }}
        where batch_id > (select coalesce(max(last_batch_id), 0) from {{ this }})
    )
    {% endif %}
),

versions as (
    {{ account_versions('events') }}
)

select * from versions
{% if not is_incremental() %}
union all
{{ unknown_member() }}
{% endif %}
