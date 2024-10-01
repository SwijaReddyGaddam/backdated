{{ config(materialized='table') }}

{{ account_versions(ref('int_account_change_events')) }}

union all

{{ unknown_member() }}
