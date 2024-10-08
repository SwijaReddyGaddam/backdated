{#
  Fails when an interval does not start exactly where the previous one of the same key ended,
  and when the last interval of a key is not open-ended.
#}
{% test no_gaps_in_validity(model, partition_by, valid_from, valid_to) %}

select
    partition_key,
    valid_from,
    valid_to,
    previous_valid_to
from (
    select
        {{ partition_by }} as partition_key,
        {{ valid_from }} as valid_from,
        {{ valid_to }} as valid_to,
        lag({{ valid_to }}) over (
            partition by {{ partition_by }} order by {{ valid_from }}
        ) as previous_valid_to,
        lead({{ valid_from }}) over (
            partition by {{ partition_by }} order by {{ valid_from }}
        ) as next_valid_from
    from {{ model }}
) as intervals
where previous_valid_to < valid_from
    or (next_valid_from is null and valid_to <> {{ open_end() }})

{% endtest %}
