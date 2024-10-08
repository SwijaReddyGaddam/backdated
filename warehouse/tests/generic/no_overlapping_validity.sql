{#
  Fails for every row whose interval is empty or starts before the previous interval of the same
  key has ended. valid_from is inclusive and valid_to exclusive.
#}
{% test no_overlapping_validity(model, partition_by, valid_from, valid_to) %}

select *
from (
    select
        {{ partition_by }} as partition_key,
        {{ valid_from }} as valid_from,
        {{ valid_to }} as valid_to,
        lag({{ valid_to }}) over (
            partition by {{ partition_by }} order by {{ valid_from }}
        ) as previous_valid_to
    from {{ model }}
) as intervals
where valid_to <= valid_from
    or previous_valid_to > valid_from

{% endtest %}
