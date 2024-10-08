{% test one_current_row(model, partition_by, is_current) %}

select
    {{ partition_by }} as partition_key,
    count(*) filter (where {{ is_current }}) as current_rows
from {{ model }}
group by 1
having count(*) filter (where {{ is_current }}) <> 1

{% endtest %}
