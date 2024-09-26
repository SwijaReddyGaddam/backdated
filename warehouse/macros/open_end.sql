{# Open end of the last validity interval of every account. #}
{% macro open_end() -%}
cast('{{ var("open_end_date") }}' as date)
{%- endmacro %}

{# Surrogate key of the unknown member that owns invoices dated before an account existed. #}
{% macro unknown_sk() -%}
md5('unknown')
{%- endmacro %}
