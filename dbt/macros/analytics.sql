{% macro safe_ratio(numerator, denominator) -%}
    cast({{ numerator }} as double) / nullif({{ denominator }}, 0)
{%- endmacro %}

{% macro elapsed_days(start_at, end_at) -%}
    cast({{ adapter.dispatch('elapsed_microseconds', 'revenue_analytics')(start_at, end_at) }} as double) / 86400000000.0
{%- endmacro %}

{% macro duckdb__elapsed_microseconds(start_at, end_at) -%}
    date_diff('microsecond', {{ start_at }}, {{ end_at }})
{%- endmacro %}

{% macro databricks__elapsed_microseconds(start_at, end_at) -%}
    timestampdiff(MICROSECOND, {{ start_at }}, {{ end_at }})
{%- endmacro %}

{% macro set_warehouse_timezone() -%}
    {%- if target.type == 'databricks' -%}
        set time zone 'UTC'
    {%- else -%}
        select 1
    {%- endif -%}
{%- endmacro %}
