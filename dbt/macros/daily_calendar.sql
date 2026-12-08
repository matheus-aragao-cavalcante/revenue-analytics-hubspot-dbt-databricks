{% macro daily_calendar(start_date, end_date) -%}
    {{ adapter.dispatch('daily_calendar', 'revenue_analytics')(start_date, end_date) }}
{%- endmacro %}

{% macro duckdb__daily_calendar(start_date, end_date) -%}
    select cast(day as date) as date_day
    from generate_series(date '{{ start_date }}', date '{{ end_date }}', interval 1 day) as days(day)
{%- endmacro %}

{% macro databricks__daily_calendar(start_date, end_date) -%}
    select cast(date_day as date) as date_day
    from (
        select explode(sequence(date '{{ start_date }}', date '{{ end_date }}', interval 1 day)) as date_day
    ) as calendar
{%- endmacro %}
