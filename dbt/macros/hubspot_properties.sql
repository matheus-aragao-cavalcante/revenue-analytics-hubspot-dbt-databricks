{% macro clean_string(expression) -%}
    nullif(trim(cast({{ expression }} as {{ dbt.type_string() }})), '')
{%- endmacro %}

{% macro property_number(expression, data_type) -%}
    try_cast({{ clean_string(expression) }} as {{ data_type }})
{%- endmacro %}

{% macro property_timestamp(expression) -%}
    {%- set value = clean_string(expression) -%}
    case
        when regexp_replace({{ value }}, '^-?[0-9]+$', '') = ''
            and try_cast({{ value }} as bigint) between -62135596800000 and 253402300799999
            then {{ adapter.dispatch('epoch_ms_timestamp', 'revenue_analytics')(value) }}
        else {{ adapter.dispatch('iso_timestamp', 'revenue_analytics')(value) }}
    end
{%- endmacro %}

{% macro duckdb__epoch_ms_timestamp(value) -%}
    make_timestamp_ms(cast({{ value }} as bigint))
{%- endmacro %}

{% macro databricks__epoch_ms_timestamp(value) -%}
    timestamp_millis(cast({{ value }} as bigint))
{%- endmacro %}

{% macro duckdb__iso_timestamp(value) -%}
    cast(timezone('UTC', try_cast({{ value }} as timestamptz)) as timestamp)
{%- endmacro %}

{% macro databricks__iso_timestamp(value) -%}
    try_cast({{ value }} as timestamp)
{%- endmacro %}
