{% macro stage_landing() %}
    {% set tables = [
        'owners', 'pipeline_stages', 'property_definitions', 'companies', 'contacts', 'deals',
        'deal_stage_history', 'contact_lifecycle_history', 'deal_company_associations',
        'deal_contact_associations', 'calls', 'meetings'
    ] %}
    {{ adapter.dispatch('stage_landing', 'revenue_analytics')(tables) }}
{% endmacro %}

{% macro duckdb__stage_landing(tables) %}
    {% set directory = env_var('LANDING_DIR', 'data/landing').replace('\\', '/').rstrip('/') %}
    {# Resolve relative paths against the repository root (parent of dbt/) so ingestion and dbt agree. #}
    {% if not directory.startswith('/') and directory[1:2] != ':' %}
        {% set project_dir = invocation_args_dict.get('project_dir') %}
        {% if project_dir %}
            {% set repo_root = project_dir.replace('\\', '/').rstrip('/') ~ '/..' %}
        {% else %}
            {% set repo_root = '..' %}
        {% endif %}
        {% set directory = repo_root ~ '/' ~ directory %}
    {% endif %}
    {% set raw_schema = adapter.quote(target.schema ~ '_raw') %}
    {% do run_query('create schema if not exists ' ~ raw_schema) %}
    {% for table in tables %}
        {% set parquet_glob = (directory ~ '/hubspot/' ~ table ~ '/*.parquet').replace("'", "''") %}
        {% set sql %}
            create or replace view {{ raw_schema }}.{{ adapter.quote(table) }} as
            select * from read_parquet('{{ parquet_glob }}', union_by_name = true)
        {% endset %}
        {% do run_query(sql) %}
    {% endfor %}
{% endmacro %}

{% macro databricks__stage_landing(tables) %}
    {% set raw_schema = target.schema ~ '_raw' %}
    {% set catalog = target.catalog %}
    {% for table in tables %}
        {% set relation = adapter.quote(catalog) ~ '.' ~ adapter.quote(raw_schema) ~ '.' ~ adapter.quote(table) %}
        {% set path = '/Volumes/' ~ catalog ~ '/' ~ raw_schema ~ '/landing/hubspot/' ~ table %}
        {% do run_query('create table if not exists ' ~ relation) %}
        {% set sql %}
            copy into {{ relation }} from '{{ path | replace("'", "''") }}'
            fileformat = parquet
            format_options ('mergeSchema' = 'true')
            copy_options ('mergeSchema' = 'true')
        {% endset %}
        {% do run_query(sql) %}
    {% endfor %}
{% endmacro %}
