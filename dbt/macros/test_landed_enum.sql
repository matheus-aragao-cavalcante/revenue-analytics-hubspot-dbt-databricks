{% test landed_enum(model, column_name, object_type, property_name) %}
    select distinct observed.{{ column_name }} as invalid_value
    from {{ model }} as observed
    where observed.{{ column_name }} is not null
      and not exists (
          select 1
          from {{ ref('stg_hubspot__property_definitions') }} as options
          where options.object_type = '{{ object_type }}'
            and options.property_name = '{{ property_name }}'
            and options.option_value <> ''
            and lower(options.option_value) = lower(observed.{{ column_name }})
      )
{% endtest %}
