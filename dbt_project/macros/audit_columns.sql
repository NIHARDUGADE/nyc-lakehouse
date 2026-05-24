{% macro audit_columns() -%}
    current_timestamp as _dbt_inserted_at,
    current_timestamp as _dbt_updated_at,
    '{{ invocation_id }}' as _dbt_run_id
{%- endmacro %}
