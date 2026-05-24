{% macro generate_surrogate_key(column_names) -%}
    {%- if not column_names or column_names | length == 0 -%}
        {{ exceptions.raise_compiler_error("generate_surrogate_key requires at least one column name") }}
    {%- endif -%}

    {%- set fields = [] -%}
    {%- for column_name in column_names -%}
        {%- do fields.append("coalesce(cast(" ~ column_name ~ " as varchar), '__dbt_null__')") -%}
    {%- endfor -%}

    md5(concat_ws('|', {{ fields | join(', ') }}))
{%- endmacro %}
