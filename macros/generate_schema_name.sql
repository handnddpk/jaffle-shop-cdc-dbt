{#
    Use the custom schema name as-is (staging, core, finance, ...) instead of
    dbt's default "<target_schema>_<custom_schema>". Each target already writes to its
    own DuckDB file, so there is no need to prefix schemas per environment.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
