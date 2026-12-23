{# By default dbt names schemas "<target schema>_<custom schema>" (public_staging).
   We want exactly "staging", "intermediate" and "mart", so use the custom name as is. #}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
