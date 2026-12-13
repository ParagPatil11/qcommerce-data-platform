{#- Use the custom schema name as-is (gold, staging, ...) instead of dbt's default
    "<target_schema>_<custom>" naming, so tables read as gold.fct_orders. -#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {{ custom_schema_name if custom_schema_name is not none else target.schema }}
{%- endmacro %}
