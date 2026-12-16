{#- Small SQL helpers that differ between warehouses. Each has a portable default
    and, where needed, a Snowflake version, so every model runs on DuckDB and Snowflake. -#}

{#- number of rows where a condition is true (avoids DuckDB-only FILTER clauses) -#}
{% macro count_if(condition) -%}
    sum(case when {{ condition }} then 1 else 0 end)
{%- endmacro %}

{#- continuous percentile, e.g. p90 delivery time -#}
{% macro percentile(col, fraction) -%}
    {{ return(adapter.dispatch('percentile')(col, fraction)) }}
{%- endmacro %}

{% macro default__percentile(col, fraction) -%}
    quantile_cont({{ col }}, {{ fraction }})
{%- endmacro %}

{% macro snowflake__percentile(col, fraction) -%}
    percentile_cont({{ fraction }}) within group (order by {{ col }})
{%- endmacro %}

{#- ISO day of week: Monday = 1 ... Sunday = 7 -#}
{% macro iso_day_of_week(col) -%}
    {{ return(adapter.dispatch('iso_day_of_week')(col)) }}
{%- endmacro %}

{% macro default__iso_day_of_week(col) -%}
    extract(isodow from {{ col }})
{%- endmacro %}

{% macro snowflake__iso_day_of_week(col) -%}
    dayofweekiso({{ col }})
{%- endmacro %}
