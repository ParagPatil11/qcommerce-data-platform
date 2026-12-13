{#- Business reporting is in India time. Silver stores UTC; convert here, once.
    Dispatched per adapter so the same models run on DuckDB and Snowflake. -#}
{% macro to_ist(col) -%}
    {{ return(adapter.dispatch('to_ist')(col)) }}
{%- endmacro %}

{#- The cast makes this safe for both TIMESTAMPTZ and naive UTC TIMESTAMP inputs
    (the profile pins the session TimeZone to UTC). Without it, timezone() would treat a
    naive value as Kolkata local time and shift it the wrong way. -#}
{% macro default__to_ist(col) -%}
    timezone('Asia/Kolkata', cast({{ col }} as timestamptz))
{%- endmacro %}

{% macro snowflake__to_ist(col) -%}
    convert_timezone('UTC', 'Asia/Kolkata', {{ col }}::timestamp_ntz)
{%- endmacro %}

{#- minutes between two timestamps, NULL if either is missing -#}
{% macro minutes_between(start_col, end_col) -%}
    {{ return(adapter.dispatch('minutes_between')(start_col, end_col)) }}
{%- endmacro %}

{% macro default__minutes_between(start_col, end_col) -%}
    round((epoch({{ end_col }}) - epoch({{ start_col }})) / 60.0, 2)
{%- endmacro %}

{% macro snowflake__minutes_between(start_col, end_col) -%}
    round(datediff('second', {{ start_col }}, {{ end_col }}) / 60.0, 2)
{%- endmacro %}
