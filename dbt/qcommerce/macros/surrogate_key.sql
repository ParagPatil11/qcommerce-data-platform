{#- Hash surrogate key over one or more columns (NULL-safe). -#}
{% macro surrogate_key(cols) -%}
    md5({% for c in cols %}coalesce(cast({{ c }} as varchar), '~'){% if not loop.last %} || '|' || {% endif %}{% endfor %})
{%- endmacro %}
