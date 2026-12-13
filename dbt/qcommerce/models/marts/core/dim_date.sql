-- Calendar from the first order to 30 days after the last one.
{% set bounds_sql %}
    select min(order_date_ist), max(order_date_ist) from {{ ref('stg_orders') }}
{% endset %}
{% if execute %}
    {% set b = run_query(bounds_sql).rows[0] %}
    {% set start_date = b[0] | string %}
    {% set end_date = (modules.datetime.date.fromisoformat(b[1] | string) + modules.datetime.timedelta(days=31)) | string %}
{% else %}
    {% set start_date, end_date = '2026-01-01', '2026-01-02' %}
{% endif %}

with days as (
    {{ dbt.date_spine(datepart="day",
                      start_date="cast('" ~ start_date ~ "' as date)",
                      end_date="cast('" ~ end_date ~ "' as date)") }}
)

select
    cast(date_day as date)                                   as date_day,
    extract(year from date_day)                              as year,
    extract(month from date_day)                             as month,
    extract(day from date_day)                               as day_of_month,
    extract(isodow from date_day)                            as iso_day_of_week,
    strftime(date_day, '%a')                                 as day_name,
    extract(isodow from date_day) in (6, 7)                  as is_weekend
from days
