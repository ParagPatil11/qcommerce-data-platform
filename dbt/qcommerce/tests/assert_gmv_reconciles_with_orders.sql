-- The store mart must add up to the order fact (no rows lost or doubled by joins).
with mart as (select sum(gmv) as gmv, sum(orders_placed) as orders from {{ ref('mart_store_daily_performance') }}),
     fact as (select sum(gmv) as gmv, count(*) as orders from {{ ref('fct_orders') }})
select *
from mart, fact
where abs(mart.gmv - fact.gmv) > 0.01 or mart.orders <> fact.orders
