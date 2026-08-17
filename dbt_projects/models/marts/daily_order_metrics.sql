-- Mart: daily order-level metrics. Materialized as a table (not a view) —
-- this is meant to be refreshed on a schedule (Day 5's Airflow job), not
-- recomputed on every query. That's the whole point of a mart: cheap,
-- pre-aggregated numbers for dashboards, computed periodically rather than
-- live against the raw streaming table.

select
    date(created_at) as order_date,
    count(*) as total_orders,
    sum(case when is_cancelled then 1 else 0 end) as cancelled_orders,
    sum(case when not is_cancelled then total_amount else 0 end) as gross_revenue,
    round(avg(total_amount), 2) as avg_order_value

from {{ ref('stg_orders') }}
group by 1
order by 1 desc