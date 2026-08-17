-- Staging: light cleaning only. No business logic here — that belongs in marts.
-- Materialized as a view since the underlying table changes continuously via
-- CDC; a view guarantees this always reflects the latest streamed state
-- without needing a separate refresh step.

select
    id as order_id,
    customer_id,
    status,
    total_amount,
    cast(from_iso8601_timestamp(created_at) as timestamp(6) with time zone) as created_at,
    cast(from_iso8601_timestamp(updated_at) as timestamp(6) with time zone) as updated_at,
    cast(from_iso8601_timestamp(cancelled_at) as timestamp(6) with time zone) as cancelled_at,
    (cancelled_at is not null) as is_cancelled

from {{ source('shop', 'orders') }}