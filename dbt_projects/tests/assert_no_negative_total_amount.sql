-- Singular test: fails if any order has a negative total_amount.
-- This is exactly the kind of business-rule test generic tests (unique,
-- not_null, accepted_values) can't express — dbt fails the test if this
-- query returns ANY rows.

select *
from {{ ref('stg_orders') }}
where total_amount < 0