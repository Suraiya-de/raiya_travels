-- NorthStar and AeroLink fares in one list, one row per staged fare.
-- union all, not union: exact duplicates are already removed in staging, and a
-- sale_id repeated with a different amount must stay visible to the tests.

select
    sale_id,
    sale_date,
    amount,
    source
from {{ ref('stg_sales') }}

union all

select
    sale_id,
    sale_date,
    amount,
    source
from {{ ref('stg_online_sales') }}
