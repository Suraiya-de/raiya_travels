{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key=['source', 'sale_id']
    )
}}

-- AeroLink fares, renamed to the shared contract (order_id -> sale_id,
-- order_date -> sale_date, total -> amount). Same rules as stg_sales.

select distinct
    order_id::text               as sale_id,
    order_date::date             as sale_date,
    total::numeric(12, 2)        as amount,
    'aerolink'                   as source
from {{ source('raw', 'aerolink_fares') }}
-- The day filter applies only to incremental runs: a first build or --full-refresh
-- always loads every date, so the table never starts with one day of history.
{% if is_incremental() and var('day', none) not in [none, ''] %}
where order_date::date = '{{ var("day") }}'::date
{% endif %}
