{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key=['source', 'sale_id']
    )
}}

-- NorthStar fares, cleaned: typed columns, exact duplicate rows removed.
-- Incremental on (source, sale_id): re-loading a row replaces it, never adds a second copy.
-- Same sale_id with a DIFFERENT amount is NOT removed here on purpose; the unique
-- test (DE-4) must catch it.

select distinct
    sale_id::text                as sale_id,
    sale_date::date              as sale_date,
    amount::numeric(12, 2)       as amount,
    'northstar'                  as source
from {{ source('raw', 'northstar_fares') }}
-- The day filter applies only to incremental runs: a first build or --full-refresh
-- always loads every date, so the table never starts with one day of history.
{% if is_incremental() and var('day', none) not in [none, ''] %}
where sale_date::date = '{{ var("day") }}'::date
{% endif %}
