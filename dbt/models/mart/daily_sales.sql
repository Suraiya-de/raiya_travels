-- Total fare amount per sale date, both consolidators together.
-- Rebuilt as a full table on every run, so a rerun or backfill replaces the
-- totals instead of adding to them.

select
    sale_date,
    sum(amount) as total_amount
from {{ ref('int_all_sales') }}
group by sale_date
