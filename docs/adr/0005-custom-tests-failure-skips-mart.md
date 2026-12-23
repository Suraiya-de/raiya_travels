# ADR 0005: Custom tests, and a failed test skips the mart

**Date:** 2026-12-23 · **Decided by:** Andrew (DE-4) · **Ticket:** DE-4

## Context

The brief's success criteria include *"A failed test stops the mart from rebuilding."* DE-4 asks for `not_null` tests, a unique test on `source` and `sale_id` **together**, and a custom test for negative amounts.

dbt's built-in `unique` test checks one column only. The usual way to test several columns together is the `dbt_utils` package (`unique_combination_of_columns`). That adds a `packages.yml`, a `dbt deps` step on every machine and in the Airflow image, and a download from the internet at build time.

## Decision

1. **Two custom generic tests** live in `dbt/tests/generic/`, written in plain SQL:
   - `unique_combination_of_columns(combination_of_columns)` returns every combination that appears more than once. It's applied to `(source, sale_id)`.
   - `not_negative` returns every row where the column is below zero.
2. **The tests run at every layer**: `not_null` on all columns, `(source, sale_id)` uniqueness and `not_negative` on staging and `int_all_sales`, `accepted_values` on `source`, and on `daily_sales` `unique` / `not_null` on `sale_date` and `not_negative` on `total_amount`. That's 29 tests in total.
3. **All tests use the default severity, `error`.** The pipeline is always run with **`dbt build`**, never `dbt run`. `build` tests each model straight after building it and **skips everything downstream** of a failure.

## Consequences

- **Good:** loading `fares_northstar_bad_amount.csv` fails `unique_combination_of_columns_stg_sales_source__sale_id` with 5 rows. `int_all_sales` and `daily_sales` are then skipped, and `daily_sales` keeps its last correct totals. This is the DE-4 "done when", and it was checked against a real database.
- **Good:** no package, no `dbt deps`, no internet access needed at build time. Each test is a few lines anyone on the team can read.
- **Good:** a negative amount (a refund or a sign error) fails `not_negative` instead of quietly lowering a total. This was checked by inserting a −500.00 fare.
- **Cost:** we maintain our own version of a test that `dbt_utils` already provides. If the project adopts `dbt_utils` later for other reasons, swap ours for the package's version.
- **Cost:** `int_all_sales` is a **view**, so even while it's skipped, querying it directly shows the bad rows from staging. Only the `daily_sales` table is protected. Reports must read the mart, never the intermediate layer.
- **For DE-5:** a failed test makes `dbt build` exit non-zero, so the Airflow task fails (and is retried once, per DE-5). A retry won't fix bad data. The fix is to remove the file from raw and run `dbt build --full-refresh`.
