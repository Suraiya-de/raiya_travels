# ADR 0004: Incremental staging on (source, sale_id), and a mart rebuilt in full

> **Amended by [ADR 0007](0007-airflow-schedule-and-one-writer.md):** the `day` var now applies only to incremental runs. A first build or `--full-refresh` loads every date.

**Date:** 2026-12-23 · **Decided by:** Michael (DE-2, staging) and Samuel (DE-3, mart) · **Written by:** Andrew · **Ticket:** DE-4

## Context

Three things can make a fare count twice: the same file loaded twice, a rerun of the same night, and a backfill of a date that was already processed. Raw keeps every copy (ADR 0003), so the models must turn "everything that arrived" into "each sale once", and running them again must not add anything.

A sale is identified by **who sent it and their id**. NorthStar and AeroLink number their sales independently, so `sale_id` alone isn't unique, but `(source, sale_id)` is.

## Decision

**Staging** (`stg_sales`, `stg_online_sales`):

- `select distinct` removes exact duplicate rows (the same file loaded twice).
- Incremental, with `incremental_strategy='delete+insert'` and `unique_key=['source', 'sale_id']`. On each run, rows whose key is in the new batch are deleted, then the batch is inserted. Reprocessing a sale replaces it instead of adding a copy.
- The optional `day` var (`--vars '{day: "2026-08-11"}'`) limits a run to one sale date, for backfills.
- A `sale_id` repeated with a **different** amount is deliberately **not** removed. Staging can't know which amount is right, so it keeps both and lets the test fail (ADR 0005).

**Intermediate** (`int_all_sales`): `union all`, not `union`. `union` would quietly merge rows, and a conflict must stay visible to the tests.

**Mart** (`daily_sales`): materialized as a **table**, rebuilt from scratch on every run. Nothing is ever added to an existing total.

## Consequences

- **Good:** loading a duplicate file, rerunning a night or backfilling a date twice all give the same totals. This was checked in DE-2 and again in DE-4: 350 NorthStar + 150 AeroLink rows, total 13,300,107.63, before and after.
- **Good:** the mart has no state of its own, so it can't drift from the layers below it.
- **Cost:** an incremental run only deletes keys that appear in the new batch. After a bad file is removed from raw, any of its `(source, sale_id)` keys that no longer exist in raw stay in staging. Always follow a removal with `dbt build --full-refresh`.
- **Cost:** rebuilding `daily_sales` in full each night is fine at this size. At millions of rows it would need to become incremental too.
