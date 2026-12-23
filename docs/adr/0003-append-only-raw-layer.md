# ADR 0003: An append-only raw layer, all text, with the source file recorded

**Date:** 2026-12-23 · **Decided by:** Michael (DE-2) · **Written by:** Andrew · **Ticket:** DE-4

## Context

ELT (ADR 0001) means the CSVs must be loaded into the database before dbt can transform them. The tickets didn't say who loads them or how; `docker-compose.yml` mentions a `raw` layer but nothing fills it. The whole project is about files that arrive twice or with changed values, so the load has to keep the evidence, not hide it.

## Decision

`scripts/load_raw.py` loads each CSV into the `raw` schema:

- **Append-only.** Every load inserts rows. Nothing is updated or deleted, so a file that arrives twice is stored twice.
- **All columns as text.** Values are stored exactly as written in the file. Types (`date`, `numeric(12,2)`) are applied in staging.
- **Two tracking columns** are added: `_source_file` (the file name) and `_loaded_at` (when it was loaded).
- **Routed by header.** A file starting with `sale_id` goes to `raw.northstar_fares`, one starting with `order_id` goes to `raw.aerolink_fares`.

Removing duplicates is the job of the staging models (ADR 0004), not of the load.

## Consequences

- **Good:** raw is a complete record of what arrived. `_source_file` shows exactly which file brought a duplicate or a conflicting amount.
- **Good:** the loader can never fail because a value has the wrong type, so no file is half-loaded. A bad value fails in staging, where dbt reports it.
- **Good:** every layer can be rebuilt from raw at any time.
- **Cost:** bad data stays in raw until someone removes it. The fix is manual: `delete from raw.<table> where _source_file = '<file>'`, then `dbt build --full-refresh`.
- **Cost:** raw only grows. That's fine at a few hundred rows a night, but a real deployment would need a retention rule.
- **Open:** `scripts/` is not yet mounted into the Airflow containers, so the DAG (DE-5) can't call the loader yet. See HANDOVER.md.
