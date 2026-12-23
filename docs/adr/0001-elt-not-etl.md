# ADR 0001: ELT, not ETL (the ETL vs ELT decision note)

**Date:** 2026-12-23 · **Decided by:** the team · **Written by:** Andrew · **Ticket:** DE-4

## The question

Raiya Travels receives nightly fare files from two consolidators, NorthStar and AeroLink. A file can arrive twice, a job can be rerun, and a date can be backfilled. We need daily fare totals that stay correct in all three cases. Should we clean the data **before** it reaches the database (ETL) or load it as received and clean it **inside** the database (ELT)?

## The two options

| | ETL: Extract, Transform, Load | ELT: Extract, Load, Transform |
|---|---|---|
| Where cleaning happens | In a script or tool outside the database | Inside the database, in SQL (dbt) |
| What the database holds | Only the cleaned result | The raw files as received, plus the cleaned layers built from them |
| Fixing a mistake | Find the original file and run the script again | Rebuild from the raw tables already in the database |
| Where tests run | Inside the script, if anyone writes them | dbt tests on every model, in the same run that builds it |

## Decision

**We use ELT.** `scripts/load_raw.py` loads every CSV, unchanged and append-only, into the `raw` schema in PostgreSQL. dbt then builds `staging` → `intermediate` → `mart` inside the same database.

```
CSV files ──load_raw.py──▶ raw (as received) ──dbt──▶ staging ──▶ intermediate ──▶ mart.daily_sales
```

## Why

1. **We can see what actually arrived.** Our problem is duplicate and conflicting files. Because raw keeps every row with its `_source_file` and `_loaded_at`, we can show exactly which file brought a duplicate or a changed amount. With ETL, the evidence would be gone once the script had "fixed" it.
2. **Reruns and backfills are safe by design.** Every layer can be rebuilt from raw. Staging is incremental on `(source, sale_id)` with `delete+insert`, and `daily_sales` is rebuilt in full each run, so running the same date twice gives the same totals. To undo a bad file, we delete its rows from raw and run `dbt build --full-refresh`.
3. **The rules live in one place.** The cleaning logic is versioned SQL in `dbt/models/`, reviewed through pull requests. This addresses the original incident: two analysts produced two different "average fare by airline" tables from the same file because each applied their own rules.
4. **Tests guard the report.** dbt runs `not_null`, `(source, sale_id)` uniqueness and non-negative amount tests straight after each model is built. If one fails, `daily_sales` is skipped and keeps its last correct totals. Amina never sees a total built on bad data.
5. **Adding a source is cheap.** AeroLink was added as one more raw table and one staging model (`stg_online_sales`) that renames its columns to the shared contract. Nothing downstream changed.
6. **It fits what we have.** PostgreSQL is already on the ops server, and a night's data is a few hundred rows. Doing the work inside the database costs nothing extra and needs no separate transformation server.

## What it costs us

- **Bad data does land in the database.** It stays in `raw` until someone removes it. The tests stop it from reaching the mart, but cleaning up raw is a manual step (see the README).
- **Raw is all text.** Types are applied in staging. A malformed date or amount fails at the staging step, not at load time.
- **Raw needs access control.** It holds every row ever received, so only the pipeline and engineers should be able to read it.

## When ETL would be the better choice

- The data includes personal or card details that must be masked **before** they are stored anywhere.
- The transformation is something SQL handles badly, such as parsing PDFs or calling an external API for each row.
- Database compute is expensive enough that loading raw data and transforming it there costs more than doing the work outside.

None of these applies to Raiya Travels' fare files today.
