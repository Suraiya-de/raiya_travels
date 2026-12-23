# ADR 0002: PostgreSQL, not DuckDB

**Date:** 2026-12-23 · **Decided by:** Suraiya (DE-1, project setup) · **Written by:** Andrew · **Ticket:** DE-4

## Context

The project brief and the first drafts of the tickets named **DuckDB** as the database. DuckDB is a single file on disk, which suits one person on a laptop. The brief itself lists the risk: *"Two jobs write to DuckDB at once"*, with the response *"Run only one job at a time"*.

Raiya Travels' ops server already runs **Docker and PostgreSQL**, and both are staying (as the header of `docker-compose.yml` says). Airflow also needs a database for its own metadata, and its official Docker setup uses PostgreSQL.

## Decision

The warehouse is **PostgreSQL 16**, running in the same Docker Compose stack as Airflow. One instance holds two databases:

- `raiya_travels`, the warehouse, with schemas `raw`, `staging`, `intermediate` and `mart`
- `airflow`, Airflow's own metadata

dbt connects with `dbt-postgres`, reading its connection details from the `RAIYA_DB_*` environment variables (`dbt/profiles.yml`). No password is written in the repository.

## Consequences

- **Good:** we match the real server, so what we demo is what would run there.
- **Good:** PostgreSQL handles several connections at once. Airflow, dbt and an analyst's query don't fight over a file lock the way they would with DuckDB.
- **Good:** one database server serves both Airflow and the warehouse, so there's one thing to run, back up and monitor.
- **Cost:** everyone needs Docker running. DuckDB needed nothing installed.
- **Cost:** PROJECT_BRIEF.md, TICKETS.md and `.env.example` were written for DuckDB and had to be brought in line. Where an older document still says DuckDB, PostgreSQL is correct.
- **Still true:** DE-5 limits the DAG to one run at a time. PostgreSQL doesn't need that limit for safety, but it keeps two runs of `dbt build` from replacing `daily_sales` at the same moment.
