# ADR 0007: Airflow runs one sale date per run, one warehouse writer at a time

**Date:** 2026-12-23 · **Decided by:** Enoch (DE-5, Airflow and reruns) · **Written by:** Enoch · **Ticket:** DE-5

## Context

DE-5 asks for a `sales_pipeline` DAG that runs `dbt build` with one retry, passes the run date to dbt as `day`, and runs one job at a time. Testing it in the compose stack (Airflow 3.3.2) turned up three problems the ticket doesn't mention:

1. **The default schedule gives the wrong date.** In Airflow 3 a cron schedule's run at 02:00 on 23 December has logical date 23 December, a day with no fares yet.
2. **The first run loaded one day of history.** The staging models applied the `day` filter even when their table did not exist yet. On a fresh warehouse the first nightly run built staging from that date alone, and `daily_sales` held 1 day (147,554.93) instead of 90 (13,300,107.63), with every test passing.
3. **A backfill ignores `max_active_runs`.** `airflow backfill create` has its own limit, default 10. A three-date backfill started its `dbt_build` tasks at the same instant. `max_active_tasks=1` didn't help either: in Airflow 3 it counts tasks within one run, not across runs.

## Decision

- **Interval schedule.** `CronDataIntervalTimetable("0 2 * * *")`: the run for a sale date starts at 02:00 the next morning, and its logical date (`ds`) is the sale date. Scheduled runs, manual runs and backfills all pass `--vars '{day: "{{ ds }}"}'`.
- **`day` applies only to incremental runs.** In `stg_sales` and `stg_online_sales` the filter is `is_incremental() and day is set`. A first build or `--full-refresh` always loads every date. (This amends ADR 0004.)
- **One-slot pool.** Both tasks run in the `raiya_warehouse` pool (1 slot), created by `airflow-init`. Only one task writes to the warehouse at any moment, whatever started the run. `max_active_runs=1` stays for the scheduled case.
- **Two tasks:** `load_raw` (runs `scripts/load_raw.py`) then `dbt_build`. Each retries once after 2 minutes. When the last try fails, `SmtpNotifier` emails `ALERT_TO` through Mailpit.
- **`catchup=False`.** Unpausing does not start a run for every night since the start date; past dates go through `airflow backfill create`.

## Consequences

- **Good:** running or backfilling a date any number of times leaves the totals unchanged. Tested on 2026-12-23; the results are in `HANDOVER.md`, section DE-5.
- **Good:** a fresh warehouse gets its full history on the first run, whichever date that run is for.
- **Good:** a failed test fails the task, the retry fails the same way, one email is sent, and `mart.daily_sales` keeps its last good totals.
- **Cost:** `load_raw` appends every file in `data/` on each run, so `raw` grows by 500 rows a night. Staging removes the copies, so totals don't change. A real feed would load only new files.
- **Cost:** a retry can't fix bad data. Recovery is by hand: delete the file's rows from raw, `dbt build --full-refresh`, then clear the failed run.
- **Cost:** `airflow backfill create --to-date` is the day **after** the last sale date wanted, because a run is created only once its interval has ended.
- **Cost:** the pool must exist. A fresh `docker compose up airflow-init` creates it; without it the tasks would wait in the queue and never start.
