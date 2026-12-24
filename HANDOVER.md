# Handover: where the project stands

_Last updated: 2026-12-23. Covers scaffold, DE-2 (staging), DE-3 (merged), DE-4 (tests and docs) and DE-5 (Airflow and reruns)._

## Done
- **dbt project scaffolded** in `dbt/` (Postgres, matching `docker-compose.yml`).
  - `dbt_project.yml`: staging config and the optional `day` var (intermediate/mart config left for DE-3).
  - `profiles.yml`: connects through `RAIYA_DB_*` env vars (no secrets in the file).
  - `macros/generate_schema_name.sql`: models land in schemas `staging`, `intermediate`, `mart` (not `public_staging`).
- **DE-2 staging models** in `dbt/models/staging/`: `stg_sales` (NorthStar) and `stg_online_sales` (AeroLink, columns renamed). Both give `sale_id, sale_date, amount, source`.
  - `select distinct` removes exact duplicate rows.
  - Incremental, `delete+insert`, unique key `(source, sale_id)`.
  - `day` var filters one date for backfills.
- **`scripts/load_raw.py`**: append-only loader, CSV -> `raw.northstar_fares` / `raw.aerolink_fares` (all text, plus `_source_file`, `_loaded_at`).
- `.env.example` updated from DuckDB to the Postgres variables. _(DE-4 note: this change never reached `main`. It was redone on the DE-4 branch.)_
- **DE-3** (Samuel, PR #11): `int_all_sales` (union all of both staging models, view) and `daily_sales` (total per `sale_date`, table), with `intermediate`/`mart` config in `dbt_project.yml`.

## Verified (throwaway Postgres 16 + dbt 1.11 in Docker)
| Test | Result |
|---|---|
| First build | 350 NorthStar + 150 AeroLink rows |
| Load exact duplicate file, rebuild | still 350 / 150 |
| Backfill `day=2026-08-11` run twice | still 350 / 150 |
| Load bad-amount file, rebuild | 355 rows, 350 distinct keys, so 5 key collisions: **the DE-4 unique test must fail on these** |

## DE-4: tests and documentation (Andrew)

### Done
- **Two custom generic tests** in `dbt/tests/generic/` (plain SQL, no `dbt_utils`, no `dbt deps`):
  - `unique_combination_of_columns`, applied to `(source, sale_id)`
  - `not_negative`, applied to `amount` and `total_amount`
- **29 tests across all four models**, configured in `_staging.yml`, `models/intermediate/_intermediate.yml` and `models/mart/_mart.yml`:
  - `not_null` on every column
  - `(source, sale_id)` uniqueness and `not_negative` on staging and `int_all_sales`
  - `accepted_values` (`northstar`, `aerolink`) on `source`
  - `unique` + `not_null` on `daily_sales.sale_date`, and `not_null` + `not_negative` on `total_amount`
- **Descriptions** for every model and column.
- **README.md** rewritten: setup, `.env` values, running, the tests, the duplicate / backfill / bad-file scenarios and cleanup. It keeps Suraiya's team, tickets and Git workflow sections, with the workflow's indentation fixed.
- **ADRs in `docs/adr/`**: 0001 ELT vs ETL (the decision note DE-4 asks for), 0002 PostgreSQL, 0003 raw layer, 0004 incremental staging and full-rebuild mart, 0005 tests, 0006 dbt venv. Each one names who made the decision.
- **`.env.example`**: DuckDB block replaced with `POSTGRES_USER`, `POSTGRES_PASSWORD`, `RAIYA_DB_NAME`, `POSTGRES_PORT`.

### Verified (throwaway Postgres 16 + dbt-core 1.11.15 / dbt-postgres 1.11.0, the Dockerfile pins)
| Test | Result |
|---|---|
| First build | 29/29 pass. 350 / 150 rows. `daily_sales` total 13,300,107.63, which matches a separate sum of the CSVs (and 147,554.93 on 2026-08-11) |
| Load exact duplicate file, rebuild | 29/29 pass, totals unchanged |
| Backfill `day=2026-08-11` twice | 29/29 pass, totals unchanged |
| **Load bad-amount file, rebuild** | **`unique_combination_of_columns_stg_sales_source__sale_id` FAIL 5. `int_all_sales` and `daily_sales` SKIPPED. Mart still 13,300,107.63.** (DE-4 "done when") |
| Delete the bad file from raw, `--full-refresh` | 29/29 pass, totals back to normal |
| Insert an AeroLink fare of -500.00 | `not_negative_stg_online_sales_amount` FAIL 1, mart skipped |

### Notes for DE-5 / DE-6
- **Always run `dbt build`, never `dbt run`.** Only `build` tests each model and skips what's downstream of a failure.
- A failed test makes `dbt build` exit non-zero, so the Airflow task fails. A retry won't fix bad data: remove the file from raw and run `--full-refresh`.
- `int_all_sales` is a **view**, so during a failure it already shows the bad rows. Only the `daily_sales` table keeps the old totals. Reports and the demo should read `mart.daily_sales`.
- Demo script for the bad-file scenario: README, section "Reruns, duplicates and bad files".

## DE-5: Airflow and reruns (Enoch)

### Done
- **`dags/sales_pipeline.py`**: `load_raw` (runs `scripts/load_raw.py`) then `dbt_build` (`dbt build --vars '{day: "{{ ds }}"}'`). Nightly at 02:00 UTC on an interval timetable, so `ds` is the sale date being processed. One retry after 2 minutes. `catchup=False`.
- **One writer at a time:** `max_active_runs=1`, plus both tasks in the `raiya_warehouse` pool (1 slot). The pool is needed because a backfill ignores `max_active_runs`. `airflow-init` in `docker-compose.yml` creates the pool.
- **Failure alert:** `SmtpNotifier` emails `ALERT_TO` through Mailpit once the last try fails, with the task, sale date, try count and log link.
- **`./scripts` mounted** into the Airflow containers (open item 1 below).
- **Staging fix:** the `day` filter now applies only when `is_incremental()`. Before, the first DAG run on an empty warehouse built staging from its own date only (see the first row below).
- **`tests/test_sales_pipeline_dag.py`**: 5 `unittest` checks (task order, one retry, `max_active_runs` and pool, `day` = `ds`, no catchup). They pass. Against a copy with `retries: 0` and no pool, 4 fail.
- **ADR 0007** records the schedule, pool and `day` decisions. README has a new section, "Airflow: sales_pipeline".

### Verified (compose stack: Airflow 3.3.2, dbt-core 1.11.15, Postgres 16; fresh `docker compose down -v` first)
| Test | Result |
|---|---|
| Before the staging fix: first runs for 2026-12-22 and 2026-08-11 on an empty warehouse | Both green, 29/29 tests, but `daily_sales` held 1 day (147,554.93). **This is the bug the fix closes** |
| First scheduled run after the fix (`day=2026-12-22`, empty warehouse) | 350 / 150 rows, 90 days, total 13,300,107.63 |
| Run 2026-08-11, then clear and rerun it twice | Total 13,300,107.63 and 2026-08-11 = 147,554.93 all three times. `raw.northstar_fares` 700 → 1,050 → 1,400; `stg_sales` stays 350 |
| Trigger 2026-07-15 and 2026-09-25 together | Second run started (15:55:50.94) after the first ended (15:55:50.37) |
| Backfill 08-10 to 08-13, before the pool | Backfill `max_active_runs` was 10: all three `dbt_build` tasks started at 15:59:52.81. Totals still right, but two writers at once |
| Same backfill with the pool | Six tasks one after another, none overlapping (16:04:06 to 16:04:40). Totals unchanged |
| Load `fares_northstar_bad_amount.csv`, run 2026-08-11 | `unique_combination_of_columns_stg_sales_source__sale_id` FAIL 1, 13 SKIP (`int_all_sales`, `daily_sales` and their tests), in attempt 1 and attempt 2. Run failed. One email: "[raiya] sales_pipeline failed: dbt_build for 2026-08-11". Mart still 13,300,107.63 |
| Delete the 5 bad rows from raw, `dbt build --full-refresh`, clear the failed run | 29/29 pass, the run goes green, totals back to 13,300,107.63 |

### Notes for DE-6
- Rerun a date with `airflow tasks clear`, not a second trigger: Airflow allows one run per logical date.
- `airflow backfill create --to-date` is the day **after** the last sale date wanted.
- `load_raw` reloads every file in `data/` on each run (ADR 0007, Consequences). Totals don't change; `raw` grows.
- After `docker compose down -v`, run `docker compose up airflow-init` again, or the pool won't exist and tasks will sit in the queue.

## How to run
```bash
python scripts/load_raw.py            # load data/ into raw (host needs psycopg2; RAIYA_DB_PASSWORD set)
cd dbt && dbt build                    # DBT_PROFILES_DIR=. if not in the container
dbt build --vars '{day: "2026-08-11"}' # backfill one date
dbt build --full-refresh               # after removing a bad file from raw
```

## Open items / for the next person
1. **`Dockerfile` and `init-db.sql` now exist** and the scaffold was re-checked against them: dbt-core 1.11.15 + dbt-postgres 1.11.0 (the Dockerfile pins) with the `raw`/`staging`/`mart` schemas from `init-db.sql` gives the same 350 / 150 result. The full stack WAS run on 2026-12-23: build OK, all 6 services healthy, `dbt debug` passes inside the container, load + `dbt build` gives 350 / 150 there too.
   - **Port clash:** if another compose project already holds 5432/8025/8080, set `POSTGRES_PORT`, `MAILPIT_UI_PORT`, `AIRFLOW_PORT` in `.env` (I used 15432/18025/18080).
   - ~~**`scripts/` is not mounted**~~ Done in DE-5: `./scripts:/opt/airflow/scripts` is in the compose volumes and `dags/` exists. `docker-compose (2).yml` is no longer in the repo.
2. **Raw loading is my design**, not in the tickets. The compose file mentions a `raw` layer but not who fills it. _(DE-5: the DAG's `load_raw` task now runs it before `dbt build`.)_
3. ~~PROJECT_BRIEF.md said DuckDB~~ Fixed: brief and tickets now say PostgreSQL, matching compose. _(DE-4 note: on `main`, PROJECT_BRIEF.md and TICKETS.md still say DuckDB. This fix didn't land either. Still open; ADR 0002 records that PostgreSQL is correct.)_
4. ~~**DE-3** (Samuel)~~ Done, merged in PR #11.
5. ~~**DE-4** (Andrew)~~ Done. See the DE-4 section above. Used custom generic tests, not `dbt_utils`.
6. A bad file stays in `raw` after loading; remove its rows there, then `dbt build --full-refresh`.
