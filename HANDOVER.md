# Handover: where the project stands

_Last updated: 2026-12-23. Covers scaffold, DE-2 (staging), DE-3 (merged) and DE-4 (tests and docs)._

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
   - **`scripts/` is not mounted** into the Airflow containers, so the DAG can't run `load_raw.py` yet. Add `./scripts:/opt/airflow/scripts` to the compose volumes (Enoch). Still missing: `dags/` (`README.md` done in DE-4). `docker-compose (2).yml` is an identical copy of `docker-compose.yml` and can be deleted.
2. **Raw loading is my design**, not in the tickets. The compose file mentions a `raw` layer but not who fills it. Airflow will need a load task before `dbt build`.
3. ~~PROJECT_BRIEF.md said DuckDB~~ Fixed: brief and tickets now say PostgreSQL, matching compose. _(DE-4 note: on `main`, PROJECT_BRIEF.md and TICKETS.md still say DuckDB. This fix didn't land either. Still open; ADR 0002 records that PostgreSQL is correct.)_
4. ~~**DE-3** (Samuel)~~ Done, merged in PR #11.
5. ~~**DE-4** (Andrew)~~ Done. See the DE-4 section above. Used custom generic tests, not `dbt_utils`.
6. A bad file stays in `raw` after loading; remove its rows there, then `dbt build --full-refresh`.
