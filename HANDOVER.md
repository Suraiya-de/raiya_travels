# Handover: where the project stands

_Last updated: 2026-12-23. Covers scaffold + DE-2 (staging)._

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
- `.env.example` updated from DuckDB to the Postgres variables.

## Verified (throwaway Postgres 16 + dbt 1.11 in Docker)
| Test | Result |
|---|---|
| First build | 350 NorthStar + 150 AeroLink rows |
| Load exact duplicate file, rebuild | still 350 / 150 |
| Backfill `day=2026-08-11` run twice | still 350 / 150 |
| Load bad-amount file, rebuild | 355 rows, 350 distinct keys, so 5 key collisions: **the DE-4 unique test must fail on these** |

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
   - **`scripts/` is not mounted** into the Airflow containers, so the DAG can't run `load_raw.py` yet. Add `./scripts:/opt/airflow/scripts` to the compose volumes (Enoch). Still missing: `dags/`, `README.md`. `docker-compose (2).yml` is an identical copy of `docker-compose.yml` and can be deleted.
2. **Raw loading is my design**, not in the tickets. The compose file mentions a `raw` layer but not who fills it. Airflow will need a load task before `dbt build`.
3. ~~PROJECT_BRIEF.md said DuckDB~~ Fixed: brief and tickets now say PostgreSQL, matching compose.
4. **DE-3** (Samuel): `int_all_sales` (union all of both stg models) and `daily_sales` (table). Add their `+schema`/`+materialized` config to `dbt_project.yml` (`intermediate`, `mart`).
5. **DE-4** (Andrew): tests, including unique on `(source, sale_id)` (needs `dbt_utils` or a singular test) and the negative-amount test. Descriptions for staging are in `_staging.yml`.
6. A bad file stays in `raw` after loading; remove its rows there, then `dbt build --full-refresh`.
