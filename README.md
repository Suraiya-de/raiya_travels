# Raiya Travels: The Duplicate Fare Problem

Module M06 (Data Transformation and Orchestration, dbt + Airflow) project for Raiya Travels, Tamale, Ghana.

Raiya Travels receives nightly fare files from two consolidators, **NorthStar** and **AeroLink**. If a file arrives twice, or a job is rerun, fares can be counted twice and the morning report is wrong. This pipeline produces **correct daily fare totals** even with duplicate files, reruns and backfills.

```
CSV files ──load_raw.py──▶ raw ──dbt──▶ staging ──▶ intermediate ──▶ mart.daily_sales
                                          (tests run after every model; a failure skips everything downstream)
```

**Stack:** PostgreSQL 16 · dbt 1.11 (dbt-postgres) · Airflow 3 · Python · Docker Compose

We load first and transform inside the database (ELT). The reasons are in the [ETL vs ELT decision note](docs/adr/0001-elt-not-etl.md). Every other design decision is recorded in [docs/adr/](docs/adr/README.md).

---

## Layers

| Layer | Schema | Model | What it does |
|---|---|---|---|
| Raw | `raw` | `northstar_fares`, `aerolink_fares` | Files exactly as received, all text, append-only. Adds `_source_file` and `_loaded_at`. Filled by `scripts/load_raw.py`. |
| Staging | `staging` | `stg_sales`, `stg_online_sales` | Types the columns, renames AeroLink to the shared contract, removes exact duplicate rows. Incremental on `(source, sale_id)`. |
| Intermediate | `intermediate` | `int_all_sales` | Both sources in one list (`union all`). |
| Mart | `mart` | `daily_sales` | Total fare per `sale_date`. Rebuilt in full every run. |

Every model outputs the same four columns: `sale_id`, `sale_date`, `amount`, `source`. `daily_sales` outputs `sale_date` and `total_amount`.

---

## Getting started

You need Docker Desktop and Git.

```bash
git clone https://github.com/Suraiya-de/raiya_travels.git
cd raiya_travels

cp .env.example .env            # then fill in every blank (see below)
docker compose build            # Airflow 3 image with dbt in its own venv
docker compose up airflow-init  # one time: sets up Airflow's database and admin user
docker compose up -d            # start everything
```

Fill these in `.env`:

| Variable | How to get a value |
|---|---|
| `POSTGRES_PASSWORD`, `AIRFLOW_ADMIN_PASSWORD` | Any password you choose |
| `AIRFLOW_FERNET_KEY` | `python -c "import base64,os;print(base64.urlsafe_b64encode(os.urandom(32)).decode())"` |
| `AIRFLOW_JWT_SECRET`, `AIRFLOW_API_SECRET_KEY` | `python -c "import secrets;print(secrets.token_hex(32))"` |

- Airflow UI: http://localhost:8080 (the admin user and password from `.env`)
- Mailpit (pipeline alerts): http://localhost:8025

**Port already in use?** If another project holds 5432, 8080 or 8025, set `POSTGRES_PORT`, `AIRFLOW_PORT` or `MAILPIT_UI_PORT` in `.env` (for example 15432 / 18080 / 18025).

Check that dbt can reach the database:

```bash
docker compose exec airflow-scheduler bash -c "cd /opt/airflow/dbt && dbt debug"
```

---

## Running the pipeline

**1. Load the CSVs into `raw`** (from your machine; needs `pip install psycopg2-binary`):

```bash
# PowerShell: $env:RAIYA_DB_PASSWORD="<your POSTGRES_PASSWORD>"   (and $env:RAIYA_DB_PORT if you changed POSTGRES_PORT)
export RAIYA_DB_PASSWORD=<your POSTGRES_PASSWORD>
python scripts/load_raw.py                  # every file in data/ and data/online/
python scripts/load_raw.py some_file.csv    # one file; routed by its header
```

**2. Build and test with dbt** (inside the container):

```bash
docker compose exec airflow-scheduler bash
cd /opt/airflow/dbt

dbt build                                    # build every model and run every test
dbt build --vars '{day: "2026-08-11"}'       # backfill a single sale date
dbt build --full-refresh                     # rebuild staging from scratch (after removing a bad file)
dbt docs generate && dbt docs serve --port 8081   # browse model and column descriptions
```

Always use `dbt build`, not `dbt run`. `build` runs each model's tests straight after the model and skips anything downstream of a failure. `run` builds the models without testing them.

---

## Airflow: `sales_pipeline`

The DAG in [dags/sales_pipeline.py](dags/sales_pipeline.py) runs the two steps above every night at 02:00 UTC, for the previous day's sale date:

```
load_raw  ──▶  dbt_build --vars '{day: "<sale date>"}'
```

| Setting | Value | Why |
|---|---|---|
| Schedule | `CronDataIntervalTimetable("0 2 * * *")` | The run at 02:00 on 12 August has logical date (`ds`) 11 August, the day it processes |
| `retries` | 1, after 2 minutes | Covers a passing hiccup (database restart). A failed test fails the retry too |
| `max_active_runs` | 1 | One scheduled or manual run at a time |
| `pool` | `raiya_warehouse`, 1 slot | A backfill ignores `max_active_runs`. The pool stops two tasks writing to the warehouse together, whatever started them |
| `catchup` | `False` | Unpausing doesn't start a run for every night since July. Use a backfill instead |
| On failure | Email to `ALERT_TO` (Mailpit) | Sent once, after the last try |

The DAG is paused when first loaded. Unpause it in the UI, or:

```bash
docker compose exec airflow-scheduler airflow dags unpause sales_pipeline
```

On an empty warehouse the first run loads every date, whatever its own date is: the `day` filter applies only once the staging tables exist ([ADR 0007](docs/adr/0007-airflow-schedule-and-one-writer.md)).

**Run one date by hand:**

```bash
docker compose exec airflow-scheduler airflow dags trigger sales_pipeline --logical-date 2026-08-11T02:00:00+00:00
```

**Rerun a date** (Airflow allows one run per logical date, so clear it instead of triggering again):

```bash
docker compose exec airflow-scheduler airflow tasks clear sales_pipeline --start-date 2026-08-11 --end-date 2026-08-11T23:59 --yes
```

**Backfill a range.** `--to-date` is the day **after** the last sale date you want: this runs 10, 11 and 12 August, one task at a time. `--reprocess-behavior completed` reruns dates that already succeeded.

```bash
docker compose exec airflow-scheduler airflow backfill create --dag-id sales_pipeline \
    --from-date 2026-08-10 --to-date 2026-08-13 --reprocess-behavior completed
```

**When `dbt_build` fails:** a failed test makes `dbt build` exit non-zero, the retry fails the same way, an email arrives in Mailpit (http://localhost:8025) with a link to the log, and `mart.daily_sales` keeps its last good totals. Fix the data (see "Removing a bad file" below), run `dbt build --full-refresh`, then clear the failed run.

**Logs:** in the UI (open the run, then the task), or on disk at `logs/dag_id=sales_pipeline/run_id=<run>/task_id=<task>/attempt=<n>.log`. The dbt summary line is `Done. PASS=… ERROR=… SKIP=…`.

**DAG checks** (one retry, the pool, the `day` var, task order), run inside the Airflow image:

```bash
docker compose run --rm -v ./tests:/opt/airflow/tests airflow-scheduler \
    python -m unittest discover -s /opt/airflow/tests -v
```

---

## Tests

All tests are configured in the `_*.yml` file next to each model. The two custom tests are in [dbt/tests/generic/](dbt/tests/generic/).

| Test | Where | What it catches |
|---|---|---|
| `not_null` | every column of every model | A blank `sale_id`, `sale_date`, `amount` or `source` |
| `unique_combination_of_columns` on `(source, sale_id)` | `stg_sales`, `stg_online_sales`, `int_all_sales` | **The same sale sent again with a different amount.** Exact duplicates are already removed in staging, so any repeat left here is a conflict. |
| `not_negative` | `amount`, `total_amount` | A negative fare (a refund or a sign error) that would lower the total |
| `accepted_values` | `source` | A source other than `northstar` or `aerolink` |
| `unique` | `daily_sales.sale_date` | Two total rows for the same date |

**A failed test stops the mart.** If a staging test fails, `int_all_sales` and `daily_sales` are **skipped**. `daily_sales` keeps its last correct totals until the problem is fixed. `int_all_sales` is a view, though, so querying it directly during a failure already shows the bad rows. Only the `daily_sales` table is protected.

---

## Reruns, duplicates and bad files

Commands for running these checks yourself:

| Scenario | Command | Expected result |
|---|---|---|
| Normal run | `load_raw.py`, then `dbt build` | Passes. 350 NorthStar + 150 AeroLink rows. |
| Same file twice | `python scripts/load_raw.py fares_northstar_duplicate.csv`, then `dbt build` | Passes. Still 350 / 150, and the totals don't change. |
| Rerun or backfill a date twice | `dbt build --vars '{day: "2026-08-11"}'` twice | Passes. The same totals both times. |
| Same `sale_id`, different amount | `python scripts/load_raw.py fares_northstar_bad_amount.csv`, then `dbt build` | **Fails**: the `(source, sale_id)` test on `stg_sales` finds 5 conflicts, and `int_all_sales` + `daily_sales` are skipped. |

**Removing a bad file.** Raw is append-only, so a bad file stays until you delete it:

```sql
delete from raw.northstar_fares where _source_file = 'fares_northstar_bad_amount.csv';
```

Then run `dbt build --full-refresh`. Staging is rebuilt from what is left in raw, every test passes, and `daily_sales` is rebuilt.

---

## Project layout

```
.
├── dags/sales_pipeline.py     Airflow DAG: load_raw, then dbt_build for one sale date
├── data/                      sample fare files (NorthStar in data/, AeroLink in data/online/)
├── dbt/
│   ├── dbt_project.yml        layer config (schemas, materializations) and the `day` var
│   ├── profiles.yml           connection from RAIYA_DB_* env vars (no secrets)
│   ├── macros/                generate_schema_name: schemas named staging / intermediate / mart
│   ├── models/
│   │   ├── staging/           stg_sales, stg_online_sales, sources and tests
│   │   ├── intermediate/      int_all_sales
│   │   └── mart/              daily_sales
│   └── tests/generic/         custom tests: not_negative, unique_combination_of_columns
├── docs/adr/                  architecture decision records (0001 is the ETL vs ELT note)
├── scripts/load_raw.py        CSV -> raw loader
├── tests/                     DAG checks (unittest, run inside the Airflow image)
├── fares_northstar_*.csv      test files: exact duplicate and conflicting amounts (kept out of data/)
├── docker-compose.yml         Postgres, Airflow, Mailpit; airflow-init creates the raiya_warehouse pool
├── Dockerfile                 Airflow image with dbt in /opt/dbt-venv
├── init-db.sql                creates the airflow database and the raw/staging/mart schemas
├── .env.example               template for local secrets (copy to .env, never commit)
├── PROJECT_BRIEF.md           problem, goals, scope, roles, success criteria
├── HANDOVER.md                current state and open items
└── TICKETS.md                 work items DE-1 onward
```

---

## Success criteria

| Criterion | How the pipeline meets it |
|---|---|
| Daily fare totals match a hand calculation. | `daily_sales` is a plain `sum(amount)` per date over `int_all_sales`. |
| Adding a duplicate file does not change the totals. | Staging uses `select distinct` and is incremental on `(source, sale_id)`. |
| Running or backfilling a date twice gives the same result. | `delete+insert` incremental staging and a full rebuild of `daily_sales` each run. |
| A failed test stops the mart from rebuilding. | `dbt build` skips everything downstream of a failed test. |
| Both NorthStar and AeroLink fares are included in every KPI. | `int_all_sales` is a `union all` of both staging models, and `daily_sales` reads only from it. |

---

## Team and tickets

| Ticket | Title | Owner | Depends on |
|--------|-------|-------|------------|
| [DE-1](../../issues/2) | Project setup and sample data | Suraiya | — |
| [DE-2](../../issues/3) | Staging models | Michael | DE-1 |
| [DE-3](../../issues/4) | Intermediate and mart models | Samuel | DE-2 |
| [DE-4](../../issues/5) | Tests and documentation | Andrew | DE-1 / DE-3 |
| [DE-5](../../issues/6) | Airflow and reruns | Enoch | DE-1 / DE-3 |
| [DE-6](../../issues/7) | Integration and demo | Everyone | DE-1 to DE-5 |

## Contributing: Git workflow

`main` is protected. Nobody pushes directly to it.

1. **Clone** the repo (once):
   ```bash
   git clone https://github.com/Suraiya-de/raiya_travels.git
   cd raiya_travels
   ```
2. **Get the latest `main` and create your branch** before doing any work:
   ```bash
   git checkout main
   git pull
   git checkout -b feature/de-4-tests-and-docs
   ```
3. **Commit and push your branch** (not main). Start each commit message with the ticket:
   ```bash
   git add .
   git commit -m "DE-4: add not_null and unique tests"
   git push -u origin feature/de-4-tests-and-docs
   ```
4. **Open a pull request** on GitHub targeting `main`, and fill in the template.
5. Wait for a review and approval. Then it gets merged.

If `main` moves on while you work, run `git pull origin main` on your branch before opening the PR.

> **Never run** `git push origin main`. The branch protection rule rejects it. Never commit `.env`.

---

Based on Module 06 (AmaliTech LMS).
