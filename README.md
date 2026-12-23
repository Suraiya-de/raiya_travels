# Raiya Travels: The Duplicate Fare Problem

Module M06 (Data Transformation and Orchestration, dbt + Airflow) project for Raiya Travels, Tamale, Ghana.

Raiya Travels receives nightly fare files from two consolidators, **NorthStar** and **AeroLink**. If a file arrives twice or a job is rerun, fares get counted twice and the morning pricing report is wrong. This pipeline produces correct daily fare totals even with duplicate files, reruns and backfills.

## How it works

```
CSV files -> staging -> intermediate -> daily fare mart
```

We use **ELT**: raw files are loaded into PostgreSQL first, then transformed inside the warehouse with dbt. Airflow runs the dbt steps nightly.

| Layer | Models | Notes |
|---|---|---|
| Staging | `stg_sales`, `stg_online_sales` | Columns `sale_id`, `sale_date`, `amount`, `source`. Exact duplicates removed, incremental on (`source`, `sale_id`), optional `day` var for backfills |
| Intermediate | `int_all_sales` | `union all` of both sources |
| Mart | `daily_sales` | Total fare amount per day |

A failed dbt test stops the mart from rebuilding.

## Repository layout

```
Dockerfile           Airflow 3 image with dbt in its own virtualenv (/opt/dbt-venv)
docker-compose.yml   Postgres 16, Airflow (LocalExecutor) and Mailpit
init-db.sql          Creates the airflow DB and raw / staging / mart schemas
.env.example         Template for local secrets (copy to .env, never commit)
data/                NorthStar sample fares (sale_id, sale_date, amount)
data/online/         AeroLink sample fares (order_id, order_date, total)
fares_northstar_duplicate.csv     Test: exact duplicate of the NorthStar file
fares_northstar_bad_amount.csv    Test: repeated sale_id with different amounts
PROJECT_BRIEF.md     Problem, goals, scope, roles, success criteria
TICKETS.md           Work items DE-1 onward
dags/, dbt/          Airflow DAG and dbt project (mounted into containers)
```

> `dags/` and `dbt/` are mounted by `docker-compose.yml` and are being built by the team per `TICKETS.md`.

## Getting started

Requires Docker and Docker Compose.

```bash
cp .env.example .env          # fill in every blank; never commit .env
docker compose build          # Airflow 3 image + dbt
docker compose up airflow-init
docker compose up -d
```

Generate secrets for the blanks in `.env`, for example:

```bash
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"   # AIRFLOW_FERNET_KEY
openssl rand -hex 32                                                                         # JWT / API secret keys
```

`POSTGRES_PASSWORD` is also required by `docker-compose.yml`, so add it to your `.env`.

- Airflow UI: http://localhost:8080
- Mailpit (pipeline alerts): http://localhost:8025

## Success criteria

- Daily fare totals match a hand calculation.
- Adding a duplicate file does not change the totals.
- Running or backfilling a date twice gives the same result.
- A failed test stops the mart from rebuilding.
- Both NorthStar and AeroLink fares are included in every KPI.

## Team

| Member | Responsibility |
|---|---|
| Suraiya | Repository, project setup and sample data |
| Michael | Staging models and incremental loading |
| Samuel | Intermediate and mart models |
| Andrew | Tests and documentation |
| Enoch | Airflow, reruns and backfills |

## Contributing — Git workflow

`main` is protected. Nobody pushes directly to it.

1. **Clone** the repo (once):
2.    ```bash
   git clone https://github.com/Suraiya-de/raiya_travels.git
      cd raiya_travels
         ```
         2. **Create your branch** before doing any work:
            ```bash
               git checkout -b feature/de-2-staging-models
                  ```
                  3. **Push your branch** (not main):
                     ```bash
                        git add .
                           git commit -m "Add stg_sales model"
                              git push origin feature/de-2-staging-models
                                 ```
                                 4. **Open a Pull Request** on GitHub targeting `main`.
                                 5. Wait for a review and approval — then it gets merged.

                                 > **Never run** `git push origin main` — it will be rejected by the branch protection rule.

                                 ## Project tickets

                                 | Ticket | Title | Assignee | Depends on |
                                 |--------|-------|----------|------------|
                                 | [DE-1](../../issues/2) | Project setup and sample data | Suraiya | — |
                                 | [DE-2](../../issues/3) | Staging models | Michael | DE-1 |
                                 | [DE-3](../../issues/4) | Intermediate and mart models | Samuel | DE-2 |
                                 | [DE-4](../../issues/5) | Tests and documentation | Andrew | DE-1 / DE-3 |
                                 | [DE-5](../../issues/6) | Airflow and reruns | Enoch | DE-1 / DE-3 |
                                 | [DE-6](../../issues/7) | Integration and demo | Everyone | DE-1–DE-5 |

Based on Module 06 (AmaliTech LMS).
