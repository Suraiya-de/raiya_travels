"""Nightly Raiya Travels fare pipeline: load the fare CSVs into raw, then dbt build.

Each run covers one sale date, the run's logical date (`ds`). The schedule is an
interval timetable, so the run for 2026-08-11 starts after that day has ended and
dbt gets `day: 2026-08-11`. A backfill of a date gets the same `day`.

Rerun safety comes from the models, not from this file: raw is append-only,
staging removes duplicates and replaces rows by (source, sale_id), and
daily_sales is rebuilt in full. Running a date twice gives the same totals.
"""
import os
from datetime import timedelta

import pendulum
from airflow.providers.smtp.notifications.smtp import SmtpNotifier
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, CronDataIntervalTimetable

DBT_PROJECT_DIR = "/opt/airflow/dbt"
LOAD_RAW_SCRIPT = "/opt/airflow/scripts/load_raw.py"
# One slot, created by airflow-init in docker-compose.yml.
WAREHOUSE_POOL = "raiya_warehouse"

failure_alert = SmtpNotifier(
    to=os.environ.get("ALERT_TO", "amina.pricing@raiya.test"),
    subject="[raiya] sales_pipeline failed: {{ ti.task_id }} for {{ ds }}",
    html_content=(
        "<p>Task <b>{{ ti.task_id }}</b> failed for sale date <b>{{ ds }}</b> "
        "after {{ ti.try_number }} tries.</p>"
        "<p>mart.daily_sales still holds the last good totals. "
        "Log: {{ ti.log_url }}</p>"
    ),
)

with DAG(
    dag_id="sales_pipeline",
    description="Load NorthStar and AeroLink fares into raw, then dbt build for one sale date",
    schedule=CronDataIntervalTimetable("0 2 * * *", timezone="UTC"),
    start_date=pendulum.datetime(2026, 7, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={
        # A backfill ignores max_active_runs (it has its own, default 10), so the
        # one-slot pool is what stops two runs writing to the warehouse at once.
        "pool": WAREHOUSE_POOL,
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
        "on_failure_callback": failure_alert,
    },
    tags=["raiya", "dbt"],
) as dag:
    load_raw = BashOperator(
        task_id="load_raw",
        bash_command=f"python {LOAD_RAW_SCRIPT}",
    )

    # `dbt build`, not `dbt run`: a failed test skips every model downstream of
    # it, so mart.daily_sales keeps its last good totals.
    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=(
            f"dbt build --project-dir {DBT_PROJECT_DIR} "
            "--vars '{day: \"{{ ds }}\"}'"
        ),
    )

    load_raw >> dbt_build
