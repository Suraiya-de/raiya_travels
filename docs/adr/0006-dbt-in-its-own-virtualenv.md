# ADR 0006: dbt in its own Python environment inside the Airflow image

**Date:** 2026-12-23 · **Decided by:** Suraiya (DE-1, project setup) · **Written by:** Andrew · **Ticket:** DE-4

## Context

Airflow runs `dbt build`, so dbt has to be installed where Airflow's tasks run. Airflow and dbt each pin their own versions of shared libraries (SQLAlchemy, protobuf, jinja2 and others), and the two sets of pins conflict.

The quick way to install it is `_PIP_ADDITIONAL_REQUIREMENTS` in the compose file. That puts dbt into Airflow's own Python and reinstalls it every time a container starts. The Airflow docs say that option is for development only.

## Decision

The `Dockerfile` builds on `apache/airflow:3.3.2-python3.12` and installs dbt **once, at image build time**, into a separate virtualenv:

- `/opt/dbt-venv` with `dbt-core==1.11.15` and `dbt-postgres==1.11.0` (pinned)
- `dbt` on the `PATH` is a link to `/opt/dbt-venv/bin/dbt`, and `$DBT_BIN` holds the full path
- Airflow never imports dbt. Tasks call it as a separate program, e.g. `BashOperator(bash_command="dbt build --project-dir /opt/airflow/dbt")`
- `DBT_PROFILES_DIR=/opt/airflow/dbt` is set in `docker-compose.yml`, so `profiles.yml` sits next to the project

## Consequences

- **Good:** Airflow's libraries and dbt's can't break each other, and upgrading one doesn't touch the other.
- **Good:** containers start quickly and work offline, because nothing is installed at start-up.
- **Good:** everyone runs the same pinned dbt version, so "works on my machine" problems go away. DE-4 checked the tests with these exact versions.
- **Cost:** changing the dbt version means editing the `Dockerfile` and running `docker compose build` again.
- **Cost:** the DAG uses dbt through the command line (BashOperator), not through a Python library. That's simple, but any extra per-model detail has to come from dbt's output or its `target/run_results.json`.
