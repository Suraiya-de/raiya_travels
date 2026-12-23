# Raiya Travels: Airflow 3 with dbt in its OWN virtualenv.
#
# Why a separate venv: Airflow and dbt each pin their own dependency trees
# (SQLAlchemy, protobuf, jinja2, ...). Installing dbt into Airflow's Python
# (e.g. via _PIP_ADDITIONAL_REQUIREMENTS) mixes the two and reinstalls on
# every container start; the Airflow docs call that option dev-only.
# Here dbt is baked into the image once, in /opt/dbt-venv, and Airflow never
# imports it: tasks call the dbt executable as a separate process.
#
# How a DAG calls it (BashOperator):
#
#   BashOperator(
#       task_id="dbt_build",
#       bash_command="dbt build --project-dir /opt/airflow/dbt",
#   )
#
# `dbt` on the PATH is a symlink to /opt/dbt-venv/bin/dbt. The full path
# /opt/dbt-venv/bin/dbt (also in $DBT_BIN) works too. DBT_PROFILES_DIR is set
# in docker-compose.yml, so profiles.yml lives in ./dbt next to the project.

FROM apache/airflow:3.3.2-python3.12

ARG DBT_CORE_VERSION=1.11.15
ARG DBT_POSTGRES_VERSION=1.11.0

USER root
RUN python -m venv /opt/dbt-venv \
 && /opt/dbt-venv/bin/pip install --no-cache-dir --upgrade pip \
 && /opt/dbt-venv/bin/pip install --no-cache-dir \
        "dbt-core==${DBT_CORE_VERSION}" \
        "dbt-postgres==${DBT_POSTGRES_VERSION}" \
 && ln -s /opt/dbt-venv/bin/dbt /usr/local/bin/dbt \
 && chown -R airflow:0 /opt/dbt-venv

ENV DBT_BIN=/opt/dbt-venv/bin/dbt
USER airflow
