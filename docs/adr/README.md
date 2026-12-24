# Architecture decision records

Each record explains one decision: the problem, what we chose, and what it costs us. Read them to understand **why** the pipeline is built the way it is.

| # | Decision | Decided by |
|---|---|---|
| [0001](0001-elt-not-etl.md) | ELT, not ETL (the ETL vs ELT decision note) | Team |
| [0002](0002-postgresql-not-duckdb.md) | PostgreSQL, not DuckDB | Suraiya |
| [0003](0003-append-only-raw-layer.md) | An append-only raw layer, all text, with the source file recorded | Michael |
| [0004](0004-incremental-staging-full-rebuild-mart.md) | Incremental staging on `(source, sale_id)`, and a mart rebuilt in full | Michael, Samuel |
| [0005](0005-custom-tests-failure-skips-mart.md) | Custom tests, and a failed test skips the mart | Andrew |
| [0006](0006-dbt-in-its-own-virtualenv.md) | dbt in its own Python environment inside the Airflow image | Suraiya |
| [0007](0007-airflow-schedule-and-one-writer.md) | Airflow runs one sale date per run, one warehouse writer at a time | Enoch |

## Adding one

Copy the newest record, give it the next number, and keep the same sections: **Context** (the problem), **Decision** (what we chose), **Consequences** (good and bad). Don't edit an old record when a decision changes. Write a new one that replaces it, and add a line at the top of the old one pointing to the new one.
