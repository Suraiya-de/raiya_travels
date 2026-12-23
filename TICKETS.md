# GitHub Issues — Raiya Travels Pipeline

---

## DE-1: Project setup and sample data
**Owner:** Suraiya · **Depends on:** nothing

- Create the GitHub repository, dbt project (DuckDB) and `.gitignore`.
- Add NorthStar fare files in `data/` with columns `sale_id`, `sale_date`, `amount`.
- Add AeroLink fare files in `data/online/` with columns `order_id`, `order_date`, `total`.
- Prepare two test files **outside** `data/`:
  - An exact duplicate of the NorthStar file (`fares_northstar_duplicate.csv`)
  - A file with repeated `sale_id` values but different amounts (`fares_northstar_bad_amount.csv`)

**Done when:** every teammate can clone the project and `dbt debug` passes.

---

## DE-2: Staging models
**Owner:** Michael · **Depends on:** DE-1

- Build `stg_sales` and `stg_online_sales` with columns `sale_id`, `sale_date`, `amount`, `source`.
- Remove exact duplicate rows.
- Make both incremental, using `source` and `sale_id` as the unique key.
- Add the optional `day` variable for backfills.

**Done when:** loading the exact duplicate file adds no extra rows.

---

## DE-3: Intermediate and mart models
**Owner:** Samuel · **Depends on:** DE-2

- Build `int_all_sales`, combining both sources with `union all`.
- Build `daily_sales` as a table with total fare amount per day.

**Done when:** totals match a hand calculation.

---

## DE-4: Tests and documentation
**Owner:** Andrew · **Depends on:** DE-1 to start, DE-3 to finish

- Add `not_null` tests, and a unique test on `source` and `sale_id` together.
- Add a custom test for negative amounts.
- Write model descriptions, the README and the ETL vs ELT decision note.

**Done when:** the repeated `sale_id` with a different amount fails the test and `daily_sales` is skipped.

---

## DE-5: Airflow and reruns
**Owner:** Enoch · **Depends on:** DE-1 to start, DE-3 to finish

- Build the `sales_pipeline` DAG running `dbt build`, with one retry.
- Pass the run date to dbt as `day`.
- Limit runs to one at a time.
- Test a failure, a rerun and a backfill, and check the logs.

**Done when:** running a date twice gives the same totals.

---

## DE-6: Integration and demo
**Owner:** Everyone · **Depends on:** DE-1 to DE-5

- Merge all work and run from a fresh clone.
- Run the duplicate, failure and backfill tests. After removing a bad file, rebuild with `dbt build --full-refresh`.
- Rehearse the demo — each engineer explains their own ticket.

**Done when:** the pipeline runs clean from a fresh clone and the team is ready to present.
