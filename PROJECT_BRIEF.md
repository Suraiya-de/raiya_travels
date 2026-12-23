# Project Brief: The Duplicate Fare Problem
## Module: M06, Data Transformation and Orchestration (dbt + Airflow)
**Team:** Five data engineers
**Timeline:** Build this evening, present tomorrow at 3pm

---

## Problem

Raiya Travels receives nightly fare files from two consolidators. If a file arrives twice, or a pipeline job is rerun, fares can be counted twice and Amina's morning report will be wrong — the same problem that caused two analysts to produce two different "average fare by airline" tables from the same file.

---

## Goal

Build a small pipeline that produces correct daily fare totals, even with duplicate files, reruns and backfills.

---

## Objectives

1. Explain ETL vs ELT and why we chose ELT.
2. Build tested dbt staging, intermediate and mart models.
3. Run dbt from Airflow and handle test failures.
4. Make reruns and backfills safe.
5. Add AeroLink as a second consolidator source.

---

## How It Works

```
CSV files → staging → intermediate → daily fare mart
```

Airflow runs the dbt steps on a nightly schedule.

**Tools:** dbt, DuckDB, Airflow, Python, Git and GitHub

---

## Scope

**Included:** NorthStar and AeroLink fare files, duplicate removal, dbt tests, incremental loading, documentation and one Airflow DAG.

**Not included:** Dashboards, cloud deployment and real-time data.

**Extra if time allows:** A separate Airflow task for each dbt model.

---

## Team Roles

| Member | Responsibility |
|---|---|
| Suraiya | Repository, project setup and sample data |
| Michael | Staging models and incremental loading |
| Samuel | Intermediate and mart models |
| Andrew | Tests and documentation |
| Enoch | Airflow, reruns and backfills |

---

## Success Criteria

- Daily fare totals match a hand calculation.
- Adding a duplicate file does not change the totals.
- Running or backfilling a date twice gives the same result.
- A failed test stops the mart from rebuilding.
- Both NorthStar and AeroLink fares are included in every KPI.

---

## Deliverables

- GitHub repository
- Working dbt project and Airflow DAG
- README and ETL vs ELT decision note
- Short team demo

---

## Risks

| Risk | Response |
|---|---|
| Installation problems | Set up and check every laptop first |
| Parts don't fit together | Agree on column and model names early |
| Limited time | Get the basic pipeline working before extras |
| Two jobs write to DuckDB at once | Run only one job at a time |

---

*Based on Module 06: Data Transformation and Orchestration (dbt + Airflow) — AmaliTech LMS*
*Raiya Travels · Tamale, Ghana*
