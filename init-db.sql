-- Runs once, the first time the postgres volume is created.
--
-- Two databases in one instance: `raiya_travels` (the warehouse, created by the image
-- from POSTGRES_DB) and `airflow` (Airflow's own metadata).
CREATE DATABASE airflow;

\connect raiya_travels

CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS mart;
