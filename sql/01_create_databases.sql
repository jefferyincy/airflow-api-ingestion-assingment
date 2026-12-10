-- Runs once, on first container start. Airflow keeps its metadata in the
-- "airflow" database, so the application gets its own.

CREATE DATABASE ingestion;
