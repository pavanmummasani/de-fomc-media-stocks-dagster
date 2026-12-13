# 0001: Dagster as the orchestrator, not Airflow

**Status:** Accepted

**Context:** The pipeline needs scheduled ingestion (dlt), dbt runs on
Snowflake and a trigger for a Databricks job. It runs on a Windows laptop
with 16 GB RAM, without Docker. Airflow is the most common orchestrator in
job postings, but it does not run natively on Windows and needs a scheduler,
a webserver and a metadata database.

**Decision:** Use Dagster. It runs natively on Windows, is light enough for
the laptop, and models the pipeline as assets, which matches dlt tables, dbt
models and gold tables one to one. Official integrations exist for dlt
(`dagster-dlt`), dbt (`dagster-dbt`) and Databricks (`dagster-databricks`).
The author already uses Dagster at work.

**Consequence:** No Airflow experience comes from this project; Airflow may
be a later side project. Asset lineage across dlt, dbt and Databricks is
visible in one UI.
