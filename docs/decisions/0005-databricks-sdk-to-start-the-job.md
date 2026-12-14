# 0005: databricks-sdk to start the Databricks job

**Status:** Accepted

**Context:** After the raw loads, Dagster must start one existing Databricks
job and wait for it. Record 0001 named `dagster-databricks` for this. That
package adds PySpark and Spark integrations this repo does not use. Version
0.29.33 also needs `databricks-sdk` below 0.156, while dlt already brings 0.175.

**Decision:** Call the job with `databricks-sdk` from one Dagster asset. It
finds the job by name and `APP_ENV`, so no job ID is stored, and it stops
unless exactly one job matches. The host and token come only from this
project's settings, never from the machine's default Databricks login.

**Consequence:** No new package is installed. The repo has about 100 lines of its
own for waiting, cancelling and reading the result. Dagster shows the silver
and gold tables as one asset, not one per table; the table list stays in the
Databricks repo.
