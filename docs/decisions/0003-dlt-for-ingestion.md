# 0003: dlt for ingestion

**Status:** Accepted

**Context:** FRED and Tiingo data must land in Databricks now and in
Snowflake later, with retries, merges and load history. Writing that per
warehouse is repeated work. Managed tools such as Fivetran cost money or need
a server.

**Decision:** Use dlt, run by Dagster through `dagster-dlt`. Each source
loads into its own schema, `<env>_raw_<source>`, merging on its natural key.

- FRED reads each series in full every run. FRED revises past values, and
  four small requests catch every revision.
- Tiingo is incremental, with one cursor per ticker in dlt state, and reads
  the last seven days again for late corrections. One shared cursor would
  skip the history of a ticker added later.
- A schema contract freezes column types. New source fields are ignored; a
  missing field or a value of the wrong type fails the run before it loads.
- Tests load into a temporary DuckDB, so CI needs no warehouse.

**Consequence:** Snowflake needs a new destination, not new source code. A
missed schedule needs no backfill: the next run continues from the cursor.
Raw tables keep only the latest value; revision history needs snapshots.
