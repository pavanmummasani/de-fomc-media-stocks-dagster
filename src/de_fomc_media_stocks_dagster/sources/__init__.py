"""dlt sources, one module per API."""

from dlt.common.schema.typing import TSchemaContract

# Without this, dlt puts a value of the wrong type in a new column, such as
# close__v_text, and leaves the real one empty. Fail the run instead.
SCHEMA_CONTRACT: TSchemaContract = {"data_type": "freeze"}
