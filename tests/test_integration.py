"""Load a few real days from FRED and Tiingo into Databricks.

Run with ``uv run poe test-integration`` from the repo root, with ``.env``
filled in. Writes to ``test_raw_*`` schemas and drops them afterwards.
"""

from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path

import dagster as dg
import dlt
import pytest
from dagster_dlt import DagsterDltResource

from de_fomc_media_stocks_dagster.config import Settings, Ticker, get_settings
from de_fomc_media_stocks_dagster.definitions import (
    build_assets,
    databricks_destination,
)

pytestmark = pytest.mark.integration

TABLES = {"test_raw_fred": "observations", "test_raw_tiingo": "daily_prices"}


@pytest.fixture
def settings(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Settings:
    """Real credentials, a short date range and the ``test`` environment."""
    monkeypatch.setenv("DLT_DATA_DIR", str(tmp_path / "dlt"))
    return get_settings().model_copy(
        update={
            "app_env": "test",
            "start_date": datetime.now(UTC).date() - timedelta(days=14),
            "tickers": (Ticker(symbol="DIS"),),
            "fred_series": ("DFF",),
        }
    )


@pytest.fixture
def pipelines(settings: Settings) -> Iterator[dict[str, dlt.Pipeline]]:
    """Pipelines to query the test schemas, dropped at the end."""
    handles = {
        name: dlt.pipeline(
            pipeline_name=f"{name}_check",
            dataset_name=name,
            destination=databricks_destination(settings),
        )
        for name in TABLES
    }
    yield handles
    for pipeline in handles.values():
        with pipeline.sql_client() as client:
            for dataset in (client.dataset_name, client.staging_dataset_name):
                with client.with_alternative_dataset_name(dataset):
                    if client.has_dataset():
                        client.drop_dataset()


def test_real_load_into_databricks(
    settings: Settings, pipelines: dict[str, dlt.Pipeline]
) -> None:
    result = dg.materialize(
        build_assets(settings, databricks_destination(settings)),
        resources={"dlt_resource": DagsterDltResource()},
    )
    assert result.success
    for name, table in TABLES.items():
        with pipelines[name].sql_client() as client:
            rows = client.execute_sql(
                f"SELECT count(*) FROM {client.make_qualified_table_name(table)}"  # noqa: S608
            )
        assert rows
        assert rows[0][0] > 0
