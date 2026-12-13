"""FRED interest rate and CPI observations.

Every run reads each series in full from ``start_date`` and merges on
(series_id, date). FRED revises past values, and the series are small, so
this catches every revision for one request per series.
"""

from collections.abc import Iterator
from typing import Any

import dlt
from dlt.extract import DltSource

from ..config import Settings, require_secret
from . import SCHEMA_CONTRACT
from .http import get_json

FRED_URL = "https://api.stlouisfed.org/fred/series/observations"
MISSING_VALUE = "."


def fred_source(settings: Settings) -> DltSource:
    """Build the FRED source. The API key is checked when it runs."""

    @dlt.resource(
        name="observations",
        write_disposition="merge",
        primary_key=["series_id", "date"],
        schema_contract=SCHEMA_CONTRACT,
        columns={
            "date": {"data_type": "date"},
            "value": {"data_type": "double", "nullable": True},
        },
    )
    def observations() -> Iterator[list[dict[str, Any]]]:
        """FRED observations, one row per series and date."""
        api_key = require_secret(settings.fred_api_key, "FRED_API_KEY")
        for series_id in settings.fred_series:
            data = get_json(
                FRED_URL,
                what=f"FRED {series_id}",
                secret=api_key,
                params={
                    "series_id": series_id,
                    "api_key": api_key,
                    "file_type": "json",
                    "observation_start": settings.start_date.isoformat(),
                },
            )
            yield [
                {
                    "series_id": series_id,
                    "date": row["date"],
                    "value": (
                        None if row["value"] == MISSING_VALUE else float(row["value"])
                    ),
                }
                for row in data["observations"]
            ]

    @dlt.source(name="fred")
    def source() -> Any:
        return observations

    return source()
