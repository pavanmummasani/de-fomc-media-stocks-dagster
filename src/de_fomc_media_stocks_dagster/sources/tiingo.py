"""Tiingo end-of-day prices.

Loads are incremental with one cursor per ticker, kept in dlt state. A single
shared cursor would skip the history of a ticker added later. Each run reads
the last ``LOOKBACK`` again to pick up late corrections.

Tiingo's adjusted prices are left out: each split or dividend rewrites their
whole history, so an incremental load would mix old and new adjustments. The
raw prices, ``split_factor`` and ``div_cash`` are enough to adjust later.
"""

import logging
from collections.abc import Iterator
from datetime import date, datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

import dlt
from dlt.extract import DltSource

from ..config import Settings, Ticker, require_secret
from . import SCHEMA_CONTRACT
from .http import get_json

logger = logging.getLogger(__name__)

TIINGO_URL = "https://api.tiingo.com/tiingo/daily/{symbol}/prices"
LOOKBACK = timedelta(days=7)
MARKET_TIMEZONE = "America/New_York"

# Our column name -> Tiingo field.
PRICE_FIELDS = {
    "open": "open",
    "high": "high",
    "low": "low",
    "close": "close",
    "volume": "volume",
    "div_cash": "divCash",
    "split_factor": "splitFactor",
}


def market_today() -> date:
    """Today's date in New York."""
    return datetime.now(ZoneInfo(MARKET_TIMEZONE)).date()


def _next_start(
    ticker: Ticker, history_start: date, cursor: dict[str, Any] | None
) -> date | None:
    """First date to request, or None when the ticker is fully loaded."""
    start = history_start
    # An earlier start than last time means history is missing: start over.
    if cursor and date.fromisoformat(cursor["start"]) <= start:
        if ticker.active_until and cursor["final"] == ticker.active_until.isoformat():
            return None
        start = max(start, date.fromisoformat(cursor["last"]) - LOOKBACK)
    if ticker.active_until and start > ticker.active_until:
        return None
    return start


def tiingo_source(settings: Settings) -> DltSource:
    """Build the Tiingo source. The API key is checked when it runs."""

    @dlt.resource(
        name="daily_prices",
        write_disposition="merge",
        primary_key=["ticker", "date"],
        schema_contract=SCHEMA_CONTRACT,
        columns={
            "date": {"data_type": "date"},
            **{
                column: {"data_type": "bigint" if column == "volume" else "double"}
                for column in PRICE_FIELDS
            },
        },
    )
    def daily_prices() -> Iterator[list[dict[str, Any]]]:
        """Unadjusted daily prices, one row per ticker and trading day."""
        api_key = require_secret(settings.tiingo_api_key, "TIINGO_API_KEY")
        cursors = dlt.current.resource_state().setdefault("cursors", {})
        for ticker in settings.tickers:
            symbol = ticker.symbol
            cursor = cursors.get(symbol)
            history_start = max(
                settings.start_date, ticker.active_from or settings.start_date
            )
            start = _next_start(ticker, history_start, cursor)
            if start is None:
                logger.info("Tiingo %s: fully loaded, skipped", symbol)
                continue
            params = {"startDate": start.isoformat()}
            if ticker.active_until:
                params["endDate"] = ticker.active_until.isoformat()
            data = get_json(
                # Tiingo writes share classes with a dash: BRK-B, not BRK.B.
                TIINGO_URL.format(symbol=symbol.replace(".", "-")),
                what=f"Tiingo {symbol}",
                secret=api_key,
                params=params,
                headers={"Authorization": f"Token {api_key}"},
            )
            rows = [
                {
                    "ticker": symbol,
                    "date": row["date"][:10],
                    **{col: row[field] for col, field in PRICE_FIELDS.items()},
                }
                for row in data
            ]
            if not rows:
                logger.warning("Tiingo %s: no prices since %s", symbol, start)
                continue
            yield rows
            until = ticker.active_until
            cursors[symbol] = {
                "start": history_start.isoformat(),
                "last": max(row["date"] for row in rows),
                # Set once the correction window after the last day has passed.
                "final": (
                    until.isoformat()
                    if until and market_today() > until + LOOKBACK
                    else None
                ),
            }

    @dlt.source(name="tiingo")
    def source() -> Any:
        return daily_prices

    return source()
