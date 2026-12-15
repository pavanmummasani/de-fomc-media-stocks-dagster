"""Run the Dagster assets against mocked APIs and a temporary DuckDB."""

from collections.abc import Iterator
from datetime import date
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import dagster as dg
import dlt
import duckdb
import pytest
import responses
from dagster_dlt import DagsterDltResource
from pydantic import SecretStr
from responses import matchers

from de_fomc_media_stocks_dagster.config import Settings, Ticker
from de_fomc_media_stocks_dagster.definitions import (
    NOT_SET,
    build_assets,
    databricks_destination,
    defs,
    prices_current_check,
    raw_pipeline,
)
from de_fomc_media_stocks_dagster.sources import tiingo
from de_fomc_media_stocks_dagster.sources.fred import FRED_URL
from de_fomc_media_stocks_dagster.sources.tiingo import TIINGO_URL

FRED_KEY = "fred-test-key"
TIINGO_KEY = "tiingo-test-key"
FRED_ASSET = "raw/fred/observations"
TIINGO_ASSET = "raw/tiingo/daily_prices"


# Keeps the developer's real .env out of these tests.
pytestmark = pytest.mark.usefixtures("isolated_settings")


@pytest.fixture(autouse=True)
def isolated_dlt(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Keep dlt state in the test folder."""
    monkeypatch.setenv("DLT_DATA_DIR", str(tmp_path / "dlt"))


@pytest.fixture
def api() -> Iterator[responses.RequestsMock]:
    """Mock all HTTP; a request nobody registered fails the test."""
    with responses.RequestsMock() as mock:
        yield mock


def make_settings(**overrides: Any) -> Settings:
    values: dict[str, Any] = {
        "app_env": "dev",
        "start_date": date(2020, 1, 1),
        "tickers": (Ticker(symbol="DIS"),),
        "fred_series": ("DFF",),
        "fred_api_key": SecretStr(FRED_KEY),
        "tiingo_api_key": SecretStr(TIINGO_KEY),
    }
    return Settings(**(values | overrides))


def ingest(
    settings: Settings, db: Path, asset: str, *, raise_on_error: bool = True
) -> dg.ExecuteInProcessResult:
    return dg.materialize(
        build_assets(settings, dlt.destinations.duckdb(str(db))),
        selection=[asset],
        resources={"dlt_resource": DagsterDltResource()},
        raise_on_error=raise_on_error,
    )


def query(db: Path, sql: str) -> list[tuple[Any, ...]]:
    with duckdb.connect(str(db), read_only=True) as connection:
        return connection.sql(sql).fetchall()


def price(day: str, close: float, *, split: float = 1.0) -> dict[str, Any]:
    return {
        "date": f"{day}T00:00:00.000Z",
        "open": close,
        "high": close,
        "low": close,
        "close": close,
        "volume": 1000,
        "adjClose": close,
        "divCash": 0.0,
        "splitFactor": split,
    }


def add_prices(
    api: responses.RequestsMock,
    symbol: str,
    rows: list[dict[str, Any]],
    **params: str,
) -> None:
    """Expect one Tiingo request with exactly these query parameters."""
    api.get(
        TIINGO_URL.format(symbol=symbol),
        json=rows,
        match=[
            matchers.query_param_matcher(params),
            matchers.header_matcher({"Authorization": f"Token {TIINGO_KEY}"}),
        ],
    )


def add_rates(api: responses.RequestsMock, observations: dict[str, str]) -> None:
    rows = [{"date": day, "value": value} for day, value in observations.items()]
    api.get(FRED_URL, json={"observations": rows})


def test_repo_definitions_load() -> None:
    dg.Definitions.validate_loadable(defs)
    keys = {spec.key.to_user_string() for spec in defs.resolve_all_asset_specs()}
    assert keys == {
        FRED_ASSET,
        TIINGO_ASSET,
        "raw/fomc/documents",
        "gold/fomc_media_stocks",
    }
    # A failed text load must not stop the prices, so the texts have their own job.
    texts = dg.AssetKey(["raw", "fomc", "documents"])
    price_job = defs.resolve_job_def("fomc_media_stocks_weekday_load_and_build")
    text_job = defs.resolve_job_def("fomc_media_stocks_weekday_load_fomc_texts")
    assert texts not in price_job.asset_layer.executable_asset_keys
    assert text_job.asset_layer.executable_asset_keys == {texts}


def test_fred_revision_replaces_the_old_value(
    api: responses.RequestsMock, tmp_path: Path
) -> None:
    db = tmp_path / "test.duckdb"
    add_rates(api, {"2020-01-01": "1.5", "2020-01-02": "."})
    ingest(make_settings(), db, FRED_ASSET)
    add_rates(api, {"2020-01-01": "1.6", "2020-01-02": "."})
    ingest(make_settings(), db, FRED_ASSET)

    sql = "SELECT series_id, date, value FROM dev_raw_fred.observations ORDER BY date"
    assert query(db, sql) == [
        ("DFF", date(2020, 1, 1), 1.6),
        ("DFF", date(2020, 1, 2), None),
    ]


def test_tiingo_second_run_reads_only_the_lookback(
    api: responses.RequestsMock, tmp_path: Path
) -> None:
    db = tmp_path / "test.duckdb"
    add_prices(
        api,
        "DIS",
        [price("2020-01-02", 148), price("2020-03-02", 120)],
        startDate="2020-01-01",
    )
    ingest(make_settings(), db, TIINGO_ASSET)
    add_prices(
        api,
        "DIS",
        [price("2020-03-02", 119.98), price("2020-03-03", 115.5)],
        startDate="2020-02-24",
    )
    ingest(make_settings(), db, TIINGO_ASSET)

    sql = "SELECT date, close FROM dev_raw_tiingo.daily_prices ORDER BY date"
    assert query(db, sql) == [
        (date(2020, 1, 2), 148.0),
        (date(2020, 3, 2), 119.98),
        (date(2020, 3, 3), 115.5),
    ]


def test_ticker_added_later_gets_its_full_history(
    api: responses.RequestsMock, tmp_path: Path
) -> None:
    db = tmp_path / "test.duckdb"
    dis = Ticker(symbol="DIS")
    add_prices(api, "DIS", [price("2026-03-02", 100)], startDate="2020-01-01")
    ingest(make_settings(tickers=(dis,)), db, TIINGO_ASSET)

    add_prices(api, "DIS", [price("2026-03-03", 101)], startDate="2026-02-23")
    add_prices(api, "VSNT", [price("2026-01-05", 45)], startDate="2026-01-05")
    vsnt = Ticker(symbol="VSNT", active_from=date(2026, 1, 5))
    ingest(make_settings(tickers=(dis, vsnt)), db, TIINGO_ASSET)

    sql = (
        "SELECT ticker, count(*) FROM dev_raw_tiingo.daily_prices GROUP BY 1 ORDER BY 1"
    )
    assert query(db, sql) == [("DIS", 2), ("VSNT", 1)]


def test_earlier_start_date_reloads_history(
    api: responses.RequestsMock, tmp_path: Path
) -> None:
    db = tmp_path / "test.duckdb"
    rows = [price("2022-03-01", 140)]
    add_prices(api, "DIS", rows, startDate="2022-01-01")
    ingest(make_settings(start_date=date(2022, 1, 1)), db, TIINGO_ASSET)
    add_prices(api, "DIS", rows, startDate="2020-01-01")
    ingest(make_settings(), db, TIINGO_ASSET)


def test_delisted_ticker_stops_after_its_last_day(
    api: responses.RequestsMock, tmp_path: Path
) -> None:
    db = tmp_path / "test.duckdb"
    settings = make_settings(
        tickers=(Ticker(symbol="WBD", active_until=date(2026, 10, 6)),)
    )
    add_prices(
        api,
        "WBD",
        [price("2026-10-06", 31)],
        startDate="2020-01-01",
        endDate="2026-10-06",
    )
    ingest(settings, db, TIINGO_ASSET)
    ingest(settings, db, TIINGO_ASSET)  # no second request registered
    assert len(api.calls) == 1


def test_ticker_delisted_before_start_date_is_skipped(
    api: responses.RequestsMock, tmp_path: Path
) -> None:
    settings = make_settings(
        tickers=(Ticker(symbol="OLD", active_until=date(2019, 1, 1)),)
    )
    ingest(settings, tmp_path / "test.duckdb", TIINGO_ASSET)
    assert [c.request.url for c in api.calls] == []


def test_no_prices_is_logged_and_keeps_no_cursor(
    api: responses.RequestsMock, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    db = tmp_path / "test.duckdb"
    settings = make_settings(tickers=(Ticker(symbol="BRK.B"),))
    add_prices(api, "BRK-B", [], startDate="2020-01-01")
    ingest(settings, db, TIINGO_ASSET)
    assert "Tiingo BRK.B: no prices since 2020-01-01" in caplog.text
    add_prices(api, "BRK-B", [price("2020-01-02", 228)], startDate="2020-01-01")
    ingest(settings, db, TIINGO_ASSET)


def failure_text(result: dg.ExecuteInProcessResult) -> str:
    assert not result.success
    return "\n".join(str(event) for event in result.all_events)


def test_fred_error_names_the_series_and_hides_the_key(
    api: responses.RequestsMock, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    api.get(FRED_URL, status=400, body=f"Bad Request: {'x' * 180}{FRED_KEY}")
    result = ingest(
        make_settings(), tmp_path / "test.duckdb", FRED_ASSET, raise_on_error=False
    )
    text = failure_text(result) + caplog.text
    assert "FRED DFF: HTTP 400: Bad Request" in text
    assert "fred-te" not in text  # not even the start of the key


@pytest.mark.parametrize(
    ("asset", "field"),
    [(FRED_ASSET, "fred_api_key"), (TIINGO_ASSET, "tiingo_api_key")],
)
def test_missing_key_fails_when_the_asset_runs(
    tmp_path: Path, asset: str, field: str
) -> None:
    result = ingest(
        make_settings(**{field: None}),
        tmp_path / "test.duckdb",
        asset,
        raise_on_error=False,
    )
    assert f"{field.upper()} is not set" in failure_text(result)


def test_delisted_ticker_is_read_until_corrections_settle(
    api: responses.RequestsMock, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db = tmp_path / "test.duckdb"
    settings = make_settings(
        tickers=(Ticker(symbol="WBD", active_until=date(2026, 10, 6)),)
    )
    for today, start, close in [
        (date(2026, 10, 6), "2020-01-01", 31.0),
        (date(2026, 10, 14), "2026-09-28", 31.02),
    ]:
        monkeypatch.setattr(tiingo, "market_today", lambda today=today: today)
        rows = [price("2026-10-05", close)]
        add_prices(api, "WBD", rows, startDate=start, endDate="2026-10-06")
        ingest(settings, db, TIINGO_ASSET)
    ingest(settings, db, TIINGO_ASSET)  # settled: no request
    sql = "SELECT close FROM dev_raw_tiingo.daily_prices"
    assert query(db, sql) == [(31.02,)]


def test_stale_ticker_fails_the_check(
    api: responses.RequestsMock, tmp_path: Path
) -> None:
    today = tiingo.market_today()
    settings = make_settings(
        tickers=(
            Ticker(symbol="DIS"),
            Ticker(symbol="PSKY"),
            Ticker(symbol="WBD", active_until=date(2026, 10, 6)),
        )
    )
    add_prices(api, "DIS", [price(today.isoformat(), 100)], startDate="2020-01-01")
    add_prices(api, "PSKY", [price("2026-10-05", 15)], startDate="2020-01-01")
    add_prices(
        api,
        "WBD",
        [price("2026-10-05", 31)],
        startDate="2020-01-01",
        endDate="2026-10-06",
    )
    destination = dlt.destinations.duckdb(str(tmp_path / "test.duckdb"))
    result = dg.materialize(
        [
            *build_assets(settings, destination),
            prices_current_check(settings, destination),
        ],
        selection=dg.AssetSelection.assets(TIINGO_ASSET),
        resources={"dlt_resource": DagsterDltResource()},
    )
    [check] = result.get_asset_check_evaluations()
    assert not check.passed
    assert check.metadata["stale_tickers"].value == {"PSKY": "2026-10-05"}


@pytest.mark.parametrize(
    "field", ["databricks_host", "databricks_http_path", "databricks_token"]
)
def test_missing_databricks_value_fails_before_connecting(field: str) -> None:
    settings = make_settings(
        **{
            "databricks_host": "example.databricks.com",
            "databricks_http_path": "/sql/1.0/warehouses/x",
            "databricks_token": SecretStr("test-token"),
            field: None,
        }
    )
    result = dg.materialize(
        build_assets(settings, databricks_destination(settings)),
        selection=[FRED_ASSET],
        resources={"dlt_resource": DagsterDltResource()},
        raise_on_error=False,
    )
    assert f"{field.upper()} is not set" in failure_text(result)


def test_missing_databricks_values_never_come_from_the_default_login(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = MagicMock()
    client.return_value.config.host = "https://other-workspace.databricks.com"
    monkeypatch.setattr("databricks.sdk.WorkspaceClient", client)

    settings = make_settings()
    destination = databricks_destination(settings)
    credentials = raw_pipeline("fred", settings, destination).sql_client().credentials
    assert credentials.server_hostname == NOT_SET
    assert credentials.http_path == NOT_SET
    assert credentials.access_token == NOT_SET


@pytest.mark.parametrize("first_load", [True, False])
def test_price_of_the_wrong_type_fails_and_keeps_the_table(
    api: responses.RequestsMock, tmp_path: Path, *, first_load: bool
) -> None:
    db = tmp_path / "test.duckdb"
    start = "2020-01-01"
    if not first_load:
        add_prices(api, "DIS", [price("2020-01-10", 148)], startDate=start)
        ingest(make_settings(), db, TIINGO_ASSET)
        start = "2020-01-03"
    bad = price("2020-01-13", 150) | {"close": "N/A"}
    add_prices(api, "DIS", [bad], startDate=start)
    result = ingest(make_settings(), db, TIINGO_ASSET, raise_on_error=False)
    assert "data_type" in failure_text(result)
    if not first_load:
        sql = "SELECT date, close FROM dev_raw_tiingo.daily_prices"
        assert query(db, sql) == [(date(2020, 1, 10), 148.0)]


def test_renamed_source_field_fails(
    api: responses.RequestsMock, tmp_path: Path
) -> None:
    row = price("2020-01-02", 148)
    row["closePrice"] = row.pop("close")
    add_prices(api, "DIS", [row], startDate="2020-01-01")
    result = ingest(
        make_settings(), tmp_path / "test.duckdb", TIINGO_ASSET, raise_on_error=False
    )
    assert "KeyError: 'close'" in failure_text(result)


@pytest.mark.parametrize(
    ("status", "requests_sent"),
    [pytest.param(429, 1, id="rate-limit"), pytest.param(400, 3, id="other-error")],
)
def test_rate_limit_is_not_retried(
    api: responses.RequestsMock, tmp_path: Path, status: int, requests_sent: int
) -> None:
    api.get(TIINGO_URL.format(symbol="DIS"), status=status, body="hourly allocation")
    destination = dlt.destinations.duckdb(str(tmp_path / "test.duckdb"))
    job = dg.Definitions(
        assets=build_assets(make_settings(), destination),
        jobs=[
            dg.define_asset_job(
                "ingest",
                selection=[TIINGO_ASSET],
                op_retry_policy=dg.RetryPolicy(max_retries=2),
            )
        ],
        resources={"dlt_resource": DagsterDltResource()},
    ).resolve_job_def("ingest")
    result = job.execute_in_process(raise_on_error=False)
    assert "hourly allocation" in failure_text(result)
    assert len(api.calls) == requests_sent
