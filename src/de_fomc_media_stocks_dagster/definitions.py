"""Dagster definitions: dlt loads the raw tables, then Databricks builds gold.

Run ``uv run poe dev`` from the repo root. Settings are read when this
module loads, so an invalid ``project_config.yaml`` stops the code location.
Credentials are checked when an asset runs, so CI can load this without any.
"""

from collections.abc import Iterator
from datetime import date, timedelta
from typing import Any

import dagster as dg
import dlt
from dagster_dlt import DagsterDltResource, DagsterDltTranslator, dlt_assets
from dagster_dlt.translator import DltResourceTranslatorData
from dlt.common.destination import Destination
from dlt.extract import DltSource
from dlt.pipeline.exceptions import PipelineStepFailed

from .config import Settings, get_settings, require_databricks_login
from .databricks_job import find_job, run_job, workspace_client
from .errors import ConfigError, JobError, RateLimitError
from .logging_setup import configure_logging
from .sources.fomc import fomc_source
from .sources.fred import fred_source
from .sources.tiingo import MARKET_TIMEZONE, market_today, tiingo_source

# Tiingo publishes closes by about 17:30 New York time and corrects until 20:00.
LOAD_AND_BUILD_CRON = "30 20 * * 1-5"
LOAD_TEXTS_CRON = "0 20 * * 1-5"
FRESHNESS = dg.FreshnessPolicy.cron(
    deadline_cron="0 22 * * 1-5",
    lower_bound_delta=timedelta(hours=2),
    timezone=MARKET_TIMEZONE,
)
# Longer than any market closure, shorter than anyone would miss.
STALE_AFTER = timedelta(days=7)
NOT_SET = "not-set"


class RawTranslator(DagsterDltTranslator):
    """Name assets ``raw/<source>/<table>`` and give them a freshness policy."""

    def __init__(self, group: str) -> None:
        super().__init__()
        self.group = group

    def get_asset_spec(self, data: DltResourceTranslatorData) -> dg.AssetSpec:
        """Return the spec for one dlt resource."""
        resource = data.resource
        return (
            super()
            .get_asset_spec(data)
            .replace_attributes(
                key=["raw", resource.source_name, resource.name],
                deps=[],
                group_name=self.group,
                freshness_policy=FRESHNESS,
            )
        )


def databricks_destination(settings: Settings) -> Destination[Any, Any]:
    """Databricks SQL warehouse; files are staged in a Unity Catalog volume.

    Missing values become ``NOT_SET``: given None, dlt would take them
    from the machine's default Databricks login, maybe another workspace.
    ``require_databricks`` reports them when an asset runs.

    Staged files stay in the volume: ``keep_staged_files=False`` fails every
    load in dlt 1.33, which removes the folder as if it were a file.
    """
    token = settings.databricks_token
    return dlt.destinations.databricks(
        credentials={
            "catalog": settings.databricks_catalog,
            "server_hostname": settings.databricks_host or NOT_SET,
            "http_path": settings.databricks_http_path or NOT_SET,
            "access_token": token.get_secret_value() if token else NOT_SET,
        },
    )


def require_databricks(settings: Settings, destination: Destination[Any, Any]) -> None:
    """Raise ``ConfigError`` if a value Databricks needs is not set."""
    if destination.destination_name != "databricks":
        return
    require_databricks_login(settings)
    if settings.databricks_http_path is None:
        msg = "DATABRICKS_HTTP_PATH is not set; add it to .env"
        raise ConfigError(msg)


def find_rate_limit(exc: BaseException | None) -> RateLimitError | None:
    """Find a ``RateLimitError`` inside the exceptions dlt wraps around it."""
    while exc:
        if isinstance(exc, RateLimitError):
            return exc
        exc = exc.__cause__ or exc.__context__
    return None


def raw_pipeline(
    source_name: str, settings: Settings, destination: Destination[Any, Any]
) -> dlt.Pipeline:
    """Pipeline that loads one source into the schema ``<env>_raw_<source>``."""
    name = f"{settings.app_env}_raw_{source_name}"
    return dlt.pipeline(pipeline_name=name, dataset_name=name, destination=destination)


def raw_assets(
    step: str,
    source: DltSource,
    settings: Settings,
    destination: Destination[Any, Any],
    group: str = "raw",
) -> dg.AssetsDefinition:
    """One Dagster asset per table of ``source``, loaded by the step ``step``."""

    @dlt_assets(
        dlt_source=source,
        dlt_pipeline=raw_pipeline(source.name, settings, destination),
        name=step,
        dagster_dlt_translator=RawTranslator(group),
    )
    def _assets(
        context: dg.AssetExecutionContext, dlt_resource: DagsterDltResource
    ) -> Iterator[Any]:
        require_databricks(settings, destination)
        try:
            yield from dlt_resource.run(context=context)
        except PipelineStepFailed as exc:
            if limit := find_rate_limit(exc):
                raise dg.Failure(str(limit), allow_retries=False) from exc
            raise

    return _assets


def prices_current_check(
    settings: Settings, destination: Destination[Any, Any]
) -> dg.AssetChecksDefinition:
    """Check that every ticker still trading has a recent price.

    A renamed ticker keeps returning its old history, so loads stay green.
    """

    @dg.asset_check(
        asset=dg.AssetKey(["raw", "tiingo", "daily_prices"]),
        description="Every ticker still trading has a price from the last 7 days.",
    )
    def prices_are_current() -> dg.AssetCheckResult:
        require_databricks(settings, destination)
        with raw_pipeline("tiingo", settings, destination).sql_client() as client:
            table = client.make_qualified_table_name("daily_prices")
            rows = client.execute_sql(
                f"SELECT ticker, max(date) FROM {table} GROUP BY ticker"  # noqa: S608 -- fixed table name
            )
        newest: dict[str, date] = {row[0]: row[1] for row in rows or []}
        today = market_today()
        stale = {
            ticker.symbol: str(newest.get(ticker.symbol, "no prices"))
            for ticker in settings.tickers
            if (ticker.active_from or today) <= today <= (ticker.active_until or today)
            and newest.get(ticker.symbol, date.min) < today - STALE_AFTER
        }
        return dg.AssetCheckResult(passed=not stale, metadata={"stale_tickers": stale})

    return prices_are_current


def build_assets(
    settings: Settings, destination: Destination[Any, Any]
) -> list[dg.AssetsDefinition]:
    """Build the raw assets; tests pass a DuckDB ``destination``."""
    return [
        raw_assets(step, source, settings, destination)
        for step, source in (
            ("load_fred_rates", fred_source(settings)),
            ("load_tiingo_prices", tiingo_source(settings)),
        )
    ]


def text_assets(
    settings: Settings, destination: Destination[Any, Any]
) -> dg.AssetsDefinition:
    """FOMC texts. A separate group and job, so a failure never stops the prices."""
    return raw_assets(
        "load_fomc_texts",
        fomc_source(settings),
        settings,
        destination,
        group="fomc_texts",
    )


def gold_asset(
    settings: Settings, upstream: list[dg.AssetsDefinition]
) -> dg.AssetsDefinition:
    """Gold tables, built by the Databricks job once every raw load succeeded.

    A raw load in another job, such as the FOMC texts, is only lineage: if it
    fails, the gold tables still build from the rows loaded before.
    """

    # multi_asset, because asset can't name its step.
    @dg.multi_asset(
        name="run_databricks_transform",
        specs=[
            dg.AssetSpec(
                ["gold", "fomc_media_stocks"],
                deps=upstream,
                group_name="gold",
                kinds={"databricks"},
                freshness_policy=FRESHNESS,
                description="Silver and gold tables, built by the Databricks job.",
            )
        ],
    )
    def _gold(context: dg.AssetExecutionContext) -> dg.MaterializeResult[None]:
        client = workspace_client(settings)
        try:
            run = run_job(client, find_job(client, settings), context.run.run_id)
        except JobError as exc:
            # The pipeline already retries by itself.
            raise dg.Failure(str(exc), allow_retries=False) from exc
        return dg.MaterializeResult(
            metadata={
                "run_id": run.run_id,
                "duration_seconds": (run.run_duration or 0) / 1000,
                "run_page": dg.MetadataValue.url(run.run_page_url or ""),
            }
        )

    return _gold


def build_definitions(settings: Settings) -> dg.Definitions:
    """Build all definitions, loading into Databricks."""
    load_and_build_job = dg.define_asset_job(
        "fomc_media_stocks_weekday_load_and_build",
        selection=dg.AssetSelection.groups("raw", "gold"),
        op_retry_policy=dg.RetryPolicy(max_retries=2, delay=60),
    )
    load_texts_job = dg.define_asset_job(
        "fomc_media_stocks_weekday_load_fomc_texts",
        selection=dg.AssetSelection.groups("fomc_texts"),
        op_retry_policy=dg.RetryPolicy(max_retries=2, delay=60),
    )
    destination = databricks_destination(settings)
    raw = build_assets(settings, destination)
    texts = text_assets(settings, destination)
    return dg.Definitions(
        assets=[*raw, texts, gold_asset(settings, [*raw, texts])],
        asset_checks=[prices_current_check(settings, destination)],
        jobs=[load_and_build_job, load_texts_job],
        schedules=[
            dg.ScheduleDefinition(
                job=job, cron_schedule=cron, execution_timezone=MARKET_TIMEZONE
            )
            for job, cron in (
                (load_and_build_job, LOAD_AND_BUILD_CRON),
                (load_texts_job, LOAD_TEXTS_CRON),
            )
        ],
        resources={"dlt_resource": DagsterDltResource()},
    )


configure_logging(get_settings().log_level)
defs = build_definitions(get_settings())
