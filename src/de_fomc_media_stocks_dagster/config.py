"""Typed settings from environment variables, ``.env`` and ``project_config.yaml``.

Precedence, highest first: environment variables, ``.env``,
``project_config.yaml``, code defaults. Secrets go in ``.env`` (as
``SecretStr`` fields so they never print in logs or tracebacks). Non-secret
project settings, such as the ticker list, go in ``project_config.yaml`` so
changes are versioned and reviewed in pull requests.

Field names are case-insensitive, so ``log_level`` reads ``LOG_LEVEL``.
Values of ``app_env`` and ``log_level`` are case-insensitive too (``PROD``,
``debug``). List settings overridden by an environment variable must be
JSON, e.g. ``FRED_SERIES='["DFF"]'``.

Both files are read from the current working directory, so run commands
from the project root. ``project_config.yaml`` must exist there.
"""

from collections.abc import Hashable
from datetime import date
from functools import cache
from pathlib import Path
from typing import Annotated, Any, Literal, Self
from urllib.parse import urlsplit

import yaml
from pydantic import (
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    SecretStr,
    ValidationError,
    model_validator,
)
from pydantic_settings import (
    BaseSettings,
    InitSettingsSource,
    PydanticBaseSettingsSource,
    SettingsConfigDict,
    SettingsError,
)

from .errors import ConfigError
from .logging_setup import LogLevel

PROJECT_CONFIG_FILE = "project_config.yaml"
# Secrets and workspace addresses: rejected in project_config.yaml, which is
# committed to a public repo.
ENV_ONLY_FIELDS = frozenset(
    {
        "fred_api_key",
        "tiingo_api_key",
        "databricks_host",
        "databricks_http_path",
        "databricks_token",
    }
)


def _upper(value: object) -> object:
    return value.upper() if isinstance(value, str) else value


def _lower(value: object) -> object:
    return value.lower() if isinstance(value, str) else value


def _hostname(value: object) -> object:
    """Accept the workspace URL as copied from the browser."""
    if not isinstance(value, str):
        return value
    text = value.strip()
    host = urlsplit(text if "://" in text else f"https://{text}").hostname
    if not host:
        msg = "not a host name or workspace URL"
        raise ValueError(msg)
    return host


# Exchange symbol with an optional class suffix: DIS, BRK.B, BF-B.
Symbol = Annotated[
    str,
    BeforeValidator(_upper),
    Field(pattern=r"^[A-Z][A-Z0-9]{0,5}([.\-][A-Z0-9]{1,4})?$"),
]
FredSeriesId = Annotated[
    str, BeforeValidator(_upper), Field(pattern=r"^[A-Z0-9_]{1,30}$")
]


class Ticker(BaseModel):
    """One security to ingest, with the dates it traded under this symbol."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    symbol: Symbol
    benchmark: bool = False
    active_from: date | None = None
    active_until: date | None = None

    @model_validator(mode="after")
    def _dates_in_order(self) -> Self:
        start, end = self.active_from, self.active_until
        if start and end and start > end:
            msg = f"{self.symbol}: active_from is after active_until"
            raise ValueError(msg)
        return self


class Settings(BaseSettings):
    """Project settings. Secrets and per-environment values mirror ``.env.example``."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        # `KEY=` copied from .env.example counts as not set.
        env_ignore_empty=True,
        # Validation errors reach the Dagster UI; keep secrets out of them.
        hide_input_in_errors=True,
        extra="ignore",
    )

    app_env: Annotated[Literal["dev", "test", "prod"], BeforeValidator(_lower)] = "dev"
    log_level: Annotated[LogLevel, BeforeValidator(_upper)] = "INFO"

    start_date: date = date(2020, 1, 1)
    tickers: tuple[Ticker, ...] = Field(min_length=1)
    fred_series: tuple[FredSeriesId, ...] = Field(min_length=1)

    # Optional here so definitions load without credentials (CI); each one is
    # checked when an asset needs it.
    fred_api_key: SecretStr | None = None
    tiingo_api_key: SecretStr | None = None
    databricks_host: Annotated[str | None, BeforeValidator(_hostname)] = None
    databricks_http_path: str | None = None
    databricks_token: SecretStr | None = None
    databricks_catalog: str = "workspace"
    databricks_job_name: str = "fomc_media_stocks_transform_prices_rates_and_tone"

    @model_validator(mode="after")
    def _unique_symbols(self) -> Self:
        symbols = [t.symbol for t in self.tickers]
        duplicates = sorted({s for s in symbols if symbols.count(s) > 1})
        if duplicates:
            msg = f"Duplicate tickers: {', '.join(duplicates)}"
            raise ValueError(msg)
        return self

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ) -> tuple[PydanticBaseSettingsSource, ...]:
        """Highest priority first: init, env vars, ``.env``, YAML, secrets dir."""
        project_config = _read_project_config(
            set(settings_cls.model_fields) - ENV_ONLY_FIELDS
        )
        return (
            init_settings,
            env_settings,
            dotenv_settings,
            InitSettingsSource(settings_cls, init_kwargs=project_config),
            file_secret_settings,
        )


class _UniqueKeyLoader(yaml.SafeLoader):
    """SafeLoader that rejects a key repeated in one mapping.

    Plain YAML keeps the last value, so a second ``tickers:`` block would
    silently replace the first.
    """

    def construct_mapping(
        self, node: yaml.MappingNode, deep: bool = False
    ) -> dict[Hashable, Any]:
        keys = [self.construct_object(key, deep=deep) for key, _ in node.value]
        repeated = sorted({str(k) for k in keys if keys.count(k) > 1})
        if repeated:
            msg = f"repeated keys: {', '.join(repeated)}"
            raise yaml.constructor.ConstructorError(None, None, msg, node.start_mark)
        return super().construct_mapping(node, deep=deep)


def _read_project_config(known_keys: set[str]) -> dict[str, object]:
    """Read ``project_config.yaml``; reject a missing file and unknown keys.

    ``extra="ignore"`` suits ``.env`` and environment variables, but in the
    YAML file an unknown key is a typo that would silently drop a setting.
    """
    path = Path(PROJECT_CONFIG_FILE)
    if not path.is_file():
        msg = f"{PROJECT_CONFIG_FILE} not found in {Path.cwd()}; run from the project root"
        raise SettingsError(msg)
    text = path.read_text(encoding="utf-8")
    try:
        data = yaml.load(text, Loader=_UniqueKeyLoader)  # noqa: S506 -- SafeLoader subclass
    except ValueError as exc:  # PyYAML parses dates itself: 2020-02-30
        msg = f"{PROJECT_CONFIG_FILE}: {exc}"
        raise SettingsError(msg) from exc
    if not isinstance(data, dict):
        msg = f"{PROJECT_CONFIG_FILE} must be a mapping of setting names to values"
        raise SettingsError(msg)
    unknown = sorted(str(key) for key in data if key not in known_keys)
    if unknown:
        msg = f"Unknown keys in {PROJECT_CONFIG_FILE}: {', '.join(unknown)}"
        raise SettingsError(msg)
    return {str(key): value for key, value in data.items()}


def require_secret(value: SecretStr | None, name: str) -> str:
    """Return the secret's value, or raise ``ConfigError`` if it is not set."""
    if value is None:
        msg = f"{name} is not set; add it to .env"
        raise ConfigError(msg)
    return value.get_secret_value()


def require_databricks_login(settings: Settings) -> tuple[str, str]:
    """Return the workspace host and token, or raise ``ConfigError``."""
    if settings.databricks_host is None:
        msg = "DATABRICKS_HOST is not set; add it to .env"
        raise ConfigError(msg)
    token = require_secret(settings.databricks_token, "DATABRICKS_TOKEN")
    return settings.databricks_host, token


@cache
def get_settings() -> Settings:
    """Load settings once per process.

    Raises:
        ConfigError: ``project_config.yaml`` is missing or invalid, a value is
            missing or has the wrong type, or ``.env`` cannot be parsed. The
            cause is chained on the exception.
    """
    try:
        # Required fields come from settings sources, not arguments; mypy
        # can't see that (pydantic-settings documents this ignore).
        return Settings()  # type: ignore[call-arg]
    except (
        ValidationError,
        SettingsError,
        OSError,
        UnicodeDecodeError,
        yaml.YAMLError,
    ) as exc:
        msg = (
            "Invalid settings; compare your .env with .env.example and check "
            f"{PROJECT_CONFIG_FILE}"
        )
        raise ConfigError(msg) from exc
