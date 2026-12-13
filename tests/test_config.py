from datetime import date
from pathlib import Path

import pytest

from de_fomc_media_stocks_dagster.config import PROJECT_CONFIG_FILE, get_settings
from de_fomc_media_stocks_dagster.errors import ConfigError

pytestmark = pytest.mark.usefixtures("isolated_settings")


def test_defaults() -> None:
    settings = get_settings()
    assert settings.app_env == "dev"
    assert settings.log_level == "INFO"


def test_env_var_overrides_default(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("APP_ENV", "prod")
    assert get_settings().app_env == "prod"


def test_dotenv_file_is_read(tmp_path: Path) -> None:
    (tmp_path / ".env").write_text("LOG_LEVEL=DEBUG\n", encoding="utf-8")
    assert get_settings().log_level == "DEBUG"


def test_app_env_is_case_insensitive(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("APP_ENV", "PROD")
    assert get_settings().app_env == "prod"


def test_log_level_is_case_insensitive(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("LOG_LEVEL", "debug")
    assert get_settings().log_level == "DEBUG"


def test_invalid_value_raises_config_error(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("APP_ENV", "staging")
    with pytest.raises(ConfigError, match=r"\.env\.example"):
        get_settings()


# A minimal valid project_config.yaml; tests append to or replace it.
MINIMAL = "fred_series: [DFF]\ntickers:\n  - symbol: DIS\n"


def write_config(tmp_path: Path, text: str) -> None:
    (tmp_path / PROJECT_CONFIG_FILE).write_text(text, encoding="utf-8")


def test_repo_project_config_is_valid() -> None:
    settings = get_settings()
    symbols = {t.symbol for t in settings.tickers}
    assert {"DIS", "NFLX", "WBD", "VSNT", "SPY"} <= symbols
    assert {t.symbol for t in settings.tickers if t.benchmark} == {"SPY", "XLC"}
    assert "DFF" in settings.fred_series


def test_yaml_values_are_read(tmp_path: Path) -> None:
    write_config(
        tmp_path,
        "start_date: 2021-06-01\n"
        "fred_series: [dff, BAMLH0A0HYM2]\n"
        "tickers:\n"
        "  - symbol: dis\n"
        "  - symbol: brk.b\n"
        "  - symbol: WBD\n"
        "    active_until: 2026-10-06\n",
    )
    settings = get_settings()
    assert settings.start_date == date(2021, 6, 1)
    assert settings.fred_series == ("DFF", "BAMLH0A0HYM2")
    assert [t.symbol for t in settings.tickers] == ["DIS", "BRK.B", "WBD"]
    assert settings.tickers[2].active_until == date(2026, 10, 6)


def test_env_var_overrides_yaml(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    write_config(tmp_path, MINIMAL)
    monkeypatch.setenv("FRED_SERIES", '["DGS10"]')
    assert get_settings().fred_series == ("DGS10",)


def test_dotenv_overrides_yaml(tmp_path: Path) -> None:
    write_config(tmp_path, MINIMAL + "start_date: 2021-06-01\n")
    (tmp_path / ".env").write_text("START_DATE=2022-01-03\n", encoding="utf-8")
    assert get_settings().start_date == date(2022, 1, 3)


def test_missing_project_config_raises(tmp_path: Path) -> None:
    (tmp_path / PROJECT_CONFIG_FILE).unlink()
    with pytest.raises(ConfigError) as info:
        get_settings()
    assert "not found" in str(info.value.__cause__)


@pytest.mark.parametrize(
    ("text", "cause"),
    [
        pytest.param(
            MINIMAL + "  - symbol: dis\n", "Duplicate tickers", id="duplicate"
        ),
        pytest.param(
            MINIMAL + "  - symbol: WBD\n"
            "    active_from: 2026-10-06\n    active_until: 2020-01-01\n",
            "active_from is after",
            id="dates-reversed",
        ),
        pytest.param(MINIMAL + "  - symbol: 'DIS; drop'\n", "pattern", id="bad-symbol"),
        pytest.param(MINIMAL + "    sector: media\n", "sector", id="extra-ticker-key"),
        pytest.param(MINIMAL + "ticker: [NFLX]\n", "Unknown keys", id="typo-key"),
        pytest.param(
            MINIMAL + "tickers:\n  - symbol: NFLX\n", "repeated keys", id="repeated-key"
        ),
        pytest.param(MINIMAL + "  - symbol: DIS-\n", "pattern", id="dangling-suffix"),
        pytest.param("fred_series: [DFF]\n", "tickers", id="no-tickers"),
        pytest.param(
            MINIMAL + "start_date: 2020-02-30\n", "day is out of range", id="bad-date"
        ),
        pytest.param("- symbol: DIS\n", "must be a mapping", id="top-level-list"),
        pytest.param("", "must be a mapping", id="empty-file"),
        pytest.param("tickers: [unclosed\n", "flow sequence", id="broken-yaml"),
    ],
)
def test_invalid_project_config_raises(tmp_path: Path, text: str, cause: str) -> None:
    write_config(tmp_path, text)
    with pytest.raises(ConfigError, match=PROJECT_CONFIG_FILE) as info:
        get_settings()
    assert cause in str(info.value.__cause__)


def test_secret_in_project_config_is_rejected(tmp_path: Path) -> None:
    write_config(tmp_path, MINIMAL + "tiingo_api_key: abc\n")
    with pytest.raises(ConfigError) as info:
        get_settings()
    assert "Unknown keys" in str(info.value.__cause__)


def test_secret_is_not_in_validation_errors(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    write_config(tmp_path, MINIMAL + "  - symbol: DIS\n")
    monkeypatch.setenv("DATABRICKS_TOKEN", "test-token-value")
    with pytest.raises(ConfigError) as info:
        get_settings()
    assert "Duplicate tickers" in str(info.value.__cause__)
    assert "test-token-value" not in str(info.value.__cause__)


def test_empty_secret_counts_as_not_set(tmp_path: Path) -> None:
    (tmp_path / ".env").write_text("FRED_API_KEY=\n", encoding="utf-8")
    assert get_settings().fred_api_key is None


@pytest.mark.parametrize(
    "value",
    [
        "example.databricks.com",
        "https://example.databricks.com/?o=1",
        " http://example.databricks.com/ ",
    ],
)
def test_databricks_host_accepts_the_workspace_url(
    monkeypatch: pytest.MonkeyPatch, value: str
) -> None:
    monkeypatch.setenv("DATABRICKS_HOST", value)
    assert get_settings().databricks_host == "example.databricks.com"


def test_databricks_host_without_a_host_is_rejected(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("DATABRICKS_HOST", "https://")
    with pytest.raises(ConfigError):
        get_settings()
