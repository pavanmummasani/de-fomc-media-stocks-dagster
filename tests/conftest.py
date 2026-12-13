import os
import shutil
from collections.abc import Iterator
from pathlib import Path

import pytest

from de_fomc_media_stocks_dagster.config import (
    PROJECT_CONFIG_FILE,
    Settings,
    get_settings,
)

REPO_CONFIG = Path(__file__).parents[1] / PROJECT_CONFIG_FILE


@pytest.fixture
def isolated_settings(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> Iterator[None]:
    """Run each test in a folder holding only a copy of the repo's
    project_config.yaml, with no settings env vars or cache."""
    shutil.copy(REPO_CONFIG, tmp_path / PROJECT_CONFIG_FILE)
    monkeypatch.chdir(tmp_path)
    # Settings matches env names in any case (app_env, APP_ENV, App_Env).
    # Linux keeps each spelling as a separate variable, so remove them all.
    prefix = Settings.model_config.get("env_prefix", "")
    names = {f"{prefix}{field}".lower() for field in Settings.model_fields}
    for key in list(os.environ):
        if key.lower() in names:
            monkeypatch.delenv(key)
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


def pytest_sessionfinish(session: pytest.Session, exitstatus: int) -> None:
    """Let `poe test-integration` pass while a project has no integration tests."""
    if (
        exitstatus == pytest.ExitCode.NO_TESTS_COLLECTED
        and session.config.option.markexpr == "integration"
    ):
        session.exitstatus = pytest.ExitCode.OK
