"""Start the Databricks job against a fake client; no real calls."""

from collections.abc import Callable
from typing import Any
from unittest.mock import MagicMock, create_autospec

import dagster as dg
import pytest
from databricks.sdk import WorkspaceClient
from databricks.sdk.core import Config
from databricks.sdk.errors import OperationFailed, PermissionDenied
from databricks.sdk.service.jobs import (
    BaseJob,
    JobsAPI,
    JobSettings,
    Run,
    RunLifeCycleState,
    RunResultState,
    RunState,
)
from pydantic import SecretStr

from de_fomc_media_stocks_dagster import definitions
from de_fomc_media_stocks_dagster.config import Settings, get_settings
from de_fomc_media_stocks_dagster.databricks_job import (
    find_job,
    run_job,
    workspace_client,
)
from de_fomc_media_stocks_dagster.definitions import build_definitions, gold_asset
from de_fomc_media_stocks_dagster.errors import ConfigError, JobError

pytestmark = pytest.mark.usefixtures("isolated_settings")

NAME = "fomc_media_stocks_transform_prices_rates_and_tone"
DEV_NAME = f"[dev someone] {NAME}"


def make_settings(**overrides: Any) -> Settings:
    values: dict[str, Any] = {
        "databricks_host": "example.databricks.com",
        "databricks_token": SecretStr("test-token"),
    }
    return get_settings().model_copy(update=values | overrides)


def make_run(
    life_cycle: RunLifeCycleState, result: RunResultState | None, message: str = ""
) -> Run:
    return Run(
        run_id=7,
        run_duration=92_000,
        run_page_url="https://example.databricks.com/run/7",
        state=RunState(
            life_cycle_state=life_cycle,
            result_state=result,
            state_message=message,
        ),
    )


@pytest.fixture
def client() -> MagicMock:
    """A workspace with one dev job whose runs succeed."""
    mock = MagicMock(spec=WorkspaceClient)
    mock.jobs = create_autospec(JobsAPI, instance=True)
    set_jobs(mock, DEV_NAME)
    mock.jobs.run_now.return_value.run_id = 7
    mock.jobs.get_run.return_value = make_run(
        RunLifeCycleState.TERMINATED, RunResultState.SUCCESS
    )
    return mock


def set_jobs(client: MagicMock, *names: str) -> None:
    """Give the workspace these jobs, with IDs from 1."""
    client.jobs.list.return_value = [
        BaseJob(job_id=number, settings=JobSettings(name=name))
        for number, name in enumerate(names, start=1)
    ]


@pytest.mark.parametrize(("app_env", "job_id"), [("dev", 1), ("prod", 2)])
def test_each_environment_finds_only_its_own_job(
    client: MagicMock, app_env: str, job_id: int
) -> None:
    set_jobs(client, DEV_NAME, NAME, f"{DEV_NAME}_old", f"old_{NAME}")

    assert find_job(client, make_settings(app_env=app_env)) == job_id


@pytest.mark.parametrize(
    "names", [(), (NAME,), (DEV_NAME, f"[dev other] {NAME}")], ids=len
)
def test_no_single_dev_job_is_an_error(
    client: MagicMock, names: tuple[str, ...]
) -> None:
    set_jobs(client, *names)

    with pytest.raises(JobError, match="expected 1"):
        find_job(client, make_settings())


@pytest.mark.parametrize(
    ("life_cycle", "result", "expected"),
    [
        (RunLifeCycleState.TERMINATED, RunResultState.FAILED, "FAILED"),
        (RunLifeCycleState.TERMINATED, RunResultState.CANCELED, "CANCELED"),
        (RunLifeCycleState.INTERNAL_ERROR, RunResultState.FAILED, "FAILED"),
        (RunLifeCycleState.SKIPPED, None, "SKIPPED"),
    ],
)
def test_unsuccessful_run_is_an_error_with_a_link(
    client: MagicMock,
    life_cycle: RunLifeCycleState,
    result: RunResultState | None,
    expected: str,
) -> None:
    client.jobs.get_run.return_value = make_run(life_cycle, result, "bad price")

    with pytest.raises(JobError, match=f"{expected}: bad price. See https://.*/run/7"):
        run_job(client, 1, "token")

    client.jobs.cancel_run.assert_not_called()


@pytest.mark.parametrize("raised", [TimeoutError("slept"), OperationFailed("odd")])
def test_finished_run_counts_even_when_the_wait_raises(
    client: MagicMock, raised: Exception
) -> None:
    client.jobs.wait_get_run_job_terminated_or_skipped.side_effect = raised

    assert run_job(client, 1, "token").run_id == 7
    client.jobs.cancel_run.assert_not_called()


@pytest.mark.parametrize("cancel_error", [None, ConnectionError("offline")])
@pytest.mark.parametrize(
    ("raised", "expected", "message"),
    [
        (TimeoutError("timed out"), JobError, "did not finish"),
        (PermissionDenied("expired"), JobError, "Lost contact"),
        (KeyboardInterrupt("stopped"), KeyboardInterrupt, "stopped"),
    ],
)
def test_unfinished_run_is_cancelled(
    client: MagicMock,
    raised: BaseException,
    expected: type[BaseException],
    message: str,
    cancel_error: Exception | None,
) -> None:
    client.jobs.wait_get_run_job_terminated_or_skipped.side_effect = raised
    client.jobs.get_run.return_value = make_run(RunLifeCycleState.RUNNING, None)
    client.jobs.cancel_run.side_effect = cancel_error

    with pytest.raises(expected, match=message):
        run_job(client, 1, "token")

    client.jobs.cancel_run.assert_called_once_with(7)


@pytest.mark.parametrize("field", ["databricks_host", "databricks_token"])
def test_missing_login_is_an_error(field: str) -> None:
    with pytest.raises(ConfigError, match=f"{field.upper()} is not set"):
        workspace_client(make_settings(**{field: None}))


def test_login_comes_only_from_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DATABRICKS_HOST", "https://other.databricks.com")
    monkeypatch.setenv("DATABRICKS_TOKEN", "other-token")
    # Fails if the SDK looks it up in ~/.databrickscfg.
    monkeypatch.setenv("DATABRICKS_CONFIG_PROFILE", "no-such-profile")
    # The only network call the constructor makes.
    monkeypatch.setattr(Config, "_resolve_host_metadata", lambda _: None)

    config = workspace_client(make_settings()).config

    assert config.host == "https://example.databricks.com"
    assert config.token == "test-token"  # noqa: S105


def raw_asset(*, fails: bool) -> dg.AssetsDefinition:
    @dg.asset(key=["raw", "test"])
    def _raw() -> None:
        if fails:
            msg = "load failed"
            raise RuntimeError(msg)

    return _raw


@pytest.fixture
def run_gold(
    client: MagicMock, monkeypatch: pytest.MonkeyPatch
) -> Callable[[bool], dg.ExecuteInProcessResult]:
    """Run a raw asset and the gold asset, with two retries as in the real job."""
    monkeypatch.setattr(definitions, "workspace_client", lambda _: client)

    def _run(raw_fails: bool) -> dg.ExecuteInProcessResult:
        raw = raw_asset(fails=raw_fails)
        job = dg.Definitions(
            assets=[raw, gold_asset(make_settings(), [raw])],
            jobs=[
                dg.define_asset_job(
                    "job", op_retry_policy=dg.RetryPolicy(max_retries=2)
                )
            ],
        ).resolve_job_def("job")
        return job.execute_in_process(raise_on_error=False)

    return _run


def test_gold_runs_after_raw_and_reports_the_run(
    client: MagicMock, run_gold: Callable[[bool], dg.ExecuteInProcessResult]
) -> None:
    result = run_gold(False)

    assert result.success
    client.jobs.run_now.assert_called_once_with(1, idempotency_token=result.run_id)
    [event] = result.asset_materializations_for_node("run_databricks_transform")
    assert event.metadata["run_id"].value == 7
    assert event.metadata["duration_seconds"].value == 92


def test_failed_load_never_starts_the_job(
    client: MagicMock, run_gold: Callable[[bool], dg.ExecuteInProcessResult]
) -> None:
    assert not run_gold(True).success
    client.jobs.run_now.assert_not_called()


def test_failed_job_fails_dagster_without_a_retry(
    client: MagicMock, run_gold: Callable[[bool], dg.ExecuteInProcessResult]
) -> None:
    client.jobs.get_run.return_value = make_run(
        RunLifeCycleState.TERMINATED, RunResultState.FAILED
    )

    assert not run_gold(False).success
    client.jobs.run_now.assert_called_once()


def test_weekday_job_runs_gold_after_both_loads() -> None:
    defs = build_definitions(make_settings())
    graph = defs.resolve_asset_graph()
    gold = dg.AssetKey(["gold", "fomc_media_stocks"])

    assert graph.get(gold).parent_keys == {
        dg.AssetKey(["raw", "fred", "observations"]),
        dg.AssetKey(["raw", "tiingo", "daily_prices"]),
        dg.AssetKey(["raw", "fomc", "documents"]),
    }
    job = defs.resolve_job_def("fomc_media_stocks_weekday_load_and_build")
    assert gold in job.asset_layer.selected_asset_keys
    steps = {node.name for node in job.nodes}
    assert steps >= {
        "load_fred_rates",
        "load_tiingo_prices",
        "run_databricks_transform",
    }
    # The texts are only lineage: their load runs in its own job.
    assert "load_fomc_texts" not in steps
