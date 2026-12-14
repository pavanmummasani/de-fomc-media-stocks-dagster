"""Find, start and wait for the Databricks job that builds the gold tables."""

import logging
import re
from contextlib import suppress
from datetime import timedelta

from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import OperationFailed
from databricks.sdk.service.jobs import (
    Run,
    RunLifeCycleState,
    RunResultState,
    RunState,
)

from .config import Settings, require_databricks_login
from .errors import JobError

logger = logging.getLogger(__name__)

# A normal run takes two minutes. A failing pipeline retries for much longer.
RUN_TIMEOUT = timedelta(minutes=20)
FINISHED = {
    RunLifeCycleState.TERMINATED,
    RunLifeCycleState.SKIPPED,
    RunLifeCycleState.INTERNAL_ERROR,
}


def workspace_client(settings: Settings) -> WorkspaceClient:
    """Client for the workspace in ``.env``, never the machine's default login."""
    host, token = require_databricks_login(settings)
    # Empty, not left out: otherwise DATABRICKS_CONFIG_PROFILE makes the SDK read
    # ~/.databrickscfg, which may belong to another workspace.
    return WorkspaceClient(host=host, token=token, auth_type="pat", profile="")


def find_job(client: WorkspaceClient, settings: Settings) -> int:
    """Return the ID of this environment's job.

    A bundle's dev target names it ``[dev <user>] <name>``; prod has no prefix.
    """
    name = re.escape(settings.databricks_job_name)
    prefix = "" if settings.app_env == "prod" else rf"\[{settings.app_env} [^\]]+\] "
    found = [
        job.job_id
        for job in client.jobs.list()
        if job.job_id
        and job.settings
        and re.fullmatch(prefix + name, job.settings.name or "")
    ]
    if len(found) != 1:
        msg = (
            f"Found {len(found)} {settings.app_env} jobs named "
            f"{settings.databricks_job_name}, expected 1; deploy the Databricks "
            "bundle or remove the extra copy"
        )
        raise JobError(msg)
    return found[0]


def run_job(client: WorkspaceClient, job_id: int, idempotency_token: str) -> Run:
    """Start the job and wait; raise ``JobError`` unless it succeeds.

    A repeated call with the same token returns the same Databricks run. If the
    wait ends before the run does (timeout, lost connection, or the Dagster run
    is stopped), the Databricks run is cancelled: two pipeline updates cannot
    run at once.
    """
    run_id = client.jobs.run_now(job_id, idempotency_token=idempotency_token).run_id
    finished = False
    try:
        logger.info("Started Databricks run %s", run_id)
        with suppress(OperationFailed, TimeoutError):
            client.jobs.wait_get_run_job_terminated_or_skipped(
                run_id, timeout=RUN_TIMEOUT
            )
        # Read the result again: the wait also raises for some finished runs,
        # and when the laptop slept past the timeout.
        run = client.jobs.get_run(run_id)
        state = run.state or RunState()
        finished = state.life_cycle_state in FINISHED
    except OSError as exc:  # Databricks and network errors are all OSErrors
        msg = f"Lost contact with Databricks run {run_id}: {exc}"
        raise JobError(msg) from exc
    finally:
        if not finished:
            _cancel(client, run_id)
    if not finished:
        msg = f"Databricks run {run_id} did not finish in time. See {run.run_page_url}"
        raise JobError(msg)
    if state.result_state is not RunResultState.SUCCESS:
        result = state.result_state or state.life_cycle_state
        msg = (
            f"Databricks run {run_id} ended as {result.value if result else None}: "
            f"{state.state_message or 'no message'}. See {run.run_page_url}"
        )
        raise JobError(msg)
    return run


def _cancel(client: WorkspaceClient, run_id: int) -> None:
    """Ask Databricks to cancel; only log a failure, to keep the first error."""
    logger.warning("Cancelling Databricks run %s", run_id)
    try:
        client.jobs.cancel_run(run_id)
    except OSError:
        logger.exception("Databricks run %s may still be running", run_id)
