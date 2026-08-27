"""LIFT utilities: config (env-based), queue_submission for SGE submit/watch/cleanup."""
import os
import warnings

from utils.config import load_config, get_config, get_config_optional

# Suppress RemovedInAirflow4Warning for legacy email params (we use callbacks/SmtpNotifier path)
try:
    from airflow.exceptions import RemovedInAirflow4Warning
    warnings.filterwarnings("ignore", category=RemovedInAirflow4Warning, message=".*[Ee]mail.*")
except Exception:  # noqa: S110
    pass

load_config()


def _load_default_args() -> dict:
    """Build default_args from env LIFT_DAG_DEFAULT_ARGS_*. No deprecated email fields (use SmtpNotifier/callbacks)."""
    out = {}
    try:
        out["owner"] = get_config("dag_default_args", "owner")
    except ValueError:
        out["owner"] = os.environ.get("LIFT_DAG_DEFAULT_ARGS_OWNER", "airflow")
    try:
        out["retries"] = int(get_config("dag_default_args", "retries").strip())
    except ValueError:
        out["retries"] = 2
    # Failure/retry alerts via callback only (deprecated email/email_on_failure/email_on_retry not set)
    email_on_failure = False
    email_on_retry = False
    try:
        email_on_failure = get_config("dag_default_args", "email_on_failure").lower() in ("true", "1", "yes")
    except ValueError:
        pass
    try:
        email_on_retry = get_config("dag_default_args", "email_on_retry").lower() in ("true", "1", "yes")
    except ValueError:
        pass
    if email_on_failure or email_on_retry:
        try:
            from owner_email_callback import send_to_owner_on_failure, send_to_owner_on_retry
            if email_on_failure:
                out["on_failure_callback"] = [send_to_owner_on_failure]
            if email_on_retry:
                out["on_retry_callback"] = [send_to_owner_on_retry]
        except ImportError:
            pass
    return out


DAG_DEFAULT_ARGS = _load_default_args()


def _get_datatransfer_conn_id() -> str:
    """SSH connection id for data transfer (LIFT_DATATRANSFER_CONNECTION_ID)."""
    return get_config_optional("datatransfer", "connection_id", "datatransfer_conn")


DATATRANSFER_CONN_ID = _get_datatransfer_conn_id()

from utils.queue_submission import (
    QueueSubmissionTasks,
    queue_submission,
    queue_submission_clean_up,
    watch_sge_job,
    get_workspace_path,
    get_remote_tmp_base,
    run_remote,
    SGE_CONN_ID,
)

__all__ = [
    "load_config",
    "get_config",
    "get_config_optional",
    "DAG_DEFAULT_ARGS",
    "DATATRANSFER_CONN_ID",
    "SGE_CONN_ID",
    "QueueSubmissionTasks",
    "queue_submission",
    "queue_submission_clean_up",
    "watch_sge_job",
    "get_workspace_path",
    "get_remote_tmp_base",
    "run_remote",
]