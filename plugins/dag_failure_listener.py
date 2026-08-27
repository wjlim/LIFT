"""Airflow listener plugin: post a Google Chat alert on ANY DAG-run failure.

Uses the Airflow listener API (on_dag_run_failed), which fires from
DagRun.update_state() on the task-failure/scheduler path — so it covers natural
failures and force-stopped/failed tasks, not just scheduler-clean runs. This
replaces the cluster-policy on_failure_callback approach (no per-DAG injection).

Self-contained: the webhook URL comes from the LIFT_gchat_webhook Airflow
connection; the card build + POST live in the stdlib-only dag_failure_alert module.
All metadata reads reuse the dag_run's own session (read-only) — opening a new
create_session() here would commit and trip the scheduler's HA-lock guard, and
BaseHook.get_connection raises in the scheduler/non-task context in Airflow 3.
"""
from __future__ import annotations

import logging
import os
import sys

from airflow.listeners import hookimpl
from airflow.plugins_manager import AirflowPlugin

logger = logging.getLogger(__name__)

WEBHOOK_CONN_ID = os.environ.get("LIFT_DAG_FAILURE_GCHAT_WEBHOOK_CONN_ID", "LIFT_gchat_webhook")


def _session(dag_run):
    """The dag_run's live (scheduler) session; fall back to a scoped session."""
    from sqlalchemy.orm import object_session
    session = object_session(dag_run)
    if session is None:
        from airflow.settings import Session
        session = Session()
    return session


def _webhook_url(session) -> str:
    """Google Chat webhook URL from the LIFT_gchat_webhook connection (ORM, read-only)."""
    try:
        from airflow.models.connection import Connection
        conn = session.query(Connection).filter(Connection.conn_id == WEBHOOK_CONN_ID).first()
    except Exception as e:  # noqa: BLE001
        logger.warning("dag_failure_listener: connection lookup failed for %s: %s", WEBHOOK_CONN_ID, e)
        return ""
    if conn is None:
        logger.info("dag_failure_listener: connection %s not found; skip", WEBHOOK_CONN_ID)
        return ""
    host = (conn.host or "").strip()
    return host if host.lower().startswith("http") else ""


def _failed_task_ids(session, dag_id: str, run_id: str) -> list[str]:
    """task_ids of the run's failed task instances (which process stopped)."""
    try:
        from airflow.models.taskinstance import TaskInstance
        rows = (
            session.query(TaskInstance.task_id)
            .filter(TaskInstance.dag_id == dag_id,
                    TaskInstance.run_id == run_id,
                    TaskInstance.state == "failed")
            .all()
        )
        return [r[0] for r in rows]
    except Exception as e:  # noqa: BLE001
        logger.warning("dag_failure_listener: failed-task lookup error for %s/%s: %s", dag_id, run_id, e)
        return []


def _run_url(dag_id: str, run_id: str) -> str:
    """Airflow UI run page (where the run can be cleared / re-run).

    Base URL comes from the AIRFLOW_WEBSERVER_BASE_URL env var (set it to the
    externally-reachable Airflow URL); falls back to the Airflow base_url config."""
    try:
        from urllib.parse import quote
        base = os.environ.get("AIRFLOW_WEBSERVER_BASE_URL", "").strip()
        if not base:
            from airflow.configuration import conf
            base = (conf.get("api", "base_url", fallback="")
                    or conf.get("webserver", "base_url", fallback="") or "")
        base = base.rstrip("/")
        if not base:
            return ""
        return f"{base}/dags/{quote(str(dag_id), safe='')}/runs/{quote(str(run_id), safe='')}"
    except Exception:  # noqa: BLE001
        return ""


@hookimpl
def on_dag_run_failed(dag_run, msg: str = "") -> None:
    """Fired when a DAG run transitions to FAILED. Posts a Google Chat alert
    naming the failed task(s) and a link to re-run."""
    try:
        from dag_failure_alert import post_failure_alert
        dag_id = getattr(dag_run, "dag_id", "?")
        run_id = getattr(dag_run, "run_id", "") or ""
        logical_date = getattr(dag_run, "logical_date", "") or ""
        session = _session(dag_run)
        post_failure_alert(
            _webhook_url(session), dag_id, str(run_id), str(logical_date), str(msg),
            _failed_task_ids(session, dag_id, run_id), _run_url(dag_id, run_id),
        )
    except Exception as e:  # noqa: BLE001
        logger.warning("dag_failure_listener: on_dag_run_failed handler error: %s", e)


class DagFailureListenerPlugin(AirflowPlugin):
    name = "dag_failure_listener"
    listeners = [sys.modules[__name__]]
