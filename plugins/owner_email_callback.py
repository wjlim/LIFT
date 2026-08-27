"""
Send task failure/retry emails to the task owner's registered email (Airflow User profile).

Setup:
1. In Airflow UI: Admin → Users → create/edit each user and set "Email".
2. In DAG default_args, set email_on_failure=True (or use LIFT_DAG_DEFAULT_ARGS_EMAIL_ON_FAILURE=true)
   and add this module's callback so alerts go to the owner's email instead of a fixed list.

Usage in default_args (optional; can be set in plugins.utils to use owner email):
  from owner_email_callback import send_to_owner_on_failure
  default_args = {
    ...
    "email_on_failure": True,
    "on_failure_callback": [send_to_owner_on_failure],
  }

Fallback: if the owner has no email in their profile, LIFT_DAG_DEFAULT_ARGS_EMAIL (comma-separated)
is used. Ensure SMTP is configured in airflow.cfg [smtp] / email_backend.
"""
from __future__ import annotations

import logging
import os
from typing import Any

logger = logging.getLogger(__name__)


def _get_owner_email(owner_username: str) -> str | None:
    """Look up Airflow User (ab_user) email by username. Returns None if not found or no email."""
    try:
        from airflow.settings import Session
        from sqlalchemy import text

        with Session() as session:
            row = session.execute(
                text("SELECT email FROM ab_user WHERE username = :u"),
                {"u": owner_username},
            ).fetchone()
            if row and row[0]:
                return row[0].strip()
    except Exception as e:
        logger.warning("Could not look up owner email for %s: %s", owner_username, e)
    return None


def _fallback_emails() -> list[str]:
    """Comma-separated LIFT_DAG_DEFAULT_ARGS_EMAIL or LIFT_MAIL_SEND_EMAIL_LIST."""
    s = (
        os.environ.get("LIFT_DAG_DEFAULT_ARGS_EMAIL", "").strip()
        or os.environ.get("LIFT_MAIL_SEND_EMAIL_LIST", "").strip()
    )
    return [e.strip() for e in s.split(",") if e.strip()]


def _operator_emails() -> list[str]:
    """Comma-separated LIFT_OPERATOR_USERS from .env (used for validation failure alerts)."""
    s = os.environ.get("LIFT_OPERATOR_USERS", "").strip()
    return [e.strip() for e in s.split(",") if e.strip()]


def send_validation_failure_to_operators(subject: str, body: str) -> None:
    """
    Send a validation failure message to all emails in LIFT_OPERATOR_USERS.
    Use when DeliverablesInfo (or other schema) validation fails so operators are notified.
    """
    to_emails = _operator_emails()
    if not to_emails:
        logger.info("LIFT_OPERATOR_USERS is empty; skipping validation failure email.")
        return
    _send_email(to_emails, subject, body, {})


def _send_email(to: list[str], subject: str, body: str, context: dict[str, Any]) -> None:
    """Send email using Airflow's configured email backend."""
    if not to:
        return
    try:
        from airflow.utils.email import send_email_smtp

        send_email_smtp(to=to, subject=subject, html_content=body)
    except Exception as e:
        logger.warning("Failed to send owner failure email: %s", e)


def send_to_owner_on_failure(context: dict[str, Any]) -> None:
    """
    On-failure callback: send alert to the task owner's registered email (Airflow User → Email).
    Falls back to LIFT_DAG_DEFAULT_ARGS_EMAIL or LIFT_MAIL_SEND_EMAIL_LIST if owner has no email.
    """
    ti = context.get("task_instance")
    if not ti:
        return
    owner = (ti.task.owner if ti.task else None) or ""
    to_emails: list[str] = []
    owner_email = _get_owner_email(owner) if owner else None
    if owner_email:
        to_emails.append(owner_email)
    if not to_emails:
        to_emails = _fallback_emails()
    if not to_emails:
        logger.info("No owner email or fallback for owner=%s; skip failure email.", owner)
        return
    subject = f"Airflow task failed: {ti.task_id} (DAG {ti.dag_id})"
    body = (
        f"Task {ti.task_id} in DAG {ti.dag_id} failed.<br>"
        f"Run id: {ti.run_id}<br>"
        f"Owner: {owner}<br>"
        f"Log: check Airflow UI for task logs."
    )
    _send_email(to_emails, subject, body, context)


def send_to_owner_on_retry(context: dict[str, Any]) -> None:
    """
    On-retry callback: send alert to the task owner's registered email.
    """
    ti = context.get("task_instance")
    if not ti:
        return
    owner = (ti.task.owner if ti.task else None) or ""
    to_emails: list[str] = []
    owner_email = _get_owner_email(owner) if owner else None
    if owner_email:
        to_emails.append(owner_email)
    if not to_emails:
        to_emails = _fallback_emails()
    if not to_emails:
        return
    subject = f"Airflow task retry: {ti.task_id} (DAG {ti.dag_id})"
    body = (
        f"Task {ti.task_id} in DAG {ti.dag_id} is being retried.<br>"
        f"Run id: {ti.run_id}<br>Owner: {owner}"
    )
    _send_email(to_emails, subject, body, context)
