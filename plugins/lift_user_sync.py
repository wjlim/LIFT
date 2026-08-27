"""
Sync Airflow users from .env: LIFT_ADMIN_USERS, LIFT_OPERATOR_USERS, LIFT_VIEWER_USERS.
Uses Airflow CLI (airflow users create / add-role) so DB config is loaded correctly in worker.
Creates users if missing (with DEFAULT_PASSWD); adds role if user exists. Idempotent.
Roles: Admin (all), User (Operator: view/run/stop tasks, view code), Viewer (view only).
"""
from __future__ import annotations

import logging
import os
import re
import subprocess
from typing import Any

logger = logging.getLogger(__name__)

ROLE_MAP = {
    "admin": "Admin",
    "operator": "User",
    "viewer": "Viewer",
}


def _email_to_username(email: str) -> str:
    """Derive a safe username from email (e.g. maintainer@example.com -> maintainer)."""
    local = email.strip().split("@")[0]
    return re.sub(r"[^a-zA-Z0-9_.-]", "_", local).strip("_") or "user"


def _parse_emails(env_key: str) -> list[str]:
    """Parse comma-separated emails from env; return stripped non-empty list."""
    raw = os.environ.get(env_key, "").strip()
    return [e.strip() for e in raw.split(",") if e.strip()]


def _run_airflow_cli(args: list[str], env: dict[str, str] | None = None) -> subprocess.CompletedProcess:
    """Run airflow CLI with current env (and AIRFLOW_HOME if set)."""
    full_env = os.environ.copy()
    if env:
        full_env.update(env)
    return subprocess.run(
        ["airflow", "users"] + args,
        capture_output=True,
        text=True,
        timeout=60,
        env=full_env,
    )


def _ensure_user(email: str, role_name: str, password: str) -> None:
    """Create user or add role via CLI. Idempotent: skip if user exists with role."""
    username = _email_to_username(email)
    # Try create first
    r = _run_airflow_cli([
        "create",
        "-u", username,
        "-e", email,
        "-f", "LIFT",
        "-l", username,
        "-r", role_name,
        "-p", password,
    ])
    if r.returncode == 0:
        logger.info("Created user %s (%s) with role %s", username, email, role_name)
        return
    # User may already exist; try add-role (CLI may use -u or -e)
    err = (r.stderr or "") + (r.stdout or "")
    if "already exists" in err.lower() or "duplicate" in err.lower() or r.returncode != 0:
        r2 = _run_airflow_cli(["add-role", "-e", email, "-r", role_name])
        if r2.returncode == 0:
            logger.info("Added role %s to existing user %s", role_name, username)
        elif "already" in (r2.stderr or "").lower() or "already" in (r2.stdout or "").lower():
            logger.debug("User %s already has role %s", username, role_name)
        else:
            logger.warning("add-role for %s (%s): %s", username, role_name, r2.stderr or r2.stdout)


def sync_lift_users(**context: Any) -> None:
    """
    Read LIFT_*_USERS from env and ensure each user exists with the correct role.
    Uses airflow users create / add-role CLI so config is loaded in worker context.
    """
    admin_emails = _parse_emails("LIFT_ADMIN_USERS")
    operator_emails = _parse_emails("LIFT_OPERATOR_USERS")
    viewer_emails = _parse_emails("LIFT_VIEWER_USERS")
    default_password = os.environ.get("DEFAULT_PASSWD", "").strip()
    if not default_password:
        logger.warning("DEFAULT_PASSWD not set; new users may not be able to log in until password is set.")
        return

    for email in admin_emails:
        _ensure_user(email, ROLE_MAP["admin"], default_password)
    for email in operator_emails:
        _ensure_user(email, ROLE_MAP["operator"], default_password)
    for email in viewer_emails:
        _ensure_user(email, ROLE_MAP["viewer"], default_password)
