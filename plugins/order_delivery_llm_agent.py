"""
LLM approval agent and Google Workspace webhook for order delivery.
- LLM reviews deliverable file list and returns approve/reject + reason.
- Result (only) is sent to Google Workspace via webhook.
Config via .env: LIFT_LLM_*, LIFT_GOOGLE_WORKSPACE_* (see docstrings).
"""
from __future__ import annotations

import json
import logging
import os
import re
import urllib.request
from typing import Any

logger = logging.getLogger(__name__)


def _get_llm_config() -> tuple[str, str, str]:
    """Returns (api_url, api_key, model). Uses LIFT_LLM_API_URL, LIFT_LLM_API_KEY, LIFT_LLM_MODEL."""
    from utils.config import get_config_optional
    url = get_config_optional("llm", "api_url", "").strip() or os.environ.get("LIFT_LLM_API_URL", "").strip()
    key = get_config_optional("llm", "api_key", "").strip() or os.environ.get("LIFT_LLM_API_KEY", "").strip()
    model = get_config_optional("llm", "model", "gpt-4o-mini").strip() or "gpt-4o-mini"
    return url, key, model


def _get_gwork_config() -> tuple[str, str]:
    """Returns (webhook_url, api_key). Uses LIFT_GOOGLE_WORKSPACE_WEBHOOK_URL, LIFT_GOOGLE_WORKSPACE_API_KEY."""
    from utils.config import get_config_optional
    url = get_config_optional("google_workspace", "webhook_url", "").strip() or os.environ.get("LIFT_GOOGLE_WORKSPACE_WEBHOOK_URL", "").strip()
    key = get_config_optional("google_workspace", "api_key", "").strip() or os.environ.get("LIFT_GOOGLE_WORKSPACE_API_KEY", "").strip()
    return url, key


def get_deliverable_file_list(
    ssh_conn_id: str,
    project_root: str,
    order_id: str,
    timeout: int = 120,
) -> list[dict[str, Any]]:
    """
    SSH to server and return list of deliverable files under project_root/order_id.
    Each item: {"name": basename, "size": bytes, "path": full_path}.
    """
    from airflow.providers.ssh.hooks.ssh import SSHHook
    path = f"{project_root}/{order_id}"
    hook = SSHHook(ssh_conn_id=ssh_conn_id)
    # find path -type f -printf "%s\t%p\n"  (size tab path); fallback to ls -laR if no find
    cmd = f"find '{path}' -type f -printf '%s\\t%p\\n' 2>/dev/null || (ls -laR '{path}' 2>/dev/null | head -500)"
    with hook.get_conn() as client:
        stdin, stdout, stderr = client.exec_command(cmd, timeout=timeout)
        raw = stdout.read().decode().strip()
    files: list[dict[str, Any]] = []
    for line in raw.splitlines():
        line = line.strip()
        if not line:
            continue
        # try "size\tpath" (find -printf)
        if "\t" in line:
            parts = line.split("\t", 1)
            if len(parts) == 2:
                try:
                    size = int(parts[0])
                    full_path = parts[1].strip()
                    name = full_path.split("/")[-1] if "/" in full_path else full_path
                    files.append({"name": name, "size": size, "path": full_path})
                except ValueError:
                    pass
            continue
        # fallback: ls -laR line like "-rw-r--r-- 1 user group 12345 Feb 20 12:00 path"
        m = re.match(r"^[-d].*\s+(\d+)\s+\S+\s+\S+\s+\S+\s+(.+)$", line)
        if m:
            try:
                size = int(m.group(1))
                full_path = m.group(2).strip()
                name = full_path.split("/")[-1] if "/" in full_path else full_path
                files.append({"name": name, "size": size, "path": full_path})
            except ValueError:
                pass
    return files[:500]


def llm_approve(
    order_id: str,
    file_list: list[dict[str, Any]],
    api_url: str | None = None,
    api_key: str | None = None,
    model: str | None = None,
) -> dict[str, Any]:
    """
    Ask LLM to approve or reject delivery based on file list.
    Returns {"approved": bool, "reason": str, "summary": str}.
    Uses OpenAI-compatible chat API (POST with JSON body).
    """
    if api_url is None or api_key is None:
        u, k, m = _get_llm_config()
        api_url = api_url or u
        api_key = api_key or k
        model = model or m
    if not api_url or not api_key:
        logger.warning("LLM API not configured (LIFT_LLM_API_URL, LIFT_LLM_API_KEY); defaulting to approved")
        return {"approved": True, "reason": "LLM not configured", "summary": "No LLM review (config missing)."}

    file_summary = json.dumps([{"name": f["name"], "size": f["size"]} for f in file_list[:200]], indent=2)
    prompt = (
        f"You are a delivery approval agent. Review the deliverable file list for order {order_id}.\n\n"
        f"Files (name, size in bytes):\n{file_summary}\n\n"
        "Respond with exactly two lines:\n"
        "Line 1: APPROVE or REJECT\n"
        "Line 2: Short reason (one sentence). Then optionally a brief summary of what is being delivered.\n"
        "If the list looks normal (expected file types and counts), respond APPROVE. If something is missing or wrong, REJECT."
    )
    body = {
        "model": model,
        "messages": [{"role": "user", "content": prompt}],
        "max_tokens": 300,
    }
    req = urllib.request.Request(
        api_url,
        data=json.dumps(body).encode("utf-8"),
        headers={
            "Content-Type": "application/json",
            "Authorization": f"Bearer {api_key}",
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            data = json.loads(resp.read().decode())
    except Exception as e:
        logger.warning("LLM API call failed: %s", e)
        return {"approved": False, "reason": str(e), "summary": "LLM call failed."}

    content = ""
    for choice in data.get("choices", []):
        content = (choice.get("message") or {}).get("content") or ""
        break
    content = (content or "").strip()
    lines = [ln.strip() for ln in content.splitlines() if ln.strip()]
    approved = False
    reason = content
    if lines:
        first = lines[0].upper()
        approved = "APPROVE" in first and "REJECT" not in first[:10]
        reason = "\n".join(lines[1:]) if len(lines) > 1 else lines[0]
    return {"approved": approved, "reason": reason, "summary": content[:500]}


def post_result_to_google_workspace(
    order_id: str,
    result: dict[str, Any],
    webhook_url: str | None = None,
    api_key: str | None = None,
) -> None:
    """
    POST delivery approval result to Google Workspace webhook (e.g. Google Chat).
    Body: JSON with "text" for simple message. Uses LIFT_GOOGLE_WORKSPACE_WEBHOOK_URL and LIFT_GOOGLE_WORKSPACE_API_KEY from .env.
    """
    if webhook_url is None or api_key is None:
        url, key = _get_gwork_config()
        webhook_url = webhook_url or url
        api_key = api_key or key
    if not webhook_url:
        logger.warning("Google Workspace webhook URL not set (LIFT_GOOGLE_WORKSPACE_WEBHOOK_URL); skip posting")
        return

    status = "APPROVED" if result.get("approved") else "REJECTED"
    text = (
        f"Order delivery review: *{order_id}*\n"
        f"Result: *{status}*\n"
        f"Reason: {result.get('reason', '')}\n"
        f"Summary: {result.get('summary', '')[:400]}"
    )
    body = {"text": text}
    headers = {"Content-Type": "application/json; charset=UTF-8"}
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"
    req = urllib.request.Request(
        webhook_url,
        data=json.dumps(body).encode("utf-8"),
        headers=headers,
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            logger.info("Posted result to Google Workspace for order_id=%s status=%s", order_id, status)
    except Exception as e:
        logger.warning("Failed to post to Google Workspace webhook: %s", e)
        raise
