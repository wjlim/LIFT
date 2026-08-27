"""Globus CLI delivery plugin: endpoint validation, batch transfer, monitoring, and verification."""
from __future__ import annotations

import json
import logging
import os
import re
import time
import urllib.request
from typing import Any
from urllib.error import HTTPError

from airflow.providers.ssh.hooks.ssh import SSHHook
from airflow.sdk.bases.hook import BaseHook

from utils.config import get_config_optional

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Config defaults (overridable via .env  LIFT_TRANSFER_*)
# ---------------------------------------------------------------------------
GLOBUS_BIN = get_config_optional(
    "transfer", "globus_bin",
    "/mnt/shared/BI_Analysis/djkim/miniconda3/envs/jhu_kong/bin/globus",
).strip()

GLOBUS_WORKSPACE = get_config_optional(
    "transfer", "globus_workspace",
    "/tmp/globus_workspace",
).strip()

POLL_INTERVAL_SEC = int(get_config_optional("transfer", "globus_poll_interval", "60").strip() or "60")
MAX_WAIT_SEC = int(get_config_optional("transfer", "globus_max_wait", "86400").strip() or "86400")
MAX_RETRIES = int(get_config_optional("transfer", "globus_max_retries", "2").strip() or "2")

GCHAT_WEBHOOK_CONN_ID = "gchat_webhook"

# Globus endpoint UUID pattern: 8-4-4-4-12 hex (may be truncated in delivery_info)
_UUID_RE = re.compile(r"^[0-9a-f]{6,8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$", re.IGNORECASE)

# delivery_info pattern: "Endpoint* : <uuid>"
_ENDPOINT_RE = re.compile(r"Endpoint\S*\s*:\s*(\S+)", re.IGNORECASE)


# ---------------------------------------------------------------------------
# SSH helper
# ---------------------------------------------------------------------------
def _ssh_exec(ssh_hook: SSHHook, command: str, timeout: int = 120) -> tuple[str, str, int]:
    """Execute a command via SSH and return (stdout, stderr, exit_status)."""
    with ssh_hook.get_conn() as client:
        transport = client.get_transport()
        if transport:
            transport.set_keepalive(30)
        stdin, stdout, stderr = client.exec_command(command)
        stdout.channel.settimeout(None)
        out = stdout.read().decode()
        err = stderr.read().decode()
        exit_status = stdout.channel.recv_exit_status()
    return out, err, exit_status


# ---------------------------------------------------------------------------
# Endpoint validation
# ---------------------------------------------------------------------------
def validate_endpoint_uuid(value: str) -> bool:
    """Return True if value looks like a valid Globus endpoint UUID."""
    return bool(_UUID_RE.match(value.strip()))


def parse_endpoint_from_delivery_info(delivery_info: str) -> str | None:
    """Extract endpoint UUID from delivery_info string like 'Endpoint* : 446d88-b39f-40fa-8577-19317c69760'.

    Returns the UUID string if found, None otherwise.
    """
    if not delivery_info:
        return None
    m = _ENDPOINT_RE.search(delivery_info)
    return m.group(1).strip() if m else None


def _get_gchat_webhook_url() -> str:
    """Return the Google Chat webhook URL from Airflow connection."""
    conn = BaseHook.get_connection(GCHAT_WEBHOOK_CONN_ID)
    if conn.host and conn.host.strip().lower().startswith("http"):
        return conn.host.strip()
    scheme = (conn.schema or "https").strip() or "https"
    host = (conn.host or "").strip()
    if not host:
        raise ValueError("gchat_webhook connection must have Host")
    return f"{scheme}://{host}"


def send_gchat_endpoint_alert(order_id: str, delivery_info: str, raw_endpoint: str) -> None:
    """Send a Google Chat alert when endpoint UUID syntax is invalid."""
    try:
        url = _get_gchat_webhook_url()
    except Exception as exc:
        logger.warning("send_gchat_endpoint_alert: cannot get webhook URL: %s", exc)
        return

    card = {
        "cardsV2": [{
            "cardId": f"globus-endpoint-error-{order_id}",
            "card": {
                "header": {
                    "title": "Globus Endpoint Validation Failed",
                    "subtitle": f"Order: {order_id}",
                    "imageUrl": "https://fonts.gstatic.com/s/i/short-term/release/googlesymbols/error/default/48px.svg",
                    "imageType": "CIRCLE",
                },
                "sections": [{
                    "widgets": [
                        {"decoratedText": {"topLabel": "Order ID", "text": order_id}},
                        {"decoratedText": {"topLabel": "delivery_info (raw)", "text": delivery_info[:200] or "(empty)"}},
                        {"decoratedText": {"topLabel": "Parsed endpoint", "text": raw_endpoint or "(not found)"}},
                        {"decoratedText": {
                            "topLabel": "Expected format",
                            "text": "Endpoint* : xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx",
                        }},
                        {"decoratedText": {
                            "topLabel": "Action required",
                            "text": "Fix delivery_info in order_level_deliverables_info and re-trigger.",
                        }},
                    ],
                }],
            },
        }],
    }

    payload = json.dumps(card).encode()
    req = urllib.request.Request(url, data=payload, headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            logger.info("send_gchat_endpoint_alert: sent for order_id=%s status=%s", order_id, resp.status)
    except HTTPError as exc:
        logger.warning("send_gchat_endpoint_alert: HTTP %s for order_id=%s", exc.code, order_id)
    except Exception as exc:
        logger.warning("send_gchat_endpoint_alert: failed for order_id=%s: %s", order_id, exc)


def resolve_globus_endpoints(
    order_id: str,
    delivery_info: str,
) -> tuple[str, str]:
    """Resolve source and customer Globus endpoint IDs.

    Source endpoint: always from env/config (LIFT_TRANSFER_GLOBUS_ENDPOINT_ACME).
    Customer endpoint: parsed from delivery_info, validated.

    Raises ValueError (after sending gchat alert) if customer endpoint is invalid.
    """
    # Source endpoint (our side — always from config)
    src = get_config_optional("transfer", "globus_endpoint_acme", "").strip()
    if not src:
        src = os.environ.get("LIFT_TRANSFER_GLOBUS_ENDPOINT_ACME", "")
    if not src:
        raise ValueError(
            "Globus source endpoint not configured. "
            "Set LIFT_TRANSFER_GLOBUS_ENDPOINT_ACME in .env"
        )

    # Customer endpoint from delivery_info
    raw_endpoint = parse_endpoint_from_delivery_info(delivery_info) or ""

    if not raw_endpoint:
        send_gchat_endpoint_alert(order_id, delivery_info, raw_endpoint)
        raise ValueError(
            f"deliver_globus: order_id={order_id} — "
            f"no endpoint found in delivery_info='{delivery_info}'. "
            f"Expected format: 'Endpoint* : <uuid>'"
        )

    if not validate_endpoint_uuid(raw_endpoint):
        send_gchat_endpoint_alert(order_id, delivery_info, raw_endpoint)
        raise ValueError(
            f"deliver_globus: order_id={order_id} — "
            f"endpoint UUID syntax invalid: '{raw_endpoint}'. "
            f"Expected: xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx"
        )

    return src, raw_endpoint


# ---------------------------------------------------------------------------
# Batch file
# ---------------------------------------------------------------------------
def build_batch_file(
    ssh_hook: SSHHook,
    order_id: str,
    file_mappings: list[dict[str, str]],
    workspace: str | None = None,
) -> str:
    """Create the Globus batch file on the remote host.

    Returns remote path to the batch file.
    """
    ws = workspace or f"{GLOBUS_WORKSPACE}/{order_id}"
    safe_ws = ws.replace("'", "'\"'\"'")
    _ssh_exec(ssh_hook, f"mkdir -p '{safe_ws}'")

    batch_path = f"{ws}/{order_id}.globus_batch.txt"
    lines = [f"{m['source']} {m['dest']}" for m in file_mappings]
    content = "\n".join(lines) + "\n"

    safe_batch = batch_path.replace("'", "'\"'\"'")
    # Write via heredoc to avoid shell escaping issues with large content
    _ssh_exec(ssh_hook, f"cat > '{safe_batch}' << 'GLOBUS_BATCH_EOF'\n{content}GLOBUS_BATCH_EOF")
    logger.info("globus: wrote batch file %s (%d entries)", batch_path, len(file_mappings))
    return batch_path


# ---------------------------------------------------------------------------
# Transfer submit / monitor
# ---------------------------------------------------------------------------
def submit_transfer(
    ssh_hook: SSHHook,
    order_id: str,
    batch_path: str,
    src_endpoint: str,
    dst_endpoint: str,
    label: str | None = None,
    workspace: str | None = None,
) -> tuple[str, str]:
    """Submit a Globus batch transfer and return (task_id, stderr_log)."""
    lbl = label or order_id
    safe_batch = batch_path.replace("'", "'\"'\"'")
    safe_lbl = lbl.replace("'", "'\"'\"'")

    cmd = (
        f"{GLOBUS_BIN} transfer "
        f"{src_endpoint} {dst_endpoint} "
        f"--batch '{safe_batch}' "
        f"--label '{safe_lbl}' "
        f"--jmespath 'task_id' --format unix"
    )

    out, err, rc = _ssh_exec(ssh_hook, cmd, timeout=120)
    task_id = out.strip()
    if rc != 0 or not task_id:
        raise RuntimeError(f"globus transfer failed: rc={rc}, output={out[:500]}, stderr={err[:500]}")
    logger.info("globus: submitted transfer task_id=%s for order_id=%s", task_id, order_id)
    return task_id, err


def monitor_transfer(
    ssh_hook: SSHHook,
    task_id: str,
    poll_interval: int | None = None,
    max_wait: int | None = None,
) -> str:
    """Poll Globus task status until terminal state.

    Returns final status: "SUCCEEDED", "FAILED", or "CANCELLED".
    """
    interval = poll_interval or POLL_INTERVAL_SEC
    timeout = max_wait or MAX_WAIT_SEC
    elapsed = 0

    while elapsed < timeout:
        cmd = f"{GLOBUS_BIN} task show {task_id} --format unix --jmespath 'status'"
        out, _, rc = _ssh_exec(ssh_hook, cmd, timeout=60)
        status = out.strip().upper()
        logger.info("globus: task_id=%s status=%s (elapsed %ds)", task_id, status, elapsed)

        if status == "SUCCEEDED":
            return "SUCCEEDED"
        if status in ("FAILED", "CANCELLED"):
            return status

        time.sleep(interval)
        elapsed += interval

    raise TimeoutError(f"globus: task_id={task_id} did not complete within {timeout}s")


# ---------------------------------------------------------------------------
# Verification
# ---------------------------------------------------------------------------
def verify_transfer_sizes(
    ssh_hook: SSHHook,
    file_mappings: list[dict[str, str]],
    timeout: int = 600,
) -> dict[str, Any]:
    """Compare source vs dest file sizes for transferred files."""
    missing: list[str] = []
    mismatches: list[dict[str, Any]] = []

    for mapping in file_mappings:
        src = mapping["source"].replace("'", "'\"'\"'")
        dst = mapping["dest"].replace("'", "'\"'\"'")

        src_cmd = f"stat -c '%s' '{src}' 2>/dev/null || echo '-1'"
        dst_cmd = f"stat -c '%s' '{dst}' 2>/dev/null || echo '-1'"

        src_out, _, _ = _ssh_exec(ssh_hook, src_cmd, timeout=timeout)
        dst_out, _, _ = _ssh_exec(ssh_hook, dst_cmd, timeout=timeout)

        src_size = int(src_out.strip()) if src_out.strip().lstrip("-").isdigit() else -1
        dst_size = int(dst_out.strip()) if dst_out.strip().lstrip("-").isdigit() else -1

        if dst_size == -1:
            missing.append(mapping["dest"])
        elif src_size != dst_size:
            mismatches.append({
                "source": mapping["source"],
                "dest": mapping["dest"],
                "src_size": src_size,
                "dst_size": dst_size,
            })

    verified = len(missing) == 0 and len(mismatches) == 0
    return {
        "verified": verified,
        "total_files": len(file_mappings),
        "missing": missing,
        "mismatches": mismatches,
        "missing_count": len(missing),
        "mismatch_count": len(mismatches),
    }


# ---------------------------------------------------------------------------
# File mapping builder
# ---------------------------------------------------------------------------
def build_file_mappings_from_deliverables(
    order_id: str,
    fastq_deliverables: list[dict[str, Any]] | None = None,
    pre_merged_files: list[dict[str, Any]] | None = None,
    all_files: list[dict[str, Any]] | None = None,
    dest_prefix: str = "/acme_data",
) -> list[dict[str, str]]:
    """Build source→dest file mappings for Globus batch transfer.

    Accepts deliverables from any source:
      - all_files: merged list from ctx.all_files() (preferred, covers all types)
      - pre_merged_files / fastq_deliverables: legacy per-type lists

    Destination: {dest_prefix}/{sample_id}/{order_id}_{app_type}/{filename}
    """
    mappings: list[dict[str, str]] = []

    if all_files:
        files_to_map = all_files
    elif pre_merged_files:
        files_to_map = pre_merged_files
    else:
        files_to_map = fastq_deliverables or []

    for f in files_to_map:
        src_path = f.get("path", "")
        if not src_path:
            continue

        sample_id = f.get("sample_id", "unknown")
        app_type = f.get("app_type", f.get("application", ""))
        filename = os.path.basename(src_path)

        if app_type:
            dest_dir = f"{dest_prefix}/{sample_id}/{order_id}_{app_type}"
        else:
            dest_dir = f"{dest_prefix}/{sample_id}/{order_id}"

        mappings.append({"source": src_path, "dest": f"{dest_dir}/{filename}"})

        # Include md5 sidecar if source is a data file
        if not src_path.endswith(".md5"):
            md5_src = f"{src_path}.md5"
            mappings.append({"source": md5_src, "dest": f"{dest_dir}/{filename}.md5"})

    return mappings


# ---------------------------------------------------------------------------
# Main orchestrator
# ---------------------------------------------------------------------------
def deliver_globus_for_order(
    order_id: str,
    ssh_hook: SSHHook,
    file_mappings: list[dict[str, str]],
    src_endpoint: str,
    dst_endpoint: str,
    label: str | None = None,
    max_retries: int | None = None,
    workspace: str | None = None,
) -> dict[str, Any]:
    """Full Globus delivery: batch file → submit → monitor → verify → retry on failure."""
    retries = max_retries if max_retries is not None else MAX_RETRIES
    attempt = 0
    last_error = ""

    while attempt <= retries:
        attempt += 1
        logger.info("globus: order_id=%s attempt %d/%d", order_id, attempt, retries + 1)

        try:
            batch_path = build_batch_file(ssh_hook, order_id, file_mappings, workspace=workspace)
            task_id, transfer_log = submit_transfer(
                ssh_hook, order_id, batch_path,
                src_endpoint=src_endpoint,
                dst_endpoint=dst_endpoint,
                label=label,
                workspace=workspace,
            )
            status = monitor_transfer(ssh_hook, task_id)

            if status == "SUCCEEDED":
                verification = verify_transfer_sizes(ssh_hook, file_mappings)
                dest_prefix = os.path.dirname(file_mappings[0]["dest"]) if file_mappings else ""
                return {
                    "type": "Globus",
                    "order_id": order_id,
                    "task_id": task_id,
                    "verified": verification["verified"],
                    "path": dest_prefix,
                    "files_transferred": len(file_mappings),
                    "verification": verification,
                    "logs": transfer_log,
                    "message": "OK" if verification["verified"] else (
                        f"{verification['missing_count']} missing, "
                        f"{verification['mismatch_count']} size mismatches"
                    ),
                }

            last_error = f"Globus task {task_id} ended with status={status}"
            logger.warning("globus: %s (attempt %d)", last_error, attempt)

        except Exception as exc:
            last_error = str(exc)
            logger.warning("globus: error on attempt %d: %s", attempt, last_error)

        if attempt <= retries:
            wait = min(60 * attempt, 300)
            logger.info("globus: retrying in %ds...", wait)
            time.sleep(wait)

    return {
        "type": "Globus",
        "order_id": order_id,
        "verified": False,
        "path": "",
        "logs": "",
        "message": f"Failed after {attempt} attempts: {last_error}",
    }
