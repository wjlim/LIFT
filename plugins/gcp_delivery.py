"""GCP Cloud Storage delivery plugin: parse delivery_info, validate, upload via SSH, verify."""
from __future__ import annotations

import logging
import os
import re
from typing import Any

from airflow.providers.ssh.hooks.ssh import SSHHook

from utils.config import get_config_optional

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
GCP_UPLOAD_SCRIPT = get_config_optional(
    "transfer", "gcp_upload_script",
    "/mnt/shared/Tools/Data_Transfer/gcloud_upload_v2.2.1.py",
).strip()

GCP_CREDENTIALS_PATH = get_config_optional(
    "transfer", "gcp_credentials_path",
    "/mnt/shared/Analysis/Project/Upload_log/modules/bioinfo_acme_credential.json",
).strip()

UPLOAD_LOG_BASE = get_config_optional(
    "transfer", "gcp_upload_log_base",
    "/mnt/shared/Analysis/Project/Upload_log/gcp",
).strip()

MAX_RETRIES = int(get_config_optional("transfer", "gcp_max_retries", "2").strip() or "2")

# delivery_info pattern: "Bucket Name* : gs://my-bucket,Project Name* : my-project"
_BUCKET_RE = re.compile(r"Bucket\s*Name\S*\s*:\s*([^,]+)", re.IGNORECASE)
_PROJECT_RE = re.compile(r"Project\s*Name\S*\s*:\s*([^,]+)", re.IGNORECASE)


# ---------------------------------------------------------------------------
# SSH helper
# ---------------------------------------------------------------------------
def _ssh_exec(ssh_hook: SSHHook, command: str, timeout: int = 120) -> tuple[str, int]:
    with ssh_hook.get_conn() as client:
        transport = client.get_transport()
        if transport:
            transport.set_keepalive(30)
        stdin, stdout, stderr = client.exec_command(command)
        stdout.channel.settimeout(None)
        out = stdout.read().decode()
        exit_status = stdout.channel.recv_exit_status()
    return out, exit_status


# ---------------------------------------------------------------------------
# Parsing & validation
# ---------------------------------------------------------------------------
def parse_gcp_delivery_info(delivery_info: str) -> dict[str, str]:
    """Parse bucket and project from delivery_info string.

    Expected format: "Bucket Name* : gs://my-bucket,Project Name* : my-project"
    """
    result: dict[str, str] = {"bucket": "", "project": ""}
    if not delivery_info:
        return result

    m = _BUCKET_RE.search(delivery_info)
    if m:
        val = m.group(1).strip().rstrip("/")
        val = re.sub(r"^gs://", "", val, flags=re.IGNORECASE)
        result["bucket"] = val

    m = _PROJECT_RE.search(delivery_info)
    if m:
        val = m.group(1).strip().rstrip("/")
        val = re.sub(r"^gs://", "", val, flags=re.IGNORECASE)
        result["project"] = val

    return result


def validate_gcp_delivery_info(parsed: dict[str, str]) -> list[str]:
    """Return list of validation error messages (empty = valid)."""
    errors: list[str] = []
    if not parsed.get("bucket"):
        errors.append("Bucket Name is missing or empty")
    return errors


# ---------------------------------------------------------------------------
# Local upload (no SSH — for CI/CD)
# ---------------------------------------------------------------------------
def deliver_gcp_local(
    order_id: str,
    source_path: str,
    delivery_info: str,
    credentials_path: str | None = None,
    target_prefix: str = "projects",
    max_retries: int | None = None,
) -> dict[str, Any]:
    """Upload files from local filesystem to GCS using google-cloud-storage.

    No SSH required — suitable for CI/CD runners.

    Args:
        order_id: Order ID used as the GCS object prefix under target_prefix.
        source_path: Local directory to upload recursively.
        delivery_info: Raw delivery_info string (same format as deliver_gcp_for_order).
        credentials_path: Path to service account JSON. Defaults to GCP_CREDENTIALS_PATH.
        target_prefix: Top-level GCS prefix. Defaults to "projects".
        max_retries: Upload retries per file. Defaults to MAX_RETRIES.
    """
    from google.cloud import storage as gcs
    from google.oauth2 import service_account
    from aws_delivery import send_gchat_delivery_info_alert

    parsed = parse_gcp_delivery_info(delivery_info)
    errors = validate_gcp_delivery_info(parsed)
    if errors:
        send_gchat_delivery_info_alert(order_id, "gcp", delivery_info, errors)
        raise ValueError(
            f"deliver_gcp_local: order_id={order_id} validation failed: {'; '.join(errors)}"
        )

    bucket_name = parsed["bucket"]
    cred_path = credentials_path or GCP_CREDENTIALS_PATH
    retries = max_retries if max_retries is not None else MAX_RETRIES

    creds = service_account.Credentials.from_service_account_file(cred_path)
    project = parsed.get("project") or None
    client = gcs.Client(credentials=creds, project=project)
    bucket = client.bucket(bucket_name)

    dest_prefix = f"{target_prefix}/{order_id}"
    uploaded = 0
    failed = 0
    uploaded_files: list[str] = []

    for root, _, filenames in os.walk(source_path):
        for fname in filenames:
            local_path = os.path.join(root, fname)
            relative = os.path.relpath(local_path, source_path)
            blob_name = f"{dest_prefix}/{relative}"
            attempt = 0
            while attempt <= retries:
                attempt += 1
                try:
                    blob = bucket.blob(blob_name)
                    blob.upload_from_filename(local_path)
                    uploaded += 1
                    uploaded_files.append(blob_name)
                    logger.info("gcp_local: uploaded %s -> gs://%s/%s", local_path, bucket_name, blob_name)
                    break
                except Exception as exc:
                    if attempt > retries:
                        failed += 1
                        logger.warning("gcp_local: failed %s after %d attempts: %s", local_path, attempt, exc)
                    else:
                        logger.warning("gcp_local: retry %d for %s: %s", attempt, local_path, exc)

    gs_dest = f"gs://{bucket_name}/{dest_prefix}"
    return {
        "type": "GCP",
        "order_id": order_id,
        "verified": failed == 0,
        "path": gs_dest,
        "files_transferred": uploaded,
        "failed": failed,
        "message": "OK" if failed == 0 else f"{failed} files failed to upload",
    }


# ---------------------------------------------------------------------------
# Upload via SSH
# ---------------------------------------------------------------------------
def deliver_gcp_for_order(
    order_id: str,
    ssh_hook: SSHHook,
    source_path: str,
    delivery_info: str,
    max_retries: int | None = None,
) -> dict[str, Any]:
    """Full GCP delivery: parse bucket -> run gcloud_upload script via SSH -> verify.

    Uses the existing gcloud_upload_v2.2.1.py script which handles:
    - Service account authentication (fixed credential file)
    - Directory/file upload with MD5 verification
    - Skip existing identical files
    - Retry on chunk errors
    - Upload summary logging

    Args:
        order_id: Order ID (e.g. AN00000009)
        ssh_hook: SSHHook for datatransfer_conn (internet-connected, /shared access)
        source_path: Absolute path to deliverables directory on remote
        delivery_info: Raw delivery_info string from order_level_deliverables_info
    """
    from aws_delivery import send_gchat_delivery_info_alert

    parsed = parse_gcp_delivery_info(delivery_info)
    errors = validate_gcp_delivery_info(parsed)
    if errors:
        send_gchat_delivery_info_alert(order_id, "gcp", delivery_info, errors)
        raise ValueError(
            f"deliver_gcp: order_id={order_id} delivery_info validation failed: {'; '.join(errors)}"
        )

    bucket = parsed["bucket"]
    retries = max_retries if max_retries is not None else MAX_RETRIES
    attempt = 0
    last_error = ""

    while attempt <= retries:
        attempt += 1
        logger.info("gcp: order_id=%s attempt %d/%d", order_id, attempt, retries + 1)

        try:
            safe_bucket = bucket.replace("'", "'\"'\"'")
            safe_order = order_id.replace("'", "'\"'\"'")
            safe_src = source_path.replace("'", "'\"'\"'")
            safe_script = GCP_UPLOAD_SCRIPT.replace("'", "'\"'\"'")
            safe_cred = GCP_CREDENTIALS_PATH.replace("'", "'\"'\"'")

            cmd = (
                f"export GOOGLE_APPLICATION_CREDENTIALS='{safe_cred}' && "
                f"'{safe_script}' '{safe_bucket}' '{safe_order}' '{safe_src}' 2>&1"
            )

            out, rc = _ssh_exec(ssh_hook, cmd, timeout=86400)

            if rc != 0:
                last_error = f"gcloud_upload exited with rc={rc}: {out[-500:]}"
                logger.warning("gcp: %s (attempt %d)", last_error, attempt)
            else:
                logger.info("gcp: upload completed for order_id=%s", order_id)

                # Parse output for summary info
                uploaded_count = 0
                for line in out.splitlines():
                    if "Data uploaded to" in line:
                        uploaded_count += 1
                    elif "already exists" in line.lower() or "skipping" in line.lower():
                        uploaded_count += 1

                gs_dest = f"gs://{bucket}/{order_id}"
                log_path = f"{UPLOAD_LOG_BASE}/{order_id.replace('/', '.')}.log"

                return {
                    "type": "GCP",
                    "order_id": order_id,
                    "verified": True,
                    "path": gs_dest,
                    "files_transferred": uploaded_count,
                    "log_path": log_path,
                    "message": "OK",
                }

        except Exception as exc:
            last_error = str(exc)
            logger.warning("gcp: error on attempt %d: %s", attempt, last_error)

        if attempt <= retries:
            import time
            wait = min(60 * attempt, 300)
            logger.info("gcp: retrying in %ds...", wait)
            time.sleep(wait)

    return {
        "type": "GCP",
        "order_id": order_id,
        "verified": False,
        "path": "",
        "message": f"Failed after {attempt} attempts: {last_error}",
    }
