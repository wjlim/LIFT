"""AWS S3 delivery plugin: parse delivery_info, validate, upload via boto3 over SSH, verify."""
from __future__ import annotations

import hashlib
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
# Config
# ---------------------------------------------------------------------------
UPLOAD_LOG_BASE = get_config_optional(
    "transfer", "aws_upload_log_base",
    "/mnt/shared/Analysis/Project/Upload_log/aws",
).strip()

MAX_RETRIES = int(get_config_optional("transfer", "aws_max_retries", "2").strip() or "2")

GCHAT_WEBHOOK_CONN_ID = "gchat_webhook"

# delivery_info pattern: "Bucket Name* : val,Access Key* : val,Secret Access Key* : val"
_BUCKET_RE = re.compile(r"Bucket\s*Name\S*\s*:\s*([^,]+)", re.IGNORECASE)
_ACCESS_KEY_RE = re.compile(r"Access\s*Key\S*\s*:\s*([^,]+)", re.IGNORECASE)
_SECRET_KEY_RE = re.compile(r"Secret\s*Access\s*Key\S*\s*:\s*(.+?)(?:,|$)", re.IGNORECASE)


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


def _ssh_list_files(ssh_hook: SSHHook, path: str, timeout: int = 120) -> list[dict[str, Any]]:
    """List files under path via SSH, returning [{path, size, name}, ...]."""
    safe = path.replace("'", "'\"'\"'")
    cmd = f"find '{safe}' -type f -printf '%s\\t%p\\n' 2>/dev/null"
    out, rc = _ssh_exec(ssh_hook, cmd, timeout=timeout)
    files: list[dict[str, Any]] = []
    for line in out.strip().splitlines():
        parts = line.split("\t", 1)
        if len(parts) == 2 and parts[0].isdigit():
            files.append({
                "path": parts[1].strip(),
                "size": int(parts[0]),
                "name": os.path.basename(parts[1].strip()),
            })
    return files


def _ssh_read_file(ssh_hook: SSHHook, path: str, timeout: int = 60) -> bytes:
    """Read a remote file's contents via SSH."""
    safe = path.replace("'", "'\"'\"'")
    with ssh_hook.get_conn() as client:
        transport = client.get_transport()
        if transport:
            transport.set_keepalive(30)
        sftp = client.open_sftp()
        with sftp.open(path, "rb") as f:
            data = f.read()
        sftp.close()
    return data


# ---------------------------------------------------------------------------
# Parsing & validation
# ---------------------------------------------------------------------------
def parse_aws_delivery_info(delivery_info: str) -> dict[str, str]:
    """Parse bucket, access_key, secret_key from delivery_info string.

    Expected format: "Bucket Name* : my-bucket,Access Key* : AKIA...,Secret Access Key* : wJal..."
    """
    result: dict[str, str] = {"bucket": "", "access_key": "", "secret_key": ""}
    if not delivery_info:
        return result

    m = _BUCKET_RE.search(delivery_info)
    if m:
        val = m.group(1).strip().rstrip("/")
        val = re.sub(r"^s3://", "", val, flags=re.IGNORECASE)
        result["bucket"] = val

    m = _ACCESS_KEY_RE.search(delivery_info)
    if m:
        raw = m.group(1).strip()
        if not re.match(r"secret", raw, re.IGNORECASE):
            result["access_key"] = raw

    m = _SECRET_KEY_RE.search(delivery_info)
    if m:
        result["secret_key"] = m.group(1).strip()

    return result


def validate_aws_delivery_info(parsed: dict[str, str]) -> list[str]:
    """Return list of validation error messages (empty = valid)."""
    errors: list[str] = []
    if not parsed.get("bucket"):
        errors.append("Bucket Name is missing or empty")
    if not parsed.get("access_key"):
        errors.append("Access Key is missing or empty")
    elif not re.match(r"^[A-Z0-9]{16,}$", parsed["access_key"]):
        errors.append(f"Access Key format looks invalid: '{parsed['access_key'][:8]}...'")
    if not parsed.get("secret_key"):
        errors.append("Secret Access Key is missing or empty")
    return errors


# ---------------------------------------------------------------------------
# Google Chat alert
# ---------------------------------------------------------------------------
def _get_gchat_webhook_url() -> str:
    conn = BaseHook.get_connection(GCHAT_WEBHOOK_CONN_ID)
    if conn.host and conn.host.strip().lower().startswith("http"):
        return conn.host.strip()
    scheme = (conn.schema or "https").strip() or "https"
    host = (conn.host or "").strip()
    if not host:
        raise ValueError("gchat_webhook connection must have Host")
    return f"{scheme}://{host}"


def send_gchat_delivery_info_alert(
    order_id: str,
    delivery_method: str,
    delivery_info: str,
    errors: list[str],
) -> None:
    """Send a Google Chat card alert when delivery_info syntax is invalid."""
    try:
        url = _get_gchat_webhook_url()
    except Exception as exc:
        logger.warning("send_gchat_delivery_info_alert: cannot get webhook URL: %s", exc)
        return

    expected_formats = {
        "aws": "Bucket Name* : my-bucket,Access Key* : AKIA...,Secret Access Key* : wJal...",
        "gcp": "Bucket Name* : my-bucket,Project Name* : my-project",
        "globus": "Endpoint* : xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx",
    }

    card = {
        "cardsV2": [{
            "cardId": f"delivery-info-error-{order_id}",
            "card": {
                "header": {
                    "title": "Delivery Info Validation Failed",
                    "subtitle": f"Order: {order_id} ({delivery_method.upper()})",
                    "imageUrl": "https://fonts.gstatic.com/s/i/short-term/release/googlesymbols/error/default/48px.svg",
                    "imageType": "CIRCLE",
                },
                "sections": [{
                    "widgets": [
                        {"decoratedText": {"topLabel": "Order ID", "text": order_id}},
                        {"decoratedText": {"topLabel": "Delivery method", "text": delivery_method.upper()}},
                        {"decoratedText": {"topLabel": "delivery_info (raw)", "text": (delivery_info or "(empty)")[:200]}},
                        {"decoratedText": {"topLabel": "Errors", "text": "\n".join(errors) or "unknown"}},
                        {"decoratedText": {
                            "topLabel": "Expected format",
                            "text": expected_formats.get(delivery_method, "N/A"),
                        }},
                        {"decoratedText": {
                            "topLabel": "Action required",
                            "text": "Fix delivery_info in order_level_deliverables_info, then Clear the failed task in Airflow to retry.",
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
            logger.info("send_gchat_delivery_info_alert: sent for order_id=%s status=%s", order_id, resp.status)
    except HTTPError as exc:
        logger.warning("send_gchat_delivery_info_alert: HTTP %s for order_id=%s", exc.code, order_id)
    except Exception as exc:
        logger.warning("send_gchat_delivery_info_alert: failed for order_id=%s: %s", order_id, exc)


# ---------------------------------------------------------------------------
# boto3 upload (runs inside Airflow worker; reads files from remote via SSH)
# ---------------------------------------------------------------------------
def _upload_to_s3_via_ssh(
    ssh_hook: SSHHook,
    source_path: str,
    bucket: str,
    dest_prefix: str,
    access_key: str,
    secret_key: str,
) -> dict[str, Any]:
    """Upload files from a remote server to S3 using boto3 in the worker.

    Reads files from the remote server via SFTP, uploads to S3 via boto3.
    """
    import boto3

    # Split bucket if it contains a path prefix (e.g. "bucket/subfolder")
    if "/" in bucket:
        s3_bucket, bucket_prefix = bucket.split("/", 1)
        dest_prefix = f"{bucket_prefix.rstrip('/')}/{dest_prefix}"
    else:
        s3_bucket = bucket

    session = boto3.session.Session(
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
    )
    s3 = session.client("s3")

    remote_files = _ssh_list_files(ssh_hook, source_path, timeout=300)
    if not remote_files:
        return {"uploaded": 0, "skipped": 0, "failed": 0, "files": []}

    uploaded = 0
    skipped = 0
    failed = 0
    uploaded_files: list[dict[str, Any]] = []

    with ssh_hook.get_conn() as client:
        sftp = client.open_sftp()
        try:
            for f in remote_files:
                local_path = f["path"]
                relative = os.path.relpath(local_path, source_path)
                s3_key = f"{dest_prefix}/{relative}"

                try:
                    # Check if already exists with same size
                    try:
                        head = s3.head_object(Bucket=s3_bucket, Key=s3_key)
                        if head["ContentLength"] == f["size"]:
                            logger.info("aws: skip (same size) %s", s3_key)
                            skipped += 1
                            continue
                    except s3.exceptions.ClientError:
                        pass

                    with sftp.open(local_path, "rb") as fobj:
                        s3.upload_fileobj(fobj, s3_bucket, s3_key)
                    uploaded += 1
                    uploaded_files.append({"path": s3_key, "size": f["size"], "name": f["name"]})
                    logger.info("aws: uploaded %s -> s3://%s/%s", local_path, s3_bucket, s3_key)

                except Exception as exc:
                    failed += 1
                    logger.warning("aws: failed to upload %s: %s", local_path, exc)
        finally:
            sftp.close()

    return {"uploaded": uploaded, "skipped": skipped, "failed": failed, "files": uploaded_files}


def _verify_s3_files(
    bucket: str,
    dest_prefix: str,
    access_key: str,
    secret_key: str,
) -> list[dict[str, Any]]:
    """List files in S3 under dest_prefix, return [{key, size}, ...]."""
    import boto3

    if "/" in bucket:
        s3_bucket, bucket_prefix = bucket.split("/", 1)
        dest_prefix = f"{bucket_prefix.rstrip('/')}/{dest_prefix}"
    else:
        s3_bucket = bucket

    session = boto3.session.Session(
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
    )
    s3 = session.client("s3")

    files: list[dict[str, Any]] = []
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=s3_bucket, Prefix=dest_prefix):
        for obj in page.get("Contents", []):
            files.append({"key": obj["Key"], "size": obj["Size"]})
    return files


def verify_s3_transfer(
    ssh_hook: SSHHook | None,
    source_path: str,
    bucket: str,
    dest_prefix: str,
    access_key: str,
    secret_key: str,
    timeout: int = 600,
    local_mode: bool = False,
) -> dict[str, Any]:
    """Compare source file sizes (server or local) vs S3, return per-file details.

    Args:
        ssh_hook: SSH connection for remote source listing (None when local_mode=True).
        source_path: Root directory of source files.
        bucket: S3 bucket (may include prefix like 'bucket/prefix').
        dest_prefix: S3 key prefix under bucket.
        access_key / secret_key: AWS credentials.
        timeout: SSH command timeout.
        local_mode: True = source files on local filesystem.

    Returns:
        Dict with verified, source_count, s3_count, missing, size_mismatch,
        file_details (per-file: file, source_size, s3_size, status).
    """
    # --- Source file sizes ---
    source_files: dict[str, int] = {}
    if local_mode:
        for root, _, files in os.walk(source_path):
            for fname in files:
                fpath = os.path.join(root, fname)
                relative = os.path.relpath(fpath, source_path)
                source_files[relative] = os.path.getsize(fpath)
    else:
        safe = source_path.replace("'", "'\"'\"'")
        cmd = f"find '{safe}' -type f -printf '%s %p\\n' 2>/dev/null"
        out, _ = _ssh_exec(ssh_hook, cmd, timeout=timeout)
        for line in out.strip().splitlines():
            parts = line.split(None, 1)
            if len(parts) == 2 and parts[0].isdigit():
                filepath = parts[1].strip()
                relative = os.path.relpath(filepath, source_path)
                source_files[relative] = int(parts[0])

    # --- S3 file sizes ---
    s3_raw = _verify_s3_files(bucket, dest_prefix, access_key, secret_key)

    # Normalize S3 keys to relative paths
    # Handle bucket with embedded prefix (e.g. "mybucket/root")
    if "/" in bucket:
        _, bucket_prefix = bucket.split("/", 1)
        full_prefix = f"{bucket_prefix.rstrip('/')}/{dest_prefix}/"
    else:
        full_prefix = f"{dest_prefix}/"

    s3_map: dict[str, int] = {}
    for f in s3_raw:
        key = f["key"]
        if key.startswith(full_prefix):
            relative = key[len(full_prefix):]
            if relative:
                s3_map[relative] = f["size"]

    # --- Compare ---
    missing = [k for k in source_files if k not in s3_map]
    size_mismatch = [
        k for k in source_files
        if k in s3_map and source_files[k] != s3_map[k]
    ]
    verified = len(missing) == 0 and len(size_mismatch) == 0

    all_keys = sorted(set(list(source_files.keys()) + list(s3_map.keys())))
    file_details = []
    for k in all_keys:
        src_sz = source_files.get(k)
        s3_sz = s3_map.get(k)
        if src_sz is None:
            status = "S3_ONLY"
        elif s3_sz is None:
            status = "MISSING_IN_S3"
        elif src_sz == s3_sz:
            status = "OK"
        else:
            status = "SIZE_MISMATCH"
        file_details.append({
            "file": k,
            "source_size": src_sz,
            "s3_size": s3_sz,
            "status": status,
        })

    return {
        "verified": verified,
        "source_count": len(source_files),
        "s3_count": len(s3_map),
        "missing": missing,
        "size_mismatch": size_mismatch,
        "file_details": file_details,
        "message": "OK" if verified else f"{len(missing)} missing, {len(size_mismatch)} size mismatches",
    }


def _upload_to_s3_local(
    source_path: str,
    bucket: str,
    dest_prefix: str,
    access_key: str,
    secret_key: str,
) -> dict[str, Any]:
    """Upload files from a local directory to S3 using boto3 (no SSH)."""
    import boto3

    if "/" in bucket:
        s3_bucket, bucket_prefix = bucket.split("/", 1)
        dest_prefix = f"{bucket_prefix.rstrip('/')}/{dest_prefix}"
    else:
        s3_bucket = bucket

    session = boto3.session.Session(
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
    )
    s3 = session.client("s3")

    uploaded = 0
    skipped = 0
    failed = 0
    uploaded_files: list[dict[str, Any]] = []

    for root, _, files in os.walk(source_path):
        for fname in files:
            local_path = os.path.join(root, fname)
            relative = os.path.relpath(local_path, source_path)
            s3_key = f"{dest_prefix}/{relative}"
            file_size = os.path.getsize(local_path)

            try:
                try:
                    head = s3.head_object(Bucket=s3_bucket, Key=s3_key)
                    if head["ContentLength"] == file_size:
                        logger.info("aws: skip (same size) %s", s3_key)
                        skipped += 1
                        continue
                except Exception:
                    pass

                s3.upload_file(local_path, s3_bucket, s3_key)
                uploaded += 1
                uploaded_files.append({"path": s3_key, "size": file_size, "name": fname})
                logger.info("aws: uploaded %s -> s3://%s/%s", local_path, s3_bucket, s3_key)

            except Exception as exc:
                failed += 1
                logger.warning("aws: failed to upload %s: %s", local_path, exc)

    return {"uploaded": uploaded, "skipped": skipped, "failed": failed, "files": uploaded_files}


def deliver_aws_for_order(
    order_id: str,
    ssh_hook: SSHHook | None,
    source_path: str,
    delivery_info: str,
    max_retries: int | None = None,
    local_mode: bool = False,
) -> dict[str, Any]:
    """Full AWS S3 delivery: parse credentials -> upload via boto3 -> verify.

    Two modes:
    - local_mode=False (default): reads files from remote source_path via SSH/SFTP
    - local_mode=True: reads files from local filesystem (for testing or when source is on worker)
    """
    parsed = parse_aws_delivery_info(delivery_info)
    errors = validate_aws_delivery_info(parsed)
    if errors:
        send_gchat_delivery_info_alert(order_id, "aws", delivery_info, errors)
        raise ValueError(
            f"deliver_aws: order_id={order_id} delivery_info validation failed: {'; '.join(errors)}"
        )

    bucket = parsed["bucket"]
    access_key = parsed["access_key"]
    secret_key = parsed["secret_key"]
    retries = max_retries if max_retries is not None else MAX_RETRIES
    attempt = 0
    last_error = ""

    while attempt <= retries:
        attempt += 1
        logger.info("aws: order_id=%s attempt %d/%d", order_id, attempt, retries + 1)

        try:
            if local_mode:
                result = _upload_to_s3_local(
                    source_path, bucket, order_id,
                    access_key, secret_key,
                )
            else:
                result = _upload_to_s3_via_ssh(
                    ssh_hook, source_path, bucket, order_id,
                    access_key, secret_key,
                )

            if result["failed"] > 0:
                last_error = f"{result['failed']} files failed to upload"
                logger.warning("aws: %s (attempt %d)", last_error, attempt)
            else:
                # Verify: full source vs S3 comparison with per-file details
                verification = verify_s3_transfer(
                    ssh_hook=ssh_hook,
                    source_path=source_path,
                    bucket=bucket,
                    dest_prefix=order_id,
                    access_key=access_key,
                    secret_key=secret_key,
                    local_mode=local_mode,
                )
                total_count = result["uploaded"] + result["skipped"]

                s3_dest = f"s3://{bucket}/{order_id}"
                return {
                    "type": "AWS",
                    "order_id": order_id,
                    "verified": verification["verified"],
                    "path": s3_dest,
                    "files_transferred": total_count,
                    "source_count": verification["source_count"],
                    "s3_count": verification["s3_count"],
                    "uploaded": result["uploaded"],
                    "skipped": result["skipped"],
                    "file_details": verification["file_details"],
                    "message": verification["message"],
                }

        except Exception as exc:
            last_error = str(exc)
            logger.warning("aws: error on attempt %d: %s", attempt, last_error)

        if attempt <= retries:
            wait = min(60 * attempt, 300)
            logger.info("aws: retrying in %ds...", wait)
            time.sleep(wait)

    return {
        "type": "AWS",
        "order_id": order_id,
        "verified": False,
        "path": "",
        "message": f"Failed after {attempt} attempts: {last_error}",
    }
