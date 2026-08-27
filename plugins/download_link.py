"""Download link token manager (PHP download_link.php이식).

Generates unique tokens for downloadable files and stores token→path mappings.
Token은 secrets.token_hex(32)로 생성되고, tokens.json에 저장됩니다.

Usage:
    from download_link import register_file_downloads
    file_links = register_file_downloads(ssh_hook, remote_dir, base_url)
    # [{"name": "file1.fastq.gz", "url": "http://airflow/download?id=abc123"}]
"""

from __future__ import annotations

import json
import logging
import os
import secrets
from datetime import datetime
from pathlib import Path
from threading import Lock
from typing import Any

from airflow.providers.ssh.hooks.ssh import SSHHook
from utils.queue_submission import run_remote

logger = logging.getLogger(__name__)

_TOKEN_FILE = Path(os.environ.get("LIFT_DOWNLOAD_TOKEN_PATH", "/opt/airflow/downloads/tokens.json"))
_lock = Lock()


def generate_token() -> str:
    """Generate a secure random token (32 bytes = 64 hex chars)."""
    return secrets.token_hex(32)


def _load_tokens() -> dict[str, dict[str, Any]]:
    """Load tokens from JSON file (thread-safe)."""
    try:
        if _TOKEN_FILE.exists():
            with open(_TOKEN_FILE, "r") as f:
                return json.load(f)
    except Exception as e:
        logger.warning("_load_tokens: failed to load %s: %s", _TOKEN_FILE, e)
    return {}


def _save_tokens(tokens: dict[str, dict[str, Any]]) -> None:
    """Save tokens to JSON file (atomic: tmp → rename)."""
    _TOKEN_FILE.parent.mkdir(parents=True, exist_ok=True)
    tmp_file = _TOKEN_FILE.with_suffix(".json.tmp")
    try:
        with open(tmp_file, "w") as f:
            json.dump(tokens, f, indent=2, default=str)
        os.replace(tmp_file, _TOKEN_FILE)
    except Exception as e:
        logger.error("_save_tokens: failed to save tokens: %s", e)
        if tmp_file.exists():
            tmp_file.unlink()
        raise


def register_download_token(ssh_conn_id: str, remote_path: str, filename: str) -> str:
    """Generate token and register for download.

    Args:
        ssh_conn_id: Airflow SSH connection ID (e.g., "datatransfer_conn")
        remote_path: Full path to file on remote server
        filename: Filename for download (used as Content-Disposition)

    Returns:
        Token string (32 hex bytes)
    """
    token = generate_token()
    with _lock:
        tokens = _load_tokens()
        tokens[token] = {
            "ssh_conn_id": ssh_conn_id,
            "remote_path": remote_path,
            "filename": filename,
            "created_at": datetime.utcnow().isoformat(),
        }
        _save_tokens(tokens)
    logger.info("register_download_token: token=%s filename=%s", token[:8], filename)
    return token


def resolve_download_token(token: str) -> dict[str, Any] | None:
    """Resolve token to file info.

    Args:
        token: Token string from register_download_token()

    Returns:
        {"ssh_conn_id": str, "remote_path": str, "filename": str} or None
    """
    with _lock:
        tokens = _load_tokens()
    if token in tokens:
        return tokens[token]
    return None


def register_file_downloads(
    ssh_hook: SSHHook,
    remote_dir: str,
    base_url: str,
    conn_id: str = "datatransfer_conn",
    timeout: int = 60,
) -> list[dict[str, str]]:
    """Register all files in remote directory for download.

    Queries remote_dir via SSH, generates token per file, and returns download URLs.

    Args:
        ssh_hook: SSHHook for remote connection
        remote_dir: Remote directory path (e.g., /local/customer/Files/user@email.com/AN00000004/)
        base_url: Airflow base URL (e.g., http://localhost:8080/LIFT)
        conn_id: SSH connection ID to store for later retrieval
        timeout: SSH command timeout (seconds)

    Returns:
        [{"name": "filename", "url": "http://base_url/download?id=token"}]
        Empty list if no files found or on error.
    """
    results = []
    try:
        # SSH: find files in remote_dir recursively (files can be in subdirectories)
        # find returns full paths, one per line
        # Use -type f to find only regular files
        find_cmd = f"find '{remote_dir}' -type f 2>/dev/null | sort"
        output, exit_status = run_remote(ssh_hook, find_cmd, timeout=timeout)

        if not output:
            logger.info("register_file_downloads: no files in %s", remote_dir)
            return []

        for remote_path in output.strip().split('\n'):
            remote_path = remote_path.strip()
            if not remote_path:
                continue

            # Extract filename from full path
            filename = remote_path.split('/')[-1]
            if not filename:
                continue

            try:
                token = register_download_token(conn_id, remote_path, filename)
                url = f"{base_url}/download?id={token}"
                results.append({"name": filename, "url": url})
            except Exception as e:
                logger.warning("register_file_downloads: failed to register %s: %s", filename, e)
                continue

        logger.info("register_file_downloads: registered %s files for download", len(results))
        return results

    except Exception as e:
        logger.error("register_file_downloads failed: %s", e)
        return []
