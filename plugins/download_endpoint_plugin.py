"""Airflow plugin that serves downloadable files via SSH streaming.

Mounts a custom ASGI app at <base_url>/download so that:
  - GET /download?id=<token>  → SSH cat {remote_path} → streamed file download
  - GET /download             → 404 (no token)

Token resolution via download_link.py.
"""

from __future__ import annotations

import asyncio
import logging
import urllib.parse
from pathlib import Path
from typing import Any, Iterator

from starlette.routing import get_route_path
from starlette.types import ASGIApp, Receive, Scope, Send

from airflow.plugins_manager import AirflowPlugin
from airflow.providers.ssh.hooks.ssh import SSHHook

logger = logging.getLogger(__name__)

_MOUNT_PREFIX = "/download"


def _effective_route_path(scope: Scope) -> str:
    """Return the path relative to our /download mount.

    Accounts for root_path="/LIFT" proxy scenario.
    """
    rt = get_route_path(scope)
    if rt == _MOUNT_PREFIX:
        return ""
    if rt.startswith(_MOUNT_PREFIX + "/"):
        return rt[len(_MOUNT_PREFIX) :]
    return rt


def _stream_file_via_ssh(ssh_conn_id: str, remote_path: str) -> Iterator[bytes]:
    """Stream file content from remote server via SSH cat.

    Args:
        ssh_conn_id: Airflow SSH connection ID
        remote_path: Full path to remote file

    Yields:
        64KB chunks of file content
    """
    hook = SSHHook(ssh_conn_id=ssh_conn_id)
    with hook.get_conn() as client:
        _, stdout, stderr = client.exec_command(f"cat '{remote_path}'")
        # Read in 64KB chunks
        while True:
            chunk = stdout.read(65536)
            if not chunk:
                break
            yield chunk
        # Check for errors
        stderr_output = stderr.read().decode("utf-8", errors="ignore")
        if stderr_output:
            logger.warning("_stream_file_via_ssh: stderr from %s: %s", remote_path, stderr_output)


class DownloadApp:
    """ASGI application for serving file downloads."""

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        """ASGI interface."""
        if scope["type"] != "http":
            return

        path = _effective_route_path(scope)
        method = scope.get("method", "GET")

        if method != "GET":
            await self._send_error(send, 405, "Method not allowed")
            return

        # Parse query string for ?id=<token>
        query_string = scope.get("query_string", b"").decode("utf-8", errors="ignore")
        params = dict(
            (k, v) for k, v in (item.split("=", 1) for item in query_string.split("&") if "=" in item)
        )
        token = params.get("id", "").strip()

        if not token:
            await self._send_error(send, 400, "Missing id parameter")
            return

        # Resolve token
        try:
            from download_link import resolve_download_token

            file_info = resolve_download_token(token)
        except ImportError:
            logger.error("DownloadApp: download_link module not found")
            await self._send_error(send, 500, "Service unavailable")
            return

        if not file_info:
            logger.warning("DownloadApp: token not found: %s", token[:8])
            await self._send_error(send, 404, "Download link expired or invalid")
            return

        ssh_conn_id = file_info.get("ssh_conn_id")
        remote_path = file_info.get("remote_path")
        filename = file_info.get("filename", "download")

        if not ssh_conn_id or not remote_path:
            logger.error("DownloadApp: incomplete token data for %s", token[:8])
            await self._send_error(send, 500, "Invalid token")
            return

        # Stream file asynchronously
        try:
            loop = asyncio.get_event_loop()
            await self._stream_download(
                send, ssh_conn_id, remote_path, filename, loop
            )
        except Exception as e:
            logger.exception("DownloadApp: stream failed for %s: %s", filename, e)
            await self._send_error(send, 500, "Download failed")

    async def _stream_download(
        self,
        send: Send,
        ssh_conn_id: str,
        remote_path: str,
        filename: str,
        loop: Any,
    ) -> None:
        """Stream file download with proper ASGI response."""
        # Send HTTP response headers
        await send(
            {
                "type": "http.response.start",
                "status": 200,
                "headers": [
                    [b"content-type", b"application/octet-stream"],
                    [b"content-disposition", f"attachment; filename*=UTF-8''{filename}".encode()],
                    [b"cache-control", b"no-cache, no-store, must-revalidate"],
                ],
            }
        )

        # Stream file in executor (blocking I/O)
        try:
            for chunk in await loop.run_in_executor(
                None, _stream_file_via_ssh, ssh_conn_id, remote_path
            ):
                await send(
                    {
                        "type": "http.response.body",
                        "body": chunk,
                        "more_body": True,
                    }
                )
        finally:
            # Send final empty body
            await send(
                {
                    "type": "http.response.body",
                    "body": b"",
                    "more_body": False,
                }
            )

    async def _send_error(self, send: Send, status: int, message: str) -> None:
        """Send error response."""
        body = message.encode("utf-8")
        await send(
            {
                "type": "http.response.start",
                "status": status,
                "headers": [[b"content-type", b"text/plain; charset=utf-8"]],
            }
        )
        await send(
            {
                "type": "http.response.body",
                "body": body,
            }
        )


class DownloadPlugin(AirflowPlugin):
    """Airflow plugin for file download endpoint."""

    name = "download_endpoint_plugin"
    fastapi_apps = [
        {
            "app": DownloadApp(),
            "url_prefix": "/download",
            "name": "Download Endpoint",
        }
    ]
