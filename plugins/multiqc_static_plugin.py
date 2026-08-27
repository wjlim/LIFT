"""Airflow plugin that serves MultiQC HTML reports as static files.

Mounts a custom ASGI app at <base_url>/multiqc so that:
  - GET /multiqc/          → index.html (report browser with infinite scroll)
  - GET /multiqc/api/files → JSON list of all .html report files
  - GET /multiqc/<file>    → individual report HTML
  - GET /multiqc           → 301 redirect → /multiqc/

Root-cause notes
----------------
1. Starlette's Mount("/multiqc") path_regex is ``^/multiqc/(?P<path>.*)$``
   which requires a trailing slash.  Without it the SPA catch-all intercepts
   and React renders a 404.  _MultiqcSlashRedirect (root-level middleware)
   redirects ``/multiqc`` → ``/multiqc/`` before route matching.

2. Airflow's FastAPI app is configured with ``root_path="/LIFT"`` and injects
   that into ``scope["root_path"]`` on every request.  When Starlette's Mount
   matches ``/multiqc`` it creates a child scope where::

       scope["root_path"] = "/LIFT" + "/multiqc" = "/LIFT/multiqc"
       scope["path"]      = "/multiqc/"           (unchanged)

   Starlette's ``get_route_path()`` strips ``root_path`` from ``path`` – but
   only when ``path.startswith(root_path)``.  Here ``"/multiqc/"`` does NOT
   start with ``"/LIFT/multiqc"``, so get_route_path returns ``"/multiqc/"``
   and StaticFiles tries to look up a ``multiqc/`` subdirectory → 404.

   The browser-via-proxy case works because ``scope["path"] = "/LIFT/multiqc/"``
   DOES start with ``"/LIFT/multiqc"``, so get_route_path correctly returns
   ``"/"``.

   Fix: ``_effective_route_path()`` first tries get_route_path; if the result
   still starts with our mount prefix (``/multiqc``) it strips that prefix too.
"""

from __future__ import annotations

import base64
import gzip
import json
import os
import re
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from threading import Lock
from typing import Any

from starlette.responses import JSONResponse, RedirectResponse
from starlette.routing import get_route_path
from starlette.staticfiles import StaticFiles
from starlette.types import ASGIApp, Receive, Scope, Send

from airflow.plugins_manager import AirflowPlugin

_DB_CONN_ID = "prod_db_conn"
_DB_TABLE   = "novaseq_run_dir"


def _query_run_metadata() -> dict[str, dict[str, Any]]:
    """Return {run_dir: {instrument, multiqc_started_at, multiqc_done_at}} from DB.

    Falls back to an empty dict on any error so that the file listing still
    works even when the database is unreachable.
    """
    try:
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        hook = PostgresHook(postgres_conn_id=_DB_CONN_ID)
        rows = hook.get_records(
            f"""
            SELECT run_dir, instrument, multiqc_started_at, multiqc_done_at
            FROM   {_DB_TABLE}
            WHERE  multiqc_done_at IS NOT NULL
            """
        )
        return {
            row[0]: {
                "instrument":        row[1],
                "multiqc_started_at": row[2].isoformat() if row[2] else None,
                "multiqc_done_at":   row[3].isoformat() if row[3] else None,
            }
            for row in rows
        }
    except Exception:
        return {}

_html_dir = Path("/opt/airflow/html")
_html_dir.mkdir(parents=True, exist_ok=True)

# ── Metrics extraction (for dashboard) ──────────────────────────────────────

# {str(path): (mtime, data_or_None)}
_metrics_cache: dict[str, tuple[float, dict | None]] = {}
_metrics_lock = Lock()

_GZIP_SCRIPT_RE = re.compile(r"<script[^>]*>(H4sI[^<]+)</script>")
_VIOLIN_RE       = re.compile(r'"violin_value_by_sample_by_metric"\s*:\s*\{')


def _extract_metrics(path: Path) -> dict | None:
    """Parse a MultiQC HTML file and return SAV lane metrics.

    Returns::

        {
          "q30_avg": float,          # mean Q30 over Read-1 + Read-4 lanes
          "lanes": {                  # only Read 1 and Read 4 entries
            "Lane N - Read 1": {"q30": float, "pf": float, "occupied": float},
            "Lane N - Read 4": {...},
            ...
          }
        }

    Returns ``None`` on parse error or missing data.
    """
    try:
        with open(path) as f:
            html = f.read()

        m = _GZIP_SCRIPT_RE.search(html)
        if not m:
            return None

        decoded = gzip.decompress(base64.b64decode(m.group(1).strip())).decode("utf-8")

        for vm in _VIOLIN_RE.finditer(decoded):
            start = decoded.index("{", vm.start())
            depth = 0
            end = start
            for i, c in enumerate(decoded[start : start + 2_000_000]):
                if c == "{":
                    depth += 1
                elif c == "}":
                    depth -= 1
                    if depth == 0:
                        end = start + i + 1
                        break
            try:
                data = json.loads(decoded[start:end])
            except json.JSONDecodeError:
                continue

            q30_data = data.get("sav-Q30", {})
            if not any("- Read 1" in k for k in q30_data):
                continue  # not the per-lane block; try next

            pf_data  = data.get("sav-Pf", {})
            occ_data = data.get("sav-Occupied", {})

            lanes: dict[str, dict] = {}
            r1r4_q30: list[float] = []
            for key, q30_val in q30_data.items():
                if "- Read 1" not in key and "- Read 4" not in key:
                    continue
                lanes[key] = {
                    "q30":      q30_val,
                    "pf":       pf_data.get(key),
                    "occupied": occ_data.get(key),
                }
                if q30_val is not None:
                    r1r4_q30.append(q30_val)

            q30_avg = sum(r1r4_q30) / len(r1r4_q30) if r1r4_q30 else None
            return {"q30_avg": q30_avg, "lanes": lanes}

        return None
    except Exception:
        return None


def _get_all_metrics(html_dir: Path) -> list[dict]:
    """Return per-run SAV metrics, sorted by date, using per-file mtime cache."""
    try:
        names = [n for n in os.listdir(html_dir) if n.endswith(".html") and n != "index.html"]
    except OSError:
        return []

    result: list[dict] = []
    to_parse: list[tuple[Path, str, float]] = []

    with _metrics_lock:
        for name in names:
            p = html_dir / name
            try:
                mtime = p.stat().st_mtime
            except OSError:
                continue
            cached_mtime, cached_data = _metrics_cache.get(str(p), (None, None))
            if cached_mtime == mtime:
                if cached_data is not None:
                    result.append(cached_data)
            else:
                to_parse.append((p, name, mtime))

    if to_parse:
        with ThreadPoolExecutor(max_workers=min(8, len(to_parse))) as pool:
            futs = {pool.submit(_extract_metrics, p): (p, name, mt) for p, name, mt in to_parse}
            for fut in as_completed(futs):
                p, name, mt = futs[fut]
                metrics = fut.result()

                run_dir = name
                for sfx in (".sav_report.multiqc.html", ".html"):
                    if run_dir.endswith(sfx):
                        run_dir = run_dir[: -len(sfx)]
                        break

                raw = run_dir.split("_")[0] if "_" in run_dir else run_dir
                date = f"{raw[:4]}-{raw[4:6]}-{raw[6:8]}" if len(raw) == 8 else raw

                entry: dict | None = None
                if metrics is not None:
                    entry = {"run_dir": run_dir, "date": date, **metrics}

                with _metrics_lock:
                    _metrics_cache[str(p)] = (mt, entry)
                if entry is not None:
                    result.append(entry)

    result.sort(key=lambda r: r.get("date", ""))
    return result


_MOUNT_PREFIX = "/multiqc"


def _effective_route_path(scope: Scope) -> str:
    """Return the path relative to our /multiqc mount, regardless of base URL.

    Tries get_route_path() first (handles the proxy case where scope["path"]
    already includes "/LIFT").  If the result still starts with our mount
    prefix – which happens when scope["path"] does NOT include the base URL –
    strips it a second time.
    """
    rt = get_route_path(scope)
    if rt == _MOUNT_PREFIX:
        return ""
    if rt.startswith(_MOUNT_PREFIX + "/"):
        return rt[len(_MOUNT_PREFIX):]
    return rt


class _MultiqcApp:
    """Minimal ASGI app that serves HTML reports + a /api/files JSON endpoint."""

    def __init__(self, html_dir: Path) -> None:
        self._html_dir = html_dir
        self._static = StaticFiles(directory=str(html_dir), html=True)

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "lifespan":
            await self._static(scope, receive, send)
            return

        if scope["type"] != "http":
            return

        route_path = _effective_route_path(scope)

        # Root without trailing slash → redirect to add it
        if route_path == "":
            response = RedirectResponse(url=scope["path"] + "/", status_code=301)
            await response(scope, receive, send)
            return

        # Dashboard metrics API
        if route_path in ("/api/metrics", "/api/metrics/"):
            runs = _get_all_metrics(self._html_dir)
            response = JSONResponse({"runs": runs})
            await response(scope, receive, send)
            return

        # JSON file listing API
        if route_path in ("/api/files", "/api/files/"):
            db_meta = _query_run_metadata()

            entries: list[dict[str, Any]] = []
            try:
                for name in os.listdir(self._html_dir):
                    if not name.endswith(".html") or name == "index.html":
                        continue
                    p = self._html_dir / name
                    try:
                        stat = p.stat()
                    except OSError:
                        continue

                    # Derive run_dir key: strip known suffixes
                    run_dir = name
                    for suffix in (".sav_report.multiqc.html", ".html"):
                        if run_dir.endswith(suffix):
                            run_dir = run_dir[: -len(suffix)]
                            break

                    meta = db_meta.get(run_dir, {})
                    entries.append({
                        "name":               name,
                        "mtime":              stat.st_mtime,
                        "size":               stat.st_size,
                        "instrument":         meta.get("instrument"),
                        "multiqc_started_at": meta.get("multiqc_started_at"),
                        "multiqc_done_at":    meta.get("multiqc_done_at"),
                    })
            except OSError:
                pass

            entries.sort(key=lambda f: f["name"], reverse=True)
            response = JSONResponse(entries)
            await response(scope, receive, send)
            return

        # Everything else: StaticFiles (handles /, /index.html, /<report>.html).
        # Rewrite scope["path"] so StaticFiles sees the path relative to our
        # mount (e.g. "/" or "/run.html") instead of the full original path.
        patched_scope = dict(scope, path=route_path or "/")
        await self._static(patched_scope, receive, send)


class _MultiqcSlashRedirect:
    """Root-level ASGI middleware: redirect /multiqc (no slash) → /multiqc/.

    Starlette's Mount path_regex requires a trailing slash, so a bare
    /multiqc falls through to the SPA catch-all and React shows 404.
    This middleware intercepts it before route matching.
    """

    def __init__(self, app: ASGIApp, prefix: str = "/multiqc") -> None:
        self.app = app
        self.prefix = prefix

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "http" and get_route_path(scope) == self.prefix:
            # Redirect to the same URL with a trailing slash appended.
            # scope["path"] is the full original path (including /LIFT prefix
            # when accessed via the reverse proxy), so this produces the
            # correct absolute-path Location header for the browser.
            response = RedirectResponse(url=scope["path"] + "/", status_code=301)
            await response(scope, receive, send)
            return
        await self.app(scope, receive, send)


_app = _MultiqcApp(_html_dir)


class MultiqcStaticPlugin(AirflowPlugin):
    name = "multiqc_static"
    fastapi_apps = [
        {
            "app": _app,
            "url_prefix": "/multiqc",
            "name": "MultiQC Reports",
        },
    ]
    fastapi_root_middlewares = [
        {
            "name": "MultiqcSlashRedirect",
            "middleware": _MultiqcSlashRedirect,
            "kwargs": {"prefix": "/multiqc"},
        },
    ]
