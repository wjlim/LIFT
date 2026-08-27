"""Airflow plugin: per-order delivery dashboard at <base_url>/delivery/.

Routes
------
GET /delivery/            → HTML dashboard (self-contained)
GET /delivery/api/orders  → JSON order+task data
                            query param: days (int, default 30)

Data sources
------------
- prod_db_conn (PostgreSQL) : order_level_deliverables_info
- Airflow metadata DB (SQLAlchemy) : TaskInstance

Path-handling notes (same root cause as multiqc_static_plugin):
- /delivery (no slash) is caught by _DashboardSlashRedirect middleware
  and redirected to /delivery/ before Starlette route matching.
- _effective_route_path() strips the mount prefix regardless of whether
  scope["path"] includes the /LIFT reverse-proxy prefix or not.
"""

from __future__ import annotations

import time
from threading import Lock
from typing import Any

from starlette.requests import Request
from starlette.responses import HTMLResponse, JSONResponse, RedirectResponse
from starlette.routing import get_route_path
from starlette.types import ASGIApp, Receive, Scope, Send

from airflow.plugins_manager import AirflowPlugin

_MOUNT_PREFIX = "/delivery"
_PROD_DB_CONN = "prod_db_conn"

# ── run progress ──────────────────────────────────────────────────────────────
#
# Progress is a percentage of the run's OWN task instances, never a fixed stage
# strip: every delivery DAG (order_delivery_triggerer, flex_seq_delivery,
# WGS_raw_data_delivery, …) has a different task count and different task names,
# so a hard-coded stage list renders as dead gaps for every DAG but one.

# Aggregation order for a single task_id across its map indices — the worst /
# most-active state wins, so one failed or still-running mapped instance is not
# hidden by its successful siblings.
_STATE_PRIORITY = [
    "failed", "upstream_failed", "up_for_retry", "up_for_reschedule", "restarting",
    "running", "deferred", "queued", "scheduled",
    "success", "skipped", "removed", "none",
]
_STATE_RANK = {s: i for i, s in enumerate(_STATE_PRIORITY)}

_DONE_STATES = {"success", "skipped", "removed"}
_FAILED_STATES = {"failed", "upstream_failed"}
_ACTIVE_STATES = {"running", "deferred", "queued", "scheduled", "restarting",
                  "up_for_retry", "up_for_reschedule"}


def _worse_state(a: str, b: str) -> str:
    """Return whichever of the two states ranks higher in _STATE_PRIORITY."""
    return a if _STATE_RANK.get(a, 99) <= _STATE_RANK.get(b, 99) else b


def _compute_progress(task_states: dict[str, str]) -> dict[str, Any]:
    """Summarise a run's task states as a completion percentage.

    done = success + skipped + removed — a skipped branch arm is resolved, not
    pending, so counting it as outstanding would strand every branching DAG
    below 100 %.
    """
    total = len(task_states)
    if not total:
        return {"total": 0, "done": 0, "pct": 0, "state": "none", "detail": "no tasks yet"}

    done = sum(1 for s in task_states.values() if s in _DONE_STATES)
    failed = sorted(t for t, s in task_states.items() if s in _FAILED_STATES)
    active = sorted(t for t, s in task_states.items() if s in _ACTIVE_STATES)

    if done >= total:
        pct = 100
    else:
        # Never round up to 100 while work is outstanding — 149/150 must read 99 %.
        pct = min(99, int(100 * done / total))

    if failed:
        state = "failed"
    elif active:
        state = "running"
    elif done >= total:
        state = "success"
    else:
        state = "none"

    detail = f"{done}/{total} tasks"
    if failed:
        detail += " · failed: " + ", ".join(failed[:3])
    elif active:
        detail += " · running: " + ", ".join(active[:3])
    return {"total": total, "done": done, "pct": pct, "state": state, "detail": detail}


# ── data queries ──────────────────────────────────────────────────────────────

def _query_orders(days: int) -> list[dict[str, Any]]:
    """Fetch recent orders from prod DB."""
    try:
        from airflow.providers.postgres.hooks.postgres import PostgresHook
        hook = PostgresHook(postgres_conn_id=_PROD_DB_CONN)
        rows = hook.get_records(
            """
            SELECT order_id, cstmr_name, smpl_cnt, lib_resl_rsn_nm,
                   status, dag_run_id, ready_at, updated_at,
                   lib_cnt, ord_grde_nm, applion_type_nm, delivery_info,
                   pltfom_nm, triggered_dag_id, cancel_cnt, yield_pass_cnt,
                   anly_info_nm
            FROM   order_level_deliverables_info
            WHERE  ready_at >= NOW() - make_interval(days => %s)
            ORDER  BY ready_at DESC
            LIMIT  500
            """,
            parameters=(days,),
        )
        orders = [
            {
                "order_id":        r[0],
                "cstmr_name":      r[1] or "",
                "smpl_cnt":        r[2] or 0,
                "lib_resl_rsn_nm": r[3] or "",
                "status":          r[4] or "ready",
                "dag_run_id":      r[5] or "",
                "ready_at":        r[6].isoformat() if r[6] else None,
                "updated_at":      r[7].isoformat() if r[7] else None,
                "lib_cnt":         r[8] or 0,
                "ord_grde_nm":     r[9] or "",
                "applion_type_nm": r[10] or "",
                "delivery_info":   r[11] or "",
                "pltfom_nm":       r[12] or "",
                "triggered_dag_id": r[13] or "",
                "cancel_cnt":      r[14] or 0,
                "yield_pass_cnt":  r[15] or 0,
                "analysis_type":   r[16] or "",
                "ref_ver":         "",
            }
            for r in rows
        ]
        refmap = _query_ref_ver_map()
        for o in orders:
            o["ref_ver"] = refmap.get(o["order_id"], "")
        return orders
    except Exception:
        return []


def _query_ref_ver_map() -> dict[str, str]:
    """Return {order_id: distinct ref_ver joined} from order_info. Empty on any error."""
    try:
        from airflow.providers.postgres.hooks.postgres import PostgresHook
        hook = PostgresHook(postgres_conn_id=_PROD_DB_CONN)
        rows = hook.get_records(
            """
            SELECT project,
                   string_agg(DISTINCT ref_ver, ', ' ORDER BY ref_ver) AS ref_ver
            FROM   order_info
            WHERE  COALESCE(ref_ver, '') <> ''
            GROUP  BY project
            """
        )
        return {r[0]: (r[1] or "") for r in rows if r and r[0]}
    except Exception:
        return {}


def _query_task_states(dag_run_pairs: list[tuple[str, str]]) -> dict[str, dict[str, str]]:
    """Return {run_id: {task_id: state}} for (dag_id, run_id) pairs."""
    if not dag_run_pairs:
        return {}
    try:
        from airflow.utils.session import create_session
        from airflow.models.taskinstance import TaskInstance
        from sqlalchemy import or_, and_

        with create_session() as session:
            tis = (
                session.query(
                    TaskInstance.run_id,
                    TaskInstance.task_id,
                    TaskInstance.state,
                )
                .filter(
                    or_(*(
                        and_(TaskInstance.dag_id == dag_id, TaskInstance.run_id == run_id)
                        for dag_id, run_id in dag_run_pairs
                    ))
                )
                .all()
            )

        # Mapped tasks yield one row per map_index under the same task_id; collapse
        # them onto the worst state so a 30-sample fan-out counts as one task.
        result: dict[str, dict[str, str]] = {}
        for run_id, task_id, state in tis:
            per_run = result.setdefault(run_id, {})
            new = state or "none"
            per_run[task_id] = _worse_state(per_run[task_id], new) if task_id in per_run else new
        return result
    except Exception:
        return {}


def _query_dag_run_info(dag_run_pairs: list[tuple[str, str]]) -> dict[str, dict[str, Any]]:
    """Return {run_id: {state, start_date, end_date}} for (dag_id, run_id) pairs."""
    if not dag_run_pairs:
        return {}
    try:
        from airflow.utils.session import create_session
        from airflow.models.dagrun import DagRun
        from sqlalchemy import or_, and_

        with create_session() as session:
            runs = (
                session.query(DagRun.run_id, DagRun.state, DagRun.start_date, DagRun.end_date)
                .filter(
                    or_(*(
                        and_(DagRun.dag_id == dag_id, DagRun.run_id == run_id)
                        for dag_id, run_id in dag_run_pairs
                    ))
                )
                .all()
            )
        return {
            r[0]: {
                "state": r[1] or "unknown",
                "start_date": r[2].isoformat() if r[2] else None,
                "end_date": r[3].isoformat() if r[3] else None,
            }
            for r in runs
        }
    except Exception:
        return {}


# ── response cache (30 s, keyed by window) ────────────────────────────────────

_cache_lock = Lock()
# {days: (stored_at, payload)} — the window MUST be part of the key. A single
# global slot meant switching the period selector (7 → 90 days) kept serving the
# previous window's orders for up to _CACHE_TTL, so the UI silently lied.
_cache: dict[int, tuple[float, dict[str, Any]]] = {}
_CACHE_TTL = 30.0


def _build_payload(days: int) -> dict[str, Any]:
    now = time.time()
    with _cache_lock:
        hit = _cache.get(days)
        if hit is not None and (now - hit[0]) < _CACHE_TTL:
            return hit[1]

    orders = _query_orders(days)
    dag_run_pairs = [
        (o["triggered_dag_id"] or "order_delivery_triggerer", o["dag_run_id"])
        for o in orders if o["dag_run_id"]
    ]
    task_states_by_run = _query_task_states(dag_run_pairs)
    dag_run_info = _query_dag_run_info(dag_run_pairs)

    for order in orders:
        rid = order["dag_run_id"]
        task_states = task_states_by_run.get(rid, {})
        dr = dag_run_info.get(rid, {})
        order["tasks"] = task_states
        order["dag_run_state"] = dr.get("state", "")
        order["dag_start"] = dr.get("start_date")
        order["dag_end"] = dr.get("end_date")
        order["progress"] = _compute_progress(task_states)

    from datetime import datetime, timezone
    payload = {
        "orders": orders,
        "fetched_at": datetime.now(timezone.utc).isoformat(),
    }

    stored_at = time.time()
    with _cache_lock:
        _cache[days] = (stored_at, payload)
        # Drop expired windows so the dict stays bounded by what is actively
        # polled, not by every ?days= value a caller has ever asked for.
        for stale in [d for d, (ts, _) in _cache.items() if (stored_at - ts) >= _CACHE_TTL]:
            del _cache[stale]

    return payload


# ── HTML (self-contained) ─────────────────────────────────────────────────────

_HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>LIFT · Order Delivery Dashboard</title>
<style>
  :root {
    --bg: #0f172a; --surface: #1e293b; --border: #334155;
    --text: #e2e8f0; --muted: #94a3b8;
    --green: #22c55e; --blue: #3b82f6; --red: #ef4444;
    --gray: #6b7280; --dark: #374151; --yellow: #eab308;
  }
  * { box-sizing: border-box; margin: 0; padding: 0; }
  body { background: var(--bg); color: var(--text); font-family: 'Inter', ui-sans-serif, system-ui, sans-serif; font-size: 13px; }
  header { padding: 16px 20px; border-bottom: 1px solid var(--border); display: flex; align-items: center; gap: 16px; flex-wrap: wrap; }
  header h1 { font-size: 15px; font-weight: 600; letter-spacing: .02em; }
  header h1 span { color: var(--blue); }
  .controls { display: flex; gap: 8px; flex-wrap: wrap; align-items: center; margin-left: auto; }
  select, input[type=text] {
    background: var(--surface); border: 1px solid var(--border); color: var(--text);
    padding: 5px 9px; border-radius: 6px; font-size: 12px; outline: none;
  }
  select:hover, input:hover { border-color: var(--blue); }
  .refresh-badge { font-size: 11px; color: var(--muted); min-width: 90px; text-align: right; }
  .wrap { overflow-x: auto; }
  table { width: 100%; border-collapse: collapse; }
  thead th { position: sticky; top: 0; background: var(--surface); padding: 8px 12px; text-align: left; font-weight: 500; color: var(--muted); font-size: 11px; text-transform: uppercase; letter-spacing: .06em; border-bottom: 1px solid var(--border); white-space: nowrap; }
  tbody tr { border-bottom: 1px solid var(--border); transition: background .1s; }
  tbody tr:hover { background: rgba(59,130,246,.06); }
  td { padding: 9px 12px; vertical-align: middle; white-space: nowrap; }
  .order-id { font-family: ui-monospace, monospace; font-size: 12px; color: var(--blue); text-decoration: none; }
  .order-id:hover { text-decoration: underline; }
  .method-badge { display: inline-block; padding: 2px 7px; border-radius: 4px; font-size: 10px; font-weight: 600; letter-spacing: .04em; }
  .m-sftp { background: #1d4ed8; color: #bfdbfe; }
  .m-aws  { background: #92400e; color: #fde68a; }
  .m-gcp  { background: #065f46; color: #a7f3d0; }
  .m-globus { background: #581c87; color: #e9d5ff; }
  .m-other { background: var(--dark); color: var(--muted); }
  .status-badge { display: inline-flex; align-items: center; gap: 4px; padding: 2px 8px; border-radius: 4px; font-size: 11px; font-weight: 500; }
  .s-running  { background: rgba(59,130,246,.15); color: var(--blue); }
  .s-success  { background: rgba(34,197,94,.12); color: var(--green); }
  .s-failed   { background: rgba(239,68,68,.13);  color: var(--red); }
  .s-ready    { background: rgba(148,163,184,.1); color: var(--muted); }
  .s-hold     { background: rgba(234,179,8,.14); color: var(--yellow); }
  .progress { display: flex; align-items: center; gap: 8px; min-width: 140px; cursor: default; }
  .track { flex: 1; height: 6px; border-radius: 999px; background: var(--dark); overflow: hidden; }
  .fill { height: 100%; border-radius: 999px; transition: width .35s ease; }
  .pct { font-size: 11px; font-variant-numeric: tabular-nums; min-width: 32px; text-align: right; color: var(--muted); }
  .p-success .fill { background: var(--green); }
  .p-success .pct  { color: var(--green); }
  .p-running .fill { background: var(--blue); animation: pulse 1.2s ease-in-out infinite; }
  .p-running .pct  { color: var(--blue); }
  .p-failed  .fill { background: var(--red); }
  .p-failed  .pct  { color: var(--red); }
  .p-none    .fill { background: var(--gray); }
  @keyframes pulse { 0%,100%{opacity:1} 50%{opacity:.55} }
  .duration { color: var(--muted); font-size: 11px; }
  .empty { padding: 48px; text-align: center; color: var(--muted); }
  .stat-bar { display: flex; gap: 16px; padding: 10px 20px; border-bottom: 1px solid var(--border); font-size: 11px; color: var(--muted); }
  .stat-item strong { color: var(--text); font-size: 13px; }
</style>
</head>
<body>
<header>
  <h1>LIFT · <span>Order Delivery</span></h1>
  <div class="controls">
    <select id="filterStatus">
      <option value="">All statuses</option>
      <option value="running">Running</option>
      <option value="failed">Failed</option>
      <option value="success">Done</option>
      <option value="ready">Ready</option>
      <option value="lane_incomplete">Lane incomplete</option>
    </select>
    <select id="filterMethod">
      <option value="">All methods</option>
      <option value="sftp">sFTP</option>
      <option value="aws">AWS</option>
      <option value="google">GCP</option>
      <option value="globus">Globus</option>
    </select>
    <select id="filterDays">
      <option value="7">Last 7 days</option>
      <option value="30" selected>Last 30 days</option>
      <option value="90">Last 90 days</option>
    </select>
    <input type="text" id="search" placeholder="Search order…" style="width:140px">
    <div class="refresh-badge" id="refreshBadge">Loading…</div>
  </div>
</header>
<div class="stat-bar" id="statBar"></div>
<div class="wrap">
  <table id="table">
    <thead>
      <tr>
        <th>Order ID</th>
        <th>Customer</th>
        <th>Grade</th>
        <th>Lib/Cancel/Pass</th>
        <th>Method</th>
        <th>Application</th>
        <th>Analysis Type</th>
        <th>Reference</th>
        <th>Progress</th>
        <th>Started</th>
        <th>Ended</th>
        <th>Status</th>
      </tr>
    </thead>
    <tbody id="tbody"><tr><td colspan="12" class="empty">Loading…</td></tr></tbody>
  </table>
</div>

<script>
const BASE = (function(){
  const p = location.pathname;
  const idx = p.indexOf('/delivery');
  return idx >= 0 ? p.slice(0, idx) : '';
})();

let _data = [];
let _countdown = 30;
let _timer = null;

function methodClass(m) {
  if (!m) return 'm-other';
  const l = m.toLowerCase();
  if (l.includes('sftp') || l.includes('ftp')) return 'm-sftp';
  if (l.includes('aws')) return 'm-aws';
  if (l.includes('google') || l.includes('gcp')) return 'm-gcp';
  if (l.includes('globus')) return 'm-globus';
  return 'm-other';
}

function statusClass(s) {
  if (!s) return 's-ready';
  const l = s.toLowerCase();
  if (l === 'running') return 's-running';
  if (l === 'success' || l === 'done') return 's-success';
  if (l === 'failed') return 's-failed';
  if (l === 'lane_incomplete') return 's-hold';
  return 's-ready';
}

function fmtTime(iso) {
  if (!iso) return '—';
  const d = new Date(iso);
  const mo = String(d.getMonth()+1).padStart(2,'0');
  const dy = String(d.getDate()).padStart(2,'0');
  const hh = String(d.getHours()).padStart(2,'0');
  const mm = String(d.getMinutes()).padStart(2,'0');
  return `${mo}-${dy} ${hh}:${mm}`;
}

function airflowRunLink(dagId, dagRunId) {
  if (!dagRunId || !dagId) return '#';
  return BASE + '/dags/' + encodeURIComponent(dagId) + '/runs/' + encodeURIComponent(dagRunId) + '/';
}

function renderRow(order) {
  const pr = order.progress || {};
  const progressHtml = (pr.total || 0) === 0
    ? '<span class="duration">—</span>'
    : `<div class="progress p-${pr.state || 'none'}" title="${pr.detail || ''}">
         <div class="track"><div class="fill" style="width:${pr.pct || 0}%"></div></div>
         <span class="pct">${pr.pct || 0}%</span>
       </div>`;

  const dagId = order.triggered_dag_id || 'order_delivery_triggerer';
  const href = airflowRunLink(dagId, order.dag_run_id);
  const mc = methodClass(order.lib_resl_rsn_nm);
  const sc = statusClass(order.dag_run_state || order.status);
  const statusLabel = order.dag_run_state || order.status || 'ready';

  return `<tr>
    <td><a class="order-id" href="${href}" target="_blank">${order.order_id}</a></td>
    <td>${order.cstmr_name || '—'}</td>
    <td style="font-size:11px">${order.ord_grde_nm || '—'}</td>
    <td>${order.lib_cnt || 0}/${order.cancel_cnt || 0}/${order.yield_pass_cnt || 0}</td>
    <td><span class="method-badge ${mc}">${order.lib_resl_rsn_nm || '—'}</span></td>
    <td style="font-size:11px;color:var(--muted)">${order.applion_type_nm || '—'}</td>
    <td style="font-size:11px;color:var(--muted)">${order.analysis_type || '—'}</td>
    <td style="font-size:11px;color:var(--muted)">${order.ref_ver || '—'}</td>
    <td>${progressHtml}</td>
    <td class="duration" title="${order.dag_start || ''}">${fmtTime(order.dag_start)}</td>
    <td class="duration" title="${order.dag_end || ''}">${fmtTime(order.dag_end)}</td>
    <td><span class="status-badge ${sc}">${statusLabel}</span></td>
  </tr>`;
}

function applyFilters() {
  const statusVal = document.getElementById('filterStatus').value.toLowerCase();
  const methodVal = document.getElementById('filterMethod').value.toLowerCase();
  const searchVal = document.getElementById('search').value.toLowerCase();

  const filtered = _data.filter(o => {
    const s = (o.dag_run_state || o.status || '').toLowerCase();
    const m = (o.lib_resl_rsn_nm || '').toLowerCase();
    const id = (o.order_id || '').toLowerCase();
    const cust = (o.cstmr_name || '').toLowerCase();
    if (statusVal && s !== statusVal) return false;
    if (methodVal && !m.includes(methodVal)) return false;
    if (searchVal && !id.includes(searchVal) && !cust.includes(searchVal)) return false;
    return true;
  });

  const tbody = document.getElementById('tbody');
  if (filtered.length === 0) {
    tbody.innerHTML = '<tr><td colspan="12" class="empty">No orders found.</td></tr>';
  } else {
    tbody.innerHTML = filtered.map(renderRow).join('');
  }
}

function updateStats() {
  const total   = _data.length;
  const running = _data.filter(o => (o.dag_run_state || o.status) === 'running').length;
  const failed  = _data.filter(o => (o.dag_run_state || o.status) === 'failed').length;
  const done    = _data.filter(o => (o.dag_run_state || o.status) === 'success').length;
  document.getElementById('statBar').innerHTML =
    `<span><strong>${total}</strong> orders</span>` +
    `<span style="color:#3b82f6"><strong>${running}</strong> running</span>` +
    `<span style="color:#ef4444"><strong>${failed}</strong> failed</span>` +
    `<span style="color:#22c55e"><strong>${done}</strong> done</span>`;
}

async function fetchData() {
  const days = document.getElementById('filterDays').value;
  try {
    const res = await fetch(BASE + '/delivery/api/orders?days=' + days);
    const json = await res.json();
    _data = json.orders || [];
    updateStats();
    applyFilters();
    const ts = json.fetched_at ? new Date(json.fetched_at).toLocaleTimeString() : '';
    document.getElementById('refreshBadge').textContent = 'Updated ' + ts;
  } catch(e) {
    document.getElementById('refreshBadge').textContent = 'Error fetching data';
  }
}

function startCountdown() {
  if (_timer) clearInterval(_timer);
  _countdown = 30;
  _timer = setInterval(() => {
    _countdown--;
    if (_countdown <= 0) {
      _countdown = 30;
      fetchData();
    }
    const badge = document.getElementById('refreshBadge');
    if (!badge.textContent.startsWith('Error') && !badge.textContent.startsWith('Loading')) {
      badge.textContent = badge.textContent.replace(/ \(\d+s\)/, '') + ' (' + _countdown + 's)';
    }
  }, 1000);
}

['filterStatus','filterMethod','search'].forEach(id => {
  document.getElementById(id).addEventListener('input', applyFilters);
});
document.getElementById('filterDays').addEventListener('change', () => {
  fetchData();
});

fetchData();
startCountdown();
</script>
</body>
</html>
"""


# ── ASGI app ──────────────────────────────────────────────────────────────────

def _effective_route_path(scope: Scope) -> str:
    rt = get_route_path(scope)
    if rt == _MOUNT_PREFIX:
        return ""
    if rt.startswith(_MOUNT_PREFIX + "/"):
        return rt[len(_MOUNT_PREFIX):]
    return rt


class _DashboardApp:
    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            return

        route_path = _effective_route_path(scope)

        if route_path == "":
            resp = RedirectResponse(url=scope["path"] + "/", status_code=301)
            await resp(scope, receive, send)
            return

        if route_path in ("/", ""):
            resp = HTMLResponse(_HTML)
            await resp(scope, receive, send)
            return

        if route_path.rstrip("/") == "/api/orders":
            req = Request(scope, receive)
            try:
                days = int(req.query_params.get("days", 30))
                days = max(1, min(days, 365))
            except (ValueError, TypeError):
                days = 30
            payload = _build_payload(days)
            resp = JSONResponse(payload)
            await resp(scope, receive, send)
            return

        resp = HTMLResponse(_HTML)
        await resp(scope, receive, send)


class _DashboardSlashRedirect:
    def __init__(self, app: ASGIApp, prefix: str = _MOUNT_PREFIX) -> None:
        self.app = app
        self.prefix = prefix

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "http" and get_route_path(scope) == self.prefix:
            resp = RedirectResponse(url=scope["path"] + "/", status_code=301)
            await resp(scope, receive, send)
            return
        await self.app(scope, receive, send)


_app = _DashboardApp()


class OrderDeliveryDashboardPlugin(AirflowPlugin):
    name = "order_delivery_dashboard"
    fastapi_apps = [
        {
            "app": _app,
            "url_prefix": "/delivery",
            "name": "Order Delivery Dashboard",
        },
    ]
    fastapi_root_middlewares = [
        {
            "name": "DashboardSlashRedirect",
            "middleware": _DashboardSlashRedirect,
            "kwargs": {"prefix": _MOUNT_PREFIX},
        },
    ]
