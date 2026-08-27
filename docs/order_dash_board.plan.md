# Order Delivery Dashboard – Implementation Plan

## Problem

Airflow's grid view is **task-centric** (tasks = rows, dag runs = columns).
What operators need is **order-centric**: one row per order, pipeline stages as columns.

## Approach: Airflow FastAPI Plugin

- File: `plugins/order_delivery_dashboard_plugin.py`
- Served at: `/LIFT/delivery/`
- No new infrastructure — follows the same pattern as `multiqc_static_plugin.py`
- Auth: inherited from Airflow session (same host/port)

## Data Sources

| Source | Connection | Data |
|---|---|---|
| Prod DB | `prod_db_conn` | `order_level_deliverables_info` — order metadata, status, dag_run_id |
| Airflow metadata DB | SQLAlchemy session | `TaskInstance` — task states per run |

Join key: `order_level_deliverables_info.dag_run_id` ↔ `TaskInstance.run_id`
DAG run ID format: `order_id_YYYY-MM-DD`

## Pipeline Stage Grouping (17 tasks → 10 logical stages)

| # | Stage Label | task_id(s) |
|---|---|---|
| 1 | Prepare | `prepare` |
| 2 | Resolve Paths | `resolve_fastq_paths` |
| 3 | Check & Enrich | `collect_fastq_deliverables`, `check_deliverables`, `get_worksheet_data`, `resolve_delivery_method` |
| 4 | Prep Deliverables | `prepare_bcl_and_sav_deliverables`, `prepare_undetermined_deliverables` |
| 5 | Validate | `validate_sqs_and_deliverables` |
| 6 | Ready Sensor | `deliverables_ready_sensor` |
| 7 | Branch | `branch_transfer_method` |
| 8 | Transfer | `ftp`, `aws`, `gcp`, `globus` (one active per order) |
| 9 | Verify | `verify_file_sizes` |
| 10 | Notify | `notify_google_chat` |

Group state priority: `failed` > `running` > `success` > `skipped` > `none`

## API Design

```
GET /delivery/            → HTML dashboard (self-contained, no external deps)
GET /delivery/api/orders  → JSON  (query params: ?days=30)
```

Response shape:
```json
{
  "orders": [{
    "order_id": "AN00000009",
    "cstmr_name": "...",
    "smpl_cnt": 12,
    "lib_resl_rsn_nm": "sFTP",
    "status": "running",
    "dag_run_id": "AN00027895_2026-03-26",
    "dag_run_state": "running",
    "ready_at": "...",
    "updated_at": "...",
    "tasks": { "prepare": "success", "ftp": "running", ... }
  }],
  "fetched_at": "..."
}
```

## Frontend Features

- Order table: Order ID (→ Airflow run link) | Customer | Samples | Method badge | Pipeline progress bar | Duration | Status
- Pipeline bar: 10 colored cells per order (green/blue-pulse/red/gray/dark)
- Filter: status (All/Running/Failed/Done) + delivery method + search
- Auto-refresh every 30 s with countdown indicator
- Click order → opens Airflow grid view for that specific dag_run_id

## State Color Codes

| State | Color |
|---|---|
| `success` | `#22c55e` (green) |
| `running` | `#3b82f6` (blue, pulsing) |
| `failed` | `#ef4444` (red) |
| `skipped` | `#6b7280` (gray) |
| `queued` / `none` | `#374151` (dark) |

## Implementation Notes

- Airflow 3 SQLAlchemy session: `from airflow.utils.db import create_session`
- Prod DB: `PostgresHook(postgres_conn_id="prod_db_conn")`
- Path quirks (same as multiqc): need `_DashboardSlashRedirect` middleware + `_effective_route_path()`
- Response cache: 30 s in-memory to handle rapid polling
- Days parameter: default 30, configurable via `LIFT_DASHBOARD_ORDERS_DAYS` env var
