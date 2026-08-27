# Order-info table + delivery-dashboard Reference column

**Date:** 2026-08-18
**Branch:** `feat-dashboard-add-reference`
**Status:** Approved design — ready for implementation plan

## Goal

Show the **reference genome** (`Ref_ver`, e.g. `hg38`) as a **Reference** column on the
delivery dashboard (`plugins/order_delivery_dashboard_plugin.py`).

The value is not reachable today, so the bulk of this work is a new ingestion path. Rather than
add a single column, we ingest the **entire `OrderInfo.txt`** into a dedicated table so the data
is available for the dashboard now and for any future consumer.

## Background / constraints (verified)

- The dashboard renders purely from Postgres `order_level_deliverables_info` (`prod_db_conn`).
- That table has **no** reference-genome column, and the R2GO order API that fills it does not
  provide one. Verified live against `getAnalysisListDetails`, `getSampleDetails`, and the nested
  `libInfo` for orders `AN00000005` / `AN00000003`: the only species-ish field is `smplSpeNm`
  (`"Homo sapiens(human)"`), which is **not** the assembly (`hg38`). So the "read straight from the
  API" option is impossible.
- `Ref_ver` lives only in the per-order **`OrderInfo.txt`** on the HPC at
  `{project_deliverable_root}/{order_id}/OrderInfo.txt` (default
  `/data/shared/Analysis/Project`), reachable via **`ssh_remote_server`** (`/shared`). It is
  currently only rsynced to customers — never parsed.
- `OrderInfo.txt` is tab-delimited, **one row per sample**, with a 21-column header:
  `SampleID, Project, Institute, Customer, Librarytype, Description, Platform, Species,
  SampleType, ApplicationType, RunningType, RunScale, Count, GasketID, Ref_ver, SSBaitDesignID,
  Contract, Library Kit, Library Protocol, Service Group, pl Id`.
  `Project` equals the order id.
- Repo fixture for tests: `resources/AN00000005/OrderInfo.txt` (all rows `Ref_ver = hg38`).

## Design

Mirror the established `sample_sheet_sync.py` + `sync_sample_sheet_for_delivery` pattern:
pure-Python module → dedicated table → SSH-fetch task wired into the hourly scheduler.

### 1. New module `plugins/order_info_sync.py`

Pure Python (stdlib + psycopg2 only, no Airflow imports), same shape as `sample_sheet_sync.py`.

Exports:

- `ORDER_INFO_TABLE = "order_info"`
- `ORDER_INFO_DDL` — `CREATE TABLE IF NOT EXISTS` (see schema below)
- `ORDER_INFO_HEADER` — the 21 canonical header names, in file order
- `ORDER_INFO_COLUMNS` — list of `(header_name, db_column, max_len)` tuples driving parse + insert
- `FILE_DELIMITER = "<<<FILE>>>"` (reuse the sample-sheet convention)
- `parse_order_info(text) -> list[dict]` — parse a single OrderInfo.txt body:
  - Split into lines; the first non-empty line is the header. Map header names → db columns via
    `ORDER_INFO_COLUMNS` (match is **by header name**, so column reordering or an extra/missing
    trailing column does not corrupt the mapping; unknown headers are ignored, missing headers
    yield `None`/`""`).
  - Each subsequent non-empty row → a dict keyed by db column; skip fully-blank rows and any
    row equal to the header.
  - Missing `Ref_ver` column ⇒ `ref_ver` absent/`""` (no crash).
- `build_order_info_script(project_root, order_ids) -> str` — bash that, for each order id,
  emits the `<<<FILE>>>` delimiter, the remote path, then `cat`s
  `{project_root}/{order_id}/OrderInfo.txt` **only if the file exists** (missing files are
  skipped silently, matching how a not-yet-generated order behaves). Single-quote-escaped like
  `build_sync_script`.
- `sync_order_info(ssh_hook, pg_hook, project_root, script_timeout, force_refresh=False) -> dict`:
  1. Ensure the table (`cur.execute(ORDER_INFO_DDL)`).
  2. Determine target order ids: `SELECT order_id FROM order_level_deliverables_info`, minus
     (unless `force_refresh`) those already present in `order_info` (`SELECT DISTINCT project
     FROM order_info`). **New-orders-only** by default — bounded SSH cost, since OrderInfo.txt is
     static per order.
  3. If no targets → return `{"parsed": 0, "inserted": 0, "orders": 0}` (skip SSH entirely).
  4. Build + run the script over SSH (`exec_command("bash -s")`, same as `sync_sample_sheets`);
     raise on non-zero exit.
  5. Parse blocks (delimiter → path → body). For each block, derive `order_id` from the path
     (`.../{order_id}/OrderInfo.txt`), `parse_order_info(body)`, and build rows with
     `unique_key = f"{project}::{sample_id}"`, `source_file = remote path`.
  6. **Per-order replace**: for each successfully-parsed order id, `DELETE FROM order_info WHERE
     project = %s`, then insert its fresh rows (`ON CONFLICT (unique_key) DO UPDATE`). This keeps
     each order internally consistent without touching other orders' rows. Commit once.
  7. Return counts.

### 2. New table `order_info`

One row per sample. All 21 OrderInfo.txt columns, snake-cased, plus metadata:

```
CREATE TABLE IF NOT EXISTS "order_info" (
    unique_key         VARCHAR(512) NOT NULL PRIMARY KEY,   -- "{project}::{sample_id}"
    sample_id          VARCHAR(255),      -- SampleID
    project            VARCHAR(255),      -- Project (== order_id)
    institute          VARCHAR(512),      -- Institute
    customer           VARCHAR(512),      -- Customer
    library_type       VARCHAR(128),      -- Librarytype
    description        VARCHAR(512),      -- Description
    platform           VARCHAR(128),      -- Platform
    species            VARCHAR(255),      -- Species
    sample_type        VARCHAR(128),      -- SampleType
    application_type   VARCHAR(255),      -- ApplicationType
    running_type       VARCHAR(128),      -- RunningType
    run_scale          VARCHAR(255),      -- RunScale
    sample_count       VARCHAR(64),       -- Count (kept as text; source is "1.000")
    gasket_id          VARCHAR(128),      -- GasketID
    ref_ver            VARCHAR(128),      -- Ref_ver  <-- the reference genome
    ss_bait_design_id  VARCHAR(255),      -- SSBaitDesignID
    contract           VARCHAR(128),      -- Contract
    library_kit        VARCHAR(512),      -- Library Kit
    library_protocol   VARCHAR(512),      -- Library Protocol
    service_group      VARCHAR(128),      -- Service Group
    pl_id              VARCHAR(255),      -- pl Id
    source_file        VARCHAR(1024),
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT now()
)
```

Index on `project` for the dashboard subquery: `CREATE INDEX IF NOT EXISTS ... ON order_info (project)`.

New table only → no migration of an existing table is required; `CREATE TABLE IF NOT EXISTS`
in the task is sufficient (same as `sample_sheet_for_delivery`).

### 3. Scheduler wiring (`dags/order_info_scheduler_dag.py`)

- New callable `sync_order_info_for_delivery(**context)` — resolves the SSH hook + PG hook +
  `project_deliverable_root` and calls `sync_order_info(...)`. (Adds a `def` in `dags/` →
  invoke the **`dag-plugin-sync`** skill before writing it.)
- Config helpers (env-driven, `get_config_optional`):
  - `_get_project_deliverable_root()` → `deliverables.project_deliverable_root`, default
    `/data/shared/Analysis/Project` (same value `ftp_delivery._get_project_root()` uses).
  - `_get_order_info_conn_id()` → `order_info.conn_id`, default `ssh_remote_server`.
  - `_get_order_info_force_refresh()` → `order_info.force_refresh` (`"0"`/`"1"`), default off.
- New `PythonOperator` `sync_order_info_for_delivery_task`, `execution_timeout` ~30 min.
- Dependencies: runs after `get_order_details_and_upsert_orders_task` (needs the order ids), in
  parallel with `sync_sample_sheet_for_delivery_task`. It does **not** gate `trigger_delivery`
  (reporting-only; a failure must never block delivery). Wiring:
  `get_order_details_and_upsert_orders_task >> sync_order_info_for_delivery_task` (leaf).
- Add imports from `order_info_sync` to the DAG's import block.

### 4. Dashboard (`plugins/order_delivery_dashboard_plugin.py`)

- Extend the `_query_orders` SELECT with a correlated subquery (alias the base table):
  ```sql
  (SELECT string_agg(DISTINCT oi.ref_ver, ', ' ORDER BY oi.ref_ver)
     FROM order_info oi
    WHERE oi.project = o.order_id AND COALESCE(oi.ref_ver, '') <> '') AS ref_ver
  ```
  Guard with a `to_regclass('order_info') IS NOT NULL` check (or try/except) so the dashboard
  still renders if the table doesn't exist yet on a given stack.
- Add `ref_ver` to the returned per-order dict in `_build_payload`.
- Add a **`Reference`** `<th>` header after **`Analysis Type`**, and the matching `<td>` in the
  `renderRow()` JS (blank when null).

### 5. Tests

- `tests/test_order_info_sync.py` (mirrors `test_fetch_sample_details.py` style, no live SSH):
  - `parse_order_info` on the repo fixture `resources/AN00000005/OrderInfo.txt` →
    every row `ref_ver == "hg38"`, `project == "AN00000005"`, correct sample count, correct
    header→column mapping.
  - `parse_order_info` with a reordered header, a missing `Ref_ver` column, blank rows, and an
    empty body (no crash, `[]`).
  - `build_order_info_script` includes each order id's path and the `<<<FILE>>>` delimiter and is
    single-quote safe.
- Dashboard: assert the payload dict includes a `ref_ver` key (extend existing dashboard test if
  present; otherwise a focused unit test around `_build_payload`).

### 6. Follow-ups (non-code)

- After adding `plugins/order_info_sync.py`, update the plugins graph:
  `graphify plugins/ --update --output graphify-plugins-out/`.
- CI runs against the live dev stack, so the branch must be deployed to `/home/airflow/LIFT_dev`
  and `docker compose up` for `integration:test` to exercise the new task/table.

## Non-goals

- No delete/full-refresh of the whole `order_info` table each run (per-order replace only).
- No change to how OrderInfo.txt is rsynced to customers.
- No backfill of the R2GO API mapping (the reference isn't there).
- No new dashboard filters/sorting on the Reference column beyond display (YAGNI).
