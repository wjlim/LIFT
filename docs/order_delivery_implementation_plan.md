# Order Delivery Triggerer DAG – Implementation Plan

Plan for implementing the placeholder steps in `order_delivery_triggerer_dag.py`, aligned with `to-do_README.md`. Domain types and field names from `**features/schema/**` are used verbatim so they can be reflected in the DAG script using a DDD approach. **Configuration is centralized in `.env**`; timeouts, retention periods, and other tunables must be read from environment variables (no hard-coding in code).

## 1. Domain model reference (`features/schema/`)

---

All variable and type names below must match the schema so the same names can be used in the DAG layer.

### 1.1 DeliverablesInfo (order-level payload)


| Schema / model              | Use in DAG                                                                                     |
| --------------------------- | ---------------------------------------------------------------------------------------------- |
| **DeliverablesInfoPayload** | Root payload; `data: DeliverablesInfoData`.                                                    |
| **DeliverablesInfoData**    | `order_info: OrderInfo`, `sample_info: SampleInfoOrder`.                                       |
| **OrderInfo**               | `processing_type`, `number_of_samples`, `deliverables: Deliverables                            |
| **Deliverables**            | `type` (list[str], e.g. bcl, fastq, bam, cram, vcf), `transfer_info: TransferInfo              |
| **TransferInfo**            | `type` (FTP, AWS, Google, Basespace, Globus, HDD), `endpoint`, `username`, `password`, `path`. |
| **ReadLength**              | `paired_end`, `length`.                                                                        |
| **SampleInfoOrder**         | `sample_name`, `smplId`, `sample_status` (lists).                                              |


Validation: `**validate_deliverables_info(data) -> DeliverablesInfoPayload`** (from `features.schema`).

### 1.2 Sample update / deliverables status (per-sample status)


| Schema / model          | Use in DAG                                                                                     |
| ----------------------- | ---------------------------------------------------------------------------------------------- |
| **DeliverablesStatus**  | `type`, `status`, `path`, `size`, `number_of_files`, `created_at`, `updated_at`, `deleted_at`. |
| **SampleUpdatePayload** | `data: SampleUpdateData                                                                        |


Use **DeliverablesStatus**-shaped structures for: source file list after `check_deliverables` (path, size, number_of_files) and for verify (source vs destination).

---

## 2. Current state summary


| Item                                 | Status      | Notes                                                                                                                                 |
| ------------------------------------ | ----------- | ------------------------------------------------------------------------------------------------------------------------------------- |
| check_deliverables                   | Placeholder | Runs `test -d`; on failure logs only.                                                                                                 |
| BCL + SAV report when BCL in deliverables | Planned  | When deliverables include BCL: merge SAV read/lane tables (lane-filtered); symlink BCL + sav-summary under deliverables dir; sav_summary_path in XCom (§3.1.2). |
| validate_sqs_and_deliverables        | Implemented | After check_deliverables; SQS vs file size (compression 1/4), tolerance; XCom + gchat_webhook row; see §3.2.1.                        |
| deliverables_ready_sensor            | Placeholder | Always returns True; runs after validate_sqs_and_deliverables.                                                                        |
| resolve_delivery_method              | Implemented | Reads lib_resl_rsn_nm; branches to ftp/gcp/aws/globus. `Cloud` raises `AirflowSkipException` (no delivery action; all downstream skipped). |
| branch_transfer_method               | Implemented | BranchPythonOperator; runs after deliverables_ready_sensor, resolve_delivery_method, get_worksheet_data; picks single delivery branch. |
| AWS / Google / Globus / FTP delivery | FTP: **Implemented**; AWS / Google / Globus: Placeholder | FTP delivery tested end-to-end with AN00000004 (FLEX order). AWS/Google/Globus remain log-only per branch; only one branch runs per order (by lib_resl_rsn_nm). |
| verify_file_sizes                    | Placeholder | Log + returns `verified: True`                                                                                                        |
| notify_google_chat                   | Implemented | Send final run result (incl. SQS/Deliverables validation) to Google Chat via `gchat_webhook` connection.                              |
| order_info_scheduler                | Implemented | Flow: get_active_orders → get_order_details_and_upsert_orders → sync_sample_sheet_for_delivery → trigger_delivery. Sample-sheet enrichment (smpl_id, lib_id) is done per order in **order_delivery_triggerer** (get_worksheet_data). |
| order_delivery_triggerer assets     | Removed     | Asset/AssetAlias logic removed due to Airflow 3.1.7 bug (unhashable AssetAlias). No assets emitted.                                     |


---

## 3. Implementation plan

**Triggerer DAG flow (order_delivery_triggerer_dag)** — current implementation:

1. **prepare** → **resolve_fastq_paths**
2. In parallel: **check_deliverables** (→ validate_sqs_and_deliverables → deliverables_ready_sensor), **resolve_delivery_method**, **get_worksheet_data**
3. **branch_transfer_method** (when all three above complete) → single delivery task (aws | gcp | globus | ftp) → **verify_file_sizes** → **notify_google_chat**

**Scheduler DAG flow (order_info_scheduler_dag)**:

1. **get_active_orders** → **get_order_details_and_upsert_orders** → **sync_sample_sheet_for_delivery** → **trigger_delivery**. Sample-sheet enrichment (smpl_id, lib_id via getWorksheetData) is performed per order in **order_delivery_triggerer_dag** (get_worksheet_data task).

**`active_orders.parsing_status` lifecycle**:

| Status | Meaning | Next action |
|--------|---------|-------------|
| `new` | Just inserted (never processed) | Processed on next scheduler run |
| `pending` | Currently being processed by `get_order_details_and_upsert_orders` | Awaiting completion |
| `parsed` | API fetched but `libCnt != cancelCnt + yieldPassCnt` (experiment not done) | Re-fetched on next scheduler run until condition met |
| `prepared` | `libCnt == cancelCnt + yieldPassCnt` (experiment done); upserted into `order_level_deliverables_info` and delivery triggered | Terminal state; not retried |

`get_active_orders` returns orders with `parsing_status IN ('new', 'parsed')`. Orders in `'parsed'` state are retried each scheduler run with a fresh API call until the experiment-done condition (`libCnt == cancelCnt + yieldPassCnt`) is met, at which point they transition to `'prepared'`.

---

### 3.FLEX FLEX Delivery Pipeline (Priority 0 — Highest)

**Status**: End-to-end tested with order AN00000004. Raw data handling redesigned (2026-04-01) — lane files are now cat-merged directly to FTP destination by `sample_id`, eliminating the intermediate FINAL_merge step on the source server.

**Goal**: Deliver FASTQ files via FTP for FLEX orders (`ord_grde_nm == 'FLEX'`). Uses confirm.txt QC results to select PASS lanes, merges by `sample_id`, and writes directly to the FTP server.

---

#### 3.FLEX.1 Scheduler: FLEX order detection (`order_info_scheduler_dag.py`)

- Same approach and same DB as the existing scheduler.
- **Cron**: every 5 min.
- **Filter**: Only activates when `ord_grde_nm == 'FLEX'`.
- When `ord_grde_nm == 'FLEX'`, the triggerer auto-sets `deliverables = ["fastq"]` and `delivery_method = ftp`.

#### 3.FLEX.2 Triggerer: FLEX order handling (`order_delivery_triggerer_dag.py`)

- Operates in the same manner as the existing triggerer.
- **Fixed values**: `deliverables = ["fastq"]`, `delivery_method = ftp`.
- When `ord_grde_nm == 'FLEX'`, these values are auto-set in `prepare`, proceeding directly to FTP delivery.

#### 3.FLEX.3 Raw data handling: confirm.txt → sample_id-grouped cat-merge to FTP

**validate_sqs_and_deliverables** (after check_deliverables):

1. **SQS check** (non-blocking): Compare predicted vs actual fastq size using `.sqs` files. Logs a warning on failure but does not halt the pipeline.
2. **confirm.txt parsing**: `parse_confirm_lanes()` (`plugins/sqs_file_validation.py`) finds all `confirm.txt` files under `{project_root}/{order_id}`, parses PASS/FAIL per region (lane) per sample_id, and returns lane info without performing any file operations.
3. **Update DB**: Write `confirm_status` (PASS / FAIL / PARTIAL) per sample_id to `sample_sheet_for_delivery.confirm_status`.
4. **XCom push**: Push `confirm_lane_info` dict (`{sample_id: {confirm_status, pass_lanes, fail_lanes, demulti_paths}}`) for `deliver_ftp`.

**deliver_ftp** (after branch_transfer_method, get_worksheet_data complete):

1. Pull `confirm_lane_info` from `validate_sqs_and_deliverables` XCom.
2. For each sample_id with PASS (or PARTIAL) lanes:
   - Build LaneFastq source paths:
     ```
     {project_root}/{order_id}/{demulti_path}/{sample_id}/LaneFastq/
         {demulti_prefix}_{sample_id}_{lane_str}_{read}.fastq.gz
     ```
     where `demulti_prefix = "_".join(demulti_path.rsplit("_", 1)[:-1])` (strips trailing `_N` dir_num),
     and `lane_str = f"L{int(lane):03d}"`.
3. SSH to `datatransfer_conn` and cat-merge all PASS lane files per sample_id and read direction:
   ```
   cat lane1_1.gz lane2_1.gz ... > /local/customer/Files/{email}/{order_id}/{sample_id}_1.fastq.gz
   ```
4. Generate MD5 file alongside each merged output.
5. Setup FTP user dir (`{ftp_base}/{email}/`) and update global password file (`{ftp_base}/password`).

**Key functions** (`plugins/ftp_delivery.py`):
- `deliver_ftp_fast_lanes()` — main orchestrator for the new lane-merge flow.
- `cat_lanes_to_ftp()` — SSH `cat` lane files to FTP dest + generate MD5.
- `setup_ftp_user()` — creates user dir, per-user password file, and appends to `{ftp_base}/password`.

**Destination layout**:
```
/local/customer/Files/
├── password                    ← global FTP password file (email:salt:hash per line)
└── {email}/
    └── {order_id}/
        ├── {sample_id}_1.fastq.gz
        ├── {sample_id}_1.fastq.gz.md5
        ├── {sample_id}_2.fastq.gz
        └── {sample_id}_2.fastq.gz.md5
```

#### 3.FLEX.4 MD5 checksum requirement

All deliverables must always include an MD5 file. `cat_lanes_to_ftp()` generates `{merged_file}.md5` immediately after each merge.

---

### 3.0 Load sample_sheet by order_id

**Goal**: For each order (order_id), load from **sample_sheet** the rows at **uniqLibNo** granularity (uniqLibNo, smplId, run_dir, project, and other CSV columns). These are the finest-grained units; they may later be merged at library_id, smplId, or order_id level. **fq1**, **fq2**, and **libLayout** are **not** resolved in this step — they are resolved in **order_delivery_triggerer** when it runs per order (see §3.0.0).

**Reference**: `dags/sample_sheet_sync_dag.py` — defines the **single** `sample_sheet` table (columns include `uniqLibNo` PK, `project` = order_id, `smplId`, `run_dir`, and optionally `fq1`, `fq2`, `libLayout` once resolved). Path resolution for fq1/fq2 is performed in the triggerer (§3.0.0). Query `sample_sheet WHERE project = order_id` (or by run_dir/dir_num) when order numbers or sample list are needed. See **§8 Sample sheet tables** below.

**Instructions**:

1. **Order-level scope**: To load sample_sheet **by order**, query the central **sample_sheet** table using a retention window of **LIFT_SAMPLE_SHEET_RETENTION_DAYS** days (90 in `.env`), e.g. `WHERE created_at >= now() - interval '1 day' * <retention_days>` with `retention_days` from **LIFT_SAMPLE_SHEET_RETENTION_DAYS**. Filter by **project** column (project = order number).
2. **By order_id**, select rows for the current order: `WHERE project = %(order_id)s` (and within the **LIFT_SAMPLE_SHEET_RETENTION_DAYS** window). Use the same DB and connection as in `sample_sheet_sync_dag` (e.g. `database.connection_id`).
3. **Load and store** for each row (one per **uniqLibNo**): **uniqLibNo**, **smplId**, **run_dir**, **project**, and other schema columns from the sample sheet. Do **not** resolve fq1/fq2/libLayout here.
4. **Granularity**: Data is at **uniqLibNo** level — the most granular unit (one row per uniqLibNo). Do not aggregate at this step.
5. **Later merge**: Downstream steps may **merge** these file lists at coarser granularity (library_id, smplId, order_id). Design the stored structure so that merge at library_id, smplId, or order_id can be applied without re-reading sample_sheet. After the triggerer resolves fq1/fq2/libLayout (§3.0.0), the payload can include `{uniqLibNo, fq1, fq2, libLayout, smplId?, ...}`.

**Config**: Use `database.connection_id` (same as production_db). Use **LIFT_SAMPLE_SHEET_RETENTION_DAYS** (90 in `.env`) for the sample_sheet query window; align with the same env in `sample_sheet_sync_dag`. Column names align with `sample_sheet_sync_dag`: `SAMPLE_SHEET_COLUMN_NAMES` / `sample_sheet` DDL there.

---

### 3.0.0 Resolve fq1, fq2, libLayout in order_delivery_triggerer

**Goal**: When **order_delivery_triggerer** runs for an order (with `conf.order_id`), resolve **fq1** (fastq R1 path), **fq2** (fastq R2 path, nullable for single-end), and **libLayout** (e.g. `paired-end` | `single-end`) for each **uniqLibNo** belonging to that order, and make that data available to downstream tasks (e.g. via XCom or by updating **sample_sheet_for_delivery**).

**Reference**: `dags/sample_sheet_sync_dag.py` — path resolution logic for fq1/fq2 from run_dir, dir_num, fastq_base, and libLayout from sample sheet or convention.

**Approach**:

1. **Where it runs**: In **order_delivery_triggerer_dag**, in an early task (e.g. after **prepare** or in a dedicated task). The task receives **order_id** from conf and has access to the same DB as `sample_sheet_sync_dag`.
2. **Input**: Query **sample_sheet** or **sample_sheet_for_delivery** for the current order: `WHERE project = %(order_id)s` (and optionally within the retention window from **LIFT_SAMPLE_SHEET_RETENTION_DAYS**). Each row has at least **unique_key**, **run_dir**, **dir_num**, **sample_id**, **lane**, **project**.
3. **Resolution**: For each row, resolve **fq1**, **fq2**, **libLayout** using the same rules as `sample_sheet_sync_dag` (path patterns under `sample_sheet.fastq_base` / `sample_sheet.sample_sheet_base`, run_dir, dir_num; libLayout from CSV or inferred). Reuse or call the same path-resolution logic (e.g. from a shared module or the sync DAG’s helpers) so behavior is consistent.
4. **Output**: Push to XCom a structure keyed by order_id with a list of `{uniqLibNo, fq1, fq2, libLayout, smplId?, run_dir?, ...}` for downstream merge and delivery steps. Optionally update **sample_sheet_for_delivery** with fq1, fq2, libLayout for those uniqLibNos if the table is used as the source of file paths for this order.
5. **Config**: Use `database.connection_id`, and optionally `sample_sheet.sample_sheet_base`, `sample_sheet.fastq_base` (or equivalent) for path resolution, same as in `sample_sheet_sync_dag`.

**DAG script**: Add a task (e.g. `resolve_fastq_paths` or integrate into `prepare`) that runs after the triggerer has order_id, queries the sample sheet table for that order, resolves fq1/fq2/libLayout per uniqLibNo, and pushes the result for use by check_deliverables and later steps.

---

### 3.0.1 Run ID for triggered DAG: order_id_YYYY-MM-DD

**Goal**: Each run of **order_delivery_triggerer** has run_id = **order_id_YYYY-MM-DD** (e.g. `AN00027895_2026-02-23`) with no `scheduled`_/`manual_` prefix. Stored in **order_level_deliverables_info.dag_run_id**.

**Approach**: Use a custom Timetable that overrides `generate_run_id` ([Airflow: Changing generated run_id](https://airflow.apache.org/docs/apache-airflow/stable/howto/timetable.html#changing-generated-run-id)):

- **OrderDeliveryTimetable** (plugin): extends `NullTimetable`; when `conf` contains `order_id`, returns `f"{order_id}_{run_after.format('YYYY-MM-DD')}"`; otherwise falls back to default.
- **order_delivery_triggerer** DAG uses `schedule=OrderDeliveryTimetable()`.
- **Scheduler** (`order_info_scheduler_dag`): when triggering, pass `trigger_run_id = f"{order_id}_{YYYY-MM-DD}"` so the run_id matches the timetable format.

---

### 3.0.2 sample_sheet_for_delivery (delivery orders only)

**Goal**: Populate **sample_sheet_for_delivery** with sample sheet rows whose **project** (order_id) exists in **order_level_deliverables_info**, so downstream delivery steps use only orders that are in the deliverables pipeline (no fq path resolution).

**Approach**:

1. **Where it runs**: In **order_info_scheduler_dag**, after `get_order_details_and_upsert_orders` and before **trigger_delivery**, a task **sync_sample_sheet_for_delivery** runs.
2. **Sync logic (no fq path)**: Same as `sample_sheet_sync_dag`’s remote script: one SSH script that uses `find` + `cat` to list and read sample sheet CSV files under `{base}/*/{file_glob}` (e.g. last N days via `-mtime`). **No fq1/fq2 path resolution** — only CSV fetch and parse.
3. **Filter by order_level_deliverables_info**: Before inserting into any table, query `SELECT order_id FROM order_level_deliverables_info`. Keep only parsed sample sheet rows whose **project** column is in this set of order_ids.
4. **Target table**: Insert only those filtered rows into **sample_sheet_for_delivery**. Table structure matches **sample_sheet** (run_dir, source_file, dir_num, fcid, lane, smplId, project, uniqLibNo, etc.; fq1/fq2 can remain NULL).
5. **Config**: Reuse `sample_sheet.sample_sheet_base`, `sample_sheet.file_glob`, **LIFT_SAMPLE_SHEET_RETENTION_DAYS** (90, see `.env`), `sample_sheet.conn_id` (SSH), `database.connection_id` (DB).

**DAG order (order_info_scheduler_dag)**: `get_active_orders` → `get_order_details_and_upsert_orders` → **sync_sample_sheet_for_delivery** → **trigger_delivery**. (Sample-sheet enrichment with smpl_id/lib_id is done in **order_delivery_triggerer_dag** in **get_worksheet_data**; see §3.0.3.)

---

### 3.0.3 Enrich sample_sheet_for_delivery with smpl_id and libId (getWorksheetData API)

**Goal**: For each row in **sample_sheet_for_delivery** (for the current order), resolve **smpl_id** (sample ID) and **libId** (library ID) using the external API so the table carries the full dependency key at row level. The row key remains **uniqLibNo**.

**Reference**: `bin/getWorksheetData.sh` — calls the getWorksheetData API:

- **Endpoint**: `POST https://api.example.com/api/private/ngsOrd/getWorksheetData`
- **Request body**: `{"uniqLibId": "<uniqLibNo>"}` (one request per uniqLibNo).
- **Headers**: `x-api-key`, `Content-Type: application/json;charset=UTF-8`, `accept: application/json`.
- **Response**: `data.sampleWorksheet[]` contains `smplId`; `data.libWorksheet[]` contains `libId`. Both are keyed by `uniqLibNo` (same as uniqLibNo).

**Approach**:

1. **When to run**: In **order_delivery_triggerer_dag**, in the **get_worksheet_data** task (after **resolve_fastq_paths**; runs in parallel with check_deliverables and resolve_delivery_method). For each **uniqLibNo** in **sample_sheet_for_delivery** for the current order_id (`WHERE project = %(order_id)s`), call the getWorksheetData API with `uniqLibId = uniqLibNo`.
2. **Extraction**: From the response, take `smplId` from `data.sampleWorksheet` (e.g. first matching entry by uniqLibNo) and `libId` from `data.libWorksheet`. Map API names to DB columns: `smpl_id`, `libId`.
3. **Target table**: Add columns **smpl_id** and **libId** to **sample_sheet_for_delivery** (if not already present). Upsert or update rows keyed by **uniqLibNo** with the resolved `smpl_id` and `libId`.
4. **Config**: API base URL and **x-api-key** from config or Airflow connection (e.g. a dedicated connection for the Acme API). Reuse the same HTTP call pattern as in `getWorksheetData.sh` (including `-k` / TLS behavior if required in the environment).

**DDL**: Extend **sample_sheet_for_delivery** with `smpl_id VARCHAR(255)`, `lib_id VARCHAR(255)` (nullable until backfilled; column name `lib_id` used in DDL for PostgreSQL snake_case convention; maps to domain **libId**).

---

### 3.0.4 ~~Airflow 3 assets~~ (Removed)

> **Removed**: Asset/AssetAlias logic was removed due to `TypeError: unhashable type: ‘AssetAlias’` bug in Airflow 3.1.7. No assets are emitted by either DAG. The dependency chain (order → sample → lib → uniqLibNo) is tracked via the production DB tables (`order_level_deliverables_info`, `sample_sheet_for_delivery`, `active_orders`) and XCom instead.

---

### 3.0.5 File merge, validation, and export by dependency level

**Goal**: At the end of the pipeline, files are merged at **libId** level, validated with simple checks, and then exported. The type of file a customer requests can depend on different levels of the chain (order / sample / lib / uniqLibNo).

**Context** (see **§3.0**, **§3.0.2**, **§3.0.3**, **§3.0.4**): Data is stored at **uniqLibNo** granularity and can be merged at **library_id**, **smplId**, or **order_id**. The dependency chain is **order_id** → **smplId** → **libId** → **uniqLibNo** (one-to-many at each step).

**Approach**:

1. **Merge at libId**: Final merge is done at **libId** (e.g. group by library). After merge, run a small set of validations (e.g. checksums, row counts, file presence) before marking deliverables ready for export.
2. **Export by dependency level**: Customer-requested deliverables can be scoped to different levels of the dependency chain:
  - **Order-level**: e.g. **undetermined** or other run-level files that are tied to the whole order (**order_id**).
  - **Lib-level**: e.g. **raw FASTQ** files that are tied to each library (**libId**); one set per lib.
  - **Sample-level**: e.g. **analysis outputs** (reports, VCF, etc.) that are tied to each **smplId**; one set per sample.
  - **UniqueKey-level**: Per-run or per–flow-cell information that matches a single **uniqLibNo** (e.g. one flow cell or one lane).

Design the export step (and any file-listing or manifest generation) so that it can filter or group by **order_id**, **smplId**, **libId**, or **uniqLibNo** according to the requested deliverable type. The **sample_sheet_for_delivery** table (with **uniqLibNo**, **smpl_id**, **libId**, **project**) is the reference for resolving these levels.

---

### 3.0.6 Deliverables discovery and confirm.txt (QC)

**Goal**: Using **sample_sheet_for_delivery**, locate deliverables for each order, then read **confirm.txt** to verify QC has passed before delivery.

**Approach**:

1. **Input**: **sample_sheet_for_delivery** (project = order_id, run_dir, smplId, uniqLibNo, etc.). Use this table to know which orders and samples are in scope for delivery.
2. **Deliverables discovery**: For each order_id (or each run_dir/order_id) in sample_sheet_for_delivery, find the actual deliverable files (e.g. under `project_deliverable_root/{order_id}` or paths derived from run_dir/smplId). Build a **DeliverablesStatus**-style list (path, size, number_of_files) per order.
3. **confirm.txt**: Read **confirm.txt** (location TBD: e.g. under the same deliverable directory or a known QC output path) and interpret its contents to determine whether QC has passed for that order/run. If confirm.txt is missing or indicates failure, the pipeline should not proceed to delivery (or should mark the run accordingly).
4. **Downstream**: Only orders that (a) are in sample_sheet_for_delivery, (b) have deliverables found, and (c) have confirm.txt indicating QC pass should proceed to the delivery branches (FTP/AWS/Google/Globus) and verify_file_sizes.

**DAG script (DDD)**: A task (e.g. in **order_delivery_triggerer**) can query sample_sheet_for_delivery by order_id (from conf), then call deliverables discovery and confirm.txt read; push results to XCom for check_deliverables / deliverables_ready_sensor and later steps. Deliverables types are parsed from conf (e.g. `conf.deliverables = ["bcl", "fastq", "undetermined"]`) and each type dispatches to its corresponding plugin.

---

### 3.1 check_deliverables (real SSH checks)

**Goal**: Ensure the order’s deliverable directory exists and expected files are present; expose a **DeliverablesStatus**-compatible source list for downstream (e.g. `verify_file_sizes`).

**Approach**:

1. **Reuse existing logic**
  Use `get_deliverable_file_list(ssh_conn_id, project_root, order_id)` from `plugins/order_delivery_llm_agent` to get files under `project_deliverable_root/{order_id}` (each item: name, size, path).
2. **Map to domain model**
  Build a structure compatible with **DeliverablesStatus** for the **order** (aggregate):
  - `path`: directory path (e.g. `project_deliverable_root/{order_id}`).
  - `size`: total size in bytes (sum of file sizes) or max file size per schema semantics.
  - `number_of_files`: len(file_list).
  - Optionally `type` (from **OrderInfo.deliverables.type** if available from DB/conf).
  - Push this plus the per-file list (path, size) so **verify_file_sizes** can use the same names.
3. **Validation rules**
  - Directory missing or exception from `get_deliverable_file_list` → raise `ValueError` or `RuntimeError` (task fails).  
  - Phase 1: Directory exists and at least one file → success.  
  - Phase 2 (optional): If conf provides expected **Deliverables.type** / file set, compare against actual list and fail on mismatch.
4. **XCom (DDD)**
  - Push:
    - `order_id` (already from prepare).
    - `deliverable_files`: list of `{"path", "size", "name"}` (or a Pydantic/dataclass that matches **DeliverablesStatus**-style fields where applicable).
    - Optionally a single aggregate: `path`, `size`, `number_of_files` for the order directory (DeliverablesStatus-shaped).
5. **Config**
  Use existing: `datatransfer.connection_id`, `ftp_upload.project_deliverable_root`.

**DAG script (DDD)**: In the DAG, use the same names as in the schema—e.g. variables `deliverable_files`, `path`, `size`, `number_of_files`—and, if you load order info from DB/API, use **OrderInfo** / **Deliverables** / **TransferInfo** (from `features.schema.models`) so the pipeline speaks the same domain language.

---

#### 3.1.2 BCL and SAV report handling when BCL is in deliverables

**Goal**: When **bcl** is included in the order’s conf deliverables list (e.g. `conf.deliverables = ["bcl", ...]`), prepare BCL data and a merged SAV (BCL) report for delivery. Place them under a deliverables directory for the order and expose the SAV summary path via XCom for final deliverables processing.

**Path references**:

- **BCL source**: `bcl_files = /lustre1/NovaseqX0?/${run_dir_name}` (e.g. NovaseqX01, NovaseqX02; resolve instrument from novaseq_run_dir table in the production_db ).
- **SAV report inputs** (MultiQC outputs per run):
  - Read summary: `/shared/Pipeline/Multiqc_for_runs/${run_dir_name}/${run_dir_name}.sav_report.multiqc_data/sav-read-metrics-summary-table.txt`
  - Lane summary: `/shared/Pipeline/Multiqc_for_runs/${run_dir_name}/${run_dir_name}.sav_report.multiqc_data/sav-lane-metrics-summary-table.txt`

**Work instructions**:

1. **When to run**: Add a module (or task) that runs when the order’s conf deliverables list includes “bcl” (e.g. after **check_deliverables** or as part of a dedicated “prepare BCL deliverables” step). Use **order_id** and **sample_sheet_for_delivery** (filtered by `project = order_id`) to get **run_dir** and **lane** for the order.
2. **Merged SAV report**:
   - **Inputs**: The two files above (read summary and lane summary). Note: the two files have **different column counts**; do not assume identical schema.
   - **Output format**: One combined report with (1) **read summary** content first, then (2) **one blank line**, then (3) **lane summary** content.
   - **Lane filtering**: The lane summary section must contain **only lanes the customer ordered**. Obtain the set of (run_dir, lane) from **sample_sheet_for_delivery** for the current **order_id**; filter the lane summary table so that only rows for those lanes are included. (Customers often order a subset of lanes; do not deliver metrics for other lanes.)
3. **Deliverables directory**: Under **project_dir** (e.g. `project_deliverable_root/{order_id}` or the order’s designated deliverables path), create a **deliverables** directory (or use the existing order deliverable root). Copy or **symlink** into it:
   - The BCL data (from `bcl_files` for the run_dir(s) that belong to this order).
   - The merged SAV summary file (e.g. a single file such as `sav-summary.txt` or `{run_dir_name}.sav_summary.txt`).
4. **XCom registration**: Push BCL directory paths and merged SAV summary file path to XCom so downstream tasks include them in the deliverable set.
5. **XCom**: Push the **path to the merged SAV summary file** (under the deliverables directory) to XCom (e.g. key `sav_summary_path` or `bcl_sav_summary_path`). Downstream tasks that assemble the final deliverables list or perform transfer/verify will read this path from XCom and include the file in the delivered set.

**Data source for lanes**: **sample_sheet_for_delivery** with `project = order_id`; use columns **run_dir** and **lane** to derive the set of (run_dir, lane) for the order. Use this set to filter the lane summary table before appending it to the merged report.

**Config**: Reuse `datatransfer.connection_id` , `ftp_upload.project_deliverable_root` (or equivalent) for the deliverables directory. Path templates for BCL and MultiQC SAV report paths are kept in config/env.

---

### 3.2 deliverables_ready_sensor

**Goal**: Treat “deliverables ready” as “check_deliverables has succeeded” (and optionally that XCom contains the expected keys).

**Approach**:  
Keep current flow (run after `check_deliverables`). Optionally change to a sensor that pokes for presence of XCom keys set by `check_deliverables` (e.g. `deliverable_files`, or the DeliverablesStatus-shaped aggregate). Use the same key names as in the plan above so the DAG stays aligned with the schema.

---

### 3.2.1 validate_sqs_and_deliverables (SQS vs file size, deliverables check)

**Goal**: After **check_deliverables**, compare SQS-derived predicted fastq size with actual file sizes and verify deliverables exist; store result in XCom and include in the final gchat_webhook notification.

**SQS format**: Tab-delimited fastq quality stats (nucleotide/read counts). First data line per block: `Name TotalBases ReadCount ...`. SQS files can exist at sample, lib, or uniqueLibNo level (path under `project_deliverable_root/{order_id}`).

**Approach**:

1. **Prediction**: From each `.sqs` file, parse total bases; predicted compressed fastq size = (total_bases × 4) / compression_ratio (default ratio 4 → predicted = total_bases bytes).
2. **Comparison**: Sum actual `.fastq.gz`/`.fq.gz` sizes in the same directory as the `.sqs`; pass if actual is within `[predicted × tolerance_low, predicted × tolerance_high]` (default 0.5–2.0).
3. **Deliverables**: Ensure at least one file exists under the order directory (deliverables_ok).
4. **Result**: Push to XCom `passed`, `sqs_checks`, `deliverables_ok`, `deliverable_files_count`, `message`; **notify_google_chat** reads this and adds an "SQS/Deliverables" row to the Google Chat card. On validation failure the task raises so the run fails.

**Config** (`.env`): **LIFT_SQS_FASTQ_COMPRESSION_RATIO** (default 4), **LIFT_SQS_SIZE_TOLERANCE_LOW** (0.5), **LIFT_SQS_SIZE_TOLERANCE_HIGH** (2.0), **LIFT_SQS_SSH_TIMEOUT** (120). Section key in code: `sqs` (e.g. `get_config_optional("sqs", "fastq_compression_ratio", "4")`).

**Module**: `plugins/sqs_file_validation.py` — `parse_sqs_total_bases`, `predict_compressed_size_from_sqs`, `validate_sqs_vs_file_size`, `validate_order_sqs_and_deliverables`.

---

### 3.3 automatic delivery by **lib_resl_rsn_nm** and Google Workspace notification

**Goal**: No human approval step. Delivery **method** is chosen automatically from **order_level_deliverables_info.lib_resl_rsn_nm**; only **one** delivery branch runs per order. After delivery and verification, send a summarized result to Google Workspace.

**Delivery method mapping** (column **lib_resl_rsn_nm** → branch):

| lib_resl_rsn_nm (DB value) | delivery_method | Branch run |
| -------------------------- | --------------- | ---------- |
| sFTP                       | ftp             | FTP method |
| Google                     | gcp             | GCP method |
| AWS                        | aws             | AWS method |
| Globus                     | globus          | Globus method |
| Cloud                      | *(skip)*        | No delivery; `resolve_delivery_method` raises `AirflowSkipException`, cascading skip to `branch_transfer_method` → all delivery branches → `verify_file_sizes` → `notify_google_chat`. |

**Approach**:

- **Flow**: After **prepare**, **resolve_fastq_paths** runs (emits order/sample/uniqLibNo assets). Then the three tasks **check_deliverables**, **resolve_delivery_method**, and **get_worksheet_data** run **in parallel** (each emits assets for its step). Then **check_deliverables** → **validate_sqs_and_deliverables** → **deliverables_ready_sensor**. When **deliverables_ready_sensor**, **resolve_delivery_method**, and **get_worksheet_data** are all complete, **branch_transfer_method** runs and branches to the single delivery task (aws / gcp / globus / ftp) → `verify_file_sizes` → `notify_google_chat`.
- **Google Chat (notification only)**: Use Airflow connection **gchat_webhook** (HTTP) to send the final run result: order_id, **delivery_method**, run_id, DAG state, verified status.

**DAG script (DDD)**: The `notify_google_chat` task runs after `verify_file_sizes` (trigger_rule=none_failed_min_one_success). It consumes XCom from `prepare`, **validate_sqs_and_deliverables** (SQS/Deliverables row), `resolve_delivery_method` (key `delivery_method`), and `verify_file_sizes`, and POSTs a short summary to the Google Chat space.

**Parallel group and branch**: **check_deliverables**, **resolve_delivery_method**, and **get_worksheet_data** are scheduled to run in parallel (all downstream of **resolve_fastq_paths**). **validate_sqs_and_deliverables** and **deliverables_ready_sensor** run only after **check_deliverables**. **branch_transfer_method** runs when **deliverables_ready_sensor**, **resolve_delivery_method**, and **get_worksheet_data** have all completed (so delivery method and worksheet data are ready before branching).

---

### 3.4 Delivery branches (AWS / Google / Globus / FTP) and verify_file_sizes

**Single branch per order**: Exactly one of the four delivery branches runs per run, chosen by **resolve_delivery_method** from **order_level_deliverables_info.lib_resl_rsn_nm** (see §3.3).

**Domain alignment**:  

- **TransferInfo** in the schema has `type` with values: FTP, AWS, Google, Basespace, Globus, HDD.  
- In the DAG, treat each delivery task as implementing one **TransferInfo.type** (FTP, AWS, Google, Globus). Use the same enum/string values in config and XCom so the DAG and schema stay in sync.

---

#### 3.4.1 FTP

**Goal**: Reuse the same “copy from project dir to FTP mount” flow as `order_transfer_dag`, and expose result in **TransferInfo**-like form (e.g. `path`, `endpoint`).

**Approach**:

- Extract shared logic from `order_transfer_dag` (e.g. `_copy_to_tmp`, `_copy_to_ftp`, `_run_ssh`) into a common module (e.g. `plugins/utils/order_delivery_ftp.py`).  
- `deliver_ftp` in the triggerer DAG calls that function and pushes:
  - **TransferInfo**-shaped result: e.g. `type="FTP"`, `endpoint` (or path), `path` = `ftp_dest_path`.
- Use config: `ftp_upload.customer_ftp_base_path`, `ftp_upload.customer_ftp_test_path`, `ftp_upload.project_deliverable_root`.

**DAG script (DDD)**: Variable names and returned dict keys should match **TransferInfo**: `type`, `endpoint`, `path` (and `username`/`password` only if stored in XCom by policy). Optionally store in **orders_r2go** a column aligned with **TransferInfo.path** (e.g. `delivery_ftp_path`).

---

#### 3.4.2 AWS / Google / Globus

**Goal**: Upload files to the respective service and push a result that can be used for **verify_file_sizes** and that aligns with **TransferInfo** (e.g. type, endpoint/path).

**Design**:

- Source path: `project_deliverable_root/{order_id}` on the datatransfer server. Use SSH to run CLI/SDK on that host (e.g. `aws s3 sync`, `gsutil`, Globus transfer), or run a script that returns destination URIs/sizes.
- Each delivery task pushes a structure that includes:
  - **TransferInfo.type**: `"AWS"`, `"Google"`, or `"Globus"`.
  - **TransferInfo.endpoint** (or equivalent): e.g. s3://bucket/prefix, gs://bucket/prefix, Globus endpoint.
  - **TransferInfo.path**: destination path/prefix for the order.
  - Per-file or aggregate **DeliverablesStatus**-like data (path, size, number_of_files) for the destination, if available, for verify.

**DAG script (DDD)**: Use **TransferInfo** field names in XCom and in any DB or config: `type`, `endpoint`, `path`, and optionally `username`/`password` (or reference to connection only). Use **DeliverablesStatus**-shaped structures for “destination file list” in verify.

---

#### 3.4.3 verify_file_sizes (real implementation)

**Goal**: Compare source (datatransfer server) and destination (per channel) using **DeliverablesStatus**-like fields (`path`, `size`, `number_of_files`) so the DAG stays consistent with the schema.

**Approach**:

1. **Source**: Use the list and aggregate pushed by `check_deliverables` (same names: `path`, `size`, `number_of_files`). If missing, call `get_deliverable_file_list` again and build the same structure.
2. **Destination**: Per channel (FTP, AWS, Google, Globus), retrieve a list of files with size (e.g. SSH `find` for FTP, S3/GCS/Globus API for cloud). Map each to a **DeliverablesStatus**-like record: `path` (or key/URI), `size`, and optionally `number_of_files` for the prefix.
3. **Comparison**: Match by relative path or filename; compare `size`. On any mismatch or missing file, set `verified: False` and fail the task (or log and then fail).
4. **Return**: Push a result that includes `order_id`, `verified`, and per-channel details using **DeliverablesStatus**-style field names (`path`, `size`, `number_of_files`) so downstream or DB can reuse the same domain model.

**DAG script (DDD)**: Variables and XCom keys: `order_id`, `verified`, and for each channel use `path`, `size`, `number_of_files` (and optionally `type`, `status`, `created_at`, `updated_at` if you persist **DeliverablesStatus**).

---

## 4. Implementation order


| Step | Item                                                           | Priority | Notes                                                                                                                           |
| ---- | -------------------------------------------------------------- | -------- | ------------------------------------------------------------------------------------------------------------------------------- |
| P0-1 | FLEX Scheduler (5min cron, ord_grde_nm=='FLEX' filter)          | **P0**   | Reuse existing scheduler with FLEX-specific filter (§3.FLEX.1).                                                                   |
| P0-2 | FLEX Triggerer (deliverables=FASTQ, method=FTP fixed)           | **P0**   | Auto-set when ord_grde_nm=='FLEX', proceed directly to FTP (§3.FLEX.2).                                                           |
| P0-3 | FTP delivery module (extract file_transfer, make_password, user_management from limsync-main) | **P0**   | Pass file info via XCom JSON; file copy→account creation→share (§3.FLEX.3).                                                       |
| P0-4 | MD5 checksum generation and inclusion                            | **P0**   | md5 required for all deliverables; generate if missing (§3.FLEX.4).                                                                |
| 0    | Run ID = order_id_YYYY-MM-DD for triggered DAG                 | High     | Scheduler passes trigger_run_id = order_id_YYYY-MM-DD (see §3.0.1).                                                             |
| 0a   | Load sample_sheet by order_id (no fq path resolution)          | High     | Query `sample_sheet` WHERE project = order_id (see §3.0); store at uniqLibNo granularity without fq1/fq2/libLayout.             |
| 0a'  | Resolve fq1, fq2, libLayout in order_delivery_triggerer        | High     | In triggerer, query sample_sheet/sample_sheet_for_delivery for order_id; resolve paths per uniqLibNo (see §3.0.0).              |
| 0b   | Enrich sample_sheet_for_delivery with smpl_id, libId           | High     | Done in **order_delivery_triggerer_dag** (get_worksheet_data task) per order_id; call getWorksheetData API per uniqLibNo (see §3.0.3); ref: `bin/getWorksheetData.sh`.      |
| 0c   | ~~Airflow 3 assets~~ (Removed)                                                          | Removed  | Asset/AssetAlias logic removed due to Airflow 3.1.7 bug. Dependency tracking via DB tables and XCom instead.                      |
| 0c'  | validate_sqs_and_deliverables (SQS vs file size)                                        | High     | Implemented; after check_deliverables; §3.2.1.                                                                                    |
| 0d   | File merge at libId and export by dependency level                                       | Medium   | Merge at libId; validate; export by order/sample/lib/uniqLibNo per deliverable type; see §3.0.5.                                |
| 1    | check_deliverables (real SSH + DeliverablesStatus-shaped XCom)                           | High     | Reuse `get_deliverable_file_list`; fail task if no files; push `deliverable_files` and aggregate. Simple SSH test -d check; deliverables types parsed from conf.      |
| 1a   | BCL + SAV report when BCL in deliverables                                                 | High     | If deliverables include BCL: merge read/lane SAV tables (lane-filtered by sample_sheet_for_delivery); symlink BCL + sav-summary under deliverables dir; push sav_summary_path to XCom (§3.1.2). |
| 2    | deliverables_ready_sensor                                                                | Low      | Keep as-is (runs after validate_sqs_and_deliverables).                                                                             |
| 3    | branch_transfer_method                                                                    | High     | BranchPythonOperator; joins deliverables_ready_sensor, resolve_delivery_method, get_worksheet_data; branches to single delivery task. |
| 4    | FTP (TransferInfo-shaped result)                                                         | High     | Shared module + deliver_ftp pushing type, endpoint, path.                                                                         |
| 5    | verify_file_sizes (DeliverablesStatus on both sides)                                     | High     | Source from check_deliverables XCom; destination per channel; same field names.                                                 |
| 6    | notify_google_chat (final result to Google Chat)                                         | High     | After verify; order_id, run_id, state, SQS/Deliverables, verified; `gchat_webhook` (HTTP).                                        |
| 7    | AWS / Google / Globus                                                                    | Medium   | Each pushes TransferInfo-shaped + optional DeliverablesStatus-shaped destination list.                                            |


---

## 5. Config / environment (names to use in DAG)

**Configuration source: `.env`**  
All DAG and task configuration is driven by `**.env**` (and, where applicable, Airflow connections). **Do not hard-code** timeouts, retention periods, or other tunable values in code. Define them as environment variables in `.env` and read them at runtime (e.g. via `utils.config`, `get_config_optional`, or `os.environ`). Examples already in use:

- **Timeouts**: e.g. **LIFT_ORDER_INFO_SCHEDULER_EXECUTION_TIMEOUT_SECONDS**, **LIFT_SAMPLE_SHEET_SSH_LIST_TIMEOUT**, **LIFT_SAMPLE_SHEET_SSH_CAT_TIMEOUT** — always read from `.env`, never literal numbers in the DAG.
- **Retention / windows**: e.g. **LIFT_SAMPLE_SHEET_RETENTION_DAYS** (90) for sample_sheet query windows — use this variable instead of hard-coding days or intervals.
- **Paths and connection IDs**: e.g. **LIFT_SAMPLE_SHEET_SAMPLE_SHEET_BASE**, **LIFT_DATABASE_CONNECTION_ID** — same principle.

When adding new behaviour (e.g. getWorksheetData timeout, delivery task timeout, or another retention window), introduce a new `LIFT_<SECTION>_<KEY>` (or existing section) in `.env` and document it in this section. Code must read the value from config/env, not from a literal.

---

- **check_deliverables**: `datatransfer.connection_id`, `ftp_upload.project_deliverable_root`.
- **validate_sqs_and_deliverables** (after check_deliverables): `sqs.fastq_compression_ratio` (default 4), `sqs.size_tolerance_low` (default 0.5), `sqs.size_tolerance_high` (default 2.0), `sqs.ssh_timeout` (default 120). Env: **LIFT_SQS_FASTQ_COMPRESSION_RATIO**, **LIFT_SQS_SIZE_TOLERANCE_LOW**, **LIFT_SQS_SIZE_TOLERANCE_HIGH**, **LIFT_SQS_SSH_TIMEOUT**. Compares SQS-derived predicted compressed size with actual fastq.gz size; pass if within [predicted×tolerance_low, predicted×tolerance_high]. Result pushed to XCom and included in gchat_webhook notification.
- **trigger_delivery (REST API)**: Airflow connection `**airflow_trigger_api`** (e.g. type Generic or HTTP). Set **Host** = Airflow base URL (e.g. `https://gatekeeper.example.com/LIFT`), **Login** = API username, **Password** = API password. Used to trigger `order_delivery_triggerer` via POST /api/v2/dags/.../dagRuns (avoids 401 when env vars are not available to workers).
- **notify_google_workspace / Google Chat**: Airflow connection `**gchat_webhook`** (type: HTTP). Store the Google Chat incoming webhook URL in the connection (e.g. in the Host field). The DAG sends the final run result (order_id, run_id, status, verify result) to this webhook after `verify_file_sizes`.
- **FTP**: `ftp_upload.customer_ftp_base_path`, `ftp_upload.customer_ftp_test_path`, `ftp_upload.project_deliverable_root`.
- **AWS**: e.g. `aws.connection_id`, bucket/prefix (align with **TransferInfo.endpoint** / **TransferInfo.path**).
- **Google**: e.g. `Google.connection_id`, bucket/prefix (same alignment).
- **Globus**: endpoint ID and auth (align with **TransferInfo**).
- **getWorksheetData API** (for §3.0.3): API base URL (e.g. `https://api.example.com`), path `/api/private/ngsOrd/getWorksheetData`, and **x-api-key**. Use an Airflow connection (e.g. HTTP with extra `{"x-api-key": "..."}`) or config keys under a dedicated section so the sync task can call the API per **uniqLibNo** to resolve **smpl_id** and **libId**.

Use these config keys as the single source of truth when building **TransferInfo** or **Deliverables** in the DAG.

---

## 6. Schema types and DAG variable mapping (DDD)

Use these names in the DAG script so they match the schema and can be passed through the pipeline without renaming.


| Domain concept     | Schema type / fields                                                                                                   | DAG usage                                                                                                                      |
| ------------------ | ---------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------ |
| Order payload      | **DeliverablesInfoPayload**, **DeliverablesInfoData**, **OrderInfo**                                                   | Load from API/DB; validate with **validate_deliverables_info**; pass `order_info`, `sample_info` where needed.                 |
| Delivery method    | **order_level_deliverables_info.lib_resl_rsn_nm** (DB column)                                                           | Map to single branch: sFTP→ftp, Google→gcp, AWS→aws, Globus→globus; **resolve_delivery_method** task + **branch_transfer_method** (BranchPythonOperator). |
| Transfer channel   | **TransferInfo** (`type`, `endpoint`, `username`, `password`, `path`)                                                  | Each delivery task returns/pushes a dict with these keys; config maps to same.                                                 |
| Deliverables spec  | **Deliverables** (`type`, `transfer_info`, `read_length`)                                                              | From **OrderInfo.deliverables**; drive which delivery branch and **TransferInfo.type**.                                        |
| File list / status | **DeliverablesStatus** (`type`, `status`, `path`, `size`, `number_of_files`, `created_at`, `updated_at`, `deleted_at`) | check_deliverables output; verify_file_sizes source vs destination; same keys in XCom.                                         |
| Validation         | **validate_deliverables_info**, **validate_sample_update**                                                             | Use when ingesting LIMS payloads; keep **DeliverablesInfoPayload** / **SampleUpdatePayload** in the pipeline where applicable. |


---


## 7. Sample sheet tables (run_status, path structure, trigger)

This section consolidates the design for the **sample_sheet** and **run_status** tables, path structure, run_id derivation, and trigger-based sync used by `dags/sample_sheet_sync_dag.py`.

### 7.1 Overview

The **run_status** table (replacing the previous **order_status**) tracks sequencing runs by a derived **run_id** and drives **trigger-based** sample sheet reading: when a new run_id is added to run_status, the sample sheet sync is triggered for that run. All sample data is stored in a **single** **sample_sheet** table; there are no per-order tables. Query by `sample_sheet WHERE project = %(order_id)s` when needed.

### 7.2 Path structure and run_id derivation

**File path format:** `{base}/{run_dir}/{filename}`

Example: `/data/shared/Pipeline/SampleSheets/20250605_LH00469_0397_A22WJFVLT4/20250605_LH00469_0397_A22WJFVLT4_Directory_3_250610_171010.csv` — **base** (e.g. `/data/shared/Pipeline/SampleSheets`), **run_dir** (e.g. `20250605_LH00469_0397_A22WJFVLT4`), **filename**; directory number from pattern `Directory_{N}.csv` (e.g. 3).

**run_id format:** `{date}_{flowcell_suffix}_{directory_number}` — **date** = first segment of run_dir; **flowcell_suffix** = last segment with one leading letter removed if present (e.g. A22WJFVLT4 → 22WJFVLT4); **directory_number** from filename. Example: run_dir `20250605_LH00469_0397_A22WJFVLT4` + dir_num 3 → run_id `20250605_22WJFVLT4_3`.

### 7.3 run_status table


| Column     | Type         | Description                                                                                                   |
| ---------- | ------------ | ------------------------------------------------------------------------------------------------------------- |
| run_id     | VARCHAR(255) | PRIMARY KEY. Derived as above.                                                                                |
| run_dir    | VARCHAR(512) | Run folder name (e.g. 20250605_LH00469_0397_A22WJFVLT4 or r84111_20260120_151342).                            |
| dir_num    | INTEGER      | Directory number from filename (e.g. 3).                                                                      |
| platform   | VARCHAR(64)  | `pacbio` if run_dir starts with r + digits (e.g. r84111, r84361); `Illumina` if run_dir starts with YYYYMMDD. |
| created_at | TIMESTAMPTZ  | When the row was first inserted.                                                                              |
| updated_at | TIMESTAMPTZ  | Last update.                                                                                                  |


Rows are inserted when a new run is discovered; **platform** is set from run_dir. For order numbers (or sample list) per run, query **sample_sheet** directly (e.g. `SELECT DISTINCT project FROM sample_sheet WHERE run_dir = ? AND dir_num = ?`) instead of storing in run_status.

### 7.4 XCom-based sample sheet flow (reduce SSH calls)

Single SSH script lists and reads all matching files under `{base}/*/{file_glob}` (e.g. find + cat, optional -mtime); parse output in memory and insert into **sample_sheet** in batch. No per-order tables; use central **sample_sheet** and filter by `project` (= order_id) when needed.

### 7.5 Trigger: new run_id → add records to sample_sheet

When a new run_id is added to **run_status**, the pipeline adds the corresponding records to **sample_sheet**. DAG order: list_run_dirs → update_run_status → sync_via_script.

---

## 8. Reference files

- `dags/order_delivery_triggerer_dag.py` – DAG to update; no HITL; **check_deliverables**, **resolve_delivery_method**, **get_worksheet_data** run in parallel after resolve_fastq_paths; then validate_sqs_and_deliverables (after check_deliverables) → deliverables_ready_sensor; **branch_transfer_method** joins and branches by delivery method from **order_level_deliverables_info.lib_resl_rsn_nm** (sFTP→ftp, Google→gcp, AWS→aws, Globus→globus); includes `notify_google_chat` via `gchat_webhook`.
- `dags/order_info_scheduler_dag.py` – Scheduler DAG; `sync_sample_sheet_for_delivery`, trigger_delivery; **sample_sheet_for_delivery** DDL and sync logic.
- `bin/getWorksheetData.sh` – Script calling getWorksheetData API (POST with `uniqLibId`); response includes `smplId`, `libId` for enriching **sample_sheet_for_delivery** (see §3.0.3).
- `plugins/order_delivery_timetable.py` – OrderDeliveryTimetable (generate_run_id = order_id_YYYY-MM-DD).
- `dags/sample_sheet_sync_dag.py` – sample_sheet table DDL, fq1/fq2/libLayout resolution, query by order_id (project).
- `dags/order_transfer_dag.py` – FTP copy/verify logic to factor into shared module.
- `plugins/order_delivery_llm_agent.py` – `get_deliverable_file_list`, Google Workspace webhook (for delivery summary notification).
- **Deliverables dispatch** – Deliverables types (e.g. `["bcl", "fastq", "undetermined"]`) are passed via trigger conf; each type maps to a corresponding plugin (e.g. `plugins/bcl_sav_deliverables.py`, `plugins/undetermined_deliverables.py`, `plugins/fastq_deliverables.py`). No DB table for deliverables definition; the DAG tasks check conf and call the matching plugin.
- **BCL + SAV report when BCL in deliverables** (§3.1.2): When conf deliverables list includes "bcl", merge SAV read/lane summary tables (lane-filtered from sample_sheet_for_delivery), symlink BCL and sav-summary under project deliverables dir, push `sav_summary_path` to XCom for final deliverables assembly. Plugin: `plugins/bcl_sav_deliverables.py`. Paths: BCL `/lustre1/NovaseqX0?/${run_dir_name}`; SAV inputs under `/shared/Pipeline/Multiqc_for_runs/${run_dir_name}/${run_dir_name}.sav_report.multiqc_data/`.

- `bin/limsync-main` – Previously developed modules; extract only file_transfer, make_password, user_management for FLEX delivery (§3.FLEX.3).
- `features/schema/` – **models.py** (OrderInfo, Deliverables, TransferInfo, DeliverablesStatus, etc.), **validation.py** (validate_deliverables_info), **DeliverablesInfo.schema.json**.
- `to-do_README.md` – Overall checklist.
- ~~Airflow 3 docs: Asset scheduling~~ — removed; assets not used due to Airflow 3.1.7 bug.

Implementing according to this plan and using the schema names above in the DAG script will satisfy the to-do items "Implement real checkDeliverables", "Implement real AWS/Google/Globus/FTP delivery and verify_file_sizes", and "Notify Google Workspace with delivery summary" while keeping the pipeline aligned with the domain model in **features/schema** for DDD. The dependency chain (order → sample → lib → uniqLibNo), **sample_sheet_for_delivery** enrichment via getWorksheetData, and export-by-level design support deliverable types that vary by dependency level (order, sample, lib, or uniqLibNo).

---

## 9. Test Infrastructure

### 9.1 Test Mode Support

Both `order_info_scheduler_dag.py` and `order_delivery_triggerer_dag.py` support test mode via DAG conf:

**Scheduler test conf:**
```json
{
  "test_order_ids": ["AN00000004"],
  "test_fixture_path": "/opt/airflow/bin/test_fixtures/AN00028466_fast_test.json"
}
```

- `test_order_ids`: Bypasses API call in `get_active_orders`, directly injects these order IDs with `parsing_status='new'`
- `test_fixture_path`: In `get_order_details_and_upsert_orders`, loads this JSON file instead of calling getOrderDetails API for matching orders

**Triggerer direct test:**
```bash
docker compose exec airflow-apiserver airflow dags trigger order_delivery_triggerer \
  --conf '{"order_id":"AN00000004","ord_grde_nm":"FLEX","email":"test@example.com"}'
```

### 9.2 Test Fixture

Location: `bin/test_fixtures/AN00028466_fast_test.json`

Modified from real AN00000004 order data:
- `ordGrdeNm`: "General" → "FLEX" (triggers FLEX delivery path)
- `pilotYnNm`: "General" → "FLEX" (passes scheduler filter)
- `email1`: original → "test@example.com" (test FTP account)
- `libReslRsnNm`: "Globus" → "sFTP" (routes to FTP delivery)

### 9.3 FTP Delivery Integration

The `deliver_ftp` function in `order_delivery_triggerer_dag.py` now:
1. Uses `_get_ftp_base_path().rstrip("/")` to avoid double-slash paths
2. Passes `ftp_base` explicitly to `deliver_ftp_for_order()`
3. Includes FTP account/password info in the `notify_google_chat` card when `new_user=True`
