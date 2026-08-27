# NovaSeq Run MultiQC and Local Hosting DAG – Development Plan

Development plan for a new Airflow DAG that (1) **lists CopyComplete.txt** under `/lustre1/NovaseqX0?/` and builds the DB from that list (runs without CopyComplete.txt are treated as missing data), (2) copies InterOp and run-level XMLs from the run path (using the host where `/lustre1` is mounted) into a MultiQC working directory, (3) runs MultiQC on that directory, (4) **fetches the HTML report to the local Airflow server** for hosting via the `multiqc_static_plugin`, and (5) updates a Google Sheet with the **hosted report link**.

**Configuration**: Use `.env` and Airflow connections for paths, timeouts, and credentials; avoid hard-coding in code.

**SSH and mounts**: `/lustre1` is mounted only on the host used by connection **ssh_remote_server**; it is **not** mounted on the host used by **datatransfer_conn**. Therefore: (a) listing run dirs, checking `CopyComplete.txt`, and copying `InterOp/*.xml` and `*.xml` must be done via **ssh_remote_server** (copy target is `/data/shared/Pipeline/Multiqc_for_runs/{run_dir}`, which is visible to the MultiQC runner). (b) MultiQC is run via **datatransfer_conn** in that same path. After MultiQC completes, the HTML report is **fetched via SFTP** to the Airflow container's `/opt/airflow/html/` directory, where the `multiqc_static_plugin` serves it at `{base_url}/multiqc/{filename}`. Google Sheets integration stores the hosted URL (pseudo code until service account is wired).

---

## 1. Overview

| Step | Description |
|------|-------------|
| 1 | **Init (when table empty)**: If table does not exist or has no rows, list all **CopyComplete.txt** via SSH, insert all into the table, then trigger MultiQC for each. **Otherwise**: **List CopyComplete.txt** via SSH (e.g. `find ... */CopyComplete.txt`); derive run_dir, run_base, instrument from each path; save to **XCom**. Build **DB** from this list only — **runs without CopyComplete.txt are treated as missing data** and are excluded from the discovery list. Check existing DB and insert if no row exists. |
| 2 | Check **multiqc_result** (table column). **Trigger** Process DAG when multiqc_result does not exist; **skip** when multiqc result exists. (Runs without CopyComplete.txt are not in the discovery list.) |
| 3 | Via **ssh_remote_server**, copy `InterOp/` and run-level `*.xml` from the run path to `/data/shared/Pipeline/Multiqc_for_runs/{run_dir}`. Then run **multiqc** using **datatransfer_conn**. |
| 4 | **Fetch the HTML report** from the remote server to the local Airflow server's `html/` directory via SFTP. The `multiqc_static_plugin` immediately serves it at `{base_url}/multiqc/{filename}`. |
| 5 | Update a **Google Sheet** with run info and a **hyperlink column** to the **hosted HTML report** (pseudo code until service account is integrated). |

---

## 2. Run_dir discovery, table, and monitoring

### 2.1 Flow summary (discovery → trigger / skip)

| Step | Description |
|------|-------------|
| **Init** | **Init table**: If the table **does not exist or is empty**, list all **CopyComplete.txt** via SSH, **insert all** into `novaseq_run_dir`, then **trigger MultiQC** for every row (all have `multiqc_done_at IS NULL`). If the table already has rows, skip init and run normal discovery. |
| **1** | **List CopyComplete.txt** (see 2.2): via SSH, find all `CopyComplete.txt` under `/lustre1/NovaseqX0?/*/CopyComplete.txt`. Do **not** list run_dirs first; the discovery source of truth is "runs that have CopyComplete.txt". **Runs without CopyComplete.txt are treated as missing data** (excluded from the discovery list). |
| **1.1** | From each CopyComplete.txt path, derive **run_dir**, **run_base**, and **instrument** (NovaseqX 1~4) (e.g. `/lustre1/NovaseqX02/{run_dir}/CopyComplete.txt` → run_dir, run_base=`/lustre1/NovaseqX02`, instrument=`02`). |
| **1.2** | Persist this list (run_dir + run_base + instrument) to **XCom** for downstream tasks. |
| **2** | **Check existing DB**: for each (run_dir, run_base) from the list, look up `novaseq_run_dir`. |
| **2.1** | If **no row** exists, **insert** a new record (with `copy_complete_at` set, since the row exists only when CopyComplete.txt was found). |
| **3** | *(Implicit)* The discovery list already contains only runs where CopyComplete.txt exists; no separate "check CopyComplete.txt" step. Runs without CopyComplete.txt are not in the list and are treated as **missing data**. |
| **4** | **Check multiqc_result**: verify that MultiQC result exists (e.g. report file under the MultiQC working path). **Table**: use column `multiqc_done_at` (or `has_multiqc_result`) to record whether multiqc result is present. |
| **5** | **Trigger**: For run_dirs in the list where **multiqc_result does not exist**, trigger the Process DAG (one run per such run_dir). |
| **6** | **Skip**: **multiqc_result exists** for that run_dir — do not trigger. (Runs without CopyComplete.txt are already excluded by not being in the discovery list.) |

### 2.2 Source path: list CopyComplete.txt (step 1)

- **Config**: `LIFT_NOVASEQ_RUN_BASE=/lustre1/NovaseqX0?`  
  - `?` is expanded to **all instruments** (NovaSeqX**01**, **02**, **03**, **04**).  
  - **Discovery does not list run_dirs.** Instead, list **CopyComplete.txt** files (e.g. `find /lustre1/NovaseqX01 /lustre1/NovaseqX02 ... -path '*/CopyComplete.txt'` or equivalent over SSH). Only runs that have this file are considered; **runs without CopyComplete.txt are treated as missing data**.
- **run_dir / run_base / instrument**: From each path like `/lustre1/NovaseqX0N/{run_dir}/CopyComplete.txt`, derive run_dir (folder name), run_base (e.g. `/lustre1/NovaseqX0N`), and instrument (e.g. NovaSeqX01 … NovaSeqX04).
- **Step 1.1**: Extract instrument (1~4 or NovaSeqX01…04) from the path; store in XCom and in the DB `instrument` column.
- **Step 1.2**: Save the list of (run_dir, run_base, instrument) to **XCom** so downstream tasks (DB upsert, multiqc_result check, build_trigger_requests) can use it.

### 2.3 DB table: `novaseq_run_dir`

- **Table name**: `novaseq_run_dir`.
- **Columns**:
  - `run_dir` (VARCHAR(512), PK): Run folder name.
  - `run_base` (VARCHAR(1024)): Parent path (e.g. `/lustre1/NovaseqX01`).
  - `instrument` (VARCHAR(32)): Instrument label (e.g. `NovaSeqX01` … `NovaSeqX04`).
  - `copy_complete_at` (TIMESTAMPTZ, nullable): Set when the run is discovered via **CopyComplete.txt** (discovery lists only runs that have this file); used to know which runs are ready for MultiQC.
  - `multiqc_done_at` (TIMESTAMPTZ, nullable): Set when MultiQC has been run for this run_dir; also indicates **multiqc_result exists** (step 4). Optionally add `has_multiqc_result` (BOOLEAN) if filesystem check and DB are kept distinct.
  - `multiqc_started_at` (TIMESTAMPTZ, nullable): Set when the **Process DAG starts** for this run_dir (copy + multiqc in progress). Cleared when the Process DAG **completes** (set `multiqc_done_at`) or **fails** (so the next discovery can retry). Used to **avoid duplicate triggers** when discovery runs every hour while a long-running MultiQC is still in progress.
  - `report_hosted_at` (TIMESTAMPTZ, nullable): Set when the HTML report has been fetched to the local server and is being served by the plugin.
  - `report_url` (TEXT, nullable): The public URL of the hosted report (e.g. `https://gatekeeper.example.com/LIFT/multiqc/{run_dir}.sav_report.multiqc.html`).
  - `created_at`, `updated_at` (TIMESTAMPTZ).

- **Step 2 / 2.1**: When checking the existing DB, if there is **no** row for (run_dir, run_base), **insert** a new record. Do not overwrite `multiqc_done_at` or `report_hosted_at` once set (only the process DAG updates those).
- **Init table**: When the table **does not exist or is empty**, the **init_table** task lists all CopyComplete.txt, inserts every (run_dir, run_base, instrument) into the table, then triggers MultiQC for all of them. Once the table has rows, normal discovery runs instead.
- **Step 4 (multiqc_result)**: multiqc_result is reflected by `multiqc_done_at` (or add column `has_multiqc_result`); `multiqc_done_at IS NOT NULL` means multiqc result exists.

### 2.4 Discovery tasks (scheduled)

- **ensure_table**: Create `novaseq_run_dir` if it does not exist.
- **init_table**: **If the table does not exist or has no rows**: (1) Via **ssh_remote_server**, list all **CopyComplete.txt** (e.g. `find /lustre1/NovaseqX01 ... -path '*/CopyComplete.txt'`), (2) derive (run_dir, run_base, instrument) from each path, (3) **insert all** into `novaseq_run_dir` (set `copy_complete_at = now()`), (4) then **trigger MultiQC** for every inserted row (build_trigger_requests will select `multiqc_done_at IS NULL` and trigger the Process DAG for each). **If the table already has rows**: skip (no-op); normal **discover_run_dirs** runs.
- **discover_run_dirs** (or **discover_copycomplete_runs**): Over **ssh_remote_server**:
  - **Step 1**: List **CopyComplete.txt** files (e.g. `find /lustre1/NovaseqX01 /lustre1/NovaseqX02 /lustre1/NovaseqX03 /lustre1/NovaseqX04 -path '*/CopyComplete.txt'`). Do **not** list run_dirs first; Runs without CopyComplete.txt are treated as missing data.
  - **Step 1.1**: From each path, derive run_dir, run_base, instrument (1~4 or NovaSeqX01…04).
  - **Step 1.2**: Push list (run_dir, run_base, instrument) to **XCom**.
  - **Step 2 / 2.1**: For each entry, check DB; if no row exists, **insert** new record (set `copy_complete_at = now()` — discovery list is copy-complete only).
  - **Step 4**: Check if multiqc result exists (e.g. report file in MultiQC output path); table column `multiqc_done_at` (or `has_multiqc_result`) reflects this.
- **build_trigger_requests**: **Step 5**: Select run_dirs where multiqc_result does not exist (`multiqc_done_at IS NULL`) **and MultiQC is not already in progress** (`multiqc_started_at IS NULL`, or optionally treat as stale if `multiqc_started_at` is older than e.g. 24 hours); build one trigger per row. **Step 6**: Skip run_dirs where multiqc result exists or where multiqc is already running. (Runs without CopyComplete.txt are not in the discovery list.)

### 2.5 Trigger configuration

- **Discovery DAG** (scheduled, **every hour**): `ensure_table` → **`init_table`** (if table empty: list CopyComplete.txt, insert all, then trigger multiqc for all) → `discover_run_dirs` (if table has rows: list CopyComplete.txt, upsert, check multiqc_result) → `build_trigger_requests` (exclude run_dirs where `multiqc_started_at IS NOT NULL`) → `trigger_process`.
- **build_trigger_requests**: Select from `novaseq_run_dir` where `copy_complete_at IS NOT NULL` and `multiqc_done_at IS NULL` and **`multiqc_started_at IS NULL`** (so we do not trigger a run_dir that is already being processed); build one trigger request per row with `conf={"run_dir": "...", "run_base": "..."}`. Optionally treat **stale** runs: if `multiqc_started_at` is set but older than N hours (e.g. 24), allow re-trigger by excluding the row from the "in progress" check or by clearing `multiqc_started_at` in a separate maintenance step. (Trigger only when CopyComplete.txt exists, multiqc_result does not, and multiqc is not already running.)
- **trigger_process**: `TriggerDagRunOperator` (expand) to trigger the **process DAG** once per pending run_dir.
- **Process DAG** (trigger-only): **On start**: first task sets `multiqc_started_at = now()`. Runs check_copy_complete → copy_interop_and_xml → multiqc_submit/watch → copy_multiqc_results → fetch_report_to_local → update_google_sheet → **multiqc_clean_up** (remote workspace removal runs last, after all downstream tasks). On **success** sets `multiqc_done_at = now()` and clears `multiqc_started_at`. **On failure**: clear `multiqc_started_at` so the next discovery can retry.

### 2.6 Hourly cron and duplicate prevention

- **Schedule**: Run the Discovery DAG **every hour** (e.g. cron `0 * * * *` or `LIFT_NOVASEQ_DISCOVERY_SCHEDULE=0 * * * *`). Copy + MultiQC can take a long time; the same run_dir must not be triggered again while it is already in progress.
- **Duplicate prevention**:
  1. **`multiqc_started_at`**: When the Process DAG **starts** for a run_dir, set `multiqc_started_at = now()` in the DB. When it **completes**, set `multiqc_done_at = now()` and set `multiqc_started_at = NULL`. When it **fails**, set `multiqc_started_at = NULL` so the next discovery can retry.
  2. **build_trigger_requests**: Select only rows where `multiqc_started_at IS NULL` (and `multiqc_done_at IS NULL`). Do **not** trigger a run_dir that already has `multiqc_started_at` set (i.e. Process DAG already running for that run).
  3. **Optional stale timeout**: If `multiqc_started_at` is set but older than N hours (e.g. 24), treat as stale (Process DAG may have died without clearing). Either allow re-trigger for that row or run a separate job that sets `multiqc_started_at = NULL` for rows where `multiqc_started_at < now() - interval '24 hours'` and `multiqc_done_at IS NULL`.

---

## 3. CopyComplete.txt check and record

### 3.1 File location

- **Path**: `{run_base}/{run_dir}/CopyComplete.txt`  
  - Example: `/lustre1/NovaseqX01/20260205_LH00160_0669_A23G72CLT4/CopyComplete.txt`  
  - `run_base` is the parent of run_dir (e.g. `/lustre1/NovaseqX01`); one of the paths matching `/lustre1/NovaseqX0?/`.

### 3.2 Task behavior

- **Input**: `run_dir` from trigger conf (and optionally the resolved `run_base` from the discovery step).
- **Action**: Over SSH, check that `CopyComplete.txt` exists (e.g. `test -f .../CopyComplete.txt` or equivalent). If missing, fail the task or mark the run as "copy not complete" and skip downstream (design choice: fail vs. wait/skip).
- **Record**: Once the file is present, insert or update the DB row for this run_dir (e.g. set `copy_complete_at = now()`). This record is used to avoid re-processing and to drive the MultiQC step.

---

## 4. Copy InterOp/XML and MultiQC execution

### 4.1 Mounts and connections

- **ssh_remote_server**: Host where `/lustre1` is mounted. Use for: listing run dirs, checking `CopyComplete.txt`, and **copying** `InterOp/` and run-level `*.xml` into the MultiQC directory.
- **datatransfer_conn**: Host where MultiQC runs. `/lustre1` is **not** mounted here; `/data` is. So InterOp and XML files must be **copied** (not symlinked) from the run path to a path under `/data` that this host can see (e.g. `/data/shared/Pipeline/Multiqc_for_runs/{run_dir}`). The copy is performed via **ssh_remote_server** (same host may have both `/lustre1` and `/data`, or copy is from ssh_remote_server to a shared path).

### 4.2 Copy source and target

- **Source**: `{run_base}/{run_dir}/InterOp/*.xml` and `{run_base}/{run_dir}/*.xml`  
  - Example: `/lustre1/NovaseqX01/20260205_LH00160_0669_A23G72CLT4/InterOp/*.xml` and same run dir `*.xml`.
- **Target directory**: `/data/shared/Pipeline/Multiqc_for_runs/{run_dir}`  
  - Create the directory if it does not exist.  
  - **Copy** (do not symlink, so datatransfer_conn can read the files) InterOp XMLs and run-level XMLs into this directory.

### 4.3 MultiQC run (SAV lane configuration)

- **Connection**: **datatransfer_conn** (MultiQC runs on the host that has `/data`, not `/lustre1`).
- **Working directory**: `/data/shared/Pipeline/Multiqc_for_runs/{run_dir}`.
- **Command**: The MultiQC module is extended for **SAV (Save) analysis** with configurable lane numbers. Run:
  ```bash
  multiqc -d ./ -o ./ --filename '{run_dir}.sav_report.multiqc' --cl-config 'sav_lanes: [1,2,3,4,5,6,7,8]'
  ```
  - `-d ./`: use current directory as input.
  - `-o ./`: write output into the run directory (no subdir).
  - `--filename '{run_dir}.sav_report.multiqc'`: report is written as **`{run_dir}.sav_report.multiqc.html`** (e.g. `20260205_LH00160_0669_A23G72CLT4.sav_report.multiqc.html`).
  - `--cl-config 'sav_lanes: [1,2,3,4,5,6,7,8]'`: lane list for SAV analysis; configurable via `LIFT_MULTIQC_SAV_LANES` (comma-separated).
- **Outputs**: Report at `/data/shared/Pipeline/Multiqc_for_runs/{run_dir}/{run_dir}.sav_report.multiqc.html`; any TXT/data in the same directory. This file is **fetched to the Airflow server** for hosting.

### 4.4 Implementation

- **Copy task** (SSH **ssh_remote_server**): Resolve run path (run_base/run_dir); create target dir; copy full `InterOp` dir and run-level `*.xml` into `/data/shared/Pipeline/Multiqc_for_runs/{run_dir}`.
- **MultiQC task** (SSH **datatransfer_conn**): `cd` to that directory and run `multiqc -d ./ -o ./ --filename '{run_dir}.sav_report.multiqc' --cl-config 'sav_lanes: [...]'` so the report is `{run_dir}.sav_report.multiqc.html` in the run dir.
- **Config**: Paths and timeouts from `.env` (e.g. `LIFT_NOVASEQ_RUN_BASE`, `LIFT_MULTIQC_FOR_RUNS_BASE`, `LIFT_MULTIQC_SSH_TIMEOUT`). MultiQC connection: `datatransfer_conn`. SAV: `LIFT_MULTIQC_SAV_LANES` (comma-separated lanes).

---

## 5. Fetch report to local server (replaces Google Drive upload)

### 5.1 Architecture

Instead of uploading reports to Google Drive, the HTML report is **fetched to the local Airflow server** via SFTP and served by the existing `multiqc_static_plugin` (FastAPI app mounted at `/multiqc`).

```
Remote server                          Airflow server (Docker)
──────────────                         ──────────────────────
/data/.../Multiqc_for_runs/           /opt/airflow/html/
  {run_dir}/                             {run_dir}.sav_report.multiqc.html
    {run_dir}.sav_report.multiqc.html
         │                                       │
         └───── SFTP download ──────────────────►│
                                                  │
                                      multiqc_static_plugin (FastAPI)
                                      serves at {base_url}/multiqc/
                                                  │
                                      https://gatekeeper.example.com/LIFT/multiqc/
                                        {run_dir}.sav_report.multiqc.html
```

### 5.2 Report file

- **HTML**: SAV MultiQC report **`{run_dir}.sav_report.multiqc.html`** (e.g. `20260205_LH00160_0669_A23G72CLT4.sav_report.multiqc.html`). Generated by MultiQC with `--filename '{run_dir}.sav_report.multiqc'`.

### 5.3 Fetch behavior

- **Source**: Remote path `/data/shared/Pipeline/Multiqc_for_runs/{run_dir}/{run_dir}.sav_report.multiqc.html` on the `datatransfer_bi2_conn` host.
- **Destination**: `/opt/airflow/html/{run_dir}.sav_report.multiqc.html` inside the Airflow container (volume-mounted from `./html/` on the host — see `docker-compose.yaml`).
- **Mechanism**: Use `SSHHook.get_conn()` to get a paramiko SSH client, open an SFTP channel, and download the file. No Google service account or external cloud storage needed.
- **Hosted URL**: Constructed as `{LIFT_MULTIQC_REPORT_BASE_URL}/{filename}`, e.g. `https://gatekeeper.example.com/LIFT/multiqc/20260205_LH00160_0669_A23G72CLT4.sav_report.multiqc.html`.
- **Record**: Store `report_hosted_at` timestamp and `report_url` in the `novaseq_run_dir` table. Push `report_url` to XCom for the Google Sheet task.

### 5.4 Plugin: multiqc_static_plugin

The plugin (`plugins/multiqc_static_plugin.py`) already handles serving:
- **Index page** at `{base_url}/multiqc/` listing all `.html` files with clickable links.
- **File serving** at `{base_url}/multiqc/{filename}` with path-traversal protection.
- **External view** registered in Airflow 3 Browse menu as "HTML Reports".

No changes to the plugin are needed — fetching files to `/opt/airflow/html/` automatically makes them available.

---

## 6. Google Sheet: continuous update with MultiQC data

### 6.1 Data sources

Two MultiQC data files are read from the remote server via SFTP (same connection used for MultiQC execution):

- **`multiqc_sav.txt`** — SAV run-level summary (one row per run).
  - Path: `{multiqc_base}/{run_dir}/{run_dir}.sav_report.multiqc_data/multiqc_sav.txt`
  - Columns: `Sample | _run_dir | % >= Q30 | Yield G | % Pf | Error Rate | Cluster Count | Cluster Count Pf`
- **`sav-lane-metrics-summary-table.txt`** — Lane-level metrics (multiple rows per run, typically lane/read combinations).
  - Path: `{multiqc_base}/{run_dir}/{run_dir}.sav_report.multiqc_data/sav-lane-metrics-summary-table.txt`
  - Columns: `Sample | Clusters (M) | Clusters PF (M) | Error Rate (%) | Intensity Cycle 1 | Aligned (%) | % >= Q30 | Occupied (%) | Projected Yield (Mb) | M Reads | M PF Reads | Yield (Mb)`

### 6.2 Sheet structure

**Sheet1** — SAV summary (one row per run, continuously appended):

| run_dir | % >= Q30 | Yield G | % Pf | Error Rate | Cluster Count | Cluster Count Pf | html_link |
|---------|----------|---------|------|------------|---------------|-------------------|-----------|
| 20260205_LH00160_0669_… | 94.60 | 10076.11 | | 0.19 | 40793587712 | 31681163264 | https://gatekeeper.example.com/LIFT/multiqc/…html |

- `Sample` and `_run_dir` columns from the TSV are replaced by the actual `run_dir`.
- `html_link` column contains the hosted report URL (clickable in the sheet).
- `% Pf` values of `"None"` are written as empty cells.

**Sheet2** — Read-level metrics (all runs' rows continuously appended):

| run_dir | Sample | Clusters (M) | Clusters PF (M) | Error Rate (%) | Intensity Cycle 1 | Aligned (%) | % >= Q30 | Occupied (%) | Projected Yield (Mb) | M Reads | M PF Reads | Yield (Mb) |
|---------|--------|--------------|-----------------|----------------|-------------------|-------------|----------|--------------|---------------------|---------|------------|------------|
| 20260205_… | Non-Indexed | 40793.59 | 31681.16 | 0.19 | 192.49 | 1.22 | 94.69 | 92.15 | 9506075.20 | 40793.59 | 31681.16 | 9506076.17 |
| 20260205_… | Read 1 | … | … | … | … | … | … | … | … | … | … | … |
| 20260205_… | Total | … | … | … | … | … | … | … | … | … | … | … |

- Each run appends ~6 rows (Non-Indexed, Read 1, Read 2 (I), Read 3 (I), Read 4, Total).
- `run_dir` column is prepended so rows can be filtered/grouped by run.

### 6.3 Implementation

The `update_google_sheet` task:

1. **SFTP read**: Opens an SFTP channel via `SSHHook(ssh_conn_id=datatransfer_bi2_conn)` and reads both TSV files from the remote `{run_dir}.sav_report.multiqc_data/` directory.
2. **Parse TSV**: Splits tab-separated values; pads short rows; handles `"None"` → empty.
3. **Authenticate**: Retrieves service-account credentials from the Airflow connection (`google_sheet_conn`). Supports both `keyfile_dict` (inline JSON in extras) and `key_path` (path to JSON file). Uses `google.oauth2.service_account.Credentials` + `gspread.authorize()`.
4. **Sheet1 append**: If the worksheet is empty, writes the header row first. Appends one row per run with `run_dir`, metric values, and `html_link`.
5. **Sheet2 append**: Same header initialization. Batch-appends all lane-level metric rows via `append_rows()`.

### 6.4 Config

- **Spreadsheet ID**: `LIFT_SAV_GOOGLE_SHEET_ID` (e.g. `1u7CQLzGPA-uCB4R24ZbpDLeVGCqnt_-u1YGLZD41dpA`).
- **Connection ID**: `LIFT_SAV_GOOGLE_SHEET_CONN_ID` (default `google_sheet_conn`). The Airflow connection must have `keyfile_dict` or `key_path` in extras pointing to the Google service-account JSON key.
- **Service account**: `LIFT_SAV_SERVICE_ACCOUNT_NAME` (e.g. `gsheet-agent@example-project.iam.gserviceaccount.com`). The sheet must be shared with this account (Editor access).

### 6.5 Dependencies

- **`gspread`**: Python client for Google Sheets API. Must be installed in the Airflow Docker image (e.g. via `_PIP_ADDITIONAL_REQUIREMENTS` or a custom image build).
- **`google-auth`**: Google authentication library (usually installed as a transitive dependency of Airflow Google providers).

### 6.6 Gsheet worker (Celery queue)

The `update_google_sheet` task uses **`gspread`**, which is not installed on the default worker. A dedicated worker **`airflow-worker-gsheet`** (in `docker-compose.yaml`) listens to the Celery queue **`gsheet`** and has `_PIP_ADDITIONAL_REQUIREMENTS_GSHEET` (default: `gspread google-auth`). The task is assigned `queue=_gsheet_queue()` (config: `LIFT_SAV_GSHEET_QUEUE`, default `gsheet`). Start the gsheet worker so this task runs on a host where gspread is available.

### 6.7 Sheet not updating – checklist

If the **sav_results** spreadsheet (sav-summary / lane-metrics-summary) is not getting new rows:

1. **Task running?** In Airflow UI, confirm **update_google_sheet** for the run is **success** (not queued/failed). If it’s queued, the **gsheet** worker may be down; run `docker compose up -d airflow-worker-gsheet`.
2. **Correct spreadsheet?** In task logs, check the line `update_google_sheet: run_dir=..., report_url=..., sheet_id=...`. The **sheet_id** must match the spreadsheet ID of “sav_results” (from the URL: `/d/<sheet_id>/edit`). Set `LIFT_SAV_GOOGLE_SHEET_ID` in `.env` to that ID.
3. **Credentials?** Connection `google_sheet_conn` (or `LIFT_SAV_GOOGLE_SHEET_CONN_ID`) must have valid Extra (e.g. `keyfile_dict` or full service account JSON). The service account must have **Editor** access on the spreadsheet.
4. **Empty source files?** If `multiqc_sav.txt` or `sav-lane-metrics-summary-table.txt` have no data rows, the task will succeed but append 0 rows. Check logs for `sav-summary: multiqc_sav.txt had no data rows` or `lane-metrics-summary: ... had no data rows`.
5. **Sheet names** in code are **sav-summary** and **lane-metrics-summary**; the spreadsheet must have worksheets with exactly those names (or they will be created on first run).

---

## 7. DAG structure (summary)

**Two DAGs**: (1) **Discovery DAG** (scheduled) – finds all run_dirs, updates table, triggers process for pending runs; (2) **Process DAG** (trigger-only) – runs MultiQC pipeline for one run_dir from conf.

### Discovery DAG (scheduled, e.g. `illumina_sav_run_discovery`)

| Task | Description |
|------|-------------|
| **ensure_table** | Create `novaseq_run_dir` table if not exists. |
| **init_table** | **If table does not exist or is empty**: list all CopyComplete.txt via SSH; insert all (run_dir, run_base, instrument, copy_complete_at) into table; then trigger MultiQC for all (build_trigger_requests + trigger_process). **If table has rows**: skip; proceed to discover_run_dirs. |
| **discover_run_dirs** | SSH: **list CopyComplete.txt** (not run_dirs); derive run_dir, run_base, instrument from path; push to XCom. Check DB and insert if missing (copy_complete_at set). Check multiqc_result; update multiqc_done_at. Runs without CopyComplete.txt are not in the discovery list (missing data). Do not overwrite multiqc_done_at/report_hosted_at once set. |
| **build_trigger_requests** | Select where multiqc_result does not exist and **multiqc not in progress** (`multiqc_done_at IS NULL`, `multiqc_started_at IS NULL`); build list of `{conf: {run_dir, run_base}}`. Skip where multiqc result exists or multiqc already running. (Runs without CopyComplete.txt are not in discovery list.) |
| **trigger_process** | TriggerDagRunOperator.expand: trigger Process DAG once per pending run_dir. |

### Process DAG (trigger-only, `illumina_sav_run_sharetable`)

| Task | Description |
|------|-------------|
| **ensure_table** | Create table if not exists (idempotent). |
| **mark_multiqc_running** | Set `multiqc_started_at = now()` for this (run_dir, run_base) so hourly discovery does not trigger the same run again while this Process DAG is running. |
| **check_copy_complete** | SSH (ssh_remote_server): verify `CopyComplete.txt`; set copy_complete_at in DB. |
| **copy_interop_and_xml** | SSH (ssh_remote_server): copy InterOp and *.xml to `/data/.../Multiqc_for_runs/{run_dir}`. |
| **multiqc_submit** / **multiqc_watch** / **copy_multiqc_results** | Submit MultiQC via SGE, wait for job, copy report/data from workspace to multiqc_base; set `multiqc_done_at`. |
| **fetch_report_to_local** | SFTP download `{run_dir}.sav_report.multiqc.html` from remote to `/opt/airflow/html/`. Store `report_hosted_at` and `report_url` in DB. The report is immediately accessible via `{base_url}/multiqc/{filename}`. |
| **update_google_sheet** | SFTP-read `multiqc_sav.txt` and `sav-lane-metrics-summary-table.txt` from remote. Authenticate via `google_sheet_conn` (service account). **Sheet1**: append one row (SAV summary + `html_link` to hosted report). **Sheet2**: batch-append lane-level metric rows with `run_dir` prefix. Uses `gspread` library. |
| **multiqc_clean_up** | Runs **after all process tasks succeed**. Removes the SGE job workspace on the remote host (XCom from multiqc_submit). Keeps remote disk from filling; runs last so fetch_report_to_local and update_google_sheet do not depend on the workspace. |
| **clear_multiqc_started_on_failure** | (Optional, or use on_failure_callback.) On DAG/task failure, set `multiqc_started_at = NULL` for this run_dir so the next discovery can retry. |

Optional: **notify** (e.g. Google Chat) when a run is fully processed.

---

## 8. Configuration and environment

- **Paths**: `LIFT_NOVASEQ_RUN_BASE` (e.g. `/lustre1/NovaseqX0?` – `?` expanded to 01, 02, 03, 04 for discovery), `LIFT_MULTIQC_FOR_RUNS_BASE` (`/data/shared/Pipeline/Multiqc_for_runs`). **Discovery**: `LIFT_NOVASEQ_DISCOVERY_SCHEDULE` (cron for discovery DAG; **default `0 * * * *` = every hour**). To avoid duplicate work while copy+multiqc is long-running, discovery selects only run_dirs where `multiqc_started_at IS NULL` (see §2.6). **MultiQC SAV**: `LIFT_MULTIQC_SAV_LANES` (comma-separated). Report filename: `{run_dir}.sav_report.multiqc.html`.
- **Report hosting**:
  - `LIFT_MULTIQC_LOCAL_HTML_DIR` (default `/opt/airflow/html`): local directory inside the container where reports are stored. Mounted via `docker-compose.yaml` (`./html:/opt/airflow/html`).
  - `LIFT_MULTIQC_REPORT_BASE_URL` (default derived from `AIRFLOW__WEBSERVER__BASE_URL` + `/multiqc`): public URL prefix for hosted reports. E.g. `https://gatekeeper.example.com/LIFT/multiqc`.
  - The `multiqc_static_plugin` (FastAPI) serves all `.html` files in the html directory at `{base_url}/multiqc/`.
- **SSH**: Use **ssh_remote_server** for listing run dirs, checking CopyComplete, and copying InterOp/XML (host with `/lustre1`). Use **datatransfer_conn** for running MultiQC (host with `/data`). Use **datatransfer_bi2_conn** for SFTP download of the report. Config: `LIFT_NOVASEQ_SSH_CONN_ID` (default `ssh_remote_server`), `LIFT_MULTIQC_CONNECTION_ID` (`datatransfer_bi2_conn`); timeouts via `LIFT_MULTIQC_SSH_TIMEOUT` etc.
- **DB**: Use existing `database.connection_id` for the run_dir registry table (`novaseq_run_dir`); DDL in the DAG (CREATE TABLE IF NOT EXISTS). Table records run_dirs that have CopyComplete.txt (discovery builds from CopyComplete.txt list only), with copy_complete_at, **multiqc_started_at** (in-progress guard for hourly cron), multiqc_done_at, **report_hosted_at**, and **report_url** for monitoring.
- **Google Sheets**:
  - `LIFT_SAV_GOOGLE_SHEET_ID` (spreadsheet ID, e.g. `1u7CQLzGPA-...`).
  - `LIFT_SAV_GOOGLE_SHEET_CONN_ID` (default `google_sheet_conn`): Airflow connection with `keyfile_dict` (JSON string) or `key_path` (file path) in extras.
  - `LIFT_SAV_SERVICE_ACCOUNT_NAME` (e.g. `gsheet-agent@example-project...`): the sheet must be shared with this account.
  - **Sheet1**: SAV summary from `multiqc_sav.txt` (run_dir, metrics, html_link). One row appended per run.
  - **Sheet2**: Lane metrics from `sav-lane-metrics-summary-table.txt` (run_dir, lane/read rows).
  - **Dependencies**: `gspread`, `google-auth` (add to Docker image or `_PIP_ADDITIONAL_REQUIREMENTS`).

---

## 9. Reference

- **DAG file**: `dags/Illumina_sav_run.sharetable_dag.py` defines both **Discovery DAG** (`illumina_sav_run_discovery`, scheduled) and **Process DAG** (`illumina_sav_run_sharetable`, trigger-only). Table `novaseq_run_dir` stores run_dirs that have CopyComplete.txt (discovery lists only those; no CopyComplete.txt = missing data), with copy_complete_at, multiqc_done_at, report_hosted_at, and report_url for monitoring and triggering.
- **Plugin**: `plugins/multiqc_static_plugin.py` serves HTML reports from `/opt/airflow/html/` at `{base_url}/multiqc/`. Registered as "HTML Reports" in the Airflow 3 Browse menu.
- **Docker**: `docker-compose.yaml` mounts `./html:/opt/airflow/html` into all Airflow containers (shared volume).
- **Existing patterns**: `dags/sample_sheet_sync_dag.py` (list run_dirs, SSH); `dags/order_info_scheduler_dag.py` (TriggerDagRunOperator.expand_kwargs); `utils.run_remote`, `SSHHook`, `DATATRANSFER_CONN_ID`.
- **Skills**: `.agents/skills/airflow-dag-patterns/SKILL.md`, `.agents/skills/postgresql-table-design/SKILL.md`.

This document is the development plan for the NovaSeq MultiQC + Local Hosting DAG. All content is in English. Implementation should follow the existing codebase patterns and the config approach described in `docs/order_delivery_implementation_plan.md`.
