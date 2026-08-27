# FLEX-seq Order Delivery SOP

> **Revision note (2026-07-15):** Updated to reflect the current DAG topology
> (`order_info_scheduler` → `flex_seq_poller` → `flex_seq_delivery`) and the new
> **nf-core analysis** + **MultiQC → LIMS** stages. Sections marked _🆕 New_ were added
> in this revision; polish/format in Claude cowork as needed.

## PURPOSE

This document describes the operational procedure for the FLEX-seq order delivery Airflow pipeline.
The system automatically detects completed FLEX-seq service orders (`ord_grde_nm` starting with
"FLEX", e.g. FLEX, FLEX-seq) from the Acme API, resolves FASTQ file paths from sample sheets,
and delivers them to a customer FTP account. For orders whose service type maps to an **nf-core
analysis pipeline** (RNA-seq, metagenomics), the system additionally runs that pipeline on the HPC
cluster, delivers the zipped analysis results alongside the FASTQs, and registers the MultiQC report
in LIMS. Upon completion, a delivery summary is posted to a configured Google Chat space and a row is
written to the FLEX tracking Google Sheet.

## PROCEDURE

### DAG Overview

| DAG                     | Schedule           | Role                                                                          |
| ----------------------- | ------------------ | ----------------------------------------------------------------------------- |
| `order_info_scheduler`  | Hourly ETL         | Polls the Acme API, populates `order_level_deliverables_info` and marks completed FLEX orders `status = 'ready'`. |
| `flex_seq_poller`       | Every 5 minutes    | Polls `order_level_deliverables_info` for ready FLEX orders and triggers delivery. |
| `flex_seq_delivery`     | Triggered (no schedule) | Per-order delivery: FASTQ resolution → FTP delivery → verification → notification, plus the **nf-core analysis** and **MultiQC → LIMS** branch. |

### System Overview

The pipeline is split into three stages:

1. **`order_info_scheduler`** (hourly) — the ETL/ingest stage. It polls the Acme API for active
   orders, checks experiment completion (`libCnt == cancelCnt + yieldPassCnt`), and for completed
   FLEX-seq service orders upserts full metadata into `order_level_deliverables_info` with
   `status = 'ready'`. It also syncs sample sheets into `sample_sheet_for_delivery`.
2. **`flex_seq_poller`** (every 5 minutes) — the dispatch stage. It selects FLEX orders that are
   `status = 'ready'` **and** already have rows in `sample_sheet_for_delivery`, flips them to
   `status = 'triggered'`, and triggers one `flex_seq_delivery` run per order with
   `run_id = {order_id}_{YYYY-MM-DD}` (ET timezone).
3. **`flex_seq_delivery`** (triggered) — the delivery stage. It resolves FASTQ paths, validates the
   deliverables, runs the nf-core analysis pipeline (when the order's service type maps to one),
   delivers the FASTQs and the analysis zip over FTP, verifies file sizes, notifies Google Chat,
   updates the tracking sheet, and submits the MultiQC report to LIMS.

Only orders where `libCnt == cancelCnt + yieldPassCnt` (experiment fully complete) are marked ready.
Orders with `ord_grde_nm` starting with "FLEX" (case-insensitive) are routed through this pipeline.

### Why the poller gates on the sample sheet

`flex_seq_poller` will **not** trigger an order that is `status = 'ready'` until
`sample_sheet_for_delivery` has rows for it. `status = 'ready'` alone does not guarantee that the
sample-sheet sync has run yet — triggering early would make `resolve_fastq_paths` /
`get_worksheet_data` see 0 rows and fail `validate_lib_count` (`lib_id_count = 0 != yield_pass_cnt`).
An order without a sheet is simply left for the next 5-minute poll, once the sync has inserted it.

---

## Processing Steps

### Scheduler DAG (`order_info_scheduler`)

- **get_active_orders** — Calls the Acme API (`getAnalysisListOrd`) to fetch all active orders.
  Upserts into the `active_orders` table. Returns only orders with
  `parsing_status IN ('pending', 'incomplete')`.
- **get_order_details_and_upsert_orders** — For each processable order, calls `getAnalysisListDetails`
  (parallel, up to `LIFT_ACTIVE_ORDERS_MAX_WORKERS` workers). Checks experiment completion
  (`libCnt == cancelCnt + yieldPassCnt`). For complete FLEX-seq service orders: upserts metadata
  (including `applion_type_nm`) into `order_level_deliverables_info` with `status = 'ready'`.
  Incomplete orders → `parsing_status = 'incomplete'` (retried next run).
- **sync_sample_sheet_for_delivery** — Via `ssh_remote_server`, discovers `*Directory_*.csv` sample
  sheets under `/shared/Pipeline/SampleSheets`, filters rows to orders present in
  `order_level_deliverables_info`, and upserts into `sample_sheet_for_delivery` (enriched columns
  `fq1`, `fq2`, `smpl_id`, `lib_id` are preserved on conflict).

### Poller DAG (`flex_seq_poller`)

- **poll_flex_seq_orders** — Selects orders where `UPPER(ord_grde_nm) LIKE 'FLEX%'` **and**
  `status = 'ready'` **and** `EXISTS` rows in `sample_sheet_for_delivery`, ordered by `ready_at`.
  Flips each to `status = 'triggered'` and returns one trigger item per order:
  `{trigger_run_id: "{order_id}_{YYYY-MM-DD}", conf: {order_id}}`.
- **trigger_delivery** — `TriggerDagRunOperator` (dynamically mapped via `expand_kwargs`). Triggers
  `flex_seq_delivery` once per order. `skip_when_already_exists=True` prevents duplicate runs for the
  same `run_id` on the same date.

### Delivery DAG (`flex_seq_delivery`)

Run ID format: `{order_id}_{YYYY-MM-DD}`.

**Task graph:**

```
prepare
  └─▶ resolve_fastq_paths
         ├─▶ check_deliverables ───────────────┐
         ├─▶ resolve_delivery_method ──────────┤
         ├─▶ get_worksheet_data                │
         │     └─▶ validate_lib_count ─────────┤
         └─▶ collect_fastq_deliverables        │
                └─▶ nfcore_resolve             │   🆕 nf-core analysis branch
                      └─▶ nfcore_samplesheet ▶ nfcore_run ▶ nfcore_zip ▶ nfcore_clean_up
                          (single dynamically-mapped chain: one instance for the selected
                           pipeline; empty → whole chain skipped)
                                                     (nfcore_zip) │
                                                                  ▼
                     [check, resolve, validate] ────────────▶ ftp  (delivers FASTQs + analysis zip)
                                                                  └─▶ verify_file_sizes
                                                                        ├─▶ notify_google_chat ▶ update_fast_google_sheet
                                                                        └─▶ multiqc_lims  🆕 (MultiQC → LIMS)
init_fast_google_sheet ─────────────────────────────────────────────────▶ update_fast_google_sheet
```

- **prepare** — Reads `order_id` from the trigger conf. Sets
  `status = 'delivery_triggered'`, `dag_run_id`, `triggered_dag_id` in
  `order_level_deliverables_info`. Pushes values to XCom.
- **resolve_fastq_paths** — Queries `sample_sheet_for_delivery` for rows where `project = order_id`.
  Resolves `fq1`, `fq2`, and `library_layout` per row via `ssh_remote_server` by searching under
  `/data/shared/Pipeline`. Persists resolved paths back into `sample_sheet_for_delivery`.
- **check_deliverables** — Checks that the deliverables directory
  `/data/shared/Analysis/Project/{order_id}` exists (non-blocking).
- **resolve_delivery_method** — FLEX orders short-circuit to `delivery_method = 'ftp'`.
- **get_worksheet_data** — For each library, calls `getWorksheetData` to retrieve `smpl_id` /
  `lib_id`; updates `sample_sheet_for_delivery` in place.
- **validate_lib_count** — Counts distinct `lib_id` values vs `yield_pass_cnt`. Raises if they do not
  match.
- **collect_fastq_deliverables** — Collects `fq1`/`fq2` paths, verifies file existence via SSH,
  pushes the `fastq_deliverables` list and aggregate stats to XCom. This task is also the entry
  point into the nf-core branch.
- **ftp** — FTP delivery. Delivers the FASTQ files (cat-merging PASS lanes by `smpl_id`) **and the
  nf-core analysis zip** (received from `nfcore_zip`) to the customer FTP account.
  Uses `trigger_rule = "none_failed_min_one_success"` because it sits downstream of the nf-core
  branch, whose sibling tasks are skipped when no pipeline matches. FTP base path is configurable via
  `LIFT_FTP_BASE_PATH`.
- **verify_file_sizes** — Compares source file sizes against destination file sizes on the FTP
  server. Reports missing files and size mismatches. Result consumed by `notify_google_chat`.
- **notify_google_chat** — Sends a Cards v2 summary to the configured Google Chat webhook. Retries up
  to 3 times on HTTP 429.
- **update_fast_google_sheet** / **init_fast_google_sheet** — Initializes the FLEX tracking worksheet
  (headers) if missing, then writes/updates the order's delivery row.

---

## 🆕 nf-core Analysis Pipelines

Some FLEX-seq orders carry an analysis service type (`applion_type_nm`) that maps to an nf-core
pipeline. When it does, `flex_seq_delivery` runs that pipeline on the HPC cluster between FASTQ
collection and FTP delivery, so the customer receives the analysis results together with their raw
FASTQs.

### Supported pipelines

| `applion_type_nm`               | Pipeline      | Status      |
| ------------------------------- | ------------- | ----------- |
| `Transcriptome Resequencing`    | `rnaseq`      | COMPLETED — validated end-to-end |
| `Metagenome Shotgun Sequencing` | `taxprofiler` | COMPLETED — validated end-to-end |

The mapping lives in `APPLION_TYPE_PIPELINE` (`plugins/lift_nfcore_common.py`). Orders whose
`applion_type_nm` is not in this map skip the entire nf-core branch (FASTQ-only delivery).

### Branch tasks (single dynamically-mapped chain)

The branch is wired as **one** dynamically-mapped chain, so the DAG graph always shows a single chain
no matter how many pipelines are supported (adding a pipeline is a one-line map entry, never a new
task):

- **nfcore_resolve** — Reads the order's `applion_type_nm` from `order_level_deliverables_info` and
  returns `[{"pipeline": <name>}]`, or `[]` to skip. Every downstream task `.expand()`s over this
  list, so one element runs exactly one pipeline and an empty list marks the whole chain skipped.
- **nfcore_samplesheet** — Builds the pipeline-specific input samplesheet from the resolved FASTQ
  rows and writes it to the order directory on shared storage
  (`/data/shared/Analysis/Project/{order_id}/lift_{pipeline}_samplesheet.csv`) so SGE compute nodes
  can read it.
- **nfcore_run** — Submits the Nextflow **head** as a single SGE job on `low.q`, **monitors** it to
  completion, and **verifies** success — all in one task. Nextflow itself fans child task jobs out to
  `bi.q` via the staged `conf/hpc_sge.config`. On error, the task's `retries` re-submit the head with
  `-resume` (reusing cached work). Each attempt uses a per-attempt Nextflow run name
  (`nfc_{pipeline}_{order_id}_t{try_number}`) and clears any orphaned head from a prior attempt
  (`qdel`) before resubmitting.
- **nfcore_zip** — Zips `lift_results/` on the cluster to `lift_results_{order_id}.zip` and hands the
  path to the `ftp` task for delivery.
- **nfcore_clean_up** — Removes the head's SGE workspace after the zip is built. On failure the
  workspace is preserved for debugging (default `all_success` trigger rule).

### Offline execution model

nf-core runs **fully offline** — it never touches the network at run time
(`NXF_OFFLINE='true'`). Pipelines, Singularity images, genome references, and the Nextflow plugin
home are staged offline by the `nf_core_offline` repo:

| Resource                              | Path                                                                 |
| ------------------------------------- | -------------------------------------------------------------------- |
| Pipelines + images + genomes          | `/data/shared/Tools/nfcore_offline` (`pipelines/`, `singularity/`, `genomes/`, `.nextflow_home/`) |
| `nf_core_offline` repo + HPC config   | `/data/shared/BI_Analysis/bi2/nf-core/resources/nf_core_offline` (`conf/hpc_sge.config`) |
| Conda env (Nextflow ≥ 25.10.6 + JDK17)| `nf_lift` |

> **HPC note:** `ssh_remote_server` lands on `lims02`, the SGE submit/login host, which has **no**
> Singularity. The Nextflow head is therefore `qsub`bed to a compute node (`low.q`), where Singularity
> is available; the head then submits its own child jobs to `bi.q`.

---

## 🆕 MultiQC Report → LIMS

After the delivery is verified, `flex_seq_delivery` registers the order's MultiQC report in LIMS so
it is viewable from the LIMS UI.

- **multiqc_lims** (`submit_multiqc_to_lims`) — Runs once per order, downstream of
  `verify_file_sizes`. It:
  1. Finds the MultiQC HTML under `{order_dir}/lift_results/multiqc` (recurses, because **rnaseq**
     nests the report under the aligner subdir `multiqc/star_salmon/` while **taxprofiler** writes it
     directly under `multiqc/`).
  2. Copies it to the LIMS Reports directory as `{order_id}.{dag_id}.lift.multiqc.html`.
  3. Registers it in LIMS as a viewable URL via the `uploadAnalysisWorkReportUrl` API.
- **Skips** when no analysis ran (the nf-core chain was skipped → no MultiQC report exists).
- **CI orders** (`order_id` starting with `CI_`) skip the LIMS upload entirely, so integration tests
  never POST a fake order to the real LIMS API.

### Two-path report submission (do not collapse)

The LIMS upload uses **two different paths for the same file** — this is intentional because the LIMS
API is quirky:

| Path                | Value (default)                         | Meaning                                                                 |
| ------------------- | --------------------------------------- | ----------------------------------------------------------------------- |
| **Physical copy**   | `/data/Reports` (`LIFT_REPORT_BASE_PATH`) | Real, world-writable dir on `lims02` where LIMS actually reads report files. |
| **API `filePath`**  | `/data/lims3_data_real/bi/Reports` (`LIFT_LIMS_REPORT_DIR`) | A path that is *fictional* on `lims02`; the LIMS backend resolves this mount point to the physical file. The API only registers a report when `filePath` starts with this exact prefix, so it is sent verbatim. |

Defaults are correct — override only via `.env`.

---

## File Paths and Locations

| Resource                | Path                                                          |
| ----------------------- | ------------------------------------------------------------ |
| Sample sheets (Arca)    | `/shared/Pipeline/SampleSheets/{run_dir}/*Directory_*.csv`  |
| FASTQ source            | `/data/shared/Pipeline/{subdir}/{run_dir}/`                |
| Deliverables root       | `/data/shared/Analysis/Project/{order_id}/`                |
| nf-core results         | `/data/shared/Analysis/Project/{order_id}/lift_results/`   |
| nf-core input sheet     | `/data/shared/Analysis/Project/{order_id}/lift_{pipeline}_samplesheet.csv` |
| Analysis zip            | `/data/shared/Analysis/Project/{order_id}/lift_results_{order_id}.zip` |
| MultiQC report          | `.../lift_results/multiqc/[<aligner>/]multiqc_report.html`   |
| FTP destination         | `{LIFT_FTP_BASE_PATH}/{order_id}/`                           |
| nf-core offline store   | `/data/shared/Tools/nfcore_offline`                        |

---

## Database Tables

### `active_orders`

Tracks all orders ever seen from the Acme API.

| Column           | Type              | Description                                     |
| ---------------- | ----------------- | ----------------------------------------------- |
| `order_id`       | VARCHAR(255) PK   | Acme order number (e.g. AN00000019)         |
| `app_code`       | VARCHAR(32)       | Application code from API                        |
| `parsing_status` | VARCHAR(32)       | Lifecycle state (`pending`/`incomplete`/`ready`/`triggered`) |
| `first_seen_at`  | TIMESTAMPTZ       | When first inserted                             |
| `last_seen_at`   | TIMESTAMPTZ       | Updated on every scheduler run                  |

### `order_level_deliverables_info`

One row per order. Stores full Acme metadata and delivery state.

| Column                                | Description                                                        |
| ------------------------------------- | ----------------------------------------------------------------- |
| `order_id` (PK)                       | Order ID                                                          |
| `ord_grde_nm`                         | Order grade name (e.g. FLEX-seq)                                  |
| `applion_type_nm` 🆕                   | Service/analysis type — maps to an nf-core pipeline (e.g. `Transcriptome Resequencing` → rnaseq) |
| `lib_cnt` / `cancel_cnt` / `yield_pass_cnt` | Experiment completion counters                              |
| `email1`                              | Customer email — used as FTP account                             |
| `status`                              | `ready` → `triggered` → `delivery_triggered`                     |
| `ready_at`                            | When the order was marked ready (poller ordering key)            |
| `dag_run_id` / `triggered_dag_id`     | Run ID and DAG ID of the triggered `flex_seq_delivery`           |

### `sample_sheet_for_delivery`

Per-library rows from sample-sheet CSVs, filtered to orders in `order_level_deliverables_info`.

| Column               | Description                                             |
| -------------------- | ------------------------------------------------------- |
| `unique_key`         | UK — from sample sheet                                  |
| `project`            | Order ID                                                |
| `run_dir`            | Sequencing run directory name                           |
| `fq1` / `fq2`        | Resolved FASTQ paths (set by `resolve_fastq_paths`)     |
| `library_layout`     | PAIRED or SINGLE                                         |
| `smpl_id` / `lib_id` | Enriched by `get_worksheet_data`                        |
| `confirm_status`     | PASS/FAIL from confirm.txt                              |

---

## Configuration

### Environment Variables (`.env`)

| Variable                              | Default                              | Description                                        |
| ------------------------------------- | ------------------------------------ | -------------------------------------------------- |
| `LIFT_ACTIVE_ORDERS_API_KEY`          | (required)                           | Acme API key                                   |
| `LIFT_ACTIVE_ORDERS_MAX_WORKERS`      | `4`                                  | Parallel API fetch workers                         |
| `LIFT_SAMPLE_SHEET_BASE`              | `/shared/Pipeline/SampleSheets`     | Base path for sample-sheet discovery               |
| `LIFT_SAMPLE_SHEET_FASTQ_BASE`        | `/data/shared/Pipeline`            | Base path for FASTQ resolution                     |
| `LIFT_FTP_BASE_PATH`                  | (configurable)                       | FTP root directory for customer delivery           |
| `LIFT_FAST_DELIVER_TIMEOUT`           | `14400`                              | FTP cat-merge timeout in seconds (4 hours)         |
| `LIFT_FAST_DELIVER_GCHAT_WEBHOOK_CONN_ID` | `gchat_webhook`                  | Airflow connection ID for Google Chat              |
| **nf-core** 🆕                        |                                      |                                                    |
| `nfcore.pipeline_store`               | `/data/shared/Tools/nfcore_offline` | Offline pipelines + Singularity images + genomes  |
| `nfcore.staged_repo_root`             | `/data/shared/BI_Analysis/bi2/nf-core/resources/nf_core_offline` | `conf/hpc_sge.config` location |
| `nfcore.conda_env`                    | `nf_lift`                            | Conda env (Nextflow + JDK17) for the head          |
| `nfcore.nxf_ver`                      | `25.10.6`                            | Staged Nextflow framework version                  |
| `nfcore.results_base`                 | `/data/shared/Analysis/Project`    | Base for `{order_id}/lift_results`                 |
| `nfcore.head_queue`                   | `low.q`                              | SGE queue for the Nextflow head job                |
| `nfcore.run_retries`                  | `2`                                  | `nfcore_run` retries (re-submit with `-resume`)    |
| `nfcore.pool`                         | `default_pool`                       | Airflow pool bounding concurrent nf-core runs      |
| **LIMS report** 🆕                    |                                      |                                                    |
| `LIFT_REPORT_BASE_PATH`               | `/data/Reports`                      | Physical copy dir on lims02 (LIMS reads here)   |
| `LIFT_LIMS_REPORT_DIR`                | `/data/lims3_data_real/bi/Reports`   | API `filePath` prefix (LIMS backend view)          |

### Airflow Connections

| Connection ID       | Type       | Used For                                                                 |
| ------------------- | ---------- | ------------------------------------------------------------------------ |
| `ssh_remote_server` | SSH        | Sample-sheet discovery, FASTQ resolution, **nf-core SGE submit/monitor, MultiQC copy + LIMS API** |
| `datatransfer_conn` | SSH        | FTP cat-merge delivery, file-size verification                           |
| `gchat_webhook`     | HTTP       | Google Chat delivery summary notification                                |
| `prod_db_conn`      | PostgreSQL | `active_orders`, `order_level_deliverables_info`, `sample_sheet_for_delivery` |

> `ssh_remote_server` reaches `/lustre1` + `/shared` and the SGE cluster; `datatransfer_conn` reaches
> `/shared` only, plus the internet. Never use `datatransfer_conn` for `/lustre1` paths.

---

## Operation Guide

### Airflow UI Overview

Access the Airflow web interface at `https://gatekeeper.example.com/LIFT/` (Acme VPN required). In the
DAGs list, locate `order_info_scheduler`, `flex_seq_poller`, and `flex_seq_delivery`.

Grid view color legend: **Green** = success, **red** = failed, **sky blue** = running, **grey** =
no status, **pink** = skipped.

Each `flex_seq_delivery` run is identified by its run ID (e.g. `AN00028752_2026-04-16`). Click any task
instance in the grid to view its details (Logs tab, Clear Task Instance button, Mark Task Instance
as… button).

### Retrying a Failed Task

1. In the grid view, click the failed task instance (red square) to open the task detail panel.
2. Click the **Logs** tab to review the error. Common failures: SSH connection timeout, disk space,
   MultiQC/Nextflow command errors. Resolve the underlying issue if applicable.
3. Click **Clear Task Instance**. For most retries, check **Past** and **Downstream** so the failed
   task and all subsequent tasks re-run in order.

Alternatively, use **Mark Task Instance as… → Success** to skip a non-critical failed task.

> **nf-core note:** `nfcore_run` already retries automatically (`nfcore.run_retries`, default 2),
> re-submitting the Nextflow head with `-resume` so cached work is reused. Before manually clearing
> it, check the head log at the SGE workspace `stdout.log` — a still-running head is `qdel`led and
> re-submitted safely on retry.

### Triggering a Single Run Manually

1. Navigate to the DAG page (`flex_seq_poller` or `flex_seq_delivery`).
2. Click **Trigger DAG** (play icon).
3. Select **Single Run**. For `flex_seq_delivery`, provide the configuration JSON:

```json
{"order_id": "ANxxxxxxxx"}
```

> The delivery DAG reads `order_id` from the conf; the rest of the order context (grade, service
> type, email, counters) is looked up from `order_level_deliverables_info`.

### Running a Backfill

Backfill reprocesses runs across a date range (e.g. after a pipeline fix).

1. **Trigger DAG → Backfill** tab.
2. Set the **Date Range** (From / To), pick a **Reprocess Behavior** (Missing / Missing and Errored /
   All Runs), and a reasonable **Max Active Runs** (e.g. 5) to avoid overloading the cluster.
3. Click **Run Backfill**. Monitor progress in the **DAG Runs** tab; view history in the **Backfills**
   tab.

### Viewing Mapped Task Instances

`trigger_delivery` (poller) and the nf-core chain (`nfcore_*`) are dynamically mapped. Click the task
in the grid view to see each mapped instance and its status (Success / Skipped / Failed). Skipped
`nfcore_*` instances mean the order's `applion_type_nm` did not map to a pipeline (FASTQ-only
delivery).

---

## Output

For each completed FLEX-seq order, the system produces:

- **FASTQ files** delivered to the customer FTP account at `{LIFT_FTP_BASE_PATH}/{order_id}/`.
- **nf-core analysis zip** 🆕 (`lift_results_{order_id}.zip`) delivered alongside the FASTQs, when
  the order's service type maps to a pipeline.
- **MultiQC report** 🆕 registered in LIMS as a viewable URL (`{order_id}.{dag_id}.lift.multiqc.html`).
- **Google Chat card** posted to the configured webhook with FTP account, path, file count, and
  Airflow run link.
- **FLEX tracking sheet row** written/updated with the order's delivery status.
- **Database record** in `order_level_deliverables_info` with `status = 'delivery_triggered'` and
  `dag_run_id`.

---

## Project Members

| Role     | Name        |
| -------- | ----------- |
| Owner    | Wonjun Lim  |
| Operator | Platform Operator   |

---

PREPARED BY: Wonjun Lim  
APPROVED BY: _________________________________________  _______________________  
Laboratory Administrative Director / Date

_________________________________________  _______________________  
Laboratory Medical Director / Date

Original Date: 2026-04-16  
Revised: 2026-07-15
