# LIFT Platform — Standard Operating Procedure

**Document type:** Standard Operating Procedure (SOP)
**System:** LIFT (Laboratory Integration and Flow Transmitter)
**Scope:** Whole-platform overview — order ingestion, delivery, analysis, and reporting
**Related SOP:** *FLEX-seq Order Delivery SOP* (this document supersedes and generalizes it)

---

## 1. PURPOSE

This document describes the operational procedure for **LIFT** — an Apache Airflow 3 based
bioinformatics pipeline orchestration platform used at Acme to process, QC, analyze, and
deliver NGS data.

LIFT automatically detects completed service orders from the Acme API, resolves FASTQ /
BCL / analysis deliverables from sample sheets and HPC storage, optionally runs analysis
pipelines (nf-core, Ultima DeepVariant), and delivers the results to the customer over the
appropriate channel (FTP, AWS S3, GCP, Globus). Delivery summaries are posted to Google Chat,
QC reports are submitted to LIMS, and MultiQC reports are published.

The original *FLEX-seq Order Delivery SOP* covered a single delivery path
(`order_info_scheduler` → `order_delivery_triggerer`). That path has since been **superseded**
by an event-driven, per-product architecture. This SOP describes the platform as it runs today.

---

## 2. SYSTEM OVERVIEW

### 2.1 Deployment

LIFT runs as a Dockerized Airflow 3 deployment (CeleryExecutor + PostgreSQL + Redis) with
SSH-based remote execution on the HPC (SGE) cluster. Two independent clones of the same
repository run side by side on the same host:

| Deployment | Path | Branch | Web UI | Purpose |
|---|---|---|---|---|
| **Production** | `/home/airflow/LIFT` | `main` | `http://localhost:8081/LIFT` | Live deployment |
| **Development** | `/home/airflow/LIFT_dev` | feature branches | `http://localhost:8091` | CI/CD + new feature work |

The code is identical between the two stacks; the only difference is each clone's gitignored
`.env` (ports, base URLs, DB ports). Production is also reachable at
`https://gatekeeper.example.com/LIFT/` (Acme VPN required).

### 2.2 Architecture at a glance

LIFT is organized around a **poller → delivery/analysis** pattern:

1. **Ingestion (ETL).** `order_info_scheduler` polls the Acme API on a schedule, records
   every order in `active_orders`, checks experiment completion, and upserts complete orders
   into `order_level_deliverables_info`. It also syncs sample-sheet CSVs into
   `sample_sheet_for_delivery`.
2. **Routing (pollers).** Lightweight poller DAGs run every 5 minutes, each scoped to one
   product line. They pick up orders with `status='ready'` in the DB and trigger the matching
   delivery/analysis DAG with `run_id = {order_id}_{date}`.
3. **Delivery / analysis.** Per-product DAGs resolve deliverables, optionally run analysis
   pipelines on the HPC, verify file sizes, deliver over the customer's channel, notify Google
   Chat, and submit reports to LIMS.

### 2.3 SSH connections (critical)

| Connection ID | Access | Use for |
|---|---|---|
| `ssh_remote_server` | `/lustre1` + `/shared`, SGE submit host (`lims02`) | BCL/NovaSeq runs, SGE jobs, sample-sheet discovery, FASTQ path resolution, nf-core offline runs, LIMS report copy |
| `datatransfer_conn` | `/shared` only, internet | FTP cat-merge delivery, S3, `verify_file_sizes` |

> **Never use `datatransfer_conn` for `/lustre1` paths.** `ssh_remote_server` lands on
> `lims02` (SGE submit/login host) which has **no docker/singularity** — containerized work
> (e.g. Nextflow with singularity) must be `qsub`'d to an HPC compute node.

---

## 3. DAG OVERVIEW

LIFT is composed of the following DAGs (in `dags/`). Pollers are scheduled; delivery/analysis
DAGs are trigger-only (`schedule=None`).

| DAG (`dag_id`) | Schedule | Role | Status |
|---|---|---|---|
| `order_info_scheduler` | `*/30 * * * *` | Ingestion ETL: poll API → upsert orders → sync sample sheets | **Active** |
| `flex_seq_poller` | `*/5 * * * *` | Routes FLEX-family `ready` orders → `flex_seq_delivery` | Active |
| `rol_order_poller` | `*/5 * * * *` | Routes `app_code='ROL'` `ready` orders → `ILMN_raw_data_only_delivery` | Active |
| `wgs_order_poller` | `*/5 * * * *` | Routes `app_code='WGR'` raw-data `ready` orders → `ILMN_raw_data_only_delivery` | Active |
| `flex_seq_delivery` | trigger-only | FASTQ (+ optional nf-core analysis) delivery to FTP for FLEX orders | **Active (primary FLEX path)** |
| `ILMN_raw_data_only_delivery` | trigger-only | Illumina raw-data-only (FASTQ/BCL/SAV) delivery, multi-channel | Active |
| `ultima_dv_analysis_delivery` | trigger-only | Ultima DeepVariant analysis on S3 + multi-channel delivery | In development |
| `illumina_sav_run_discovery` | scheduled | Discovers NovaSeq runs, maintains registry, triggers ShareTable | **Completed** |
| `illumina_sav_run_sharetable` | trigger-only | Runs SAV MultiQC, hosts report, updates Google Sheet | **Completed — do not edit** |
| `ci_failure_probe` | trigger-only | CI-only: always-fails task to test the failure notifier | CI utility |
| `order_delivery_triggerer` | trigger-only | Legacy generic delivery triggerer | **Deactivated (2026-07-13)** — superseded by `flex_seq_delivery` |

### 3.1 DAG descriptions

**`order_info_scheduler`** — Hourly-style ETL (runs every 30 min). Steps: (1) `get_active_orders`
polls the Acme API and upserts into `active_orders`; (2) `get_order_details_and_upsert_orders`
fetches per-order details in parallel, checks experiment completion
(`libCnt == cancelCnt + yieldPassCnt`), and upserts complete orders into
`order_level_deliverables_info` with `status='ready'`; (3) `sync_sample_sheet_for_delivery`
fetches `*Directory_*.csv` sample sheets via `ssh_remote_server` and upserts matching rows into
`sample_sheet_for_delivery` (enriched columns preserved on conflict). `lib_resl_rsn_nm` on the
order record drives the eventual delivery method (sFTP→ftp, Google→gcp, AWS→aws, Globus→globus).

**`flex_seq_poller`** — Every 5 minutes, polls `order_level_deliverables_info` for FLEX-family
orders (`ord_grde_nm` starting with `FLEX`) with `status='ready'` and triggers `flex_seq_delivery`
with `run_id = {order_id}_{date}`. An `EXISTS` gate ensures the sample sheet is populated before
triggering (prevents a poller/sample-sheet race).

**`rol_order_poller`** — Every 5 minutes, polls for `app_code='ROL'` orders with `status='ready'`
and triggers `ILMN_raw_data_only_delivery`.

**`wgs_order_poller`** — Every 5 minutes, polls for `app_code='WGR'` orders with
`anly_info_nm='[Raw data only] Raw data'` and `status='ready'`, and triggers
`ILMN_raw_data_only_delivery`.

**`flex_seq_delivery`** — Primary FLEX-seq delivery DAG (triggered by `flex_seq_poller` or manual
conf). Resolves FASTQ paths, validates library count, and delivers FASTQs to the customer's FTP
account. If the order carries an `applion_type_nm` mapped to an nf-core pipeline, a single
dynamically-mapped chain (`nfcore_resolve → nfcore_samplesheet → nfcore_run → nfcore_zip →
nfcore_clean_up`) runs that pipeline on the HPC and delivers the analysis zip alongside the
FASTQs. On success: `verify_file_sizes` → `notify_google_chat` → `update_fast_google_sheet`, and
`multiqc_lims` submits the MultiQC report to LIMS. (`nfcore_run` submits, monitors, and verifies
the Nextflow head job in one task; retries re-submit with `-resume`.)

**`ILMN_raw_data_only_delivery`** — Illumina raw-data-only delivery (replaces the former
`wgs_order_delivery`); triggered for `NovaSeqX` orders with `anly_info_nm='[Raw data only] Raw
data'` that are **not** FLEX. Full pipeline: resolve FASTQ paths → collect deliverables →
validate → prepare BCL/SAV/Undetermined/demux-summary deliverables → cat-merge PASS lanes →
SGE jobs (SQS size check + FastQC + report) → operator approval (HITL) → upload report to LIMS →
`branch_transfer_method` routes to `aws | gcp | globus | ftp` → `verify_file_sizes` →
`notify_google_chat`.

**`ultima_dv_analysis_delivery`** — Ultima DeepVariant analysis + delivery (triggered by
`ULTIMA_DV_ASSET` or manual conf `{"order_number": ...}`). Per-sample `samtools` pipeline →
S3 upload → launch DeepVariant → monitor runs → download results → `verify_file_sizes` →
delete S3 data → route to `ftp | aws | gcp | globus` → verify → notify. (In development.)

**`illumina_sav_run_discovery` / `illumina_sav_run_sharetable`** — SAV Run ShareTable pair.
Discovery (scheduled) lists `CopyComplete.txt` under NovaSeq run bases via SSH, maintains the
`novaseq_run_dir` registry, and triggers the Process DAG for unprocessed runs. Process
(trigger-only) copies InterOp/XML, runs MultiQC with SAV lane config, fetches the HTML report to
the Airflow server (hosted via the MultiQC static plugin), and writes the report link to a Google
Sheet. **Completed — `Illumina_sav_run.sharetable_dag.py` must not be edited.**

**`ci_failure_probe`** — CI-only DAG with a single always-failing task, triggered by the
integration test to verify the DAG-failure notifier posts a Google Chat alert. Not scheduled.

**`order_delivery_triggerer`** — Legacy generic per-order delivery triggerer.
**Deactivated 2026-07-13** (`is_paused_upon_creation=True`); superseded by `flex_seq_delivery`.
Kept for reference; do not build new work on it.

---

## 4. PROCEDURE (end-to-end flow)

1. **Ingestion.** `order_info_scheduler` (every 30 min) records orders in `active_orders`,
   upserts complete orders into `order_level_deliverables_info` (`status='ready'`), and syncs
   sample sheets into `sample_sheet_for_delivery`.
2. **Routing.** The relevant poller (`flex_seq_poller` / `rol_order_poller` / `wgs_order_poller`,
   every 5 min) picks up `ready` orders for its product line and triggers the matching
   delivery/analysis DAG with `run_id = {order_id}_{date}`.
3. **Resolution.** The delivery DAG resolves FASTQ/BCL paths via SSH, enriches the sample sheet
   with `smpl_id`/`lib_id` (getWorksheetData API), and validates the library count against
   `yield_pass_cnt`.
4. **Analysis (optional).** For orders mapped to an nf-core pipeline or Ultima DeepVariant, the
   analysis chain runs on the HPC/S3 and produces a deliverable zip / VCFs.
5. **Delivery.** Deliverables are transferred over the customer's channel
   (`ftp | aws | gcp | globus`); `verify_file_sizes` compares source vs destination.
6. **Notification & reporting.** `notify_google_chat` posts a Cards v2 summary; QC/MultiQC
   reports are submitted to LIMS; SAV reports are published to a Google Sheet.

---

## 5. FILE PATHS AND LOCATIONS

| Resource | Path |
|---|---|
| Sample sheets (Arca) | `/shared/Pipeline/SampleSheets/{run_dir}/*Directory_*.csv` |
| FASTQ source | `/data/shared/Pipeline/{subdir}/{run_dir}/` |
| Deliverables root | `/data/shared/Analysis/Project/{order_id}/` |
| FTP destination | `{LIFT_FTP_BASE_PATH}/{order_id}/` |
| nf-core offline store (pipelines, Singularity images, genomes) | `/data/shared/Tools/nfcore_offline` |
| nf-core offline repo + HPC SGE config | `/data/shared/BI_Analysis/bi2/nf-core/resources/nf_core_offline` |
| LIMS physical report dir (world-writable) | `/data/Reports` (on `ssh_remote_server`) |
| LIMS API `filePath` prefix (fictional — do not "fix") | `/data/lims3_data_real/bi/Reports` |

> **LIMS report submission** uses two different hardcoded paths intentionally: the file is `cp`'d
> to the physical `/data/Reports`, but the API is called with the fictional
> `/data/lims3_data_real/bi/Reports` prefix (the LIMS API maps it internally). CI orders
> (`order_id` starting with `CI_`) **skip** the LIMS upload.

---

## 6. DATABASE TABLES

**`active_orders`** — every order ever seen from the Acme API.

| Column | Type | Description |
|---|---|---|
| `order_id` | VARCHAR PK | Acme order number (e.g. `AN00000019`) |
| `app_code` | VARCHAR | Application code from API (e.g. `ROL`, `WGR`) |
| `parsing_status` | VARCHAR | Lifecycle state (see below) |
| `first_seen_at` / `last_seen_at` | TIMESTAMPTZ | First insert / updated every run |

`parsing_status` lifecycle: `pending` (new/requeued) → `incomplete` (experiment not done) →
`ready` (complete, awaiting routing) → `triggered` (delivery DAG triggered).

**`order_level_deliverables_info`** — one row per order; full Acme metadata + delivery state
(`ord_grde_nm`, `lib_resl_rsn_nm`, `applion_type_nm`, `anly_info_nm`, `lib_cnt`/`cancel_cnt`/
`yield_pass_cnt`, `email1`, `status`, `dag_run_id`).

**`sample_sheet_for_delivery`** — per-library rows filtered to known orders
(`unique_key`, `project`, `run_dir`, `fq1`/`fq2`, `library_layout`, `smpl_id`/`lib_id`,
`confirm_status`).

**`novaseq_run_dir`** — SAV Run ShareTable registry of discovered NovaSeq runs and their
processing state.

---

## 7. CONFIGURATION

### 7.1 Per-deployment `.env` (must differ between prod/dev on the same host)

| Key | Production (8081) | Development (8091) |
|---|---|---|
| `AIRFLOW_API_PORT` | `8081` | `8091` |
| `AIRFLOW_WEBSERVER_BASE_URL` | `http://localhost:8081/LIFT` | `http://localhost:8091` |
| `POSTGRES_PORT` | `5433` | `5445` |
| `PRODUCTION_DB_PORT` | `5433` | `5443` |
| `MULTIQC_REPORTS_PORT` | `8082` | `8083` |

### 7.2 Application environment variables (selected)

| Variable | Default | Description |
|---|---|---|
| `LIFT_ACTIVE_ORDERS_API_KEY` | (required) | Acme API key |
| `LIFT_ACTIVE_ORDERS_MAX_WORKERS` | 4 | Parallel API fetch workers |
| `LIFT_SAMPLE_SHEET_BASE` | `/shared/Pipeline/SampleSheets` | Sample-sheet discovery base |
| `LIFT_SAMPLE_SHEET_FILE_GLOB` | `*Directory_*.csv` | Sample-sheet file pattern |
| `LIFT_SAMPLE_SHEET_FASTQ_BASE` | `/data/shared/Pipeline` | FASTQ resolution base |
| `LIFT_FTP_BASE_PATH` | (configurable) | FTP root for customer delivery |
| `LIFT_FAST_DELIVER_TIMEOUT` | 14400 | FTP cat-merge timeout (4 h) |
| `LIFT_FAST_DELIVER_GCHAT_WEBHOOK_CONN_ID` | `gchat_webhook` | Google Chat connection ID |
| `LIFT_SQS_FASTQ_COMPRESSION_RATIO` | 4 | Expected compression ratio for SQS check |
| `LIFT_SQS_SIZE_TOLERANCE_LOW` / `_HIGH` | 0.5 / 2.0 | SQS size tolerance factors |

### 7.3 Airflow connections

| Connection ID | Type | Used for |
|---|---|---|
| `ssh_remote_server` | SSH | Sample-sheet discovery, FASTQ resolution, SGE/nf-core jobs, LIMS report copy |
| `datatransfer_conn` | SSH | FTP cat-merge, S3, `verify_file_sizes` |
| `gchat_webhook` | HTTP | Google Chat delivery summary |
| `prod_db_conn` | PostgreSQL | `active_orders`, `order_level_deliverables_info`, `sample_sheet_for_delivery`, `novaseq_run_dir` |

---

## 8. OPERATION GUIDE

### 8.1 Airflow UI

Access the web interface (Production: `https://gatekeeper.example.com/LIFT/`, Acme VPN required).
In the DAGs list, the active DAGs are the pollers (`flex_seq_poller`, `rol_order_poller`,
`wgs_order_poller`), the ETL scheduler (`order_info_scheduler`), and the delivery/analysis DAGs.
Grid-view colors: green = success, red = failed, sky blue = running, grey = no status,
pink = skipped.

### 8.2 Retrying a failed task

1. In the grid view, click the failed task instance (red square) to open the detail panel.
2. Open the **Logs** tab and review the error. Common failures: SSH connection timeout, disk
   space, MultiQC/Nextflow command errors. Resolve the underlying issue first.
3. Click **Clear Task Instance**. For most retries, check **Past** + **Downstream** so the failed
   task and everything after it re-run in order. (**Recursive** also clears tasks in triggered
   DAG runs.)
4. Alternatively, **Mark Task Instance as… > Success** to skip a non-critical task.

If a delivery DAG run fails completely, its on-failure callback resets the order's status in the
DB so the next poller/scheduler cycle re-triggers it automatically.

### 8.3 Triggering a run manually

1. Open the target DAG and click **Trigger DAG** (play icon).
2. Choose **Single Run** and, where required, provide the conf JSON. Examples:
   - `flex_seq_delivery`: `{"order_id": "ANxxxxxxxx", "is_fast": true, "deliverables": ["fastq"], "email": "customer@example.com"}`
   - `ultima_dv_analysis_delivery`: `{"order_number": "AN00000001"}`

### 8.4 Backfill

Use **Trigger DAG → Backfill** to reprocess a date range. Set the **Date Range**, pick a
**Reprocess Behavior** (*Missing Runs* / *Missing and Errored Runs* / *All Runs*), and set
**Max Active Runs** (e.g. 5) to avoid overloading the HPC. Monitor progress in the **DAG Runs**
tab and review history in the **Backfills** tab.

### 8.5 Mapped task instances

Dynamically-mapped tasks (e.g. the poller trigger tasks, the nf-core chain) create one instance
per item. Click the mapped task in the grid to see each instance's status (Success / Skipped /
Failed). Skipped instances indicate items with no pending work (e.g. no nf-core pipeline mapped
for the order).

---

## 9. OUTPUT

For each completed order, LIFT produces:

- **Deliverables** transferred to the customer's channel (FTP/AWS/GCP/Globus), e.g. FASTQs at
  `{LIFT_FTP_BASE_PATH}/{order_id}/`, plus any analysis zip (nf-core) or VCFs (Ultima DV).
- **Google Chat card** on the configured webhook with order ID, delivery method, run ID, state,
  deliverables count, destination account/path, file count, and a "View in Airflow" link.
- **LIMS report** (MultiQC / QC) submitted for non-CI orders.
- **Database record** in `order_level_deliverables_info` with `status='triggered'` and
  `dag_run_id`.
- **SAV MultiQC report** hosted on the Airflow server with its link written to the ShareTable
  Google Sheet (SAV Run ShareTable path).

---

## 10. CI / QUALITY

- Every MR runs the fast, mocked `unit:nfcore` and `validate:dags` jobs.
- `integration:test:*` exercises the live **development** Docker stack (mounting
  `/home/airflow/LIFT_dev`) — a new DAG/service must be deployed there and `docker compose up`'d
  to be covered.
- `integration:test:flexseq:nfcore:*` jobs run a real HPC nf-core pipeline end to end; because
  rnaseq + taxprofiler are proven, they are `when: manual` + `allow_failure` (run once when
  adding a pipeline, then left manual).
- No direct commits to `main`; feature branches only; all merges via GitLab MR after CI passes.

---

## 11. PROJECT MEMBERS

| Role | Name |
|---|---|
| Owner | Wonjun Lim |
| Operator | Platform Operator |

---

*Prepared by: Wonjun Lim*
*Original date: 2026-04-16 · This platform SOP: 2026-07-15*
