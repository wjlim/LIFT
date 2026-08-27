# LIFT — platform reference

**LIFT** (LIMS Integration and Flow Transmitter) is an [Apache Airflow 3](https://airflow.apache.org/)
based bioinformatics pipeline orchestration platform for NGS data processing, QC, analysis, and
delivery at Acme.

LIFT automatically detects completed service orders from the Acme LIMS API, resolves
FASTQ / BCL / analysis deliverables from sample sheets and HPC storage, optionally runs analysis
pipelines (nf-core, Ultima DeepVariant) on the HPC/S3, and delivers the results to the customer over
the appropriate channel (FTP, AWS S3, GCP, Globus). Delivery summaries are posted to Google Chat,
QC/MultiQC reports are submitted to LIMS, and SAV MultiQC reports are published to a Google Sheet.

Runs as a Dockerized deployment (CeleryExecutor + PostgreSQL + Redis) with SSH-based remote execution
on the HPC (SGE) cluster.

---

## Architecture at a glance

LIFT is organized around a **poller → delivery/analysis** pattern:

```
Acme LIMS API
        │
        ▼
┌─────────────────────┐   every 30 min
│ order_info_scheduler│   Ingestion (ETL): poll API → upsert orders → sync sample sheets
└─────────┬───────────┘
          │  writes status='ready' to order_level_deliverables_info
          ▼
┌─────────────────────┐   every 5 min, one per product line
│  poller DAGs        │   flex_seq_poller · rol_order_poller · wgs_order_poller
└─────────┬───────────┘
          │  triggers matching DAG with run_id = {order_id}_{date}
          ▼
┌─────────────────────┐
│ delivery / analysis │   resolve deliverables → (optional analysis on HPC/S3) →
│  DAGs               │   verify → deliver (ftp|aws|gcp|globus) → notify → report
└─────────────────────┘
```

1. **Ingestion (ETL).** `order_info_scheduler` polls the Acme API on a schedule, records every
   order in `active_orders`, checks experiment completion, and upserts complete orders into
   `order_level_deliverables_info`. It also syncs sample-sheet CSVs into `sample_sheet_for_delivery`.
2. **Routing (pollers).** Lightweight poller DAGs run every 5 minutes, each scoped to one product
   line. They pick up orders with `status='ready'` and trigger the matching delivery/analysis DAG.
3. **Delivery / analysis.** Per-product DAGs resolve deliverables, optionally run analysis pipelines
   on the HPC/S3, verify file sizes, deliver over the customer's channel, notify Google Chat, and
   submit reports to LIMS.

---

## DAGs

Pollers are scheduled; delivery/analysis DAGs are trigger-only (`schedule=None`).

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
| `order_delivery_triggerer` | trigger-only | Legacy generic delivery triggerer | **Deactivated** — superseded by `flex_seq_delivery` |

### Key flows

- **`flex_seq_delivery`** — Primary FLEX-seq path. Resolves FASTQ paths, validates library count,
  and delivers FASTQs to the customer's FTP account. If the order carries an `applion_type_nm` mapped
  to an nf-core pipeline, a single dynamically-mapped chain
  (`nfcore_resolve → nfcore_samplesheet → nfcore_run → nfcore_zip → nfcore_clean_up`) runs that
  pipeline on the HPC and delivers the analysis zip alongside the FASTQs. On success:
  `verify_file_sizes → notify_google_chat → update_fast_google_sheet`, and `multiqc_lims` submits the
  MultiQC report to LIMS.
- **`ILMN_raw_data_only_delivery`** — resolve FASTQ paths → collect deliverables → validate → prepare
  BCL/SAV/Undetermined/demux-summary deliverables → cat-merge PASS lanes → SGE jobs (SQS size check +
  FastQC + report) → operator approval (HITL) → upload report to LIMS →
  `branch_transfer_method` (`aws | gcp | globus | ftp`) → `verify_file_sizes` → `notify_google_chat`.
- **`ultima_dv_analysis_delivery`** — per-sample `samtools` pipeline → S3 upload → launch DeepVariant
  → monitor → download → verify → delete S3 data → route (`ftp | aws | gcp | globus`) → verify →
  notify.
- **SAV Run ShareTable** (`illumina_sav_run_discovery` / `_sharetable`) — Discovery lists
  `CopyComplete.txt` under NovaSeq run bases, maintains the `novaseq_run_dir` registry, and triggers
  the Process DAG, which runs SAV MultiQC, hosts the HTML report, and writes the link to a Google
  Sheet. **Completed — do not edit `Illumina_sav_run.sharetable_dag.py`.**

---

## Deployment layout

Two independent clones of the same repository run side by side on the same host. The code is
identical between the two stacks; the only difference is each clone's gitignored `.env`.

| Deployment | Path | Branch | Web UI | Purpose |
|---|---|---|---|---|
| **Production** | `/home/airflow/LIFT` | `main` | `http://localhost:8081/LIFT` | Live deployment |
| **Development** | `/home/airflow/LIFT_dev` | feature branches | `http://localhost:8091` | CI/CD + new feature work |

Production is also reachable at `https://gatekeeper.example.com/LIFT/` (Acme VPN required).

### Docker services

| Service | Port | Purpose |
|---|---|---|
| `airflow-apiserver` | 8080 (UI + API) | Web UI, served under `/LIFT` in prod |
| `airflow-scheduler` / `-dag-processor` / `-triggerer` | — | Core Airflow services |
| `airflow-worker` | — | Default Celery worker |
| `airflow-worker-gsheet` | — | Dedicated gspread worker (`gsheet` queue) |
| `postgres` | 5433 | Airflow metadata DB |
| `production-postgres` | 5434 | Production data DB |
| `multiqc-reports` | 8082 | Nginx serving HTML reports from `html/` |

---

## SSH connections (critical)

| Connection ID | Access | Use for |
|---|---|---|
| `ssh_remote_server` | `/lustre1` + `/shared`, SGE submit host (`lims02`) | BCL/NovaSeq runs, SGE jobs, sample-sheet discovery, FASTQ path resolution, nf-core offline runs, LIMS report copy |
| `datatransfer_conn` | `/shared` only, internet | FTP cat-merge delivery, S3, `verify_file_sizes` |
| `datatransfer_bi2_conn` | BI2/report SFTP | MultiQC report fetch |
| `prod_db_conn` | PostgreSQL | Production database |
| `aws_healthomics_conn` | AWS | HealthOmics API (boto3) |
| `gchat_webhook` | HTTP | Google Chat notifications |
| `google_sheet_conn` | GCP | Google Sheets (gspread) |

> **Never use `datatransfer_conn` for `/lustre1` paths.** `ssh_remote_server` lands on `lims02`
> (the SGE submit/login host), which has **no docker/singularity** — containerized work (e.g. Nextflow
> with singularity) must be `qsub`'d to an HPC compute node.

---

## Getting started

### Prerequisites

- Docker + Docker Compose
- A configured `.env` file (gitignored, per-deployment — see [Configuration](#configuration))
- Airflow connections configured (see the table above)

### Run the stack

```bash
# Start all services (Airflow + Postgres + Redis + workers)
docker compose up -d

# Restart the dag-processor after DAG changes if it gets stuck
docker compose restart airflow-dag-processor

# View dag_processor logs for parse errors
docker compose logs airflow-dag-processor --tail=200

# Check DAG parse/import errors
docker compose exec airflow-apiserver airflow dags list-import-errors
```

Then open the Web UI (dev: `http://localhost:8091`, prod: `http://localhost:8081/LIFT`).

### Trigger a run manually

```bash
docker compose exec airflow-apiserver \
  airflow dags trigger flex_seq_delivery \
  --conf '{"order_id":"ANxxxxxxxx","is_fast":true,"deliverables":["fastq"],"email":"customer@example.com"}'
```

### User management

The FAB Security UI is broken under the `/LIFT` subpath — use the CLI:

```bash
docker compose exec airflow-apiserver airflow users list
docker compose exec airflow-apiserver airflow users create --username X --role Admin ...
```

---

## Configuration

All application config is read from `.env` using `LIFT_<SECTION>_<KEY>` naming:

```python
from utils.config import get_config_optional
value = get_config_optional("section", "key", "default")
```

### Per-deployment `.env` (must differ between prod/dev on the same host)

| Key | Production (8081) | Development (8091) |
|---|---|---|
| `AIRFLOW_API_PORT` | `8081` | `8091` |
| `AIRFLOW_WEBSERVER_BASE_URL` | `http://localhost:8081/LIFT` | `http://localhost:8091` |
| `POSTGRES_PORT` | `5433` | `5445` |
| `PRODUCTION_DB_PORT` | `5433` | `5443` |
| `MULTIQC_REPORTS_PORT` | `8082` | `8083` |

When adding a new host-published port or externally-visible URL, add a `${VAR:-default}` entry in
`docker-compose.yaml` and give production/development distinct values in each `.env` so the two
stacks never bind the same port.

### Selected application variables

| Variable | Default | Description |
|---|---|---|
| `LIFT_ACTIVE_ORDERS_API_KEY` | (required) | Acme API key |
| `LIFT_SAMPLE_SHEET_BASE` | `/shared/Pipeline/SampleSheets` | Sample-sheet discovery base |
| `LIFT_SAMPLE_SHEET_FASTQ_BASE` | `/data/shared/Pipeline` | FASTQ resolution base |
| `LIFT_FTP_BASE_PATH` | (configurable) | FTP root for customer delivery |
| `LIFT_FAST_DELIVER_TIMEOUT` | 14400 | FTP cat-merge timeout (4 h) |
| `LIFT_REPORT_BASE_PATH` | `/data/Reports` | Physical LIMS report dir (world-writable) |
| `LIFT_LIMS_REPORT_DIR` | `/data/lims3_data_real/bi/Reports` | LIMS API `filePath` prefix (fictional — do not "fix") |

---

## Database tables (production PostgreSQL via `prod_db_conn`)

- **`active_orders`** — every order ever seen from the API (`order_id` PK, `app_code`,
  `parsing_status`, `first_seen_at`/`last_seen_at`). Lifecycle: `pending → incomplete → ready →
  triggered`.
- **`order_level_deliverables_info`** — one row per order; full Acme metadata + delivery state
  (`ord_grde_nm`, `lib_resl_rsn_nm`, `applion_type_nm`, `anly_info_nm`, counts, `status`,
  `dag_run_id`).
- **`sample_sheet_for_delivery`** — per-library rows (`unique_key`, `project`, `run_dir`,
  `fq1`/`fq2`, `library_layout`, `smpl_id`/`lib_id`, `confirm_status`).
- **`sample_lib_details`** — per sample-library `getSampleDetails` snapshot + computed lane-gate
  columns (`required_lane_cnt`/`pass_lane_cnt`/`lane_complete`).
- **`novaseq_run_dir`** — SAV Run ShareTable registry of discovered NovaSeq runs.
- **`run_status`** — sequencing run tracking.

---

## nf-core analysis pipelines

Wired into `flex_seq_delivery` via `plugins/lift_nfcore_common.build_nfcore_branch` as a single
dynamically-mapped chain (`nfcore_resolve → samplesheet → run → zip → clean_up`).
`APPLION_TYPE_PIPELINE` in `plugins/lift_nfcore_common.py` maps `applion_type_nm → pipeline`.

| Pipeline | applion_type_nm | Status |
|---|---|---|
| `rnaseq` | Transcriptome Resequencing | **Completed** — validated end-to-end |
| `taxprofiler` | Metagenome Shotgun Sequencing | **Completed** — validated end-to-end |

The nf-core offline store (pipelines + Singularity images + genomes) lives at
`/data/shared/Tools/nfcore_offline`; the `nf_core_offline` repo + HPC SGE config live at
`/data/shared/BI_Analysis/bi2/nf-core/resources/nf_core_offline`. To add a new pipeline, stage it
offline first, then follow the `adding-nfcore-pipeline-module` workflow (add the
`APPLION_TYPE_PIPELINE` entry, config, samplesheet mapping, and a manual CI job).

---

## Development workflow

- **No direct commits to `main`** — feature branches only, merged via GitLab MR after CI passes.
- **No worktrees** — feature branches only.
- Branch prefixes: `feat/`, `fix/`, `refactor/`, `chore/`.

```bash
git checkout -b feat/<feature-name>     # 1. Create branch
# ... code ...
git push -u origin feat/<feature-name>  # 2. Push → auto-MR created
# 3. GitLab CI passes → merge to main
```

Commit format: `<type>: <description>` (lowercase, present-tense imperative).

### CI / quality

- Every MR runs the fast, mocked `unit:nfcore` and `validate:dags` jobs.
- `integration:test:*` exercises the live **development** Docker stack (mounting
  `/home/airflow/LIFT_dev`) — a new DAG/service must be deployed there and `docker compose up`'d to be
  covered.
- `integration:test:flexseq:nfcore:*` jobs run a real HPC nf-core pipeline end to end; because
  rnaseq + taxprofiler are proven, they are `when: manual` + `allow_failure`.
- CI orders (`order_id` starting with `CI_`) **skip** the LIMS upload so the integration test never
  POSTs a fake order to the real LIMS API.

---

## Documentation

| Topic | Link |
|---|---|
| Whole-platform SOP (operations) | [resources/LIFT Platform SOP.md](resources/LIFT%20Platform%20SOP.md) |
| Architecture, connections, DAGs, plugins, DB tables | [docs/architecture.md](docs/architecture.md) |
| Branch workflow, commit conventions, automation hooks | [docs/workflow.md](docs/workflow.md) |
| Commands, development notes | [docs/development.md](docs/development.md) |
| SSH paths, remote server rules, code conventions | [docs/project-rules.md](docs/project-rules.md) |

---

## Project members

| Role | Name |
|---|---|
| Owner | Wonjun Lim |
| Operator | Platform Operator |
