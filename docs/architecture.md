# LIFT Architecture
## Airflow Connections

| Connection ID | Type | Use |
|---|---|---|
| `ssh_remote_server` | SSH | Isolated host (lims01), `/lustre1`+`/shared`, SGE |
| `report_transfer_server` | SSH | lims02, LIMS report `/data/Reports` cp + upload API |
| `datatransfer_conn` | SSH | Connected host, `/shared` only |
| `datatransfer_bi2_conn` | SSH | BI2/report SFTP (MultiQC fetch) |
| `prod_db_conn` | Postgres | Production database |
| `aws_healthomics_conn` | AWS | HealthOmics API (boto3) |
| `gchat_webhook` | HTTP | Google Chat notifications |
| `google_sheet_conn` | GCP | Google Sheets (gspread) |

Connection IDs can be overridden via config (e.g. `LIFT_DATATRANSFER_CONNECTION_ID`,
`LIFT_REPORT_TRANSFER_CONN_ID`).

> **lims01 vs lims02.** `ssh_remote_server` used to land on lims02; it was moved to
> the faster **lims01** (the SGE submit/login host). `/data/Reports` — the dir LIMS reads
> report files from — lives on **lims02**, which lims01 does not host. So the LIMS report
> physical copy + upload API were split onto their own connection, **`report_transfer_server`**,
> still pointed at lims02. Everything else (SGE jobs, `/lustre` I/O, nf-core runs) stays on
> `ssh_remote_server` (lims01). Both hosts keep the `/lustre1`+`/shared` mounts, so the report
> source files under `/shared` are still readable from lims02 for the cp.
> Code: `plugins/order_delivery_common.py::_get_report_transfer_conn_id`, used by the QC report
> upload (`order_delivery_qc.upload_report_to_lims_task_fn`) and the nf-core MultiQC LIMS submit
> (`lift_nfcore_common.submit_multiqc_to_lims`, the `multiqc_lims` task).

## DAGs

1. **Illumina SAV Run ShareTable** (`Illumina_sav_run.sharetable_dag.py`) — **COMPLETED. DO NOT EDIT.**
   Two-DAG system: Discovery (hourly) + Process (trigger-only). Symlinks InterOp/XML, runs MultiQC via SGE, updates Google Sheet, sends Chat notification.

2. **AWS HealthOmics DeepVariant** (`aws_healthomics_dv_dag.py`) — IN DEVELOPMENT.
   merge/sort CRAMs → subsample if >91GB → S3 upload → HealthOmics workflow → download → verify → cleanup.

3. **Order Delivery Triggerer** (`order_delivery_triggerer_dag.py`) — IN DEVELOPMENT.
   prepare → resolve_fastq_paths → parallel(check_deliverables, resolve_delivery_method, get_worksheet_data) → prepare_bcl/undetermined → validate → branch_transfer → (FTP/AWS/GCP/Globus) → verify → notify.

4. **Order Info Scheduler** (`order_info_scheduler_dag.py`) — Hourly ETL.
   get_active_orders → upsert order details → sync sample sheets → trigger delivery per ready order.

## Config System

All config via `.env` using `LIFT_<SECTION>_<KEY>` naming:
```python
from utils.config import get_config_optional
value = get_config_optional("section", "key", "default")
```

## Database Tables (Production PostgreSQL via `prod_db_conn`)

- `active_orders` — All orders seen from API (order_id PK, first_seen_at, last_seen_at)
- `order_level_deliverables_info` — Order metadata + delivery status (status, dag_run_id, lib_resl_rsn_nm)
- `sample_sheet` / `sample_sheet_for_delivery` — Sample data at uniqLibNo granularity
- `sample_lib_details` — Per sample-library getSampleDetails snapshot ((order_id, lib_id) PK) + computed `required_lane_cnt`/`pass_lane_cnt`/`lane_complete`; written by rol_order_poller's multiplexing lane gate
- `novaseq_run_dir` — NovaSeq run registry (run_dir PK, multiqc timestamps, report_url)
- `run_status` — Sequencing run tracking (run_id = date_flowcell_dirnum)

## Plugin Architecture

- **Deliverables dispatch**: Conf-based. Trigger conf has `deliverables: ["bcl", "fastq", "undetermined"]`; each task checks the list.
- **SGE submission**: `queue_submission()` → `watch_sge_job()` → `queue_submission_clean_up()` with `get_workspace_path()` (SHA256-hashed).
- **Domain models**: `features/schema/models.py` — Pydantic types (OrderInfo, Deliverables, TransferInfo, DeliverablesStatus).

Notable plugins:
- `multiqc_static_plugin.py` — FastAPI serving HTML reports at `{base_url}/multiqc/`
- `bcl_sav_deliverables.py` — BCL + SAV report preparation
- `undetermined_deliverables.py` — Undetermined reads symlinking
- `fastq_deliverables.py` — FASTQ deliverables collection and verification
- `sqs_file_validation.py` — SQS vs fastq file size validation
- `order_delivery_llm_agent.py` — `get_deliverable_file_list`, Google Chat webhook
- `order_delivery_timetable.py` — Custom timetable (run_id = `order_id_YYYY-MM-DD`)
- `order_delivery_dashboard_plugin.py` — Dashboard at `{base_url}/delivery/`

### Shared Utilities (`plugins/utils/`)

- `DAG_DEFAULT_ARGS` — Pre-built default_args
- `DATATRANSFER_CONN_ID` — Configured SSH connection for data transfer
- `run_remote(ssh_hook, command, timeout)` — Execute SSH commands
- `queue_submission(ssh_hook, script, ...)` — Submit to SGE, returns job_id
- `watch_sge_job(ssh_hook, job_id)` — Poll SGE job status
- `get_workspace_path(base, *parts)` — Generate deterministic workspace dir

## External APIs (Acme LIMS)

Base: `https://api.example.com/api/private/ngsOrd/`

- `getAnalysisListOrd` — Active orders list (`bin/getActiveOrders.sh`)
- `getAnalysisListDetails` — Order details (`bin/getOrderDetails.sh`)
- `getWorksheetData` — Sample/lib enrichment per uniqLibNo (`bin/getWorksheetData.sh`)
- `getSampleDetails` — Per sample-library run info incl. runTypeNm/lanes for the ROL lane gate (`bin/getSampleDetails.sh`)
- `updateLibStat` — Library status updates (planned)

## Designated File Paths on Remote Servers

See [project-rules.md](project-rules.md) for full reference.

```
bcl_files               = /lustre1/NovaseqX0?/${run_dir_name}
undetermined_reads      = /shared/Pipeline/NovaSeqX_0?/${run_dir_name}/Directory_${dir_num}/Undetermined_S0_L001_R?_001.fastq.gz
project_dir             = /shared/Analysis/Project/${order_number}
raw_fastq_data          = ${project_dir}/${run_dir_short_name}/${sample_name}/${sample_name}_?.fastq.gz
merged_fastq_dir        = ${project_dir}/FINAL_merge/${sample_name}
merged_fastq_files      = ${merged_fastq_dir}/${sample_name}_?.fastq.gz
```

## Docker Services

- `airflow-apiserver` (port 8080) — UI + API at `/LIFT`
- `airflow-scheduler`, `airflow-dag-processor`, `airflow-triggerer` — Core services
- `airflow-worker` — Default Celery worker
- `airflow-worker-gsheet` — Dedicated gspread worker (`gsheet` queue)
- `postgres` (port 5433) — Airflow metadata DB
- `production-postgres` (port 5434) — Production data DB
- `multiqc-reports` (port 8082) — Nginx serving HTML reports from `html/`

## Notifications

- **Google Chat**: Card-style messages via `gchat_webhook`
- **Google Sheets**: Via `gspread` on `gsheet` Celery queue
- **Email**: Failure/retry via `owner_email_callback.py`
