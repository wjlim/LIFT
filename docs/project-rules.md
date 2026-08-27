# LIFT Project Rules

Project conventions and constraints for the LIFT codebase (Airflow DAGs, `bin/` scripts, and related tooling).

---

## Network and SSH Connections

The Airflow scheduler/workers (gatekeeper server) reach filesystems and run commands via two SSH connections. **Path access and network type differ per connection.**

| From (gatekeeper server) | Connection ID       | Path access              | Network type   | SGE cluster |
|-------------------|---------------------|--------------------------|----------------|--------------|
| →                 | **ssh_remote_server** | `/lustre1`, `/shared`   | Isolated (air-gapped) | yes |
| →                 | **datatransfer_conn** | `/lustre1`, `/shared`   | Connected      | No |

### Rules

- **ssh_remote_server**
  - Use for any access to **/lustre1** or **/shared** when both are needed (e.g. listing run dirs on `/lustre1`, checking `CopyComplete.txt`, copying InterOp/XML, SGE/submission on the host that has both mounts).
  - This host is on the **isolated network**; it has no outbound internet.

- **datatransfer_conn**
  - Use for operations that only need **/shared** (e.g. analysis under `/shared/Analysis/Project/`, S3 upload/download from that host, MultiQC runs, watch-dir discovery for Ultima DV).
  - This host is on the **connected network** (e.g. AWS CLI, external APIs).

- **Path discipline**
  - Do **not** use `datatransfer_conn` for paths under `/lustre1` (it has no `/lustre1` mount).
  - All file and command operations on paths under `/shared` that are part of "data transfer" or analysis pipelines should go through **datatransfer_conn** unless the task explicitly requires the host that has both `/lustre1` and `/shared` (then use **ssh_remote_server**).

---

## Airflow Connections (reference)

| Connection ID        | Type   | Typical use |
|----------------------|--------|-------------|
| `airflow_meta`       | postgres | Airflow metadata DB |
| `airflow_trigger_api`| generic  | Trigger API |
| `aws_healthomics_conn` | aws   | AWS HealthOmics API (boto3) |
| `datatransfer_bi2_conn` | ssh  | BI2 / report SFTP (e.g. MultiQC) |
| `datatransfer_conn` | ssh      | Data transfer host, `/shared` only, connected |
| `gchat_webhook`     | http     | Google Chat notifications |
| `google_sheet_conn` | google_cloud_platform | Google Sheets |
| `gsheets_notify_webhook` | http | Sheets notify webhook |
| `prod_db_conn`      | postgres | Production DB |
| `report_transfer_server` | ssh | lims02 — LIMS report `/data/Reports` cp + upload API |
| `ssh_remote_server` | ssh      | Host with `/lustre1` and `/shared`, isolated (lims01) |

Config can override connection IDs (e.g. `LIFT_DATATRANSFER_CONNECTION_ID`,
`LIFT_REPORT_TRANSFER_CONN_ID`, `config/LIFT.cfg`).

> **`report_transfer_server` (lims02).** `ssh_remote_server` was moved off lims02 onto the
> faster **lims01**. `/data/Reports`, where LIMS reads report files, exists only on lims02,
> so LIMS report uploads use a dedicated connection, `report_transfer_server` (still lims02),
> resolved by `_get_report_transfer_conn_id()`. Everything else — SGE jobs, `/lustre` I/O, nf-core
> runs — stays on `ssh_remote_server`. Use `report_transfer_server` **only** for the report cp +
> LIMS upload API path; do not route SGE/analysis work through it.

---

## Code and DAG Conventions

- **DAGs**: Live in `dags/`. Prefer existing patterns; put heavy logic in `bin/` scripts or shared modules, not in the DAG file.
- **Scripts**: Run scripts and remote commands in `bin/`; use `utils.run_remote` and `SSHHook(ssh_conn_id=...)` for SSH. Use `{{ ds }}` and execution context instead of hardcoded dates.
- **Connections in code**: Use `DATATRANSFER_CONN_ID` (from `utils`) for datatransfer_conn; use config or default `ssh_remote_server` for the isolated host. Do not hardcode connection IDs where config override is intended.
- **Idempotency**: Tasks should be idempotent where possible; document trigger-only vs scheduled behavior in DAG docstrings.

These rules are the single source of truth for which SSH connection to use for which paths and network context.

---

## Designated File Paths

All path information is derived from the `sample_sheet_for_delivery` table in the production PostgreSQL DB.

```
run_dir_name           = YYYYMMDD_LH?????_?????_{A|B}?????????
dir_num                = ?
run_dir_short_name     = YYYYMMDD_?????????(last 9-digit of run_dir_name)_${dir_num}
order_number           = AN000?????
sample_name            = *
lane_number            = ?

bcl_files              = /lustre1/NovaseqX0?/${run_dir_name}
undetermined_reads     = /shared/Pipeline/NovaSeqX_0?/${run_dir_name}/Directory_${dir_num}/Undetermined_S0_L001_R?_001.fastq.gz
project_dir            = /shared/Analysis/Project/${order_number}
raw_fastq_data         = ${project_dir}/${run_dir_short_name}/${sample_name}/${sample_name}_?.fastq.gz
raw_fastq_sqs          = ${project_dir}/${run_dir_short_name}/${sample_name}/${sample_name}.sqs
lane_splitted_raw_fastq = ${project_dir}/${run_dir_short_name}/${sample_name}/LangeFastq/${run_dir_short_name}_${sample_name}_L00${lane_number}_?.fastq.gz
merged_fastq_dir       = ${project_dir}/FINAL_merge/${sample_name}
merged_fastq_files     = ${merged_fastq_dir}/${sample_name}_?.fastq.gz
merged_fastq_md5       = ${merged_fastq_dir}/${sample_name}_?.fastq.gz.md5
fastqc_results         = ${merged_fastq_dir}/${sample_name}_?.fastqc.{zip|html}
```
