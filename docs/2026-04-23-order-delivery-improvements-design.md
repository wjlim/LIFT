# Order Delivery Triggerer Improvements — Design Spec

**Date**: 2026-04-23
**Branch**: `feat/define-deliverables`
**Status**: Draft

## Overview

Three improvements to the `order_delivery_triggerer` DAG:

1. **Always cat-merge from lane FASTQ** — remove pre-merged file detection; separate cat-merge into its own task; add SQS calculation + FastQC as SGE jobs
2. **Sample report generation** — wrap existing `Report_and_Transfer_manual.py` + `makeReportJson.py` as an SGE job; report files included in delivery
3. **demux_summary deliverable** — new deliverable type; generate XLSX from SAV analysis data (3 sheets, lane-filtered)

## New DAG Flow

### Standard orders (non-FLEX)

```
prepare (+ push ord_unt_rpt_nm, is_fast, ord_grde_nm to XCom)
  → resolve_fastq_paths
  → [parallel]:
    - collect_fastq_deliverables
    - get_worksheet_data → validate_lib_count → check_deliverables
    - resolve_delivery_method → validate_delivery_info_syntax
  → parse_confirm_lanes (confirm.txt only — stripped of SQS/pre-merged logic)
  → cat_merge_fastq (merge or pass-through based on ord_unt_rpt_nm)
  → [parallel SGE jobs via queue_submission on ssh_remote_server]:
    - sqs_submit → sqs_watch          (n_slots=1)
    - fastqc_submit → fastqc_watch    (n_slots=8)
  → [parallel, independent of SGE jobs]:
    - prepare_bcl_and_sav             (if "bcl" in deliverables)
    - prepare_undetermined            (if "undetermined" in deliverables)
    - prepare_demux_summary           (if "demux_summary" in deliverables)  ← NEW
  → validate_sqs                      (after sqs_watch; fail if 0 SQS files)
  → report_submit → report_watch     (n_slots=1; after fastqc_watch + validate_sqs)
  → operator_approval                 (ApprovalOperator — HITL gate, deferrable)
  → upload_report_to_lims            (copy PDF to /data/Reports/ + call LIMS API)
  → sqs_clean_up / fastqc_clean_up / report_clean_up
  → deliverables_ready_sensor
  → branch_transfer → ftp/aws/gcp/globus
  → verify_file_sizes → notify
```

### FLEX-seq orders

FLEX-seq orders (`is_fast == True`) follow the **existing flow unchanged** — no new tasks apply. All new tasks (cat-merge, SQS calc, FastQC, report, HITL, demux_summary) are skipped via `AirflowSkipException` when `is_fast == True`. FLEX-seq improvements will be added in a future iteration.

### Task Dependencies (standard orders only)

- `sqs_submit` and `fastqc_submit`: parallel, both after `cat_merge_fastq`
- `validate_sqs`: after `sqs_watch`
- `report_submit`: after `fastqc_watch` AND `validate_sqs`
- `operator_approval`: after `report_watch` — pauses DAG, releases worker slot (deferrable)
- `upload_report_to_lims`: after `operator_approval` (approve) — skipped on reject
- `prepare_bcl_and_sav`, `prepare_undetermined`, `prepare_demux_summary`: after `check_deliverables`, parallel with SGE jobs
- SGE clean-ups: after `upload_report_to_lims`, before `deliverables_ready_sensor`

---

## Item 1: Always Cat-Merge from Lane FASTQ

### 1.1 `prepare()` changes

Query `ord_unt_rpt_nm` from `order_level_deliverables_info` table and push to XCom:

```python
cur.execute(
    f'SELECT ord_unt_rpt_nm FROM "{ORDER_LEVEL_DELIVERABLES_INFO_TABLE}" WHERE order_id = %s',
    (order_id,),
)
row = cur.fetchone()
ord_unt_rpt_nm = (row[0] or "").strip() if row else ""
ti.xcom_push(key="ord_unt_rpt_nm", value=ord_unt_rpt_nm)
```

### 1.2 Rename `validate_sqs_and_deliverables` → `parse_confirm_lanes_task`

Strip down to confirm.txt parsing only:

- Remove SQS validation (moves to `validate_sqs` after SGE)
- Remove `detect_pre_merged_files()` call
- Remove `pre_merged_files` XCom push
- Keep: confirm.txt parsing, DB update of `confirm_status`, push `confirm_lane_info` to XCom

### 1.3 New task: `cat_merge_fastq`

**Location**: `plugins/sqs_file_validation.py` (reuse existing `validate_confirm_and_merge_fastq` logic, refactored)

**Logic**:

1. Read `ord_unt_rpt_nm` from XCom
2. Read `confirm_lane_info` from XCom
3. If `ord_unt_rpt_nm == "Per Lane"`: skip merge, push lane file paths to XCom
4. Else: cat-merge PASS lane fastq files → `{project_root}/{order_id}/LIFT_merge/{sample_id}/`
   - Never check pre-existing `LIFT_merge/` — always overwrite
   - Generate MD5 for merged files
5. Push merged file paths (or lane file paths) to XCom key `prepared_fastq_files`

**SSH**: `datatransfer_conn` (files are on `/shared`)

### 1.4 New SGE task: `sqs_submit` / `sqs_watch` / `sqs_clean_up`

**n_slots**: 1
**SSH**: `ssh_remote_server` (SGE access)

Bash script generated per order:

```bash
#!/bin/bash
set -e
SQS_PATH=/data/shared/BI_Analysis/bi2/AESPA/bin
# For each sample's merged (or lane) fastq pair:
${SQS_PATH}/sqs_calc ${fastq1} -o ${prefix}_1.fq_stats.csv &
${SQS_PATH}/sqs_calc ${fastq2} -o ${prefix}_2.fq_stats.csv &
wait
${SQS_PATH}/sqs_merge.py \
    --sample_name ${prefix} \
    --input_file1 ${prefix}_1.fq_stats.csv \
    --input_file2 ${prefix}_2.fq_stats.csv \
    --output_file ${prefix}.sqs
```

Config via `.env`:

- `LIFT_SQS_CALC_PATH` (default `/data/shared/BI_Analysis/bi2/AESPA/bin`)

For SE (single-end), only run `sqs_calc` with `-t sqs -n ${prefix}` flag (no merge).

### 1.5 New SGE task: `fastqc_submit` / `fastqc_watch` / `fastqc_clean_up`

**n_slots**: 8
**SSH**: `ssh_remote_server`

Bash script: run FastQC on each merged/lane fastq file. FastQC path from `ToolsVersion` file or `.env`:

- `LIFT_FASTQC_PATH` (default `/shared/Tools/bcl2fastq/demulti_v3/FastQC/FastQC_v0.11.7/fastqc`)

Output: `{sample_id}_{read}_fastqc/Images/per_base_quality.png` per sample.

### 1.6 Modified task: `validate_sqs`

Runs after `sqs_watch`. Uses existing `validate_order_sqs_and_deliverables()` with changes:

**`sqs_file_validation.py` changes**:

- `validate_sqs_vs_file_size()`: default thresholds `0.5 → 0.7` (low), `2.0 → 1.3` (high)
- No SQS files found → **fail** (remove the silent-pass branch at line 181-189)
- Remove `detect_pre_merged_files()` function entirely
- Remove `validate_confirm_and_merge_fastq()` function (merge logic moved to `cat_merge_fastq`)

### 1.7 Delivery task changes

**`deliver_ftp()` in DAG**:

- Remove `pre_merged_files` XCom pull and pre-merged rsync branch (lines 1175-1216)
- Remove `confirm_lane_info` cat-merge branch (lines 1217-1249)
- All delivery: transfer files from `prepared_fastq_files` XCom (already merged or lane files)
- Simplify to a single rsync/transfer path

---

## Item 2: Sample Report Generation + LIMS Upload

### 2.1 New plugin: `plugins/sample_report.py`

**Purpose**: Generate bash scripts that call existing report tools (SGE jobs), then upload report to LIMS via API.

**Functions**:

- `build_report_script(order_id, run_dir, read_len, mode, ...)` → returns bash script content
- `prepare_sample_report(order_id, ...)` → orchestrator called by DAG task
- `upload_report_to_lims(order_id, report_path, ...)` → copy PDF to LIMS report dir + call API

**Bash script content (SGE job)**:

```bash
#!/bin/bash
set -e
cd {project_root}/{order_id}/{run_dir}

# Step 1: Report_and_Transfer_manual.py (generates Order.info, download.info, stat.txt, PDF)
python {REPORT_SCRIPT_PATH}/Report_and_Transfer_manual.py \
    {order_id} {abs_path} link {read_len} {se_pe}

# Step 2: makeReportJson.py (generates HTML report)
{REPORT_JSON_SCRIPT_PATH}/makeReportJson.py \
    ROL Raw {order_id} {run_dir} \
    --deliver_type CLOUD --makeReport yes --link_date {YYYYMM}
```

**Config via `.env`**:

- `LIFT_REPORT_SCRIPT_PATH` (default `/data/shared/Tools/Raw_data_BTS/Manual_script`)
- `LIFT_REPORT_JSON_SCRIPT_PATH` (default `/data/shared/Tools/Trans_Epi_Analysis/00_BTS/reportJson`)

### 2.2 DAG task: `report_submit` / `report_watch` / `report_clean_up`

**n_slots**: 1
**SSH**: `ssh_remote_server`
**Depends on**: `fastqc_watch` + `validate_sqs` (needs FastQC images + stat.txt)

Extracts `read_length` from `sample_sheet_for_delivery.run_scale` (e.g. "151 x 2" → "151") and `se/pe` from `library_layout`.

Report is **NOT** included in delivery files. Instead, uploaded to LIMS via API (see 2.3).

### 2.3 New task: `operator_approval` (Human-in-the-Loop)

**Type**: `ApprovalOperator` (Airflow 3.1+ built-in, deferrable)
**Runs after**: `report_watch`
**Behavior**: Pauses the DAG and releases the worker slot. Appears in Airflow UI's **"Required Actions"** tab.

**Markdown body** (Jinja-templated with XCom values):

```markdown
## Report Ready for Review

**Order ID**: {{ ti.xcom_pull(task_ids='prepare')['order_id'] }}
**Report Path**: {{ ti.xcom_pull(task_ids='report_submit', key='report_path') }}
**Sample Count**: {{ ti.xcom_pull(task_ids='prepare')['sample_count'] }}
**Delivery Method**: {{ ti.xcom_pull(task_ids='resolve_delivery_method') }}

### Action Required
1. Review the generated report at the path above
2. Mark **"Analysis Complete"** in LIMS for this order
3. Return here and click **Approve** to proceed with report upload and data delivery

> Rejecting will skip report upload and cancel data delivery for this order.
```

**On approve**: DAG continues to `upload_report_to_lims` → delivery
**On reject**: Downstream tasks skipped (no upload, no delivery)

### 2.4 New task: `upload_report_to_lims`

**Runs after**: `operator_approval` (approve only)
**SSH**: `ssh_remote_server` (has access to lims02 `/data/` path)

**Steps** (LIMS API quirk: the physical copy path and the API `filePath` differ):
1. Copy generated PDF to the physical report dir: `cp {report_path} /data/Reports/{order_id}.pdf`
2. Call LIMS upload API via curl — `filePath` uses the LIMS backend's mount, NOT `/data/Reports`:

```bash
curl -k -X POST https://api.example.com/api/private/ngsOrd/uploadAnalysisWorkReport \
    -H "Content-Type: application/json" \
    -H "x-api-key: REPLACE_WITH_YOUR_LIMS_API_KEY" \
    -d '{"ordNo": "{order_id}", "filePath": "/data/lims3_data_real/bi/Reports/{order_id}.pdf"}'
```

3. Verify response contains `"Result":"Success"`
4. A newer report overwrites an older one (API behavior)

**Config via `.env`**:

- `LIFT_REPORT_BASE_PATH` (default `/data/Reports`) — physical copy target on lims02
- `LIFT_LIMS_REPORT_DIR` (default `/data/lims3_data_real/bi/Reports`) — API `filePath` mount
- `LIFT_LIMS_REPORT_API_URL` (default `https://api.example.com/api/private/ngsOrd/uploadAnalysisWorkReport`)
- `LIFT_LIMS_REPORT_API_KEY` (default `REPLACE_WITH_YOUR_LIMS_API_KEY`)

**Note**: The API works from servers other than lims02 (confirmed at compute245, data273), but the report file must exist at the `/data/Reports/` path accessible from lims02. Since `ssh_remote_server` connects to this environment, the copy + API call both run via SSH on `ssh_remote_server`.

---

## Item 3: demux_summary XLSX from SAV Data

### 3.1 Schema change

Add `"demux_summary"` to `DeliverablesInfo.schema.json` deliverables type enum:

```json
"enum": ["bcl", "Undetermined", "fastq_index", "fastq", "bam", "cram", "vcf", "demux_summary"]
```

### 3.2 New function: `prepare_demux_summary_xlsx()`

**Location**: `plugins/bcl_sav_deliverables.py`

**Logic**:

1. Get `(run_dir, lane)` pairs from `sample_sheet_for_delivery` via `get_run_dir_lanes_for_order()`
2. For each `run_dir`, read 3 SAV files via SFTP on `datatransfer_conn`:
   - `{MULTIQC_FOR_RUNS_BASE}/{run_dir}/{run_dir}.sav_report.multiqc_data/multiqc_sav.txt`
   - `{MULTIQC_FOR_RUNS_BASE}/{run_dir}/{run_dir}.sav_report.multiqc_data/sav-read-metrics-summary-table.txt`
   - `{MULTIQC_FOR_RUNS_BASE}/{run_dir}/{run_dir}.sav_report.multiqc_data/sav-lane-metrics-summary-table.txt`
3. Parse each TSV file
4. Filter `sav-lane-metrics-summary-table` rows: keep only rows where lane number matches customer's lanes (extract from "Lane N - Read X" → lane N ∈ allowed_lanes)
5. Generate XLSX with 3 sheets using `openpyxl`:
   - Sheet "SAV Summary": from `multiqc_sav.txt`
   - Sheet "Read Metrics": from `sav-read-metrics-summary-table.txt`
   - Sheet "Lane Metrics": from `sav-lane-metrics-summary-table.txt` (filtered)
6. If multiple `run_dir`s exist for the order, append rows from each run (headers shared, data appended)
7. Write single XLSX via SFTP to `{project_deliverable_root}/{order_id}/LIFT_merge/{order_id}.sav_summary.xlsx`

**Config via `.env`**:

- `LIFT_MULTIQC_FOR_RUNS_BASE` (default `/data/shared/Pipeline/Multiqc_for_runs`)

### 3.3 DAG task: `prepare_demux_summary`

- Conditional: only runs if `"demux_summary"` in deliverables list (from `prepare()` XCom)
- Runs after `check_deliverables`, parallel with SGE jobs and other deliverable prep tasks
- Uses `datatransfer_conn` for SFTP
- Pushes XLSX path to XCom

---

## Files Changed

| File                                            | Change                                                                                                                                                           |
| ----------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `dags/order_delivery_triggerer_dag.py`        | Restructure DAG flow; add new tasks; modify `prepare()`, `deliver_ftp()`; rename `validate_sqs_and_deliverables`                                           |
| `plugins/sqs_file_validation.py`              | Change thresholds (0.7/1.3); fail on 0 SQS; remove `detect_pre_merged_files`; remove `validate_confirm_and_merge_fastq`; add `cat_merge_fastq_for_order()` |
| `plugins/sample_report.py`                    | **NEW** — SGE report generation plugin                                                                                                                    |
| `plugins/bcl_sav_deliverables.py`             | Add `prepare_demux_summary_xlsx()`                                                                                                                             |
| `plugins/schema/DeliverablesInfo.schema.json` | Add `"demux_summary"` to enum                                                                                                                                  |

## .env Configuration (new keys)

```
LIFT_SQS_CALC_PATH=/data/shared/BI_Analysis/bi2/AESPA/bin
LIFT_FASTQC_PATH=/shared/Tools/bcl2fastq/demulti_v3/FastQC/FastQC_v0.11.7/fastqc
LIFT_REPORT_SCRIPT_PATH=/data/shared/Tools/Raw_data_BTS/Manual_script
LIFT_REPORT_JSON_SCRIPT_PATH=/data/shared/Tools/Trans_Epi_Analysis/00_BTS/reportJson
LIFT_MULTIQC_FOR_RUNS_BASE=/data/shared/Pipeline/Multiqc_for_runs
LIFT_REPORT_BASE_PATH=/data/Reports
LIFT_LIMS_REPORT_DIR=/data/lims3_data_real/bi/Reports
LIFT_LIMS_REPORT_API_URL=https://api.example.com/api/private/ngsOrd/uploadAnalysisWorkReport
LIFT_LIMS_REPORT_API_KEY=REPLACE_WITH_YOUR_LIMS_API_KEY
```

## Dependencies

- `openpyxl` — for XLSX generation (demux_summary). Add to Docker image / requirements.
