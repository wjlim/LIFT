# Order Delivery Triggerer Improvements — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add always-cat-merge from lane FASTQ with SGE-based SQS/FastQC, sample report generation with HITL approval + LIMS upload, and demux_summary XLSX deliverable to the order_delivery_triggerer DAG.

**Architecture:** Refactor the existing monolithic `validate_sqs_and_deliverables` task into separate parse → merge → SGE → validate steps. New plugins (`sample_report.py`) and plugin extensions (`bcl_sav_deliverables.py`) handle report generation and demux_summary XLSX. SGE jobs use the existing `QueueSubmissionTasks` pattern. FLEX-seq orders skip all new tasks via `AirflowSkipException`.

**Tech Stack:** Python 3.14, Airflow 3.1 (PythonOperator, ApprovalOperator), openpyxl, SSH/SFTP, SGE (qsub)

---

## File Structure

| File | Action | Responsibility |
|------|--------|---------------|
| `plugins/sqs_file_validation.py` | Modify | Add `cat_merge_fastq_for_order()`, change thresholds, remove `detect_pre_merged_files`, remove `validate_confirm_and_merge_fastq`, fail on 0 SQS |
| `plugins/sample_report.py` | Create | `build_report_script()`, `prepare_sample_report()`, `upload_report_to_lims()` |
| `plugins/bcl_sav_deliverables.py` | Modify | Add `prepare_demux_summary_xlsx()` |
| `plugins/schema/DeliverablesInfo.schema.json` | Modify | Add `"demux_summary"` to deliverables enum |
| `dags/order_delivery_triggerer_dag.py` | Modify | Add `ord_unt_rpt_nm` + `ord_grde_nm` to prepare; rename task; add cat_merge, SQS/FastQC/report SGE tasks, operator_approval, upload_report_to_lims, prepare_demux_summary; restructure deps; simplify deliver_ftp |
| `pyproject.toml` | Modify | Add `openpyxl` dependency |

---

## Task 1: Schema — Add `demux_summary` to deliverables enum

**Files:**
- Modify: `plugins/schema/DeliverablesInfo.schema.json:30`

- [ ] **Step 1: Add `"demux_summary"` to the enum array**

In `plugins/schema/DeliverablesInfo.schema.json`, line 30, change:

```json
"enum": ["bcl", "Undetermined", "fastq_index", "fastq", "bam", "cram", "vcf"],
```

to:

```json
"enum": ["bcl", "Undetermined", "fastq_index", "fastq", "bam", "cram", "vcf", "demux_summary"],
```

- [ ] **Step 2: Add `openpyxl` to `pyproject.toml`**

In `pyproject.toml`, add `"openpyxl>=3.1.0"` to the dependencies list:

```toml
dependencies = [
    "pandas>=3.0.0",
    "requests>=2.32.5",
    "pydantic>=2.0.0",
    "jsonschema>=4.26.0",
    "openpyxl>=3.1.0",
]
```

- [ ] **Step 3: Commit**

```bash
git add plugins/schema/DeliverablesInfo.schema.json pyproject.toml
git commit -m "feat: add demux_summary to deliverables enum, add openpyxl dep"
```

---

## Task 2: Plugin — `cat_merge_fastq_for_order()` in `sqs_file_validation.py`

**Files:**
- Modify: `plugins/sqs_file_validation.py`

This function replaces the merge logic from `validate_confirm_and_merge_fastq()`. It reads `ord_unt_rpt_nm` to decide merge vs pass-through, and outputs `prepared_fastq_files` for downstream.

- [ ] **Step 1: Add `cat_merge_fastq_for_order()` function**

Add at the end of `plugins/sqs_file_validation.py` (after the existing `validate_confirm_and_merge_fastq` function):

```python
def cat_merge_fastq_for_order(
    order_id: str,
    ssh_conn_id: str,
    project_root: str,
    confirm_lane_info: dict[str, Any],
    ord_unt_rpt_nm: str = "",
    *,
    timeout: int = 1800,
) -> dict[str, Any]:
    """
    Cat-merge PASS lane FASTQ files or pass through lane paths (Per Lane).

    If ord_unt_rpt_nm == "Per Lane": skip merge, return lane file paths directly.
    Else: cat-merge PASS lane fastq files → {project_root}/{order_id}/LIFT_merge/{sample_id}/
    Always overwrite existing LIFT_merge (no pre-merged detection).
    Generate MD5 for merged files.

    Returns:
        {
            "order_id": str,
            "prepared_fastq_files": [{"sample_id": str, "read": str, "path": str, "size": int}],
            "message": str,
        }
    """
    from airflow.providers.ssh.hooks.ssh import SSHHook

    base_path = f"{project_root}/{order_id}"
    hook = SSHHook(ssh_conn_id=ssh_conn_id)
    prepared: list[dict[str, Any]] = []

    if not confirm_lane_info:
        logger.warning("cat_merge_fastq: no confirm_lane_info for %s", order_id)
        return {"order_id": order_id, "prepared_fastq_files": [], "message": "no confirm_lane_info"}

    per_lane = ord_unt_rpt_nm.strip().lower() == "per lane"

    with hook.get_conn() as client:
        for sid, info in confirm_lane_info.items():
            pass_lanes = info.get("pass_lanes", [])
            if not pass_lanes:
                logger.warning("cat_merge_fastq: sample %s has no PASS lanes, skip", sid)
                continue

            demulti_paths = info.get("demulti_paths", [])
            if not demulti_paths:
                logger.warning("cat_merge_fastq: sample %s has no demulti_paths, skip", sid)
                continue
            demulti_path = demulti_paths[0]
            lane_fastq_dir = f"{base_path}/{demulti_path}/{sid}/LaneFastq"
            fname_prefix = "_".join(demulti_path.rsplit("_", 1)[:-1]) if "_" in demulti_path else demulti_path

            if per_lane:
                # Per Lane: return lane file paths directly (no merge)
                for lane in sorted(pass_lanes):
                    lane_str = f"L{int(lane):03d}"
                    for read_num in ["1", "2"]:
                        lane_file = f"{lane_fastq_dir}/{fname_prefix}_{sid}_{lane_str}_{read_num}.fastq.gz"
                        # Get file size
                        _, out_stat, _ = client.exec_command(
                            f"stat -c '%s' '{lane_file}' 2>/dev/null", timeout=30
                        )
                        size_str = out_stat.read().decode().strip()
                        size = int(size_str) if size_str.isdigit() else 0
                        prepared.append({
                            "sample_id": sid,
                            "read": read_num,
                            "path": lane_file,
                            "size": size,
                            "lane": lane_str,
                        })
            else:
                # Merge: cat PASS lane files into LIFT_merge/{sample_id}/
                merge_dir = f"{base_path}/LIFT_merge/{sid}"
                _, out_mkdir, _ = client.exec_command(f"mkdir -p '{merge_dir}'", timeout=30)
                out_mkdir.channel.recv_exit_status()

                for read_num in ["1", "2"]:
                    lane_files = []
                    for lane in sorted(pass_lanes):
                        lane_str = f"L{int(lane):03d}"
                        lane_files.append(
                            f"{lane_fastq_dir}/{fname_prefix}_{sid}_{lane_str}_{read_num}.fastq.gz"
                        )

                    merged_file = f"{merge_dir}/{sid}_{read_num}.fastq.gz"
                    cat_sources = " ".join(f"'{f}'" for f in lane_files)
                    cat_cmd = f"cat {cat_sources} > '{merged_file}'"
                    logger.info(
                        "cat_merge_fastq: merging %d lane files for %s read_%s",
                        len(lane_files), sid, read_num,
                    )

                    _, out_cat, err_cat = client.exec_command(cat_cmd, timeout=timeout)
                    exit_status = out_cat.channel.recv_exit_status()
                    if exit_status != 0:
                        err_msg = err_cat.read().decode()
                        logger.error("cat_merge_fastq: merge failed for %s_%s: %s", sid, read_num, err_msg)
                        continue

                    # MD5
                    md5_cmd = f"md5sum '{merged_file}' | awk '{{print $1}}' > '{merged_file}.md5'"
                    _, out_md5, _ = client.exec_command(md5_cmd, timeout=timeout)
                    out_md5.channel.recv_exit_status()

                    # File size
                    _, out_stat, _ = client.exec_command(
                        f"stat -c '%s' '{merged_file}' 2>/dev/null", timeout=30
                    )
                    size_str = out_stat.read().decode().strip()
                    size = int(size_str) if size_str.isdigit() else 0

                    prepared.append({
                        "sample_id": sid,
                        "read": read_num,
                        "path": merged_file,
                        "size": size,
                    })

    logger.info(
        "cat_merge_fastq: order_id=%s per_lane=%s prepared_files=%d",
        order_id, per_lane, len(prepared),
    )
    return {
        "order_id": order_id,
        "prepared_fastq_files": prepared,
        "message": "OK",
    }
```

- [ ] **Step 2: Commit**

```bash
git add plugins/sqs_file_validation.py
git commit -m "feat: add cat_merge_fastq_for_order to sqs_file_validation"
```

---

## Task 3: Plugin — Modify `validate_order_sqs_and_deliverables()` and clean up

**Files:**
- Modify: `plugins/sqs_file_validation.py:62-301`

- [ ] **Step 1: Change default thresholds in `validate_sqs_vs_file_size`**

At `plugins/sqs_file_validation.py:65-66`, change default thresholds:

```python
# Before
    tolerance_low: float = 0.5,
    tolerance_high: float = 2.0,
# After
    tolerance_low: float = 0.7,
    tolerance_high: float = 1.3,
```

- [ ] **Step 2: Make `validate_order_sqs_and_deliverables` fail on 0 SQS files**

At `plugins/sqs_file_validation.py:180-189`, replace the "no SQS files" branch:

```python
    # Before: silent pass on no SQS files
    if not sqs_paths:
        all_sqs_passed = True
        sqs_checks.append({
            "path": "",
            "predicted_bytes": 0,
            "actual_bytes": 0,
            "passed": True,
            "message": "no .sqs files found (skip SQS size check)",
        })
```

Replace with:

```python
    if not sqs_paths:
        all_sqs_passed = False
        sqs_checks.append({
            "path": "",
            "predicted_bytes": 0,
            "actual_bytes": 0,
            "passed": False,
            "message": "no .sqs files found — SQS validation requires at least one .sqs file",
        })
```

- [ ] **Step 3: Remove `detect_pre_merged_files()` function**

Delete the entire `detect_pre_merged_files()` function (lines 207–301 in `sqs_file_validation.py`).

- [ ] **Step 4: Remove `validate_confirm_and_merge_fastq()` function**

Delete the entire `validate_confirm_and_merge_fastq()` function (lines 406–545 in `sqs_file_validation.py`). Its logic has been replaced by `cat_merge_fastq_for_order()`.

- [ ] **Step 5: Commit**

```bash
git add plugins/sqs_file_validation.py
git commit -m "feat: tighten SQS thresholds, fail on 0 SQS, remove detect_pre_merged and validate_confirm_and_merge_fastq"
```

---

## Task 4: Plugin — `plugins/sample_report.py` (NEW)

**Files:**
- Create: `plugins/sample_report.py`

- [ ] **Step 1: Create `plugins/sample_report.py`**

```python
"""
Sample report generation: build bash scripts for SGE jobs that call existing
Report_and_Transfer_manual.py + makeReportJson.py, and upload report to LIMS.

Config via .env:
- LIFT_REPORT_SCRIPT_PATH (default /data/shared/Tools/Raw_data_BTS/Manual_script)
- LIFT_REPORT_JSON_SCRIPT_PATH (default /data/shared/Tools/Trans_Epi_Analysis/00_BTS/reportJson)
- LIFT_LIMS_REPORT_DIR (default /data/lims3_data_real/bi/Reports)
- LIFT_LIMS_REPORT_API_URL (default https://api.example.com/api/private/ngsOrd/uploadAnalysisWorkReport)
- LIFT_LIMS_REPORT_API_KEY (default REPLACE_WITH_YOUR_LIMS_API_KEY)
"""
from __future__ import annotations

import json
import logging
import os
import tempfile
from datetime import datetime
from typing import Any

logger = logging.getLogger(__name__)


def build_report_script(
    order_id: str,
    abs_path: str,
    run_dir: str,
    read_len: str,
    se_pe: str,
    *,
    report_script_path: str = "/data/shared/Tools/Raw_data_BTS/Manual_script",
    report_json_script_path: str = "/data/shared/Tools/Trans_Epi_Analysis/00_BTS/reportJson",
    link_date: str | None = None,
) -> str:
    """Build bash script content for SGE report generation job."""
    if link_date is None:
        link_date = datetime.now().strftime("%Y%m")

    return f"""#!/bin/bash
set -e
cd {abs_path}/{run_dir}

# Step 1: Report_and_Transfer_manual.py
python {report_script_path}/Report_and_Transfer_manual.py \\
    {order_id} {abs_path} link {read_len} {se_pe}

# Step 2: makeReportJson.py
{report_json_script_path}/makeReportJson.py \\
    ROL Raw {order_id} {run_dir} \\
    --deliver_type CLOUD --makeReport yes --link_date {link_date}
"""


def prepare_sample_report(
    order_id: str,
    project_root: str,
    run_dir: str,
    read_len: str,
    se_pe: str,
    *,
    report_script_path: str = "/data/shared/Tools/Raw_data_BTS/Manual_script",
    report_json_script_path: str = "/data/shared/Tools/Trans_Epi_Analysis/00_BTS/reportJson",
) -> str:
    """
    Generate report bash script and write to a temp file.
    Returns the local path to the bash script (for queue_submission).
    """
    abs_path = f"{project_root}/{order_id}"
    script_content = build_report_script(
        order_id=order_id,
        abs_path=abs_path,
        run_dir=run_dir,
        read_len=read_len,
        se_pe=se_pe,
        report_script_path=report_script_path,
        report_json_script_path=report_json_script_path,
    )

    fd, script_path = tempfile.mkstemp(prefix=f"report_{order_id}_", suffix=".sh")
    try:
        with os.fdopen(fd, "w") as f:
            f.write(script_content)
    except Exception:
        os.close(fd)
        raise

    logger.info("prepare_sample_report: wrote script to %s for order_id=%s", script_path, order_id)
    return script_path


def upload_report_to_lims(
    order_id: str,
    report_path: str,
    ssh_hook: Any,
    run_remote_fn: Any,
    *,
    lims_report_dir: str = "/data/lims3_data_real/bi/Reports",
    lims_api_url: str = "https://api.example.com/api/private/ngsOrd/uploadAnalysisWorkReport",
    lims_api_key: str = "REPLACE_WITH_YOUR_LIMS_API_KEY",
    timeout: int = 120,
) -> dict[str, Any]:
    """
    Copy report PDF to LIMS report directory and call upload API.

    Steps:
    1. cp report PDF to {lims_report_dir}/{order_id}.pdf
    2. curl LIMS upload API
    3. Verify response contains "Result":"Success"

    Returns: {"uploaded": bool, "message": str}
    """
    dest_path = f"{lims_report_dir}/{order_id}.pdf"

    # Step 1: Copy report
    safe_src = report_path.replace("'", "'\"'\"'")
    safe_dst = dest_path.replace("'", "'\"'\"'")
    cp_cmd = f"cp '{safe_src}' '{safe_dst}'"
    out, exit_status = run_remote_fn(ssh_hook, cp_cmd, timeout=timeout)
    if exit_status != 0:
        return {"uploaded": False, "message": f"cp failed: {out}"}

    # Step 2: Call LIMS API
    payload = json.dumps({"ordNo": order_id, "filePath": dest_path})
    safe_payload = payload.replace("'", "'\"'\"'")
    curl_cmd = (
        f"curl -sk -X POST '{lims_api_url}' "
        f"-H 'Content-Type: application/json' "
        f"-H 'x-api-key: {lims_api_key}' "
        f"-d '{safe_payload}'"
    )
    out, exit_status = run_remote_fn(ssh_hook, curl_cmd, timeout=timeout)
    if exit_status != 0:
        return {"uploaded": False, "message": f"curl failed (exit={exit_status}): {out}"}

    # Step 3: Verify response
    try:
        resp = json.loads(out)
        if resp.get("Result") == "Success":
            logger.info("upload_report_to_lims: success for order_id=%s", order_id)
            return {"uploaded": True, "message": "OK"}
        else:
            return {"uploaded": False, "message": f"API response: {out}"}
    except (json.JSONDecodeError, ValueError):
        return {"uploaded": False, "message": f"unexpected API response: {out}"}
```

- [ ] **Step 2: Commit**

```bash
git add plugins/sample_report.py
git commit -m "feat: add sample_report plugin with build_report_script, prepare_sample_report, upload_report_to_lims"
```

---

## Task 5: Plugin — `prepare_demux_summary_xlsx()` in `bcl_sav_deliverables.py`

**Files:**
- Modify: `plugins/bcl_sav_deliverables.py`

- [ ] **Step 1: Add `prepare_demux_summary_xlsx()` function**

Add at the end of `plugins/bcl_sav_deliverables.py`:

```python
def prepare_demux_summary_xlsx(
    order_id: str,
    pg_hook: Any,
    ssh_hook: Any,
    *,
    project_deliverable_root: str,
    multiqc_base: str,
    retention_days: int = 90,
    timeout: int = 120,
) -> dict[str, Any]:
    """
    Generate demux_summary XLSX from SAV analysis data (3 sheets, lane-filtered).

    Sheets:
    - "SAV Summary": from multiqc_sav.txt
    - "Read Metrics": from sav-read-metrics-summary-table.txt
    - "Lane Metrics": from sav-lane-metrics-summary-table.txt (filtered by customer lanes)

    Multiple run_dirs: append rows (shared headers).
    Output: {project_deliverable_root}/{order_id}/LIFT_merge/{order_id}.sav_summary.xlsx

    Returns: {"prepared": bool, "xlsx_path": str | None, "message": str}
    """
    import openpyxl

    run_dir_lanes = get_run_dir_lanes_for_order(pg_hook, order_id, retention_days)
    if not run_dir_lanes:
        logger.warning("prepare_demux_summary_xlsx: no run_dir/lane rows for order_id=%s", order_id)
        return {"prepared": False, "xlsx_path": None, "message": "No sample_sheet rows for order"}

    # Group lanes by run_dir
    run_dir_to_lanes: dict[str, set[str]] = {}
    for run_dir, lane in run_dir_lanes:
        run_dir = run_dir.strip()
        lane = lane.strip()
        if not run_dir:
            continue
        run_dir_to_lanes.setdefault(run_dir, set())
        if lane:
            run_dir_to_lanes[run_dir].add(lane)

    SAV_SUMMARY_FILE = "multiqc_sav.txt"

    # Collect data from all run_dirs
    sav_rows: list[list[str]] = []
    sav_header: list[str] | None = None
    read_rows: list[list[str]] = []
    read_header: list[str] | None = None
    lane_rows: list[list[str]] = []
    lane_header: list[str] | None = None

    with ssh_hook.get_conn() as client:
        for run_dir in sorted(run_dir_to_lanes.keys()):
            lanes_set = run_dir_to_lanes[run_dir]
            data_dir = f"{multiqc_base}/{run_dir}/{run_dir}.sav_report.multiqc_data"

            # Read 3 SAV files
            for fname, header_ref, rows_ref, do_filter in [
                (SAV_SUMMARY_FILE, "sav", sav_rows, False),
                (SAV_READ_SUMMARY_FILE, "read", read_rows, False),
                (SAV_LANE_SUMMARY_FILE, "lane", lane_rows, True),
            ]:
                fpath = f"{data_dir}/{fname}"
                _, stdout, _ = client.exec_command(f"cat '{fpath}' 2>/dev/null", timeout=timeout)
                content = (stdout.read().decode() or "").strip()
                if not content:
                    continue

                lines = content.splitlines()
                file_header = lines[0].split("\t")
                data_lines = lines[1:]

                if do_filter and lanes_set:
                    # Filter lane metrics by allowed lanes
                    try:
                        sample_idx = next(
                            i for i, h in enumerate(file_header) if h.strip() == "Sample"
                        )
                    except StopIteration:
                        sample_idx = None

                    if sample_idx is not None:
                        filtered_lines = []
                        for dl in data_lines:
                            if not dl.strip():
                                continue
                            fields = dl.split("\t")
                            sample_val = fields[sample_idx] if sample_idx < len(fields) else ""
                            lane = _lane_from_sample_column(sample_val)
                            if lane is not None and lane in lanes_set:
                                filtered_lines.append(dl)
                        data_lines = filtered_lines

                # Set header or verify same
                if fname == SAV_SUMMARY_FILE:
                    if sav_header is None:
                        sav_header = file_header
                elif fname == SAV_READ_SUMMARY_FILE:
                    if read_header is None:
                        read_header = file_header
                elif fname == SAV_LANE_SUMMARY_FILE:
                    if lane_header is None:
                        lane_header = file_header

                for dl in data_lines:
                    if not dl.strip():
                        continue
                    rows_ref.append(dl.split("\t"))

    # Build XLSX
    wb = openpyxl.Workbook()
    # Remove default sheet
    wb.remove(wb.active)

    def _write_sheet(name: str, header: list[str] | None, rows: list[list[str]]) -> None:
        ws = wb.create_sheet(title=name)
        if header:
            ws.append(header)
        for row in rows:
            ws.append(row)

    _write_sheet("SAV Summary", sav_header, sav_rows)
    _write_sheet("Read Metrics", read_header, read_rows)
    _write_sheet("Lane Metrics", lane_header, lane_rows)

    # Write XLSX to temp file, then SFTP upload
    import tempfile
    fd, tmp_local = tempfile.mkstemp(prefix=f"demux_{order_id}_", suffix=".xlsx")
    os.close(fd)
    wb.save(tmp_local)

    xlsx_dest = f"{project_deliverable_root}/{order_id}/LIFT_merge/{order_id}.sav_summary.xlsx"
    with ssh_hook.get_conn() as client:
        sftp = client.open_sftp()
        try:
            # Ensure dest dir exists
            _, stdout_mkdir, _ = client.exec_command(
                f"mkdir -p '{project_deliverable_root}/{order_id}/LIFT_merge'",
                timeout=timeout,
            )
            stdout_mkdir.channel.recv_exit_status()
            sftp.put(tmp_local, xlsx_dest)
        finally:
            sftp.close()

    os.unlink(tmp_local)

    logger.info(
        "prepare_demux_summary_xlsx: order_id=%s wrote %s (sav=%d read=%d lane=%d rows)",
        order_id, xlsx_dest, len(sav_rows), len(read_rows), len(lane_rows),
    )
    return {"prepared": True, "xlsx_path": xlsx_dest, "message": "OK"}
```

- [ ] **Step 2: Add `import os` to the top of `bcl_sav_deliverables.py`**

At the top of `plugins/bcl_sav_deliverables.py`, after the existing imports (line 17), add:

```python
import os
```

- [ ] **Step 3: Commit**

```bash
git add plugins/bcl_sav_deliverables.py
git commit -m "feat: add prepare_demux_summary_xlsx to bcl_sav_deliverables"
```

---

## Task 6: DAG — `prepare()` changes + `parse_confirm_lanes_task` rename

**Files:**
- Modify: `dags/order_delivery_triggerer_dag.py:39-43,251-317,588-680,1602-1604`

- [ ] **Step 1: Update imports — remove `detect_pre_merged_files`, add `cat_merge_fastq_for_order`**

At `dags/order_delivery_triggerer_dag.py:38-43`, change:

```python
try:
    from sqs_file_validation import validate_order_sqs_and_deliverables, parse_confirm_lanes, detect_pre_merged_files
except ImportError:
    validate_order_sqs_and_deliverables = None
    parse_confirm_lanes = None
    detect_pre_merged_files = None
```

to:

```python
try:
    from sqs_file_validation import validate_order_sqs_and_deliverables, parse_confirm_lanes, cat_merge_fastq_for_order
except ImportError:
    validate_order_sqs_and_deliverables = None
    parse_confirm_lanes = None
    cat_merge_fastq_for_order = None
```

- [ ] **Step 2: Add imports for new plugins**

After the existing `undetermined_deliverables` import block (line 58), add:

```python
try:
    from bcl_sav_deliverables import prepare_demux_summary_xlsx
except ImportError:
    prepare_demux_summary_xlsx = None

try:
    from sample_report import prepare_sample_report, upload_report_to_lims
except ImportError:
    prepare_sample_report = None
    upload_report_to_lims = None
```

- [ ] **Step 3: Add `ord_unt_rpt_nm`, `is_fast`, `ord_grde_nm` query + XCom push to `prepare()`**

In `prepare()`, after `deliverables = ...` (line 307) and before `is_fast = ...` (line 309), add:

```python
    # Query ord_unt_rpt_nm for merge decision (Per Lane vs merged)
    ord_unt_rpt_nm = ""
    try:
        hook2 = PostgresHook(postgres_conn_id=_get_db_conn_id())
        conn2 = hook2.get_conn()
        with conn2.cursor() as cur2:
            cur2.execute(
                f'SELECT ord_unt_rpt_nm FROM "{ORDER_LEVEL_DELIVERABLES_INFO_TABLE}" WHERE order_id = %s',
                (order_id,),
            )
            row2 = cur2.fetchone()
            ord_unt_rpt_nm = (row2[0] or "").strip() if row2 else ""
        conn2.close()
    except Exception as e:
        logger.warning("prepare: failed to query ord_unt_rpt_nm for %s: %s", order_id, e)
```

Then, after the `ti.xcom_push(key="email", ...)` line (314), add:

```python
    ti.xcom_push(key="ord_unt_rpt_nm", value=ord_unt_rpt_nm)
```

Update the return statement (line 317) to include `ord_unt_rpt_nm`:

```python
    return {"order_id": order_id, "deliverables": deliverables, "ord_unt_rpt_nm": ord_unt_rpt_nm}
```

- [ ] **Step 4: Rename `validate_sqs_and_deliverables` → `parse_confirm_lanes_task` function**

Replace the entire `validate_sqs_and_deliverables()` function (lines 588–680) with a stripped-down version:

```python
def parse_confirm_lanes_task_fn(**context: Any) -> dict[str, Any]:
    """
    Parse confirm.txt only — stripped of SQS validation and pre-merged detection.
    Update sample_sheet_for_delivery.confirm_status, push confirm_lane_info to XCom.
    """
    ti = context["ti"]
    data = ti.xcom_pull(task_ids="prepare")
    if not data:
        raise ValueError("No data from prepare")
    order_id = (data.get("order_id") or "").strip()
    if not order_id:
        raise ValueError("parse_confirm_lanes_task: no order_id from prepare")

    is_fast = ti.xcom_pull(task_ids="prepare", key="is_fast")
    if is_fast:
        raise AirflowSkipException("parse_confirm_lanes_task: FLEX order — skip")

    project_root = get_config_optional("ftp_upload", "project_deliverable_root", "/data/shared/Analysis/Project").strip() or "/data/shared/Analysis/Project"

    confirm_lane_info: dict[str, Any] = {}
    if parse_confirm_lanes:
        confirm_result = parse_confirm_lanes(order_id, DATATRANSFER_CONN_ID, project_root, timeout=120)
        samples = confirm_result.get("samples", {})
        logger.info("parse_confirm_lanes_task: confirm parsed: %d samples", len(samples))

        if samples:
            db_conn_id = _get_db_conn_id()
            hook = PostgresHook(postgres_conn_id=db_conn_id)
            conn = hook.get_conn()
            try:
                with conn.cursor() as cur:
                    for sid, info in samples.items():
                        status = info.get("confirm_status", "")
                        cur.execute(
                            f"""UPDATE "{SAMPLE_SHEET_FOR_DELIVERY_TABLE}"
                                SET confirm_status = %s
                                WHERE project = %s AND sample_id = %s""",
                            (status, order_id, sid),
                        )
                conn.commit()
                logger.info("parse_confirm_lanes_task: updated confirm_status for %d samples", len(samples))
            finally:
                conn.close()

        confirm_lane_info = samples
        ti.xcom_push(key="confirm_lane_info", value=confirm_lane_info)
    else:
        logger.warning("parse_confirm_lanes_task: plugin not available; skip")

    return {"order_id": order_id, "confirm_samples_count": len(confirm_lane_info), "message": "OK"}
```

- [ ] **Step 5: Commit**

```bash
git add dags/order_delivery_triggerer_dag.py
git commit -m "feat: update prepare() with ord_unt_rpt_nm, rename validate_sqs_and_deliverables to parse_confirm_lanes_task"
```

---

## Task 7: DAG — Add `cat_merge_fastq`, `validate_sqs`, SGE tasks, report, HITL, demux_summary

**Files:**
- Modify: `dags/order_delivery_triggerer_dag.py`

This is the main DAG restructure. Add new task functions and task definitions.

- [ ] **Step 1: Add `cat_merge_fastq` task function**

Add after `parse_confirm_lanes_task_fn`:

```python
def cat_merge_fastq(**context: Any) -> dict[str, Any]:
    """Cat-merge or pass-through FASTQ based on ord_unt_rpt_nm."""
    ti = context["ti"]
    data = ti.xcom_pull(task_ids="prepare")
    if not data:
        raise ValueError("No data from prepare")
    order_id = (data.get("order_id") or "").strip()
    if not order_id:
        raise ValueError("cat_merge_fastq: no order_id from prepare")

    is_fast = ti.xcom_pull(task_ids="prepare", key="is_fast")
    if is_fast:
        raise AirflowSkipException("cat_merge_fastq: FLEX order — skip")

    if not cat_merge_fastq_for_order:
        raise ValueError("cat_merge_fastq: plugin not available")

    ord_unt_rpt_nm = data.get("ord_unt_rpt_nm", "")
    confirm_lane_info = ti.xcom_pull(task_ids="parse_confirm_lanes", key="confirm_lane_info") or {}
    project_root = (
        get_config_optional("ftp_upload", "project_deliverable_root", "").strip()
        or get_config_optional("deliverables", "project_deliverable_root", "/data/shared/Analysis/Project").strip()
        or "/data/shared/Analysis/Project"
    )

    result = cat_merge_fastq_for_order(
        order_id=order_id,
        ssh_conn_id=DATATRANSFER_CONN_ID,
        project_root=project_root,
        confirm_lane_info=confirm_lane_info,
        ord_unt_rpt_nm=ord_unt_rpt_nm,
    )
    prepared_files = result.get("prepared_fastq_files", [])
    ti.xcom_push(key="prepared_fastq_files", value=prepared_files)
    logger.info("cat_merge_fastq: order_id=%s files=%d", order_id, len(prepared_files))
    return result
```

- [ ] **Step 2: Add SQS SGE task functions**

Add after `cat_merge_fastq`:

```python
def sqs_submit(**context: Any) -> str:
    """Generate SQS calc bash script and submit to SGE."""
    import tempfile
    from utils.queue_submission import queue_submission
    from utils.config import get_config_optional

    ti = context["ti"]
    data = ti.xcom_pull(task_ids="prepare")
    order_id = (data.get("order_id") or "").strip()

    is_fast = ti.xcom_pull(task_ids="prepare", key="is_fast")
    if is_fast:
        raise AirflowSkipException("sqs_submit: FLEX order — skip")

    prepared_files = ti.xcom_pull(task_ids="cat_merge_fastq", key="prepared_fastq_files") or []
    if not prepared_files:
        raise AirflowSkipException("sqs_submit: no prepared_fastq_files")

    sqs_path = get_config_optional("sqs", "calc_path", "/data/shared/BI_Analysis/bi2/AESPA/bin").strip()

    # Group files by sample_id
    from collections import defaultdict
    by_sample: dict[str, list[dict]] = defaultdict(list)
    for f in prepared_files:
        by_sample[f["sample_id"]].append(f)

    # Build bash script
    lines = ["#!/bin/bash", "set -e"]
    for sid, files in sorted(by_sample.items()):
        reads = {f["read"]: f["path"] for f in files}
        prefix = sid
        if "1" in reads and "2" in reads:
            # Paired-end
            lines.append(f"{sqs_path}/sqs_calc {reads['1']} -o {prefix}_1.fq_stats.csv &")
            lines.append(f"{sqs_path}/sqs_calc {reads['2']} -o {prefix}_2.fq_stats.csv &")
            lines.append("wait")
            lines.append(
                f"{sqs_path}/sqs_merge.py "
                f"--sample_name {prefix} "
                f"--input_file1 {prefix}_1.fq_stats.csv "
                f"--input_file2 {prefix}_2.fq_stats.csv "
                f"--output_file {prefix}.sqs"
            )
        elif "1" in reads:
            # Single-end
            lines.append(f"{sqs_path}/sqs_calc {reads['1']} -t sqs -n {prefix}")

    script_content = "\n".join(lines) + "\n"
    fd, script_path = tempfile.mkstemp(prefix=f"sqs_{order_id}_", suffix=".sh")
    with os.fdopen(fd, "w") as f:
        f.write(script_content)

    job_id = queue_submission(bash_path=script_path, num_slots=1, **context)
    os.unlink(script_path)
    return job_id


def sqs_watch(**context: Any) -> str:
    """Watch SQS SGE job until complete."""
    from utils.queue_submission import watch_sge_job

    ti = context["ti"]
    is_fast = ti.xcom_pull(task_ids="prepare", key="is_fast")
    if is_fast:
        raise AirflowSkipException("sqs_watch: FLEX order — skip")

    job_id = ti.xcom_pull(task_ids="sqs_submit")
    if not job_id:
        raise AirflowSkipException("sqs_watch: no job_id from sqs_submit")
    return watch_sge_job(job_id=str(job_id), **context)


def sqs_clean_up(**context: Any) -> None:
    """Clean up SQS SGE workspace."""
    from utils.queue_submission import queue_submission_clean_up
    queue_submission_clean_up(upstream_task_id="sqs_submit", **context)
```

- [ ] **Step 3: Add FastQC SGE task functions**

```python
def fastqc_submit(**context: Any) -> str:
    """Generate FastQC bash script and submit to SGE."""
    import tempfile
    from utils.queue_submission import queue_submission
    from utils.config import get_config_optional

    ti = context["ti"]
    data = ti.xcom_pull(task_ids="prepare")
    order_id = (data.get("order_id") or "").strip()

    is_fast = ti.xcom_pull(task_ids="prepare", key="is_fast")
    if is_fast:
        raise AirflowSkipException("fastqc_submit: FLEX order — skip")

    prepared_files = ti.xcom_pull(task_ids="cat_merge_fastq", key="prepared_fastq_files") or []
    if not prepared_files:
        raise AirflowSkipException("fastqc_submit: no prepared_fastq_files")

    fastqc_path = get_config_optional("fastqc", "path", "/shared/Tools/bcl2fastq/demulti_v3/FastQC/FastQC_v0.11.7/fastqc").strip()

    lines = ["#!/bin/bash", "set -e"]
    for f in prepared_files:
        fq_path = f["path"]
        out_dir = fq_path.rsplit("/", 1)[0] if "/" in fq_path else "."
        lines.append(f"{fastqc_path} -o {out_dir} {fq_path}")

    script_content = "\n".join(lines) + "\n"
    fd, script_path = tempfile.mkstemp(prefix=f"fastqc_{order_id}_", suffix=".sh")
    with os.fdopen(fd, "w") as f:
        f.write(script_content)

    job_id = queue_submission(bash_path=script_path, num_slots=8, **context)
    os.unlink(script_path)
    return job_id


def fastqc_watch(**context: Any) -> str:
    """Watch FastQC SGE job until complete."""
    from utils.queue_submission import watch_sge_job

    ti = context["ti"]
    is_fast = ti.xcom_pull(task_ids="prepare", key="is_fast")
    if is_fast:
        raise AirflowSkipException("fastqc_watch: FLEX order — skip")

    job_id = ti.xcom_pull(task_ids="fastqc_submit")
    if not job_id:
        raise AirflowSkipException("fastqc_watch: no job_id from fastqc_submit")
    return watch_sge_job(job_id=str(job_id), **context)


def fastqc_clean_up(**context: Any) -> None:
    """Clean up FastQC SGE workspace."""
    from utils.queue_submission import queue_submission_clean_up
    queue_submission_clean_up(upstream_task_id="fastqc_submit", **context)
```

- [ ] **Step 4: Add `validate_sqs` task function (after SGE)**

```python
def validate_sqs(**context: Any) -> dict[str, Any]:
    """SQS validation after SGE SQS calc. Fail if 0 SQS files found."""
    ti = context["ti"]
    data = ti.xcom_pull(task_ids="prepare")
    order_id = (data.get("order_id") or "").strip()

    is_fast = ti.xcom_pull(task_ids="prepare", key="is_fast")
    if is_fast:
        raise AirflowSkipException("validate_sqs: FLEX order — skip")

    project_root = get_config_optional("ftp_upload", "project_deliverable_root", "/data/shared/Analysis/Project").strip() or "/data/shared/Analysis/Project"

    if not validate_order_sqs_and_deliverables:
        raise ValueError("validate_sqs: sqs plugin not available")

    compression_ratio = float(get_config_optional("sqs", "fastq_compression_ratio", "4").strip() or "4")
    tolerance_low = float(get_config_optional("sqs", "size_tolerance_low", "0.7").strip() or "0.7")
    tolerance_high = float(get_config_optional("sqs", "size_tolerance_high", "1.3").strip() or "1.3")
    timeout = int(get_config_optional("sqs", "ssh_timeout", "120").strip() or "120")

    sqs_result = validate_order_sqs_and_deliverables(
        order_id, DATATRANSFER_CONN_ID, project_root,
        compression_ratio=compression_ratio, tolerance_low=tolerance_low,
        tolerance_high=tolerance_high, timeout=timeout,
    )
    if not sqs_result.get("passed"):
        raise ValueError(f"validate_sqs: SQS check failed for {order_id}: {sqs_result.get('message')}")

    logger.info("validate_sqs: order_id=%s passed", order_id)
    return sqs_result
```

- [ ] **Step 5: Add report SGE task functions**

```python
def report_submit(**context: Any) -> str:
    """Generate report bash script and submit to SGE."""
    import tempfile
    from utils.queue_submission import queue_submission

    ti = context["ti"]
    data = ti.xcom_pull(task_ids="prepare")
    order_id = (data.get("order_id") or "").strip()

    is_fast = ti.xcom_pull(task_ids="prepare", key="is_fast")
    if is_fast:
        raise AirflowSkipException("report_submit: FLEX order — skip")

    if not prepare_sample_report:
        raise ValueError("report_submit: sample_report plugin not available")

    project_root = (
        get_config_optional("ftp_upload", "project_deliverable_root", "").strip()
        or get_config_optional("deliverables", "project_deliverable_root", "/data/shared/Analysis/Project").strip()
        or "/data/shared/Analysis/Project"
    )
    report_script_path = get_config_optional("report", "script_path", "/data/shared/Tools/Raw_data_BTS/Manual_script").strip()
    report_json_script_path = get_config_optional("report", "json_script_path", "/data/shared/Tools/Trans_Epi_Analysis/00_BTS/reportJson").strip()

    # Get run_dir, read_len, se_pe from sample_sheet_for_delivery
    db_conn_id = _get_db_conn_id()
    hook = PostgresHook(postgres_conn_id=db_conn_id)
    conn = hook.get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                f"""SELECT DISTINCT run_dir, run_scale, library_layout
                    FROM "{SAMPLE_SHEET_FOR_DELIVERY_TABLE}"
                    WHERE project = %s
                    ORDER BY run_dir LIMIT 1""",
                (order_id,),
            )
            row = cur.fetchone()
    finally:
        conn.close()

    if not row:
        raise ValueError(f"report_submit: no sample_sheet rows for {order_id}")

    run_dir = (row[0] or "").strip()
    run_scale = (row[1] or "").strip()  # e.g. "151 x 2"
    library_layout = (row[2] or "").strip()  # e.g. "PE" or "SE"

    # Extract read_len from run_scale (e.g. "151 x 2" → "151")
    read_len = run_scale.split("x")[0].strip() if "x" in run_scale else run_scale.strip()
    se_pe = "pe" if library_layout.upper() in ("PE", "PAIRED") else "se"

    script_path = prepare_sample_report(
        order_id=order_id,
        project_root=project_root,
        run_dir=run_dir,
        read_len=read_len,
        se_pe=se_pe,
        report_script_path=report_script_path,
        report_json_script_path=report_json_script_path,
    )

    # Push report_path for downstream
    report_path = f"{project_root}/{order_id}/{run_dir}/{order_id}.pdf"
    ti.xcom_push(key="report_path", value=report_path)

    job_id = queue_submission(bash_path=script_path, num_slots=1, **context)
    os.unlink(script_path)
    return job_id


def report_watch(**context: Any) -> str:
    """Watch report SGE job until complete."""
    from utils.queue_submission import watch_sge_job

    ti = context["ti"]
    is_fast = ti.xcom_pull(task_ids="prepare", key="is_fast")
    if is_fast:
        raise AirflowSkipException("report_watch: FLEX order — skip")

    job_id = ti.xcom_pull(task_ids="report_submit")
    if not job_id:
        raise AirflowSkipException("report_watch: no job_id from report_submit")
    return watch_sge_job(job_id=str(job_id), **context)


def report_clean_up(**context: Any) -> None:
    """Clean up report SGE workspace."""
    from utils.queue_submission import queue_submission_clean_up
    queue_submission_clean_up(upstream_task_id="report_submit", **context)
```

- [ ] **Step 6: Add `operator_approval` markdown body and `upload_report_to_lims_task_fn`**

```python
OPERATOR_APPROVAL_BODY = """## Report Ready for Review

**Order ID**: {{ ti.xcom_pull(task_ids='prepare')['order_id'] }}
**Report Path**: {{ ti.xcom_pull(task_ids='report_submit', key='report_path') }}
**Delivery Method**: {{ ti.xcom_pull(task_ids='resolve_delivery_method') }}

### Action Required
1. Review the generated report at the path above
2. Mark **"Analysis Complete"** in LIMS for this order
3. Return here and click **Approve** to proceed with report upload and data delivery

> Rejecting will skip report upload and cancel data delivery for this order.
"""


def upload_report_to_lims_task_fn(**context: Any) -> dict[str, Any]:
    """Copy report PDF to LIMS dir and call upload API."""
    ti = context["ti"]
    data = ti.xcom_pull(task_ids="prepare")
    order_id = (data.get("order_id") or "").strip()

    is_fast = ti.xcom_pull(task_ids="prepare", key="is_fast")
    if is_fast:
        raise AirflowSkipException("upload_report_to_lims: FLEX order — skip")

    if not upload_report_to_lims:
        raise ValueError("upload_report_to_lims: plugin not available")

    report_path = ti.xcom_pull(task_ids="report_submit", key="report_path") or ""
    if not report_path:
        raise ValueError("upload_report_to_lims: no report_path from report_submit")

    ssh_conn_id = _get_sample_sheet_conn_id()
    ssh_hook = SSHHook(ssh_conn_id=ssh_conn_id)

    lims_report_dir = get_config_optional("lims", "report_dir", "/data/lims3_data_real/bi/Reports").strip()
    lims_api_url = get_config_optional("lims", "report_api_url", "https://api.example.com/api/private/ngsOrd/uploadAnalysisWorkReport").strip()
    lims_api_key = get_config_optional("lims", "report_api_key", "REPLACE_WITH_YOUR_LIMS_API_KEY").strip()

    result = upload_report_to_lims(
        order_id=order_id,
        report_path=report_path,
        ssh_hook=ssh_hook,
        run_remote_fn=run_remote,
        lims_report_dir=lims_report_dir,
        lims_api_url=lims_api_url,
        lims_api_key=lims_api_key,
    )
    if not result.get("uploaded"):
        raise ValueError(f"upload_report_to_lims failed: {result.get('message')}")

    logger.info("upload_report_to_lims: order_id=%s result=%s", order_id, result)
    return result
```

- [ ] **Step 7: Add `prepare_demux_summary` task function**

```python
def prepare_demux_summary(**context: Any) -> dict[str, Any]:
    """Generate demux_summary XLSX if 'demux_summary' in deliverables."""
    ti = context["ti"]
    data = ti.xcom_pull(task_ids="prepare")
    if not data:
        raise ValueError("No data from prepare")
    order_id = (data.get("order_id") or "").strip()

    is_fast = ti.xcom_pull(task_ids="prepare", key="is_fast")
    if is_fast:
        raise AirflowSkipException("prepare_demux_summary: FLEX order — skip")

    deliverables = data.get("deliverables") or []
    if "demux_summary" not in deliverables:
        logger.info("prepare_demux_summary: 'demux_summary' not in deliverables; skip")
        return {"order_id": order_id, "prepared": False, "xlsx_path": None}

    if not prepare_demux_summary_xlsx:
        logger.warning("prepare_demux_summary: plugin not available; skip")
        return {"order_id": order_id, "prepared": False, "xlsx_path": None}

    project_root = (
        get_config_optional("ftp_upload", "project_deliverable_root", "").strip()
        or get_config_optional("deliverables", "project_deliverable_root", "/data/shared/Analysis/Project").strip()
        or "/data/shared/Analysis/Project"
    )
    multiqc_base = (
        get_config_optional("multiqc", "for_runs_base", "/data/shared/Pipeline/Multiqc_for_runs").strip()
        or "/data/shared/Pipeline/Multiqc_for_runs"
    )
    ssh_conn_id = DATATRANSFER_CONN_ID
    ssh_hook = SSHHook(ssh_conn_id=ssh_conn_id)
    hook = PostgresHook(postgres_conn_id=_get_db_conn_id())

    result = prepare_demux_summary_xlsx(
        order_id=order_id,
        pg_hook=hook,
        ssh_hook=ssh_hook,
        project_deliverable_root=project_root,
        multiqc_base=multiqc_base,
        retention_days=_get_sample_sheet_retention_days(),
    )
    xlsx_path = result.get("xlsx_path")
    if xlsx_path:
        ti.xcom_push(key="demux_summary_path", value=xlsx_path)
    logger.info("prepare_demux_summary: order_id=%s result=%s", order_id, result.get("message"))
    return {"order_id": order_id, **result}
```

- [ ] **Step 8: Commit**

```bash
git add dags/order_delivery_triggerer_dag.py
git commit -m "feat: add cat_merge, SQS/FastQC/report SGE tasks, HITL approval, LIMS upload, demux_summary task functions"
```

---

## Task 8: DAG — Simplify `deliver_ftp()` and restructure task graph

**Files:**
- Modify: `dags/order_delivery_triggerer_dag.py:1118-1271,1570-1669`

- [ ] **Step 1: Simplify `deliver_ftp()`**

Replace the entire `deliver_ftp()` function (lines 1118–1271) with a simplified version that uses `prepared_fastq_files` from XCom:

```python
def deliver_ftp(**context: Any) -> dict[str, Any]:
    """
    FTP delivery: transfer prepared FASTQ files (already merged or lane) to FTP destination.
    Uses prepared_fastq_files from cat_merge_fastq XCom.
    """
    ti = context["ti"]

    if pull_delivery_context:
        ctx = pull_delivery_context(
            ti,
            db_conn_id=_get_db_conn_id(),
            order_table=ORDER_LEVEL_DELIVERABLES_INFO_TABLE,
        )
        order_id = ctx.order_id
        email = ctx.email
    else:
        prepare_data = ti.xcom_pull(task_ids="prepare") or {}
        order_id = (prepare_data.get("order_id") or "").strip()
        if not order_id:
            raise ValueError("deliver_ftp: no order_id from prepare")
        email = ti.xcom_pull(task_ids="prepare", key="email") or ""
        if not email:
            hook = PostgresHook(postgres_conn_id=_get_db_conn_id())
            conn = hook.get_conn()
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        f'SELECT email1 FROM "{ORDER_LEVEL_DELIVERABLES_INFO_TABLE}" WHERE order_id = %s',
                        (order_id,),
                    )
                    row = cur.fetchone()
                    email = (row[0] or "").strip() if row and row[0] else ""
            finally:
                conn.close()
        if not email:
            raise ValueError(f"deliver_ftp: no email for order_id={order_id}")

    ftp_conn_id = (
        _get_ftp_conn_id() if _get_ftp_conn_id else
        get_config_optional("fast_deliver", "conn", DATATRANSFER_CONN_ID).strip() or DATATRANSFER_CONN_ID
    )
    ftp_base = (
        _get_ftp_base_path().rstrip("/") if _get_ftp_base_path else
        get_config_optional("fast_deliver", "ftp_path", "/local/customer/Files").strip().rstrip("/")
    )
    ssh_hook = SSHHook(ssh_conn_id=ftp_conn_id)

    # Try prepared_fastq_files from cat_merge_fastq (new flow)
    prepared_files = ti.xcom_pull(task_ids="cat_merge_fastq", key="prepared_fastq_files") or []

    if prepared_files and deliver_ftp_for_order:
        from ftp_delivery import setup_ftp_user, create_order_directory, rsync_files
        customer_info_path = get_config_optional("fast_deliver", "customer_info_path", "/local/customer/account_info/customer_info.csv").strip()
        setup_ftp_user(ssh_hook, email, ftp_base, customer_info_path, timeout=120)
        order_dest = create_order_directory(ssh_hook, email, order_id, ftp_base, timeout=120)

        from collections import defaultdict
        by_sample: dict[str, list[str]] = defaultdict(list)
        for f in prepared_files:
            if f.get("path") and f.get("sample_id"):
                by_sample[f["sample_id"]].append(f["path"])

        total_transferred = 0
        total_failed = 0
        for sid, src_paths in by_sample.items():
            sample_dest = f"{order_dest}/{sid}"
            safe_sd = sample_dest.replace("'", "'\"'\"'")
            _ssh_exec(ssh_hook, f"mkdir -p '{safe_sd}'", timeout=30)
            for src in src_paths:
                safe = src.replace("'", "'\"'\"'")
                _ssh_exec(ssh_hook, f"[ -f '{safe}.md5' ] || md5sum '{safe}' | awk '{{print $1}}' > '{safe}.md5'")
            paths_with_md5 = src_paths + [f"{s}.md5" for s in src_paths]
            r = rsync_files(ssh_hook, paths_with_md5, sample_dest, timeout=14400)
            total_transferred += r.get("transferred", 0)
            total_failed += r.get("failed", 0)

        result = {
            "type": "FTP",
            "order_id": order_id,
            "email": email,
            "path": order_dest,
            "verified": total_failed == 0,
            "files_transferred": total_transferred,
            "message": "OK" if total_failed == 0 else f"{total_failed} files failed",
        }
    elif deliver_ftp_for_order:
        # Fallback: rsync pre-collected fastq deliverables
        fastq_deliverables = ti.xcom_pull(task_ids="collect_fastq_deliverables", key="fastq_deliverables") or []
        if not fastq_deliverables:
            collect_data = ti.xcom_pull(task_ids="collect_fastq_deliverables") or {}
            fastq_deliverables = collect_data.get("fastq_deliverables", [])

        result = deliver_ftp_for_order(
            order_id=order_id,
            email=email,
            fastq_deliverables=fastq_deliverables,
            ssh_hook=ssh_hook,
            ftp_base=ftp_base,
        )
    else:
        logger.warning("deliver_ftp: ftp_delivery plugin not loaded; skip")
        return {"type": "FTP", "order_id": order_id, "verified": False, "message": "plugin not loaded"}

    logger.info("deliver_ftp: order_id=%s result=%s", order_id, {k: v for k, v in result.items() if k not in ("details", "merged_files")})
    return result
```

- [ ] **Step 2: Restructure DAG task definitions and dependencies**

Replace the task definitions section (lines 1570–1669) with:

```python
with DAG(
    dag_id="order_delivery_triggerer",
    default_args=_order_delivery_default_args(),
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    tags=["order", "triggerer", "delivery"],
) as dag:
    prepare_task = PythonOperator(
        task_id="prepare",
        python_callable=prepare,
    )
    resolve_fastq_paths_task = PythonOperator(
        task_id="resolve_fastq_paths",
        python_callable=resolve_fastq_paths,
    )
    collect_fastq_deliverables_task = PythonOperator(
        task_id="collect_fastq_deliverables",
        python_callable=collect_fastq_deliverables,
    )
    check_deliverables_task = PythonOperator(
        task_id="check_deliverables",
        python_callable=check_deliverables,
    )
    prepare_bcl_and_sav_task = PythonOperator(
        task_id="prepare_bcl_and_sav_deliverables",
        python_callable=prepare_bcl_and_sav_deliverables,
    )
    prepare_undetermined_task = PythonOperator(
        task_id="prepare_undetermined_deliverables",
        python_callable=prepare_undetermined_deliverables,
    )
    prepare_demux_summary_task = PythonOperator(
        task_id="prepare_demux_summary",
        python_callable=prepare_demux_summary,
    )
    parse_confirm_lanes_task = PythonOperator(
        task_id="parse_confirm_lanes",
        python_callable=parse_confirm_lanes_task_fn,
    )
    cat_merge_fastq_task = PythonOperator(
        task_id="cat_merge_fastq",
        python_callable=cat_merge_fastq,
    )
    # SGE tasks: SQS
    sqs_submit_task = PythonOperator(
        task_id="sqs_submit",
        python_callable=sqs_submit,
    )
    sqs_watch_task = PythonOperator(
        task_id="sqs_watch",
        python_callable=sqs_watch,
    )
    sqs_clean_up_task = PythonOperator(
        task_id="sqs_clean_up",
        python_callable=sqs_clean_up,
        trigger_rule="all_done",
    )
    # SGE tasks: FastQC
    fastqc_submit_task = PythonOperator(
        task_id="fastqc_submit",
        python_callable=fastqc_submit,
    )
    fastqc_watch_task = PythonOperator(
        task_id="fastqc_watch",
        python_callable=fastqc_watch,
    )
    fastqc_clean_up_task = PythonOperator(
        task_id="fastqc_clean_up",
        python_callable=fastqc_clean_up,
        trigger_rule="all_done",
    )
    # SQS validation (after SGE)
    validate_sqs_task = PythonOperator(
        task_id="validate_sqs",
        python_callable=validate_sqs,
    )
    # SGE tasks: Report
    report_submit_task = PythonOperator(
        task_id="report_submit",
        python_callable=report_submit,
    )
    report_watch_task = PythonOperator(
        task_id="report_watch",
        python_callable=report_watch,
    )
    report_clean_up_task = PythonOperator(
        task_id="report_clean_up",
        python_callable=report_clean_up,
        trigger_rule="all_done",
    )
    # HITL approval
    from airflow.sdk.bases.operator import ApprovalOperator
    operator_approval_task = ApprovalOperator(
        task_id="operator_approval",
        body=OPERATOR_APPROVAL_BODY,
        is_deferrable=True,
    )
    # LIMS upload
    upload_report_task = PythonOperator(
        task_id="upload_report_to_lims",
        python_callable=upload_report_to_lims_task_fn,
    )
    deliverables_ready_sensor = PythonOperator(
        task_id="deliverables_ready_sensor",
        python_callable=deliverables_ready_sensor_fn,
    )
    resolve_delivery_method_task = PythonOperator(
        task_id="resolve_delivery_method",
        python_callable=resolve_delivery_method,
    )
    get_worksheet_data_task = PythonOperator(
        task_id="get_worksheet_data",
        python_callable=get_worksheet_data,
    )
    validate_lib_count_task = PythonOperator(
        task_id="validate_lib_count",
        python_callable=validate_lib_count,
    )
    validate_delivery_info_syntax_task = PythonOperator(
        task_id="validate_delivery_info_syntax",
        python_callable=validate_delivery_info_syntax,
    )
    branch_transfer_method_task = BranchPythonOperator(
        task_id="branch_transfer_method",
        python_callable=lambda **ctx: (ctx["ti"].xcom_pull(task_ids="resolve_delivery_method") or "ftp"),
    )
    aws_task = PythonOperator(
        task_id="aws",
        python_callable=deliver_aws,
    )
    gcp_task = PythonOperator(
        task_id="gcp",
        python_callable=deliver_gcp,
    )
    globus_task = PythonOperator(
        task_id="globus",
        python_callable=deliver_globus,
    )
    ftp_task = PythonOperator(
        task_id="ftp",
        python_callable=deliver_ftp,
    )
    verify_task = PythonOperator(
        task_id="verify_file_sizes",
        python_callable=verify_file_sizes,
        trigger_rule="none_failed_min_one_success",
    )
    notify_google_chat_task = PythonOperator(
        task_id="notify_google_chat",
        python_callable=notify_google_chat,
        trigger_rule="none_failed_min_one_success",
    )
    update_fast_gsheet_task = PythonOperator(
        task_id="update_fast_google_sheet",
        python_callable=update_fast_google_sheet,
        trigger_rule="none_failed_min_one_success",
        queue=_fast_gsheet_queue(),
    )

    # === Dependencies ===
    prepare_task >> resolve_fastq_paths_task
    resolve_fastq_paths_task >> collect_fastq_deliverables_task
    resolve_fastq_paths_task >> get_worksheet_data_task >> validate_lib_count_task >> check_deliverables_task
    resolve_fastq_paths_task >> resolve_delivery_method_task >> validate_delivery_info_syntax_task

    # Deliverable prep (parallel, after check_deliverables)
    check_deliverables_task >> [prepare_bcl_and_sav_task, prepare_undetermined_task, prepare_demux_summary_task]

    # confirm.txt → cat-merge → SGE jobs (parallel)
    check_deliverables_task >> parse_confirm_lanes_task >> cat_merge_fastq_task
    cat_merge_fastq_task >> [sqs_submit_task, fastqc_submit_task]

    # SGE chains
    sqs_submit_task >> sqs_watch_task >> validate_sqs_task
    fastqc_submit_task >> fastqc_watch_task

    # Report depends on FastQC + validate_sqs
    [fastqc_watch_task, validate_sqs_task] >> report_submit_task >> report_watch_task

    # HITL approval after report
    report_watch_task >> operator_approval_task >> upload_report_task

    # SGE cleanups after upload (or skip)
    upload_report_task >> [sqs_clean_up_task, fastqc_clean_up_task, report_clean_up_task]

    # Deliverables ready after cleanups + deliverable prep tasks
    [sqs_clean_up_task, fastqc_clean_up_task, report_clean_up_task, prepare_bcl_and_sav_task, prepare_undetermined_task, prepare_demux_summary_task] >> deliverables_ready_sensor

    # Transfer
    [deliverables_ready_sensor, validate_delivery_info_syntax_task, get_worksheet_data_task, collect_fastq_deliverables_task] >> branch_transfer_method_task
    branch_transfer_method_task >> [aws_task, gcp_task, globus_task, ftp_task] >> verify_task >> notify_google_chat_task >> update_fast_gsheet_task
```

- [ ] **Step 3: Commit**

```bash
git add dags/order_delivery_triggerer_dag.py
git commit -m "feat: simplify deliver_ftp, restructure DAG with new task dependencies"
```

---

## Task 9: DAG parse verification

- [ ] **Step 1: Verify DAG parses without errors**

```bash
cd /home/airflow/LIFT_dev && python -c "
import sys
sys.path.insert(0, 'plugins')
sys.path.insert(0, 'plugins/utils')
# Attempt a basic syntax/import check
import py_compile
py_compile.compile('dags/order_delivery_triggerer_dag.py', doraise=True)
py_compile.compile('plugins/sqs_file_validation.py', doraise=True)
py_compile.compile('plugins/sample_report.py', doraise=True)
py_compile.compile('plugins/bcl_sav_deliverables.py', doraise=True)
print('All files compile OK')
"
```

- [ ] **Step 2: Fix any issues found, commit**

```bash
git add -A
git commit -m "fix: resolve any DAG parse issues"
```
