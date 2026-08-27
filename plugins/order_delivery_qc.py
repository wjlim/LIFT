"""
QC and report task callables for order delivery triggerer DAG.

Covers: BCL/SAV prep, undetermined prep, demux summary, SGE jobs (SQS/FastQC/report),
HITL approval body, LIMS report upload.

DB access: reads sample_sheet_for_delivery (run_dir, library_layout).

Used by:
  - dags/order_delivery_triggerer_dag.py
"""
from __future__ import annotations

import logging
import os
import tempfile
from typing import Any

from airflow.exceptions import AirflowSkipException
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.ssh.hooks.ssh import SSHHook

from order_delivery_common import (
    SAMPLE_SHEET_FOR_DELIVERY_TABLE,
    ORDER_LEVEL_DELIVERABLES_INFO_TABLE,
    _get_db_conn_id,
    _get_report_transfer_conn_id,
    _get_sample_sheet_conn_id,
    _get_sample_sheet_retention_days,
    _lims_completion_frozen,
)
from utils import run_remote
from utils.config import get_config_optional
from bcl_sav_deliverables import prepare_bcl_and_sav_for_order, prepare_demux_summary_xlsx
from undetermined_deliverables import prepare_undetermined_for_order
from sample_report import (
    prepare_sample_report,
    upload_report_to_lims,
    build_order_info_content,
    order_in_analysis_list,
    resolve_institute,
)
from sqs_file_validation import validate_order_sqs_and_deliverables

logger = logging.getLogger(__name__)

# LIMS order metadata table (populated by the order_info ETL); source of the customer's
# organization for the report's REQUIRED clientOrganization field. Kept as a local literal to
# avoid importing the ETL module; matches order_info_sync.ORDER_INFO_TABLE.
ORDER_INFO_TABLE = "order_info"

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

LIMS_UPLOAD_APPROVAL_BODY = """## Delivery Complete — Approve LIMS Submission?

**Order ID**: {{ ti.xcom_pull(task_ids='prepare')['order_id'] }}
**Delivery Method**: {{ ti.xcom_pull(task_ids='resolve_delivery_method') }}
**Report Path**: {{ ti.xcom_pull(task_ids='report_submit', key='report_path') }}

Data delivery and the Google Chat notification have already completed successfully.
Only the LIMS submission is waiting on this decision.

### Action Required
1. Confirm the delivered data and the generated report look correct
2. Click **Approve** to upload the zip report to LIMS and **complete the order**

> Approving calls `createAnalysisWork`, which registers the report AND completes the order in a
> single transaction — LIFT cannot undo it.
> Rejecting fails this run and leaves the order open in LIMS. The data is already delivered
> either way.
"""

def prepare_bcl_and_sav_deliverables(**context: Any) -> dict[str, Any]:
    """
    When conf deliverables list includes "bcl": symlink BCL dir(s) under
    project_deliverable_root/order_id/bcl/, merge SAV read+lane summary, write sav_summary.txt.
    No-op if "bcl" not in deliverables.
    """
    ti = context["ti"]
    data = ti.xcom_pull(task_ids="prepare")
    if not data:
        raise ValueError("No data from prepare")
    order_id = (data.get("order_id") or "").strip()
    if not order_id:
        raise ValueError("prepare_bcl_and_sav_deliverables: no order_id from prepare")

    deliverables = data.get("deliverables") or []
    if "bcl" not in deliverables:
        logger.info("prepare_bcl_and_sav_deliverables: 'bcl' not in deliverables list; skip")
        return {"order_id": order_id, "prepared": False, "sav_summary_path": None}

    project_root = (
        get_config_optional("ftp_upload", "project_deliverable_root", "").strip()
        or get_config_optional("deliverables", "project_deliverable_root", "/data/shared/Analysis/Project").strip()
        or "/data/shared/Analysis/Project"
    )
    multiqc_base = (
        get_config_optional("multiqc", "for_runs_base", "/data/shared/Pipeline/Multiqc_for_runs").strip()
        or "/data/shared/Pipeline/Multiqc_for_runs"
    )
    ssh_conn_id = _get_sample_sheet_conn_id()
    timeout = int(get_config_optional("multiqc", "ssh_timeout", "300").strip() or "300")

    hook = PostgresHook(postgres_conn_id=_get_db_conn_id())
    run_base = (
        get_config_optional("novaseq", "run_base", "/lustre1/NovaseqX0?").strip()
        or "/lustre1/NovaseqX0?"
    )
    ssh_hook = SSHHook(ssh_conn_id=ssh_conn_id)
    result = prepare_bcl_and_sav_for_order(
        order_id=order_id,
        pg_hook=hook,
        run_remote_fn=run_remote,
        ssh_hook=ssh_hook,
        project_deliverable_root=project_root,
        run_base_pattern=run_base,
        multiqc_base=multiqc_base,
        retention_days=_get_sample_sheet_retention_days(),
        timeout=timeout,
    )
    sav_path = result.get("sav_summary_path")
    if sav_path:
        ti.xcom_push(key="sav_summary_path", value=sav_path)
    logger.info(
        "prepare_bcl_and_sav_deliverables: order_id=%s prepared=%s sav_summary_path=%s",
        order_id, result.get("prepared"), sav_path,
    )
    return {"order_id": order_id, **result}


def prepare_undetermined_deliverables(**context: Any) -> dict[str, Any]:
    """
    When conf deliverables list includes "undetermined": resolve source path per (run_dir_name, dir_num)
    from sample_sheet_for_delivery, symlink each under project_deliverable_root/order_id/Undetermined/.
    No-op if "undetermined" not in deliverables.
    """
    ti = context["ti"]
    data = ti.xcom_pull(task_ids="prepare")
    if not data:
        raise ValueError("No data from prepare")
    order_id = (data.get("order_id") or "").strip()
    if not order_id:
        raise ValueError("prepare_undetermined_deliverables: no order_id from prepare")

    deliverables = data.get("deliverables") or []
    if "undetermined" not in deliverables:
        logger.info("prepare_undetermined_deliverables: 'undetermined' not in deliverables list; skip")
        return {"order_id": order_id, "prepared": False, "undetermined_dest_path": None}

    project_root = (
        get_config_optional("ftp_upload", "project_deliverable_root", "").strip()
        or get_config_optional("deliverables", "project_deliverable_root", "/data/shared/Analysis/Project").strip()
        or "/data/shared/Analysis/Project"
    )
    ssh_conn_id = _get_sample_sheet_conn_id()
    timeout = int(get_config_optional("multiqc", "ssh_timeout", "300").strip() or "300")

    hook = PostgresHook(postgres_conn_id=_get_db_conn_id())
    demux_base = (
        get_config_optional("undetermined", "demux_base_pattern", "/shared/Pipeline/NovaSeqX_0?").strip()
        or "/shared/Pipeline/NovaSeqX_0?"
    )
    ssh_hook = SSHHook(ssh_conn_id=ssh_conn_id)
    result = prepare_undetermined_for_order(
        order_id=order_id,
        pg_hook=hook,
        run_remote_fn=run_remote,
        ssh_hook=ssh_hook,
        project_deliverable_root=project_root,
        demux_base_pattern=demux_base,
        retention_days=_get_sample_sheet_retention_days(),
        timeout=timeout,
    )
    undetermined_path = result.get("undetermined_dest_path")
    if undetermined_path:
        ti.xcom_push(key="undetermined_dest_path", value=undetermined_path)
    logger.info(
        "prepare_undetermined_deliverables: order_id=%s prepared=%s undetermined_dest_path=%s",
        order_id, result.get("prepared"), undetermined_path,
    )
    return {"order_id": order_id, **result}


def prepare_demux_summary(**context: Any) -> dict[str, Any]:
    """Generate demux_summary XLSX if 'demux_summary' in deliverables."""
    ti = context["ti"]
    data = ti.xcom_pull(task_ids="prepare")
    if not data:
        raise ValueError("No data from prepare")
    order_id = (data.get("order_id") or "").strip()

    deliverables = data.get("deliverables") or []
    if "demux_summary" not in deliverables:
        logger.info("prepare_demux_summary: 'demux_summary' not in deliverables; skip")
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
    ssh_hook = SSHHook(ssh_conn_id=_get_sample_sheet_conn_id())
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


def sqs_submit(**context: Any) -> str:
    """Generate SQS calc bash script and submit to SGE."""
    from collections import defaultdict
    from utils.queue_submission import queue_submission

    ti = context["ti"]
    data = ti.xcom_pull(task_ids="prepare")
    order_id = (data.get("order_id") or "").strip()

    prepared_files = ti.xcom_pull(task_ids="cat_merge_fastq", key="prepared_fastq_files") or []
    if not prepared_files:
        raise AirflowSkipException("sqs_submit: no prepared_fastq_files")

    sqs_path = get_config_optional("sqs", "calc_path", "/data/shared/BI_Analysis/bi2/AESPA/bin").strip()
    # sqs_merge.py imports pandas; the SGE node's /usr/bin/python is 3.6 with no
    # pandas, so we activate the bi2 conda env (which has pandas) before running
    # the SQS pipeline.  conda_init_path / conda_env are env-overridable.
    conda_init_path = get_config_optional(
        "sqs", "conda_init_path",
        "/data/shared/BI_Analysis/bi2/anaconda3/etc/profile.d/conda.sh",
    ).strip()
    conda_env = get_config_optional("sqs", "conda_env", "base").strip()

    # Group files by sample_id
    by_sample: dict[str, list[dict]] = defaultdict(list)
    for f in prepared_files:
        by_sample[f["sample_id"]].append(f)

    # Build bash script
    lines = [
        "#!/bin/bash",
        "set -e",
        f"source {conda_init_path}",
        f"conda activate {conda_env}",
    ]
    for sid, files in sorted(by_sample.items()):
        reads = {f["read"]: f["path"] for f in files}
        prefix = sid
        # Use absolute paths for all SQS outputs so they land next to the merged
        # fastqs (validate_sqs's same-directory size check needs the .sqs there).
        # We deliberately do NOT use `cd dir && cmd1 & cmd2 & wait && cmd3`
        # here: bash precedence makes that parse as `(cd && cmd1) &` plus
        # `cmd2 &`, leaving cmd2 and the post-wait cmd in the original cwd —
        # which left one .fq_stats.csv stranded in the SGE workspace and made
        # sqs_merge.py FileNotFoundError on the missing relative path.
        out_dir = os.path.dirname(reads.get("1") or reads.get("2") or "")
        if "1" in reads and "2" in reads:
            csv1 = f"{out_dir}/{prefix}_1.fq_stats.csv"
            csv2 = f"{out_dir}/{prefix}_2.fq_stats.csv"
            sqs_out = f"{out_dir}/{prefix}.sqs"
            lines.append(f"{sqs_path}/sqs_calc {reads['1']} -o {csv1} &")
            lines.append(f"{sqs_path}/sqs_calc {reads['2']} -o {csv2} &")
            lines.append("wait")
            lines.append(
                f"{sqs_path}/sqs_merge.py "
                f"--sample_name {prefix} "
                f"--input_file1 {csv1} "
                f"--input_file2 {csv2} "
                f"--output_file {sqs_out}"
            )
        elif "1" in reads:
            lines.append(
                f"{sqs_path}/sqs_calc {reads['1']} -t sqs -n {prefix} "
                f"-o {out_dir}/{prefix}.sqs"
            )

    script_content = "\n".join(lines) + "\n"
    logger.info("sqs_submit: script for order_id=%s:\n%s", order_id, script_content)
    fd, script_path = tempfile.mkstemp(prefix=f"sqs_{order_id}_", suffix=".sh")
    with os.fdopen(fd, "w") as f:
        f.write(script_content)

    job_id = queue_submission(bash_path=script_path, num_slots=1, **context)
    os.unlink(script_path)
    return job_id


def sqs_watch(**context: Any) -> str:
    """Watch SQS SGE job until complete and log stdout/stderr for diagnostics.

    Real failures (non-zero exit_status / qacct ``failed`` flag) are raised by
    watch_sge_job itself; this wrapper just logs the workspace logs so the
    actual sqs_calc / sqs_merge.py output is visible in Airflow logs.  Stderr
    here is informational (e.g. pandas/numexpr UserWarnings) and is no longer
    treated as a failure signal.
    """
    from airflow.providers.ssh.hooks.ssh import SSHHook
    from utils.queue_submission import (
        SGE_CONN_ID,
        run_remote,
        watch_sge_job,
    )

    ti = context["ti"]
    job_id = ti.xcom_pull(task_ids="sqs_submit")
    if not job_id:
        raise AirflowSkipException("sqs_watch: no job_id from sqs_submit")
    # Wall-clock backstop so a hung SQS job in state 'r' can't make sqs_watch poll forever
    # (same failure mode as the FastQC hang). 4h default; 0 disables. Override via .env.
    watch_max = int(get_config_optional("sqs", "watch_max_seconds", "14400").strip() or "14400")
    result = watch_sge_job(job_id=str(job_id), max_watch_seconds=watch_max, **context)

    workspace = ti.xcom_pull(task_ids="sqs_submit", key="workspace")
    if workspace:
        hook = SSHHook(ssh_conn_id=SGE_CONN_ID)
        # sqs_submit and fastqc_submit share the run workspace, so read this
        # task's own per-task SGE logs rather than the ambiguous stdout.log.
        stdout_log = ti.xcom_pull(task_ids="sqs_submit", key="stdout_log") or f"{workspace}/stdout.log"
        stderr_log = ti.xcom_pull(task_ids="sqs_submit", key="stderr_log") or f"{workspace}/stderr.log"
        stdout_text, _ = run_remote(hook, f"cat {stdout_log} 2>/dev/null || true", timeout=120)
        stderr_text, _ = run_remote(hook, f"cat {stderr_log} 2>/dev/null || true", timeout=120)
        logger.info("sqs_watch: SGE stdout (%s):\n%s", workspace, stdout_text)
        if stderr_text and stderr_text.strip():
            logger.info("sqs_watch: SGE stderr (%s):\n%s", workspace, stderr_text)

    return result


def sqs_clean_up(**context: Any) -> None:
    """Clean up SQS SGE workspace."""
    from utils.queue_submission import queue_submission_clean_up
    queue_submission_clean_up(upstream_task_id="sqs_submit", **context)


def fastqc_submit(**context: Any) -> str:
    """Submit a FastQC head job that fans out one retrying child job per sample."""
    from utils.queue_submission import queue_submission, get_workspace_path, QUEUE_NAME
    from fastqc_head_job import build_fastqc_head_script

    ti = context["ti"]
    dag = context["dag"]
    dag_run = context["dag_run"]
    data = ti.xcom_pull(task_ids="prepare")
    order_id = (data.get("order_id") or "").strip()

    prepared_files = ti.xcom_pull(task_ids="cat_merge_fastq", key="prepared_fastq_files") or []
    if not prepared_files:
        raise AirflowSkipException("fastqc_submit: no prepared_fastq_files")

    per_sample: dict[str, list[str]] = {}
    for f in prepared_files:
        sid = (f.get("sample_id") or "").strip()
        path = (f.get("path") or "").strip()
        if not sid or not path:
            continue
        per_sample.setdefault(sid, []).append(path)
    if not per_sample:
        raise AirflowSkipException("fastqc_submit: no sample_id/path in prepared_fastq_files")

    fastqc_path = get_config_optional(
        "fastqc", "path", "/shared/Tools/bcl2fastq/demulti_v3/FastQC/FastQC_v0.11.7/fastqc"
    ).strip()
    qname = get_config_optional("fastqc", "qname", "").strip() or QUEUE_NAME
    child_slots = int(get_config_optional("fastqc", "child_slots", "2").strip() or "2")
    head_slots = int(get_config_optional("fastqc", "head_slots", "1").strip() or "1")
    max_retries = int(get_config_optional("fastqc", "child_max_retries", "2").strip() or "2")
    retry_backoff = int(get_config_optional("fastqc", "child_retry_backoff", "60").strip() or "60")
    # Per-attempt SGE hard wall-clock cap so a FastQC child that hangs on I/O (e.g. a Lustre stall
    # on a huge WGS fastq.gz) is SIGKILLed and retried, instead of blocking the head forever.
    # 6h default comfortably covers a single large sample; 0 disables. Override via .env.
    child_h_rt = int(get_config_optional("fastqc", "child_h_rt_seconds", "21600").strip() or "21600")

    workspace = get_workspace_path(dag.dag_id, dag_run.run_id)
    script_content = build_fastqc_head_script(
        fastqc_path, order_id, per_sample, workspace, qname,
        child_slots=child_slots, max_retries=max_retries, retry_backoff=retry_backoff,
        child_h_rt_seconds=child_h_rt,
    )
    fd, script_path = tempfile.mkstemp(prefix=f"fastqc_head_{order_id}_", suffix=".sh")
    with os.fdopen(fd, "w") as f:
        f.write(script_content)

    job_id = queue_submission(bash_path=script_path, num_slots=head_slots, workspace=workspace, **context)
    os.unlink(script_path)
    return job_id


def fastqc_watch(**context: Any) -> str:
    """Watch FastQC SGE job until complete."""
    from utils.queue_submission import watch_sge_job

    ti = context["ti"]
    job_id = ti.xcom_pull(task_ids="fastqc_submit")
    if not job_id:
        raise AirflowSkipException("fastqc_watch: no job_id from fastqc_submit")
    # Wall-clock backstop for a head job that hangs in state 'r' (the day-long stall this fixes).
    # Must exceed the worst-case legit head runtime (child_h_rt x attempts for the slowest sample,
    # ~18h at defaults); 24h default leaves margin. 0 disables. Override via .env.
    watch_max = int(get_config_optional("fastqc", "watch_max_seconds", "86400").strip() or "86400")
    return watch_sge_job(job_id=str(job_id), max_watch_seconds=watch_max, **context)


def fastqc_clean_up(**context: Any) -> None:
    """Clean up FastQC SGE workspace."""
    from utils.queue_submission import queue_submission_clean_up
    queue_submission_clean_up(upstream_task_id="fastqc_submit", **context)


def validate_sqs(**context: Any) -> dict[str, Any]:
    """SQS validation after SGE SQS calc. Fail if 0 SQS files found."""
    ti = context["ti"]
    data = ti.xcom_pull(task_ids="prepare")
    order_id = (data.get("order_id") or "").strip()

    # Validate the SAME fastqs sqs_submit generated .sqs for — the freshly merged
    # deliverables — not a filesystem-wide find of every stale/placeholder .sqs.
    prepared_files = ti.xcom_pull(task_ids="cat_merge_fastq", key="prepared_fastq_files") or []

    project_root = get_config_optional("ftp_upload", "project_deliverable_root", "/data/shared/Analysis/Project").strip() or "/data/shared/Analysis/Project"

    compression_ratio = float(get_config_optional("sqs", "fastq_compression_ratio", "4").strip() or "4")
    tolerance_low = float(get_config_optional("sqs", "size_tolerance_low", "0.7").strip() or "0.7")
    tolerance_high = float(get_config_optional("sqs", "size_tolerance_high", "1.3").strip() or "1.3")
    timeout = int(get_config_optional("sqs", "ssh_timeout", "120").strip() or "120")

    sqs_result = validate_order_sqs_and_deliverables(
        order_id, _get_sample_sheet_conn_id(), project_root, prepared_files,
        compression_ratio=compression_ratio, tolerance_low=tolerance_low,
        tolerance_high=tolerance_high, timeout=timeout,
    )
    logger.info(
        "validate_sqs: order_id=%s tolerance=[%s,%s] ratio=%s checks=%s deliverables_ok=%s",
        order_id, tolerance_low, tolerance_high, compression_ratio,
        sqs_result.get("sqs_checks"), sqs_result.get("deliverables_ok"),
    )
    if not sqs_result.get("passed"):
        raise ValueError(
            f"validate_sqs: SQS check failed for {order_id}: "
            f"{sqs_result.get('message')} | checks={sqs_result.get('sqs_checks')}"
        )

    logger.info("validate_sqs: order_id=%s passed", order_id)
    return sqs_result


def report_submit(**context: Any) -> str:
    """Generate report bash script and submit to SGE."""
    from utils.queue_submission import queue_submission

    ti = context["ti"]
    data = ti.xcom_pull(task_ids="prepare")
    order_id = (data.get("order_id") or "").strip()

    project_root = (
        get_config_optional("ftp_upload", "project_deliverable_root", "").strip()
        or get_config_optional("deliverables", "project_deliverable_root", "/data/shared/Analysis/Project").strip()
        or "/data/shared/Analysis/Project"
    )
    report_script_path = get_config_optional("report", "script_path", "/data/shared/Tools/Raw_data_BTS/Manual_script").strip()
    report_json_script_path = get_config_optional("report", "json_script_path", "/data/shared/Tools/Trans_Epi_Analysis/00_BTS/reportJson").strip()
    python2_bin = get_config_optional(
        "report", "python2_bin", "/data/shared/shared/Tools/python/Python-2.7.7/bin/python",
    ).strip()

    # Get run_dir, read_len, se_pe and order metadata for Order.info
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

            cur.execute(
                f"""SELECT cstmr_name, lib_kit_nm
                    FROM "{ORDER_LEVEL_DELIVERABLES_INFO_TABLE}"
                    WHERE order_id = %s""",
                (order_id,),
            )
            order_meta = cur.fetchone()

            cur.execute(
                f"""SELECT COUNT(DISTINCT sample_id)
                    FROM "{SAMPLE_SHEET_FOR_DELIVERY_TABLE}"
                    WHERE project = %s
                      AND sample_id NOT LIKE '%%Undetermined%%'""",
                (order_id,),
            )
            sample_count_row = cur.fetchone()

            # LIMS "Institute" -> Order.info "Company / Institution" -> the REQUIRED
            # clientOrganization key in the report JSON. Best-effort: order_info is populated by
            # the order_info ETL and may be absent on a given stack, so tolerate a missing table
            # and fall back to the configured default below (empty here => hard report failure).
            institute_db = ""
            try:
                cur.execute(
                    f"""SELECT institute FROM "{ORDER_INFO_TABLE}"
                        WHERE project = %s AND COALESCE(institute, '') <> ''
                        LIMIT 1""",
                    (order_id,),
                )
                inst_row = cur.fetchone()
                institute_db = (inst_row[0] or "") if inst_row else ""
            except Exception as exc:  # missing table / column on this stack — fall back
                conn.rollback()
                logger.warning("report_submit: order_info institute lookup failed (%s); using default", exc)
    finally:
        conn.close()

    if not row:
        raise ValueError(f"report_submit: no sample_sheet rows for {order_id}")

    run_dir = (row[0] or "").strip()
    run_scale = (row[1] or "").strip()
    library_layout = (row[2] or "").strip()
    logger.info(
        "report_submit: order_id=%s raw_row=%r run_dir=%s run_scale=%s library_layout=%r",
        order_id, row, run_dir, run_scale, library_layout,
    )

    if not run_dir:
        raise ValueError(f"report_submit: run_dir is empty for {order_id}")
    if not run_scale:
        raise ValueError(f"report_submit: run_scale is empty for {order_id}")

    read_len = run_scale.split("x")[0].strip() if "x" in run_scale else run_scale.strip()
    se_pe = "pe" if library_layout.upper() in ("PE", "PAIRED", "PAIRED-END") else "se"
    logger.info("report_submit: order_id=%s se_pe=%s read_len=%s", order_id, se_pe, read_len)

    customer_name = (order_meta[0] or "") if order_meta else ""
    lib_kit = (order_meta[1] or "") if order_meta else ""
    sample_count = sample_count_row[0] if sample_count_row else 0

    # clientOrganization is a REQUIRED report field; an empty institute makes
    # export_mg_report.jar fail ("Default Key Does Not Exist"). Prefer the LIMS value, else a
    # configurable default so report generation never hard-fails on a blank organization.
    default_institute = get_config_optional("report", "default_institute", "Acme").strip() or "Acme"
    institute = resolve_institute(institute_db, default_institute)
    logger.info("report_submit: order_id=%s institute=%r (db=%r default=%r)",
                order_id, institute, institute_db, default_institute)

    order_info_content = build_order_info_content(
        order_id=order_id,
        customer_name=customer_name,
        institute=institute,
        read_len=read_len,
        se_pe=se_pe,
        sample_count=sample_count,
        lib_kit=lib_kit,
        run_scale=run_scale,
    )

    make_report = "no" if order_id.startswith("CI_") else os.environ.get("LIFT_REPORT_MAKE_PDF", "yes")
    script_path = prepare_sample_report(
        order_id=order_id,
        project_root=project_root,
        run_dir=run_dir,
        read_len=read_len,
        se_pe=se_pe,
        report_script_path=report_script_path,
        report_json_script_path=report_json_script_path,
        python2_bin=python2_bin,
        order_info_content=order_info_content,
        make_report=make_report,
    )

    report_path = f"{project_root}/{order_id}/{run_dir}/{order_id}.pdf"
    ti.xcom_push(key="report_path", value=report_path)

    job_id = queue_submission(bash_path=script_path, num_slots=1, **context)
    os.unlink(script_path)
    return job_id


def report_watch(**context: Any) -> str:
    """Watch report SGE job until complete."""
    from utils.queue_submission import watch_sge_job

    ti = context["ti"]
    job_id = ti.xcom_pull(task_ids="report_submit")
    if not job_id:
        raise AirflowSkipException("report_watch: no job_id from report_submit")
    # Wall-clock backstop: the report tool (export_mg_report.jar) can hang in SGE state 'r' on an
    # I/O stall, which qstat reports healthy, so without this report_watch polls forever. Report
    # generation is minutes; 2h default leaves ample margin. 0 disables. Override via .env.
    watch_max = int(get_config_optional("report", "watch_max_seconds", "7200").strip() or "7200")
    return watch_sge_job(job_id=str(job_id), max_watch_seconds=watch_max, **context)


def report_clean_up(**context: Any) -> None:
    """Clean up report SGE workspace."""
    from utils.queue_submission import queue_submission_clean_up
    queue_submission_clean_up(upstream_task_id="report_submit", **context)


def upload_report_to_lims_task_fn(**context: Any) -> dict[str, Any]:
    """Copy report PDF to LIMS dir and call upload API."""
    ti = context["ti"]
    data = ti.xcom_pull(task_ids="prepare")
    order_id = (data.get("order_id") or "").strip()

    if order_id.startswith("CI_"):
        logger.info("upload_report_to_lims: skipping for CI order %s", order_id)
        return {"uploaded": False, "message": "skipped (CI order)"}

    report_path = ti.xcom_pull(task_ids="report_submit", key="report_path") or ""
    if not report_path:
        raise ValueError("upload_report_to_lims: no report_path from report_submit")

    # The cp lands under /data/Reports on lims02 (shared with the LIMS backend). lims01
    # (now ssh_remote_server) does not host /data/Reports, so this uses report_transfer_server,
    # which is still pointed at lims02 — same host multiqc_lims copies to.
    ssh_conn_id = _get_report_transfer_conn_id()
    ssh_hook = SSHHook(ssh_conn_id=ssh_conn_id)

    # cp target (lims02) and API filePath differ: copy to /data/Reports, but call the API
    # with /data/lims3_data_real/bi/Reports (the mount point the LIMS backend resolves).
    lims_report_dir = get_config_optional("report", "base_path", "/data/Reports/").strip().rstrip("/")
    lims_api_file_dir = get_config_optional("lims", "report_dir", "/data/lims3_data_real/bi/Reports").strip().rstrip("/")
    lims_api_url = get_config_optional("lims", "report_api_url", "https://api.example.com/api/private/ngsOrd/uploadAnalysisWorkReport").strip()
    lims_api_key = get_config_optional("lims", "report_api_key", "REPLACE_WITH_YOUR_LIMS_API_KEY").strip()

    result = upload_report_to_lims(
        order_id=order_id,
        report_path=report_path,
        ssh_hook=ssh_hook,
        run_remote_fn=run_remote,
        lims_report_dir=lims_report_dir,
        lims_api_file_dir=lims_api_file_dir,
        lims_api_url=lims_api_url,
        lims_api_key=lims_api_key,
    )
    if not result.get("uploaded"):
        raise ValueError(f"upload_report_to_lims failed: {result.get('message')}")

    logger.info("upload_report_to_lims: order_id=%s result=%s", order_id, result)
    return result


def submit_wgs_report_to_lims_task_fn(**context: Any) -> dict[str, Any]:
    """Submit the WGS zip report to LIMS and complete the order via createAnalysisWork.

    Runs after the notify_google_chat -> lims_upload_approval HITL gate in
    WGS_raw_data_delivery. The artifact is the ZIP that makeReportJson.py writes alongside the
    PDF in report_submit's run_dir ({YYYYMM}_{order_id}_Report.zip). The {YYYYMM} prefix is
    fixed at report-submit time and its width varies between callers (202608 / 20260807 /
    260803), so the path is DISCOVERED with find, never reconstructed from the current date.

    A zip is an ATTACHMENT, so it is sent as createAnalysisWork's atchFilePath — urlFilePath is
    the HTML report viewer URL and would register a broken link.

    Two hosts, as in submit_multiqc_to_lims: the zip is LOCATED on ssh_remote_server (lims01,
    where /shared is native and the report ran), but the cp into /data/Reports and the LIMS API
    call run on report_transfer_server (lims02, the only host with /data/Reports).
    """
    from utils.queue_submission import make_ssh_hook

    ti = context["ti"]
    data = ti.xcom_pull(task_ids="prepare") or {}
    order_id = (data.get("order_id") or "").strip()
    if not order_id:
        raise ValueError("submit_wgs_report_to_lims: no order_id from prepare")

    # CI orders must never hit the real LIMS API — the integration test seeds fake orders.
    if order_id.startswith("CI_"):
        raise AirflowSkipException(
            f"submit_wgs_report_to_lims: skipping LIMS submission for CI order {order_id}"
        )

    report_path = ti.xcom_pull(task_ids="report_submit", key="report_path") or ""
    if not report_path:
        raise ValueError("submit_wgs_report_to_lims: no report_path from report_submit")
    report_dir = os.path.dirname(report_path)

    find_hook = make_ssh_hook()  # ssh_remote_server (lims01)
    report_conn_id = _get_report_transfer_conn_id()
    logger.info(
        "submit_wgs_report_to_lims: locating zip on ssh_remote_server, cp + LIMS API on %s",
        report_conn_id,
    )
    report_hook = SSHHook(ssh_conn_id=report_conn_id)

    # Newest match wins: -printf sorts by mtime, cut -f2- restores the path (which may contain
    # spaces). Discovery rather than reconstruction — see the docstring.
    find_cmd = (
        f"find {report_dir} -maxdepth 1 -type f -name '*_{order_id}_Report.zip' "
        f"-printf '%T@ %p\\n' 2>/dev/null | sort -rn | head -1 | cut -d' ' -f2-"
    )
    out, _ = run_remote(find_hook, find_cmd, timeout=60)
    zip_path = (out or "").strip()
    if not zip_path:
        raise ValueError(
            f"submit_wgs_report_to_lims: no '*_{order_id}_Report.zip' under {report_dir}; "
            f"makeReportJson.py should have written it next to {report_path}"
        )
    logger.info("submit_wgs_report_to_lims: found report zip %s", zip_path)

    # cp target and API filePath are DIFFERENT views of the same file (the LIMS API is quirky):
    # copy to /data/Reports, but call the API with the /data/lims3_data_real/bi/Reports mount.
    lims_report_dir = get_config_optional("report", "base_path", "/data/Reports/").strip().rstrip("/")
    lims_api_file_dir = get_config_optional(
        "lims", "report_dir", "/data/lims3_data_real/bi/Reports"
    ).strip().rstrip("/")
    lims_api_url = get_config_optional(
        "lims", "report_url_api_url",
        "https://api.example.com/api/private/ngsOrd/createAnalysisWork",
    ).strip()
    lims_api_key = get_config_optional("lims", "report_api_key", "REPLACE_WITH_YOUR_LIMS_API_KEY").strip()

    upload_kwargs: dict[str, Any] = dict(
        order_id=order_id,
        report_path=zip_path,
        ssh_hook=report_hook,
        run_remote_fn=run_remote,
        dest_filename=os.path.basename(zip_path),
        lims_report_dir=lims_report_dir,
        lims_api_file_dir=lims_api_file_dir,
        lims_api_url=lims_api_url,
        lims_api_key=lims_api_key,
        url_api=True,
        file_path_field="atchFilePath",
    )

    # Completion freeze: copy the zip so the path/permissions/filename are still verified against
    # production, but suppress createAnalysisWork so no order is completed during the test period.
    if _lims_completion_frozen():
        result = upload_report_to_lims(dry_run=True, **upload_kwargs)
        if not result.get("dry_run"):
            # The cp itself failed, so the freeze validated nothing. Fail loudly rather than
            # skipping: a green skip here would hide a broken copy path for the whole test period.
            raise ValueError(
                f"submit_wgs_report_to_lims: dry-run cp failed during the LIMS completion freeze "
                f"for {order_id}: {result.get('message')}. The zip was NOT copied to "
                f"{lims_report_dir}; the freeze verified nothing."
            )
        # Airflow does NOT retry a skipped task, so this order stays open in LIMS until someone
        # re-runs it by hand. Spell that out in both the log and the exception: the operator who
        # reads this is the only thing standing between a frozen order and a permanently
        # unsubmitted report.
        logger.warning(
            "submit_wgs_report_to_lims: order %s is inside the LIMS completion freeze window; "
            "zip copied but createAnalysisWork suppressed. The order is still OPEN in LIMS — "
            "clear and re-run this task after the freeze ends to submit it.",
            order_id,
        )
        raise AirflowSkipException(
            f"submit_wgs_report_to_lims: LIMS completion freeze active — {order_id} was neither "
            f"submitted nor completed, and the order is still OPEN in LIMS. Skipped tasks are not "
            f"retried automatically: once the freeze ends, clear this task instance in the Airflow "
            f"UI and re-run it to submit the report and complete the order. "
            f"Suppressed command: {result.get('api_command')}"
        )

    # createAnalysisWork is NOT idempotent: a successful call removes the order from the analysis
    # wait list, so a retry after a timed-out-but-succeeded POST would hard-fail. Pre-check the
    # wait list and branch (same contract as submit_multiqc_to_lims).
    analysis_list_api_url = get_config_optional(
        "lims", "analysis_list_api_url",
        "https://api.example.com/api/private/ngsOrd/getAnalysisListOrd",
    ).strip()
    # Membership is app-code-agnostic and matched by ordNo, so do NOT filter server-side: a fixed
    # filter that misses the order's real app code returns "absent" and silently skips the upload
    # on every run (commit 8d99e5c: a hardcoded "ROL" dropped every nf-core order). Same contract
    # as submit_multiqc_to_lims — override only to intentionally scope to one code.
    analysis_list_app_code = get_config_optional("lims", "analysis_list_app_code", "").strip()
    in_list = order_in_analysis_list(
        order_id, report_hook, run_remote,
        app_code=analysis_list_app_code or None,
        lims_api_url=analysis_list_api_url, lims_api_key=lims_api_key,
    )
    # same contract as submit_multiqc_to_lims — keep in sync
    try_number = int(getattr(ti, "try_number", 1) or 1)
    if in_list is False:
        if try_number > 1:
            raise RuntimeError(
                f"submit_wgs_report_to_lims: order {order_id} is not in the LIMS analysis wait "
                f"list (getAnalysisListOrd, appCode={analysis_list_app_code or 'all'}) on retry "
                f"(try {try_number}); the report was never submitted and the order is not "
                f"submittable — failing instead of skipping. Check whether the order is already "
                f"completed in LIMS."
            )
        raise AirflowSkipException(
            f"submit_wgs_report_to_lims: order {order_id} is not in the LIMS analysis wait list "
            f"(getAnalysisListOrd, appCode={analysis_list_app_code or 'all'}) on the first "
            f"attempt — already registered/completed or not yet ready; skipping the POST."
        )
    if in_list is None:
        if try_number > 1:
            raise RuntimeError(
                f"submit_wgs_report_to_lims: getAnalysisListOrd pre-check failed for {order_id} "
                f"on retry (try {try_number}); cannot verify whether a prior createAnalysisWork "
                f"already succeeded — failing rather than risk a double submit."
            )
        logger.warning(
            "submit_wgs_report_to_lims: getAnalysisListOrd pre-check failed for %s on the first "
            "attempt; proceeding to createAnalysisWork (fail-open). A retry will re-check.",
            order_id,
        )

    result = upload_report_to_lims(**upload_kwargs)
    # Persist the masked createAnalysisWork curl command to XCom before the success/raise branch
    # so an operator can re-run it by hand (re-inserting the key) to check whether the order was
    # actually completed when LIMS rejects the call (e.g. "Upload is allowed only for In-Progress
    # (I) work"). Pushed only when the API was called (absent on a cp failure). Mirrors the
    # reference in submit_multiqc_to_lims.
    api_command = result.get("api_command")
    if api_command:
        ti.xcom_push(key="lims_api_command", value=api_command)
    if not result.get("uploaded"):
        raise ValueError(f"submit_wgs_report_to_lims failed: {result.get('message')}")
    logger.info("submit_wgs_report_to_lims: order_id=%s result=%s", order_id, result)
    return result


# DAG-agnostic alias: ILMN_raw_data_only_delivery submits the same zip report through the same
# createAnalysisWork flow (find zip → cp on report_transfer_server → API), including the CI skip
# and the completion-freeze dry-run path. Log prefixes still say "submit_wgs_report_to_lims" —
# grep for that string when debugging either DAG.
submit_report_to_lims_task_fn = submit_wgs_report_to_lims_task_fn
