"""
FASTQ-related task callables for order delivery.

DB access: reads/writes sample_sheet_for_delivery, reads order_level_deliverables_info.

Used by:
  - dags/order_delivery_triggerer_dag.py
  - dags/flex_seq_delivery_dag.py
"""
from __future__ import annotations

import logging
from typing import Any

from airflow.exceptions import AirflowSkipException
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.ssh.hooks.ssh import SSHHook

from order_delivery_common import (
    SAMPLE_SHEET_FOR_DELIVERY_TABLE,
    SAMPLE_SHEET_FOR_DELIVERY_DDL,
    SAMPLE_SHEET_FOR_DELIVERY_MIGRATION_SQL,
    ORDER_LEVEL_DELIVERABLES_INFO_TABLE,
    _get_db_conn_id,
    _get_sample_sheet_conn_id,
    _get_sample_sheet_retention_days,
)
from utils import run_remote
from utils.config import get_config_optional
from utils.sample_sheet_fastq_resolve import resolve_fq_paths_for_rows
from utils.worksheet_api import fetch_worksheet_data
from fastq_deliverables import (
    prepare_fastq_deliverables_for_order,
    build_fastq_deliverables_from_merged,
)
from sqs_file_validation import (
    parse_confirm_lanes,
    cat_merge_fastq_for_order,
    gate_confirm_lane_info,
    missing_merged_samples,
)
from delivery_verify import validate_order_lib_count, validate_order_qc_lib_count
from wgs_qc import parse_wgs_qc_lanes

logger = logging.getLogger(__name__)


def resolve_fastq_paths(**context: Any) -> dict[str, Any]:
    """
    Query sample_sheet_for_delivery by order_id (project), resolve fq1, fq2, libLayout per row via SSH.
    Pushes to XCom: { order_id, sample_sheet_rows: [...] }.
    """
    ti = context["ti"]
    data = ti.xcom_pull(task_ids="prepare")
    if not data:
        raise ValueError("No data from prepare")
    order_id = data["order_id"]

    db_conn_id = _get_db_conn_id()
    ssh_conn_id = _get_sample_sheet_conn_id()
    retention_days = _get_sample_sheet_retention_days()
    fastq_base = get_config_optional("sample_sheet", "fastq_base", "/data/shared/Pipeline").strip() or "/data/shared/Pipeline"
    fastq_subdir = get_config_optional("sample_sheet", "fastq_subdir", "*").strip() or "*"
    # Default 120s (was 60s) to match collect_fastq_deliverables/check_deliverables:
    # run_remote's `ls` has no retry, and under lims02 load a 60s channel read
    # times out and fails resolve_fastq_paths.
    timeout = int(get_config_optional("sample_sheet", "ssh_list_timeout", "120").strip() or "120")

    hook = PostgresHook(postgres_conn_id=db_conn_id)
    conn = hook.get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(SAMPLE_SHEET_FOR_DELIVERY_DDL.strip())
            conn.commit()
            cur.execute(SAMPLE_SHEET_FOR_DELIVERY_MIGRATION_SQL)
            conn.commit()
            cur.execute(
                f"""
                SELECT run_dir, source_file, dir_num, fcid, lane, sample_id, sample_ref, index_seq,
                       description, control, recipe, operator, project, library_type, species,
                       application_type, order_grade, run_scale, unique_key, sex, fq1, fq2, library_layout
                FROM "{SAMPLE_SHEET_FOR_DELIVERY_TABLE}"
                WHERE project = %(order_id)s
                  AND created_at >= now() - interval '1 day' * %(retention_days)s
                """,
                {"order_id": order_id, "retention_days": retention_days},
            )
            columns = [c.name for c in cur.description]
            rows = [dict(zip(columns, r)) for r in cur.fetchall()]
    finally:
        conn.close()

    if not rows:
        logger.warning("resolve_fastq_paths: no %s rows for order_id=%s (within retention %s days)", SAMPLE_SHEET_FOR_DELIVERY_TABLE, order_id, retention_days)
        return {"order_id": order_id, "sample_sheet_rows": []}

    ssh_hook = SSHHook(ssh_conn_id=ssh_conn_id)
    resolved = resolve_fq_paths_for_rows(run_remote, ssh_hook, rows, fastq_base, fastq_subdir, timeout)
    logger.info("resolve_fastq_paths: order_id=%s resolved %s rows", order_id, len(resolved))

    # Persist fq1, fq2, library_layout (and sample_id) into sample_sheet_for_delivery
    if resolved:
        hook = PostgresHook(postgres_conn_id=db_conn_id)
        conn = hook.get_conn()
        try:
            with conn.cursor() as cur:
                for row in resolved:
                    unique_key = (row.get("unique_key") or "").strip()
                    if not unique_key:
                        continue
                    cur.execute(
                        f"""
                        UPDATE "{SAMPLE_SHEET_FOR_DELIVERY_TABLE}"
                        SET fq1 = %s, fq2 = %s, library_layout = %s, sample_id = COALESCE(NULLIF(TRIM(%s), ''), sample_id)
                        WHERE unique_key = %s
                        """,
                        (
                            (row.get("fq1") or "").strip() or None,
                            (row.get("fq2") or "").strip() or None,
                            (row.get("library_layout") or "").strip() or None,
                            (row.get("sample_id") or "").strip() or None,
                            unique_key,
                        ),
                    )
                conn.commit()
            logger.info("resolve_fastq_paths: updated sample_sheet_for_delivery for order_id=%s (%s rows)", order_id, len(resolved))
        finally:
            conn.close()

    return {"order_id": order_id, "sample_sheet_rows": resolved}


def collect_fastq_deliverables(use_merged_fastq: bool = False, **context: Any) -> dict[str, Any]:
    """
    Build the delivery file list and push it to XCom as fastq_deliverables.

    Two sources, selected by use_merged_fastq:
      - False (default): the raw per-lane fq1/fq2 paths from resolve_fastq_paths, stat'ed via SSH.
      - True: cat_merge_fastq's prepared_fastq_files — the LIFT_merge outputs (or the pass-through
        lane paths for "Per Lane" orders). Set this in DAGs where cat_merge_fastq is an upstream
        of this task, so every delivery method (ftp/aws/gcp/globus) and verify_file_sizes ship the
        merged files instead of the unmerged lane files. Requires the ordering edge — without it
        the XCom pull would race the merge.
    """
    ti = context["ti"]
    data = ti.xcom_pull(task_ids="prepare")
    if not data:
        raise ValueError("No data from prepare")
    order_id = (data.get("order_id") or "").strip()
    resolve_data = ti.xcom_pull(task_ids="resolve_fastq_paths")
    sample_sheet_rows = (resolve_data or {}).get("sample_sheet_rows") or []
    if not order_id:
        raise ValueError("collect_fastq_deliverables: no order_id from prepare")

    # WGS-QC gate: deliver only samples strictly PASS on BOTH demux (confirm_status)
    # and WGS-QC (qc_confirm_status). Non-WGS orders are unfiltered (unchanged).
    is_wgs = bool(data.get("is_wgs"))
    allowed: set[str] = _wgs_qc_passed_sample_ids(order_id) if is_wgs else set()

    if use_merged_fastq:
        merged_files = ti.xcom_pull(task_ids="cat_merge_fastq", key="prepared_fastq_files")
        if not merged_files:
            merged_ret = ti.xcom_pull(task_ids="cat_merge_fastq") or {}
            if isinstance(merged_ret, dict):
                merged_files = merged_ret.get("prepared_fastq_files") or []
        # Deliberately no fallback to sample_sheet_rows: those are the raw, ungated lane
        # paths, so falling back would quietly deliver files the merge gate excluded.
        if not merged_files:
            raise ValueError(
                f"collect_fastq_deliverables: use_merged_fastq is set but cat_merge_fastq "
                f"published no prepared_fastq_files for order_id={order_id}"
            )
        result = build_fastq_deliverables_from_merged(
            order_id, merged_files, expected_sample_ids=allowed or None,
        )
        ti.xcom_push(key="fastq_deliverables", value=result.get("fastq_deliverables", []))
        ti.xcom_push(key="fastq_deliverables_aggregate", value=result.get("aggregate", {}))
        logger.info(
            "collect_fastq_deliverables: order_id=%s pushed %s merged fastq files to XCom",
            order_id, len(result.get("fastq_deliverables", [])),
        )
        return result

    if is_wgs:
        before = len(sample_sheet_rows)
        excluded = sorted({
            (r.get("sample_id") or "").strip()
            for r in sample_sheet_rows
            if (r.get("sample_id") or "").strip() and (r.get("sample_id") or "").strip() not in allowed
        })
        sample_sheet_rows = [
            r for r in sample_sheet_rows
            if (r.get("sample_id") or "").strip() in allowed
        ]
        logger.info(
            "collect_fastq_deliverables: WGS gate order_id=%s kept %d/%d rows (%d PASS+PASS samples); excluded=%s",
            order_id, len(sample_sheet_rows), before, len(allowed), excluded,
        )
        if not sample_sheet_rows:
            logger.warning(
                "collect_fastq_deliverables: WGS order_id=%s has ZERO PASS+PASS samples; no fastq files will be delivered",
                order_id,
            )

    ssh_conn_id = _get_sample_sheet_conn_id()
    timeout = int(get_config_optional("sample_sheet", "ssh_list_timeout", "120").strip() or "120")
    ssh_hook = SSHHook(ssh_conn_id=ssh_conn_id)
    result = prepare_fastq_deliverables_for_order(
        order_id=order_id,
        sample_sheet_rows=sample_sheet_rows,
        run_remote_fn=run_remote,
        ssh_hook=ssh_hook,
        timeout=timeout,
    )
    ti.xcom_push(key="fastq_deliverables", value=result.get("fastq_deliverables", []))
    ti.xcom_push(key="fastq_deliverables_aggregate", value=result.get("aggregate", {}))
    logger.info(
        "collect_fastq_deliverables: order_id=%s pushed %s fastq files to XCom",
        order_id, len(result.get("fastq_deliverables", [])),
    )
    return result


def check_deliverables(**context: Any) -> None:
    """Verify deliverables directory for this order exists via SSH (simple test -d)."""
    ti = context["ti"]
    data = ti.xcom_pull(task_ids="prepare")
    if not data:
        raise ValueError("No data from prepare")
    order_id = data["order_id"]

    project_root = get_config_optional("ftp_upload", "project_deliverable_root", "/data/shared/Analysis/Project").strip() or get_config_optional("deliverables", "project_deliverable_root", "/data/shared/Analysis/Project").strip() or "/data/shared/Analysis/Project"

    path = f"{project_root}/{order_id}"
    # lims02 can lag badly under load; a bare `test -d` channel read has been seen
    # to exceed 60s. Use the same configurable SSH timeout (default 120s) as the
    # deliverables listing above so a slow-but-healthy check doesn't fail delivery.
    timeout = int(get_config_optional("sample_sheet", "ssh_list_timeout", "120").strip() or "120")
    with SSHHook(ssh_conn_id=_get_sample_sheet_conn_id()).get_conn() as client:
        stdin, stdout, stderr = client.exec_command(f"test -d '{path}' && echo OK || echo MISSING", timeout=timeout)
        ok = stdout.read().decode().strip() == "OK"
    logger.info("check_deliverables order_id=%s path=%s result=%s", order_id, path, "OK" if ok else "MISSING")
    if not ok:
        logger.warning("Deliverables path not found or not ready: %s", path)


def get_worksheet_data(**context: Any) -> dict[str, Any]:
    """
    Fetch smpl_id and lib_id from getWorksheetData API per uniqLibNo in sample_sheet_for_delivery.
    """
    ti = context["ti"]
    prepare_data = ti.xcom_pull(task_ids="prepare") or {}
    order_id = (prepare_data.get("order_id") or "").strip()
    if not order_id:
        raise ValueError("get_worksheet_data: no order_id from prepare")

    hook = PostgresHook(postgres_conn_id=_get_db_conn_id())
    conn = hook.get_conn()
    unique_keys: list[str] = []
    try:
        with conn.cursor() as cur:
            cur.execute(
                f'SELECT unique_key FROM "{SAMPLE_SHEET_FOR_DELIVERY_TABLE}" WHERE project = %s',
                (order_id,),
            )
            unique_keys = [(r[0] or "").strip() for r in cur.fetchall() if r and (r[0] or "").strip()]
    finally:
        conn.close()

    if not unique_keys:
        logger.info("get_worksheet_data: no rows in sample_sheet_for_delivery for order_id=%s", order_id)
        return {"order_id": order_id, "updated": 0}

    updated = 0
    hook = PostgresHook(postgres_conn_id=_get_db_conn_id())
    conn = hook.get_conn()
    try:
        with conn.cursor() as cur:
            for unique_key in unique_keys:
                smpl_id, lib_id = fetch_worksheet_data(unique_key)
                if smpl_id is None and lib_id is None:
                    continue
                cur.execute(
                    f"""
                    UPDATE "{SAMPLE_SHEET_FOR_DELIVERY_TABLE}"
                    SET smpl_id = COALESCE(%s, smpl_id), lib_id = COALESCE(%s, lib_id)
                    WHERE unique_key = %s
                    """,
                    (smpl_id, lib_id, unique_key),
                )
                if cur.rowcount:
                    updated += 1
        conn.commit()
    finally:
        conn.close()

    logger.info("get_worksheet_data: order_id=%s updated %s/%s rows with smpl_id/lib_id", order_id, updated, len(unique_keys))
    if unique_keys and updated == 0:
        logger.warning(
            "get_worksheet_data: no rows updated for order_id=%s (unique_keys=%s). "
            "Check LIFT_WORKSHEET_* or LIFT_ACTIVE_ORDERS_* (api_base_url, api_key) and that getWorksheetData API returns sampleWorksheet/libWorksheet for these uniqLibId values.",
            order_id, unique_keys[:5],
        )
    return {"order_id": order_id, "updated": updated}


def validate_lib_count_task_fn(**context: Any) -> dict[str, Any]:
    """
    Validate that the number of distinct lib_id values in sample_sheet_for_delivery
    matches yield_pass_cnt in order_level_deliverables_info for this order.
    """
    ti = context["ti"]
    order_id = (ti.xcom_pull(task_ids="prepare") or {}).get("order_id", "").strip()
    if not order_id:
        raise ValueError("validate_lib_count: no order_id from prepare")
    hook = PostgresHook(postgres_conn_id=_get_db_conn_id())
    conn = hook.get_conn()
    try:
        return validate_order_lib_count(
            order_id, conn,
            SAMPLE_SHEET_FOR_DELIVERY_TABLE,
            ORDER_LEVEL_DELIVERABLES_INFO_TABLE,
        )
    finally:
        conn.close()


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

    project_root = get_config_optional("ftp_upload", "project_deliverable_root", "/data/shared/Analysis/Project").strip() or "/data/shared/Analysis/Project"

    confirm_lane_info: dict[str, Any] = {}
    confirm_result = parse_confirm_lanes(order_id, _get_sample_sheet_conn_id(), project_root, timeout=120)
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

    return {"order_id": order_id, "confirm_samples_count": len(confirm_lane_info), "message": "OK"}


def wgs_qc_check_task_fn(**context: Any) -> dict[str, Any]:
    """
    WGS-QC gate (WGS orders only): parse the WGS-QC confirm.txt and store per-sample
    PASS/FAIL/PARTIAL into sample_sheet_for_delivery.qc_confirm_status. No-op success
    for non-WGS orders (so downstream all_success still fires).
    """
    ti = context["ti"]
    data = ti.xcom_pull(task_ids="prepare")
    if not data:
        raise ValueError("No data from prepare")
    order_id = (data.get("order_id") or "").strip()
    if not order_id:
        raise ValueError("wgs_qc_check: no order_id from prepare")
    if not bool(data.get("is_wgs")):
        logger.info("wgs_qc_check: order_id=%s is not WGS; skipping WGS-QC gate", order_id)
        return {"order_id": order_id, "is_wgs": False, "samples": 0}

    wgs_dest_path = (
        get_config_optional("wgs_qc", "dest_path", "/data/shared/Analysis/BI/WholeGenomeReSeq").strip()
        or "/data/shared/Analysis/BI/WholeGenomeReSeq"
    )
    result = parse_wgs_qc_lanes(order_id, _get_sample_sheet_conn_id(), wgs_dest_path, timeout=120)
    samples = result.get("samples", {})
    logger.info("wgs_qc_check: order_id=%s parsed %d WGS-QC samples", order_id, len(samples))

    if samples:
        hook = PostgresHook(postgres_conn_id=_get_db_conn_id())
        conn = hook.get_conn()
        try:
            with conn.cursor() as cur:
                for sid, info in samples.items():
                    status = info.get("qc_confirm_status", "")
                    cur.execute(
                        f"""UPDATE "{SAMPLE_SHEET_FOR_DELIVERY_TABLE}"
                            SET qc_confirm_status = %s
                            WHERE project = %s AND sample_id = %s""",
                        (status, order_id, sid),
                    )
            conn.commit()
            logger.info("wgs_qc_check: updated qc_confirm_status for %d samples", len(samples))
        finally:
            conn.close()

    ti.xcom_push(key="wgs_qc_info", value=samples)
    return {"order_id": order_id, "is_wgs": True, "samples": len(samples)}


def validate_qc_lib_count_task_fn(**context: Any) -> dict[str, Any]:
    """
    Post-QC re-validation (WGS only): distinct lib_id among rows that are strictly
    PASS on BOTH demux (confirm_status) and WGS-QC (qc_confirm_status) must equal
    yield_pass_cnt; raise (hold the order) on mismatch. No-op for non-WGS orders.
    """
    ti = context["ti"]
    data = ti.xcom_pull(task_ids="prepare") or {}
    order_id = (data.get("order_id") or "").strip()
    if not order_id:
        raise ValueError("validate_qc_lib_count: no order_id from prepare")
    if not bool(data.get("is_wgs")):
        logger.info("validate_qc_lib_count: order_id=%s is not WGS; skipping", order_id)
        return {"order_id": order_id, "is_wgs": False}
    hook = PostgresHook(postgres_conn_id=_get_db_conn_id())
    conn = hook.get_conn()
    try:
        return validate_order_qc_lib_count(
            order_id, conn,
            SAMPLE_SHEET_FOR_DELIVERY_TABLE,
            ORDER_LEVEL_DELIVERABLES_INFO_TABLE,
        )
    finally:
        conn.close()


def _wgs_qc_passed_sample_ids(order_id: str) -> set[str]:
    """Sample_ids for an order whose demux confirm_status AND WGS qc_confirm_status are both 'PASS'."""
    hook = PostgresHook(postgres_conn_id=_get_db_conn_id())
    conn = hook.get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                f"""SELECT DISTINCT sample_id FROM "{SAMPLE_SHEET_FOR_DELIVERY_TABLE}"
                    WHERE project = %s AND confirm_status = 'PASS' AND qc_confirm_status = 'PASS'
                      AND sample_id IS NOT NULL AND TRIM(sample_id) != ''""",
                (order_id,),
            )
            return {(r[0] or "").strip() for r in cur.fetchall() if r and (r[0] or "").strip()}
    finally:
        conn.close()


def cat_merge_fastq(**context: Any) -> dict[str, Any]:
    """Cat-merge or pass-through FASTQ based on ord_unt_rpt_nm."""
    ti = context["ti"]
    data = ti.xcom_pull(task_ids="prepare")
    if not data:
        raise ValueError("No data from prepare")
    order_id = (data.get("order_id") or "").strip()
    if not order_id:
        raise ValueError("cat_merge_fastq: no order_id from prepare")

    ord_unt_rpt_nm = data.get("ord_unt_rpt_nm", "")
    confirm_lane_info = ti.xcom_pull(task_ids="parse_confirm_lanes", key="confirm_lane_info") or {}
    # WGS-QC gate: merge only samples PASS on BOTH the demux confirm.txt (confirm_status) AND the
    # WGS-QC confirm.txt (qc_confirm_status). deliver_ftp ships cat_merge's prepared_fastq_files as
    # its primary source, so without this a WGS-QC-FAIL-but-demux-PASS sample would be merged and
    # delivered, bypassing the WGS-QC gate collect_fastq_deliverables applies. Requires wgs_qc_check
    # to have written qc_confirm_status first (enforced by the DAG edge). Non-WGS orders unfiltered.
    if bool(data.get("is_wgs")):
        allowed = _wgs_qc_passed_sample_ids(order_id)
        before = len(confirm_lane_info)
        confirm_lane_info = gate_confirm_lane_info(confirm_lane_info, allowed)
        logger.info(
            "cat_merge_fastq: WGS-QC gate order_id=%s kept %d/%d samples (PASS+PASS)",
            order_id, len(confirm_lane_info), before,
        )
        # Gating everything away is not a no-op: cat_merge would return an empty
        # prepared_fastq_files, and deliver_ftp treats that as "no merged files" and falls back to
        # the collect_fastq_deliverables list. Hold the order instead of delivering on a fallback
        # path nobody intended. `before` guards the pre-existing empty-confirm case, which keeps
        # its current behaviour.
        if before and not confirm_lane_info:
            raise ValueError(
                f"cat_merge_fastq: WGS order_id={order_id} has ZERO PASS+PASS samples "
                f"({before} demux-confirmed sample(s) all failed WGS-QC). Holding the order "
                f"rather than merging nothing and letting delivery fall back."
            )

    project_root = (
        get_config_optional("ftp_upload", "project_deliverable_root", "").strip()
        or get_config_optional("deliverables", "project_deliverable_root", "/data/shared/Analysis/Project").strip()
        or "/data/shared/Analysis/Project"
    )

    result = cat_merge_fastq_for_order(
        order_id=order_id,
        ssh_conn_id=_get_sample_sheet_conn_id(),
        project_root=project_root,
        confirm_lane_info=confirm_lane_info,
        ord_unt_rpt_nm=ord_unt_rpt_nm,
    )
    prepared_files = result.get("prepared_fastq_files", [])

    # Fail closed on a partial merge. cat_merge_fastq_for_order logs and skips a sample whose
    # mkdir or cat failed but still returns success, so without this the task goes green while
    # delivery ships a short file list. Raise before pushing the XCom so the incomplete list
    # can never reach deliver_ftp/globus.
    missing = missing_merged_samples(confirm_lane_info, prepared_files)
    if missing:
        raise RuntimeError(
            f"cat_merge_fastq: order_id={order_id} produced no merged FASTQ for {len(missing)} "
            f"sample(s) with PASS units: {missing}. The merge partially failed (see the "
            f"per-sample mkdir/cat errors above); holding the order rather than delivering an "
            f"incomplete file list."
        )

    ti.xcom_push(key="prepared_fastq_files", value=prepared_files)
    logger.info("cat_merge_fastq: order_id=%s files=%d", order_id, len(prepared_files))
    return result
