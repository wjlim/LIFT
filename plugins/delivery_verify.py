"""delivery_verify.py — Post-delivery file-size verification and lib count validation.

Public API:
    get_file_sizes_via_ssh(ssh_hook, path, timeout) -> dict[str, int]
    verify_delivery_file_sizes(delivery_type, order_id, source_path, dest_path,
                               ssh_hook, timeout) -> dict
    validate_order_lib_count(order_id, conn, sample_sheet_table,
                             deliverables_table) -> dict
    validate_order_qc_lib_count(order_id, conn, sample_sheet_table,
                                deliverables_table) -> dict
"""
from __future__ import annotations
import logging
import os
from typing import Any

logger = logging.getLogger(__name__)


def get_file_sizes_via_ssh(ssh_hook: Any, path: str, timeout: int = 600) -> dict[str, int]:
    """SSH find to get file basename → size mapping for a remote path."""
    safe = path.replace("'", "'\"'\"'")
    cmd = f"find '{safe}' -type f -printf '%s %p\\n' 2>/dev/null"
    with ssh_hook.get_conn() as client:
        stdin, stdout, stderr = client.exec_command(cmd, timeout=timeout)
        out = stdout.read().decode()
        exit_code = stdout.channel.recv_exit_status()
    if exit_code != 0 and not out.strip():
        raise RuntimeError(
            f"get_file_sizes_via_ssh: find exited {exit_code} for path={path!r}"
        )
    files: dict[str, int] = {}
    for line in out.strip().splitlines():
        parts = line.split(None, 1)
        if len(parts) == 2 and parts[0].isdigit():
            size = int(parts[0])
            filepath = parts[1].strip()
            basename = os.path.basename(filepath)
            files[basename] = size
    return files


def verify_delivery_file_sizes(
    delivery_type: str,
    order_id: str,
    source_path: str,
    dest_path: str,
    ssh_hook: Any,
    timeout: int = 600,
) -> dict[str, Any]:
    """Compare source vs destination file sizes via SSH. Returns verification result dict."""
    source_files = get_file_sizes_via_ssh(ssh_hook, source_path, timeout=timeout)
    dest_files = get_file_sizes_via_ssh(ssh_hook, dest_path, timeout=timeout)

    missing = [f for f in source_files if f not in dest_files]
    size_mismatch = [
        f for f in source_files
        if f in dest_files and source_files[f] != dest_files[f]
    ]
    verified = len(missing) == 0 and len(size_mismatch) == 0
    message = "OK" if verified else f"{len(missing)} missing, {len(size_mismatch)} size mismatches"

    all_keys = sorted(set(list(source_files.keys()) + list(dest_files.keys())))
    file_details = []
    for k in all_keys:
        src_sz = source_files.get(k)
        dst_sz = dest_files.get(k)
        if src_sz is None:
            status = "DEST_ONLY"
        elif dst_sz is None:
            status = "MISSING_IN_DEST"
        elif src_sz == dst_sz:
            status = "OK"
        else:
            status = "SIZE_MISMATCH"
        file_details.append({
            "file": k,
            "source_size": src_sz,
            "dest_size": dst_sz,
            "status": status,
        })

    logger.info(
        "verify_delivery_file_sizes: order_id=%s type=%s source=%s dest=%s verified=%s %s",
        order_id, delivery_type, len(source_files), len(dest_files), verified, message,
    )

    return {
        "order_id": order_id,
        "verified": verified,
        "delivery_type": delivery_type,
        "source_count": len(source_files),
        "dest_count": len(dest_files),
        "missing_count": len(missing),
        "size_mismatch_count": len(size_mismatch),
        "file_details": file_details,
        "message": message,
    }


def validate_order_lib_count(
    order_id: str,
    conn: Any,
    sample_sheet_table: str,
    deliverables_table: str,
) -> dict[str, Any]:
    """Validate that distinct lib_id count in sample_sheet matches yield_pass_cnt.

    The caller is responsible for conn.close() after this call.
    Raises ValueError on mismatch or NULL yield_pass_cnt.
    """
    with conn.cursor() as cur:
        cur.execute(
            f"""SELECT COUNT(DISTINCT lib_id)
                FROM "{sample_sheet_table}"
                WHERE project = %s AND lib_id IS NOT NULL AND TRIM(lib_id) != ''""",
            (order_id,),
        )
        lib_id_count = cur.fetchone()[0] or 0

        cur.execute(
            f'SELECT yield_pass_cnt FROM "{deliverables_table}" WHERE order_id = %s',
            (order_id,),
        )
        row = cur.fetchone()
        yield_pass_cnt = row[0] if row and row[0] is not None else None

    logger.info(
        "validate_order_lib_count: order_id=%s lib_id_count=%s yield_pass_cnt=%s",
        order_id, lib_id_count, yield_pass_cnt,
    )

    if yield_pass_cnt is None:
        raise ValueError(
            f"validate_order_lib_count: order_id={order_id} yield_pass_cnt is NULL in {deliverables_table}"
        )
    if lib_id_count != yield_pass_cnt:
        raise ValueError(
            f"validate_order_lib_count: order_id={order_id} "
            f"lib_id count in {sample_sheet_table} ({lib_id_count}) "
            f"!= yield_pass_cnt ({yield_pass_cnt}) in {deliverables_table}"
        )

    return {"order_id": order_id, "lib_id_count": lib_id_count, "yield_pass_cnt": yield_pass_cnt}


def validate_order_qc_lib_count(
    order_id: str,
    conn: Any,
    sample_sheet_table: str,
    deliverables_table: str,
) -> dict[str, Any]:
    """Validate that the distinct lib_id count among QC-passed rows matches yield_pass_cnt.

    QC-passed = demux confirm_status == 'PASS' AND WGS qc_confirm_status == 'PASS'
    (both strictly PASS). Used by the WGS_raw_data_delivery DAG after the WGS-QC gate
    to hold the whole order when any ordered library did not pass QC.

    The caller is responsible for conn.close() after this call.
    Raises ValueError on mismatch or NULL yield_pass_cnt.
    """
    with conn.cursor() as cur:
        cur.execute(
            f"""SELECT COUNT(DISTINCT lib_id)
                FROM "{sample_sheet_table}"
                WHERE project = %s
                  AND confirm_status = 'PASS'
                  AND qc_confirm_status = 'PASS'
                  AND lib_id IS NOT NULL AND TRIM(lib_id) != ''""",
            (order_id,),
        )
        qc_lib_id_count = cur.fetchone()[0] or 0

        cur.execute(
            f'SELECT yield_pass_cnt FROM "{deliverables_table}" WHERE order_id = %s',
            (order_id,),
        )
        row = cur.fetchone()
        yield_pass_cnt = row[0] if row and row[0] is not None else None

    logger.info(
        "validate_order_qc_lib_count: order_id=%s qc_lib_id_count=%s yield_pass_cnt=%s",
        order_id, qc_lib_id_count, yield_pass_cnt,
    )

    if yield_pass_cnt is None:
        raise ValueError(
            f"validate_order_qc_lib_count: order_id={order_id} yield_pass_cnt is NULL in {deliverables_table}"
        )
    if qc_lib_id_count != yield_pass_cnt:
        raise ValueError(
            f"validate_order_qc_lib_count: order_id={order_id} "
            f"QC-passed lib_id count in {sample_sheet_table} ({qc_lib_id_count}) "
            f"!= yield_pass_cnt ({yield_pass_cnt}) in {deliverables_table}"
        )

    return {"order_id": order_id, "qc_lib_id_count": qc_lib_id_count, "yield_pass_cnt": yield_pass_cnt}
