"""
Fastq deliverables: collect fastq paths from resolved sample_sheet rows, verify via SSH, and
build a DeliverablesStatus-shaped list for XCom so downstream tasks can include fastq in final deliverables.

Uses fq1/fq2 from resolve_fastq_paths output (sample_sheet_for_delivery rows). Paths are checked
on the same host as resolve_fastq_paths (sample_sheet SSH, typically ssh_remote_server or datatransfer).
"""
from __future__ import annotations

import logging
import os
from typing import Any

logger = logging.getLogger(__name__)

SAMPLE_SHEET_FOR_DELIVERY_TABLE = "sample_sheet_for_delivery"


def collect_fastq_paths_from_rows(sample_sheet_rows: list[dict[str, Any]]) -> list[str]:
    """
    From sample_sheet rows (with fq1, fq2 from resolve_fastq_paths), collect unique fastq paths.

    Args:
        sample_sheet_rows: List of row dicts with keys fq1, fq2 (paths may be None or empty).

    Returns:
        Sorted list of unique non-empty paths (fq1 and fq2 per row).
    """
    paths: set[str] = set()
    for row in sample_sheet_rows or []:
        for key in ("fq1", "fq2"):
            p = (row.get(key) or "").strip()
            if p:
                paths.add(p)
    return sorted(paths)


def build_path_to_sample_id(sample_sheet_rows: list[dict[str, Any]]) -> dict[str, str]:
    """
    Map each fastq path (fq1/fq2) to its sample_id from the sample_sheet rows.

    Used so downstream FTP delivery can group files into per-sample subdirectories
    ({order_id}/{sample_id}/). Paths without a sample_id are omitted.
    """
    mapping: dict[str, str] = {}
    for row in sample_sheet_rows or []:
        sample_id = (row.get("sample_id") or "").strip()
        if not sample_id:
            continue
        for key in ("fq1", "fq2"):
            p = (row.get(key) or "").strip()
            if p:
                mapping[p] = sample_id
    return mapping


def get_fastq_file_list_remote(
    run_remote_fn: Any,
    ssh_hook: Any,
    paths: list[str],
    timeout: int = 60,
) -> list[dict[str, Any]]:
    """
    For each path, stat via SSH and return list of {path, size, name} (DeliverablesStatus-style).

    Args:
        run_remote_fn: Function (ssh_hook, command, timeout) -> (stdout, exit_status).
        ssh_hook: SSHHook instance.
        paths: List of absolute paths to fastq files on the remote host.
        timeout: SSH command timeout per path.

    Returns:
        List of {"path": str, "size": int, "name": str}. Missing or unreadable paths are skipped.
    """
    result: list[dict[str, Any]] = []
    for path in paths:
        if not path or not path.strip():
            continue
        # stat -c '%s' path (GNU coreutils on Linux/lustre)
        safe = path.replace("'", "'\"'\"'")
        out, status = run_remote_fn(ssh_hook, f"stat -c '%s' '{safe}' 2>/dev/null", timeout=timeout)
        size = 0
        if status == 0 and out.strip().isdigit():
            size = int(out.strip())
        name = os.path.basename(path.rstrip("/"))
        result.append({"path": path, "size": size, "name": name})
    return result


def prepare_fastq_deliverables_for_order(
    order_id: str,
    sample_sheet_rows: list[dict[str, Any]],
    run_remote_fn: Any,
    ssh_hook: Any,
    *,
    timeout: int = 120,
) -> dict[str, Any]:
    """
    Collect fastq paths from sample_sheet rows, verify via SSH, and return a structure suitable
    for XCom so downstream can merge into final deliverables.

    Args:
        order_id: Order identifier (project).
        sample_sheet_rows: Rows with fq1, fq2 (e.g. from resolve_fastq_paths XCom).
        run_remote_fn: Function (ssh_hook, command, timeout) -> (stdout, exit_status).
        ssh_hook: SSHHook instance (same host as resolve_fastq_paths).
        timeout: SSH timeout per path (default 120).

    Returns:
        {
            "order_id": str,
            "fastq_deliverables": [ {"path": str, "size": int, "name": str, "sample_id": str?}, ... ],
            "aggregate": { "path": str (order deliverable root hint), "size": int, "number_of_files": int },
            "message": str,
        }

    Each deliverable carries "sample_id" when it can be resolved from the sample_sheet rows,
    so FTP delivery can place it under {order_id}/{sample_id}/.
    """
    paths = collect_fastq_paths_from_rows(sample_sheet_rows)
    if not paths:
        logger.info(
            "prepare_fastq_deliverables: order_id=%s no fq1/fq2 paths in sample_sheet_rows (%s rows)",
            order_id, len(sample_sheet_rows or []),
        )
        return {
            "order_id": order_id,
            "fastq_deliverables": [],
            "aggregate": {"path": "", "size": 0, "number_of_files": 0},
            "message": "No fastq paths in sample_sheet_rows",
        }

    files = get_fastq_file_list_remote(run_remote_fn, ssh_hook, paths, timeout=timeout)
    # Attach sample_id to each deliverable so FTP delivery can group files into
    # per-sample subdirectories ({order_id}/{sample_id}/).
    path_to_sample = build_path_to_sample_id(sample_sheet_rows)
    for f in files:
        sid = path_to_sample.get(f.get("path", ""))
        if sid:
            f["sample_id"] = sid
    total_size = sum(int(f.get("size") or 0) for f in files)
    logger.info(
        "prepare_fastq_deliverables: order_id=%s collected %s fastq paths, %s files with size (total %s bytes)",
        order_id, len(paths), len(files), total_size,
    )
    return {
        "order_id": order_id,
        "fastq_deliverables": files,
        "aggregate": {
            "path": f"fastq_deliverables({order_id})",
            "size": total_size,
            "number_of_files": len(files),
        },
        "message": f"{len(files)} fastq files ({total_size} bytes)",
    }


def build_fastq_deliverables_from_merged(
    order_id: str,
    merged_files: list[dict[str, Any]],
    *,
    expected_sample_ids: set[str] | None = None,
) -> dict[str, Any]:
    """
    Build the same deliverables structure from cat_merge_fastq's prepared_fastq_files
    (the LIFT_merge outputs, or the pass-through lane paths for "Per Lane" orders).

    Sizes are reused from the merge step, which already stat'ed every file in the same
    SSH round-trip that wrote it — re-stat'ing here would cost one SSH exec per file.

    Args:
        order_id: Order identifier (project).
        merged_files: cat_merge_fastq entries: {sample_id, read, path, size, lane?}.
        expected_sample_ids: If given, every one of these sample_ids must be represented
            in merged_files. cat_merge_fastq logs and skips a sample whose mkdir or cat
            fails but still returns success, so without this check a partially failed
            merge would silently under-deliver. Raises ValueError on a gap.

    Returns:
        Same shape as prepare_fastq_deliverables_for_order.
    """
    files: list[dict[str, Any]] = []
    for f in merged_files or []:
        path = (f.get("path") or "").strip()
        if not path:
            continue
        entry: dict[str, Any] = {
            "path": path,
            "size": int(f.get("size") or 0),
            "name": os.path.basename(path.rstrip("/")),
        }
        sid = (f.get("sample_id") or "").strip()
        if sid:
            entry["sample_id"] = sid
        files.append(entry)

    if expected_sample_ids:
        missing = sorted(expected_sample_ids - {f["sample_id"] for f in files if f.get("sample_id")})
        if missing:
            raise ValueError(
                f"build_fastq_deliverables_from_merged: order_id={order_id} has no merged FASTQ "
                f"for {len(missing)} expected sample(s): {missing}. cat_merge_fastq skips a sample "
                f"whose merge failed without failing the task — holding the order instead of "
                f"delivering an incomplete file list."
            )

    sized = sum(1 for f in files if f["size"] > 0)
    if sized != len(files):
        logger.warning(
            "build_fastq_deliverables_from_merged: order_id=%s %d/%d merged files reported a zero size",
            order_id, len(files) - sized, len(files),
        )

    total_size = sum(int(f.get("size") or 0) for f in files)
    logger.info(
        "build_fastq_deliverables_from_merged: order_id=%s %s merged fastq files (total %s bytes)",
        order_id, len(files), total_size,
    )
    return {
        "order_id": order_id,
        "fastq_deliverables": files,
        "aggregate": {
            "path": f"fastq_deliverables({order_id})",
            "size": total_size,
            "number_of_files": len(files),
        },
        "message": f"{len(files)} merged fastq files ({total_size} bytes)",
    }
