"""
Undetermined reads deliverables: when order's deliverables list includes "undetermined",
prepare symlinks under project_deliverable_root/order_id/Undetermined.

Designated path for undetermined reads (from .cursor/rules/lift-project-rules.mdc):
  undetermined_reads = /shared/Pipeline/NovaSeqX_0?/${run_dir_name}/Directory_${dir_num}/Undetermined_S0_L001_R?_001.fastq.gz
We resolve the directory (parent of the fastq pattern): base/run_dir/Directory_dir_num.
Uses ssh_remote_server (demux is under /shared/Pipeline/...).

Whether Undetermined is included is determined by the caller (DAG conf deliverables list),
not by a DB table.
"""
from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger(__name__)

SAMPLE_SHEET_FOR_DELIVERY_TABLE = "sample_sheet_for_delivery"

# Fallback when source_base is not set in config
DEFAULT_UNDETERMINED_DEMUX_BASE_PATTERN = "/shared/Pipeline/NovaSeqX_0?"


def get_run_dir_dirnum_for_order(
    pg_hook: Any,
    order_id: str,
    retention_days: int = 90,
) -> list[tuple[str, int]]:
    """Return distinct (run_dir, dir_num) for order from sample_sheet_for_delivery."""
    conn = pg_hook.get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                f"""
                SELECT DISTINCT run_dir, dir_num
                FROM "{SAMPLE_SHEET_FOR_DELIVERY_TABLE}"
                WHERE project = %(order_id)s
                  AND created_at >= now() - interval '1 day' * %(retention_days)s
                ORDER BY run_dir, dir_num
                """,
                {"order_id": order_id, "retention_days": retention_days},
            )
            rows = cur.fetchall()
    finally:
        conn.close()
    return [(str(r[0] or "").strip(), int(r[1]) if r[1] is not None else 0) for r in rows if (r[0] or "").strip()]


def resolve_demux_path(
    run_remote_fn: Any,
    ssh_hook: Any,
    demux_base_pattern: str,
    run_dir: str,
    dir_num: int,
    timeout: int = 60,
) -> str | None:
    """
    Resolve demux path for undetermined reads:
    base/run_dir/Directory_dir_num.
    Returns the resolved path (e.g. /shared/Pipeline/NovaSeqX_01/run_dir/Directory_3) or None.
    """
    pattern = f"{demux_base_pattern}/{run_dir}/Directory_{dir_num}"
    out, _ = run_remote_fn(ssh_hook, f"ls -1d {pattern} 2>/dev/null | head -1", timeout=timeout)
    resolved = out.strip()
    if not resolved:
        return None
    return resolved


def prepare_undetermined_for_order(
    order_id: str,
    pg_hook: Any,
    run_remote_fn: Any,
    ssh_hook: Any,
    *,
    project_deliverable_root: str,
    demux_base_pattern: str,
    retention_days: int = 90,
    timeout: int = 120,
) -> dict[str, Any]:
    """
    Resolve demux path per (run_dir, dir_num), symlink under
    project_deliverable_root/order_id/Undetermined.

    The caller is responsible for checking whether "undetermined" is in the
    deliverables list before calling this function.

    Returns:
        {
            "prepared": bool,
            "undetermined_dest_path": str | None,
            "symlinked_run_paths": list[str],
            "message": str,
        }
    """
    run_dir_dirnums = get_run_dir_dirnum_for_order(pg_hook, order_id, retention_days)
    if not run_dir_dirnums:
        logger.warning("prepare_undetermined: no run_dir/dir_num rows for order_id=%s", order_id)
        return {
            "prepared": False,
            "undetermined_dest_path": None,
            "symlinked_run_paths": [],
            "message": "No sample_sheet rows for order",
        }

    order_dir = f"{project_deliverable_root}/{order_id}"
    undetermined_dest = f"{order_dir}/Undetermined"

    symlinked_run_paths: list[str] = []

    with ssh_hook.get_conn() as client:
        run_remote_fn(ssh_hook, f"mkdir -p '{undetermined_dest}'", timeout=timeout)

        for run_dir, dir_num in run_dir_dirnums:
            demux_src = resolve_demux_path(
                run_remote_fn, ssh_hook, demux_base_pattern, run_dir, dir_num, timeout
            )
            if not demux_src:
                logger.warning(
                    "prepare_undetermined: could not resolve demux path for run_dir=%s dir_num=%s",
                    run_dir, dir_num,
                )
                continue
            out, _ = run_remote_fn(ssh_hook, f"test -d '{demux_src}' && echo OK || echo MISSING", timeout=timeout)
            if out.strip() != "OK":
                logger.warning("prepare_undetermined: demux source missing: %s", demux_src)
                continue
            run_label = f"{run_dir}_Directory_{dir_num}"
            run_dest = f"{undetermined_dest}/{run_label}"
            run_remote_fn(ssh_hook, f"ln -sfn '{demux_src}' '{run_dest}' 2>/dev/null", timeout=timeout)
            out2, _ = run_remote_fn(ssh_hook, f"test -e '{run_dest}' && echo OK || echo MISSING", timeout=timeout)
            if out2.strip() == "OK":
                symlinked_run_paths.append(run_dest)
                logger.info("prepare_undetermined: symlinked %s -> %s", demux_src, run_dest)
            else:
                logger.warning("prepare_undetermined: symlink failed for %s", run_dest)

    return {
        "prepared": True,
        "undetermined_dest_path": undetermined_dest,
        "symlinked_run_paths": symlinked_run_paths,
        "message": f"Undetermined dest: {undetermined_dest}; symlinked {len(symlinked_run_paths)} run(s)",
    }
