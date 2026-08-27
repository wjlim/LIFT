"""
BCL and SAV deliverables: when order's deliverables list includes "bcl", prepare BCL dir
and merged SAV report under project_deliverable_root/order_id (§3.1.2).

- BCL source: /lustre1/NovaseqX0?/{run_dir} (resolved via CopyComplete.txt or ls).
- SAV inputs: MultiQC sav-report data (sav-read-metrics-summary-table.txt, sav-lane-metrics-summary-table.txt).
- Lane filtering: lane summary rows filtered by (run_dir, lane) from sample_sheet_for_delivery.
- Uses ssh_remote_server (host with both /lustre1 and /shared).

Whether BCL is included is determined by the caller (DAG conf deliverables list),
not by a DB table.
"""
from __future__ import annotations

import logging
import os
import re
from typing import Any

logger = logging.getLogger(__name__)

ORDER_LEVEL_DELIVERABLES_INFO_TABLE = "order_level_deliverables_info"
SAMPLE_SHEET_FOR_DELIVERY_TABLE = "sample_sheet_for_delivery"

# SAV MultiQC data filenames (from bin/sav.py)
SAV_READ_SUMMARY_FILE = "sav-read-metrics-summary-table.txt"
SAV_LANE_SUMMARY_FILE = "sav-lane-metrics-summary-table.txt"

# Fallback BCL run base pattern
DEFAULT_BCL_RUN_BASE_PATTERN = "/lustre1/NovaseqX0?"


def get_run_dir_lanes_for_order(
    pg_hook: Any,
    order_id: str,
    retention_days: int = 90,
) -> list[tuple[str, str]]:
    """Return distinct (run_dir, lane) for order from sample_sheet_for_delivery."""
    conn = pg_hook.get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                f"""
                SELECT DISTINCT run_dir, lane
                FROM "{SAMPLE_SHEET_FOR_DELIVERY_TABLE}"
                WHERE project = %s
                  AND created_at >= now() - interval '1 day' * %s
                ORDER BY run_dir, lane
                """,
                (order_id, retention_days),
            )
            rows = cur.fetchall()
    finally:
        conn.close()
    return [(str(r[0] or "").strip(), str(r[1] or "").strip()) for r in rows if (r[0] or "").strip()]


def resolve_bcl_run_base(run_remote_fn: Any, ssh_hook: Any, run_base_pattern: str, run_dir: str, timeout: int = 60) -> str | None:
    """
    Resolve BCL path: find CopyComplete.txt under run_base_pattern/run_dir, return resolved run base (e.g. /lustre1/NovaseqX02).
    """
    pattern = f"{run_base_pattern}/{run_dir}/CopyComplete.txt"
    out, _ = run_remote_fn(ssh_hook, f"ls -1 {pattern} 2>/dev/null | head -1", timeout=timeout)
    resolved = out.strip()
    if not resolved:
        return None
    prefix = resolved.rsplit("/CopyComplete.txt", 1)[0]
    parts = prefix.rsplit("/", 1)
    if len(parts) != 2:
        return None
    return parts[0]


def _lane_from_sample_column(sample_val: str) -> str | None:
    """Extract lane from SAV 'Sample' column value e.g. 'Lane 1 - Read 1' -> '1'."""
    if not sample_val or not sample_val.strip():
        return None
    m = re.match(r"Lane\s+(\d+)", sample_val.strip(), re.IGNORECASE)
    return m.group(1) if m else None


def filter_lane_summary_by_lanes(
    lane_content: str,
    allowed_lanes: set[str],
) -> str:
    """Return lane summary content keeping only rows whose Sample column lane is in allowed_lanes."""
    lines = lane_content.strip().splitlines()
    if not lines:
        return ""
    header = lines[0]
    result = [header]
    try:
        headers = header.split("\t")
        sample_idx = next(i for i, h in enumerate(headers) if h.strip() == "Sample")
    except StopIteration:
        return lane_content
    for line in lines[1:]:
        if not line.strip():
            continue
        fields = line.split("\t")
        sample_val = fields[sample_idx] if sample_idx < len(fields) else ""
        lane = _lane_from_sample_column(sample_val)
        if lane is not None and lane in allowed_lanes:
            result.append(line)
    return "\n".join(result)


def merge_sav_reports(
    read_content: str,
    lane_content: str,
    allowed_lanes: set[str],
) -> str:
    """Merge: read summary as-is, blank line, then lane-filtered lane summary."""
    read_part = read_content.strip()
    lane_part = filter_lane_summary_by_lanes(lane_content, allowed_lanes)
    if not read_part and not lane_part:
        return ""
    if not lane_part:
        return read_part
    if not read_part:
        return lane_part
    return read_part + "\n\n" + lane_part


def prepare_bcl_and_sav_for_order(
    order_id: str,
    pg_hook: Any,
    run_remote_fn: Any,
    ssh_hook: Any,
    *,
    project_deliverable_root: str,
    run_base_pattern: str,
    multiqc_base: str,
    retention_days: int = 90,
    timeout: int = 120,
) -> dict[str, Any]:
    """
    Resolve BCL dirs, symlink under order dir, merge SAV reports (lane-filtered),
    write sav_summary.txt. Uses host with lustre1+shared.

    The caller is responsible for checking whether BCL is in the deliverables list
    before calling this function.

    Returns:
        {
            "prepared": bool,
            "sav_summary_path": str | None,
            "bcl_dest_paths": list[str],
            "message": str,
        }
    """
    run_dir_lanes = get_run_dir_lanes_for_order(pg_hook, order_id, retention_days)
    if not run_dir_lanes:
        logger.warning("prepare_bcl_and_sav: no run_dir/lane rows for order_id=%s", order_id)
        return {"prepared": False, "sav_summary_path": None, "bcl_dest_paths": [], "message": "No sample_sheet rows for order"}

    order_dir = f"{project_deliverable_root}/{order_id}"
    bcl_dest_base = f"{order_dir}/bcl"
    sav_summary_path = f"{order_dir}/sav_summary.txt"

    run_dir_to_lanes: dict[str, set[str]] = {}
    for run_dir, lane in run_dir_lanes:
        run_dir = run_dir.strip()
        lane = lane.strip()
        if not run_dir:
            continue
        run_dir_to_lanes.setdefault(run_dir, set())
        if lane:
            run_dir_to_lanes[run_dir].add(lane)

    merged_parts: list[str] = []
    bcl_dest_paths: list[str] = []

    with ssh_hook.get_conn() as client:
        run_remote_fn(ssh_hook, f"mkdir -p '{bcl_dest_base}'", timeout=timeout)

        for run_dir in sorted(run_dir_to_lanes.keys()):
            lanes_set = run_dir_to_lanes[run_dir]

            resolved_base = resolve_bcl_run_base(run_remote_fn, ssh_hook, run_base_pattern, run_dir, timeout)
            if resolved_base:
                bcl_src = f"{resolved_base}/{run_dir}"
                bcl_dest = f"{bcl_dest_base}/{run_dir}"
                out, _ = run_remote_fn(ssh_hook, f"test -d '{bcl_src}' && echo OK || echo MISSING", timeout=timeout)
                if out.strip() == "OK":
                    run_remote_fn(ssh_hook, f"ln -sfn '{bcl_src}' '{bcl_dest}' 2>/dev/null", timeout=timeout)
                    out2, _ = run_remote_fn(ssh_hook, f"test -e '{bcl_dest}' && echo OK || echo MISSING", timeout=timeout)
                    if out2.strip() == "OK":
                        bcl_dest_paths.append(bcl_dest)
                        logger.info("prepare_bcl_and_sav: symlinked BCL %s -> %s", bcl_src, bcl_dest)
                    else:
                        logger.warning("prepare_bcl_and_sav: symlink failed for %s", bcl_dest)
                else:
                    logger.warning("prepare_bcl_and_sav: BCL source missing: %s", bcl_src)
            else:
                logger.warning("prepare_bcl_and_sav: could not resolve BCL base for run_dir=%s", run_dir)

            data_dir = f"{multiqc_base}/{run_dir}/{run_dir}.sav_report.multiqc_data"
            read_path = f"{data_dir}/{SAV_READ_SUMMARY_FILE}"
            lane_path = f"{data_dir}/{SAV_LANE_SUMMARY_FILE}"
            stdin, stdout, stderr = client.exec_command(f"cat '{read_path}' 2>/dev/null", timeout=timeout)
            read_content = (stdout.read().decode() or "").strip()
            stdin2, stdout2, stderr2 = client.exec_command(f"cat '{lane_path}' 2>/dev/null", timeout=timeout)
            lane_content = (stdout2.read().decode() or "").strip()
            merged = merge_sav_reports(read_content, lane_content, lanes_set)
            if merged:
                merged_parts.append(merged)

        if merged_parts:
            full_content = "\n\n".join(merged_parts)
            tmp_path = f"{order_dir}/.sav_summary.tmp.{order_id.replace('/', '_')}"
            sftp = client.open_sftp()
            try:
                with sftp.open(tmp_path, "w") as f:
                    f.write(full_content)
                sftp.rename(tmp_path, sav_summary_path)
            finally:
                sftp.close()
            out, _ = run_remote_fn(ssh_hook, f"test -f '{sav_summary_path}' && wc -c < '{sav_summary_path}'", timeout=timeout)
            if not (out.strip().isdigit() and int(out.strip()) > 0):
                logger.warning("prepare_bcl_and_sav: sav_summary write may have failed for %s", sav_summary_path)
                sav_summary_path = None
        else:
            sav_summary_path = None

    return {
        "prepared": True,
        "sav_summary_path": sav_summary_path,
        "bcl_dest_paths": bcl_dest_paths,
        "message": f"BCL symlinks: {len(bcl_dest_paths)}; SAV summary: {sav_summary_path or 'none'}",
    }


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
    import tempfile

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
            for fname, target_header_name, rows_ref, do_filter in [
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

                # Set header
                if target_header_name == "sav" and sav_header is None:
                    sav_header = file_header
                elif target_header_name == "read" and read_header is None:
                    read_header = file_header
                elif target_header_name == "lane" and lane_header is None:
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
