"""
Shared logic to resolve fq1, fq2, library_layout for sample_sheet rows (by order_id).
Used by sample_sheet_sync_dag (sync) and order_delivery_triggerer_dag (§3.0.0).
Path pattern: {fastq_base}/{fastq_subdir}/{date}*{flowcell}*/Directory_{dir_num}/{project}/{project}_{sample_id}/{sample_id}_S*_L00{lane}_R{1|2}_001.fastq.gz
"""
from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger(__name__)


def build_fq_patterns(
    run_dir: str,
    dir_num: int | None,
    project: str,
    sample_id: str,
    lane: str,
    fastq_base: str,
    fastq_subdir: str,
) -> tuple[str, str]:
    """
    Build fq1/fq2 glob patterns (L00{lane} = 3-digit lane).
    Returns (pattern_fq1, pattern_fq2); empty strings if inputs invalid.
    """
    if not run_dir or dir_num is None or not project or not sample_id or not lane:
        return "", ""
    parts = run_dir.split("_")
    if len(parts) < 2:
        return "", ""
    subdir = f"{fastq_base}/{fastq_subdir}/{parts[0]}*{parts[1]}*/Directory_{dir_num}/{project}/{project}_{sample_id}"
    lane_padded = f"{int(lane):03d}"
    pattern1 = f"{subdir}/{sample_id}_S*_L{lane_padded}_R1_001.fastq.gz"
    pattern2 = f"{subdir}/{sample_id}_S*_L{lane_padded}_R2_001.fastq.gz"
    return pattern1, pattern2


def resolve_fq_paths_for_row(
    run_remote_fn: Any,
    ssh_hook: Any,
    row: dict[str, Any],
    fastq_base: str,
    fastq_subdir: str,
    timeout: int,
) -> dict[str, Any]:
    """
    Resolve fq1, fq2, library_layout for one sample_sheet row via SSH ls.
    run_remote_fn(hook, cmd, timeout=...) -> (stdout_str, exit_code).
    Returns dict with keys: unique_key, fq1, fq2, library_layout, run_dir, sample_id, project, lane, dir_num.
    """
    unique_key = (row.get("unique_key") or "").strip()
    run_dir = (row.get("run_dir") or "").strip()
    dir_num = row.get("dir_num")
    project = (row.get("project") or "").strip()
    sample_id = (row.get("sample_id") or "").strip()
    lane = (row.get("lane") or "").strip()
    run_scale = (row.get("run_scale") or "").strip().lower()

    out = {
        "unique_key": unique_key,
        "fq1": None,
        "fq2": None,
        "library_layout": None,
        "run_dir": run_dir,
        "sample_id": sample_id,
        "project": project,
        "lane": lane,
        "dir_num": dir_num,
    }

    p1, p2 = build_fq_patterns(run_dir, dir_num, project, sample_id, lane, fastq_base, fastq_subdir)
    if not p1:
        out["library_layout"] = "paired-end" if (" x 2" in run_scale or "x2" in run_scale) else "single-end"
        return out

    fq1_path, fq2_path = None, None
    for pat in (p1, p2):
        safe_pat = pat.replace("'", "'\"'\"'").replace(" ", "\\ ")
        raw_out, _ = run_remote_fn(ssh_hook, f"ls -1 {safe_pat} 2>/dev/null", timeout=timeout)
        lines = [x.strip() for x in (raw_out or "").splitlines() if x.strip()]
        if len(lines) == 1:
            if fq1_path is None:
                fq1_path = lines[0]
            else:
                fq2_path = lines[0]
        elif len(lines) > 1:
            logger.warning("unique_key=%s: multiple matches for pattern (%d), skipping", unique_key, len(lines))

    out["fq1"] = fq1_path
    out["fq2"] = fq2_path
    out["library_layout"] = "paired-end" if fq2_path else ("single-end" if fq1_path else ("paired-end" if " x 2" in run_scale else "single-end"))
    return out


def resolve_fq_paths_for_rows(
    run_remote_fn: Any,
    ssh_hook: Any,
    rows: list[dict[str, Any]],
    fastq_base: str,
    fastq_subdir: str,
    timeout: int,
) -> list[dict[str, Any]]:
    """Resolve fq1, fq2, library_layout for each row. Returns list of dicts (same keys as resolve_fq_paths_for_row)."""
    return [
        resolve_fq_paths_for_row(run_remote_fn, ssh_hook, r, fastq_base, fastq_subdir, timeout)
        for r in rows
    ]
