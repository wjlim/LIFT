"""
WGS-QC confirm.txt parsing for the WGS delivery gate.

The WGS QC pipeline writes a per-sample confirm.txt under
{wgs_dest_path}/{order_id}/{sample_id}/*/confirm.txt with 6 tab-delimited columns:
    Project  SampleID  AnalysisPath  Lane  Index Seq  PASS/FAIL

This differs from the demux confirm.txt (5 columns, result at index 4): here the
PASS/FAIL result is the LAST column (index 5). Mirrors
sqs_file_validation.parse_confirm_lanes in structure and SSH-retry behavior.
"""
from __future__ import annotations

import logging
from collections import defaultdict
from typing import Any

logger = logging.getLogger(__name__)


def build_qc_samples(entries: list[dict[str, str]]) -> dict[str, dict[str, Any]]:
    """Aggregate WGS-QC confirm.txt entries per sample, resolving each (analysis_path, lane)
    unit fail-closed. Mirrors sqs_file_validation.build_confirm_samples."""
    unit_verdicts: dict[str, dict[tuple[str, str], set]] = defaultdict(lambda: defaultdict(set))
    analysis_paths: dict[str, set] = defaultdict(set)
    for e in entries:
        sid = (e.get("sample_id") or "").strip()
        lane = (e.get("lane") or "").strip().lstrip("Ll")
        ap = (e.get("analysis_path") or "").strip()
        verdict = "PASS" if (e.get("result") or "").strip().upper() == "PASS" else "FAIL"
        unit_verdicts[sid][(ap, lane)].add(verdict)
        analysis_paths[sid].add(ap)

    samples: dict[str, dict[str, Any]] = {}
    for sid, units in unit_verdicts.items():
        pass_units = sorted([ap, lane] for (ap, lane), v in units.items() if v == {"PASS"})
        fail_units = sorted([ap, lane] for (ap, lane), v in units.items() if v != {"PASS"})
        if not fail_units:
            status = "PASS"
        elif not pass_units:
            status = "FAIL"
        else:
            status = "PARTIAL"
        samples[sid] = {
            "qc_confirm_status": status,
            "pass_units": pass_units,
            "fail_units": fail_units,
            "pass_lanes": sorted({lane for _ap, lane in pass_units}),
            "fail_lanes": sorted({lane for _ap, lane in fail_units}),
            "analysis_paths": sorted(analysis_paths[sid]),
        }
    return samples


def parse_wgs_qc_confirm_txt(content: str) -> list[dict[str, str]]:
    """
    Parse WGS-QC confirm.txt (tab-delimited).
    Format: Project  SampleID  AnalysisPath  Lane  Index Seq  PASS/FAIL
    Returns list of {project, sample_id, analysis_path, lane, index_seq, result}.
    The PASS/FAIL result is the LAST column (index 5).
    """
    rows: list[dict[str, str]] = []
    for line in content.strip().splitlines():
        line = line.strip()
        if not line or line.startswith("Project"):
            continue
        parts = line.split("\t")
        if len(parts) >= 6:
            rows.append({
                "project": parts[0].strip(),
                "sample_id": parts[1].strip(),
                "analysis_path": parts[2].strip(),
                "lane": parts[3].strip(),
                "index_seq": parts[4].strip(),
                "result": parts[5].strip(),
            })
    return rows


def parse_wgs_qc_lanes(
    order_id: str,
    ssh_conn_id: str,
    wgs_dest_path: str,
    *,
    timeout: int = 120,
) -> dict[str, Any]:
    """
    Parse WGS-QC confirm.txt files for an order and return PASS/FAIL lane info per sample.

    Returns:
        {
            "order_id": str,
            "samples": {
                sample_id: {
                    "qc_confirm_status": "PASS" | "FAIL" | "PARTIAL",
                    "pass_lanes": ["02", "03", ...],
                    "fail_lanes": [...],
                    "analysis_paths": ["...", ...],
                }
            },
            "message": str,
        }
    """
    import socket
    import time as _time
    from airflow.providers.ssh.hooks.ssh import SSHHook
    try:
        from paramiko.ssh_exception import SSHException
    except Exception:  # pragma: no cover
        SSHException = OSError

    base_path = f"{wgs_dest_path}/{order_id}"
    hook = SSHHook(ssh_conn_id=ssh_conn_id)

    # lims02 SSH can be intermittently slow/unresponsive under load; a single
    # socket.timeout (which paramiko raises with a BLANK message) must not permanently
    # hold the WGS-QC gate. Retry the read on transient SSH failures before giving up.
    _TRANSIENT = (socket.timeout, SSHException, EOFError, ConnectionError, OSError)

    def _with_ssh_retry(fn, what: str, attempts: int = 3):
        last = None
        for attempt in range(1, attempts + 1):
            try:
                return fn()
            except _TRANSIENT as e:
                last = e
                logger.warning(
                    "parse_wgs_qc_lanes: %s transient SSH error (attempt %d/%d): %r",
                    what, attempt, attempts, e,
                )
                if attempt < attempts:
                    _time.sleep(5 * attempt)
        raise last

    def _find_confirm_paths() -> list[str]:
        with hook.get_conn() as client:
            _, stdout, _ = client.exec_command(
                f"find '{base_path}' -name 'confirm.txt' -type f 2>/dev/null",
                timeout=timeout,
            )
            return [p.strip() for p in stdout.read().decode().strip().splitlines() if p.strip()]

    confirm_paths = _with_ssh_retry(_find_confirm_paths, "find confirm.txt")

    if not confirm_paths:
        logger.warning("parse_wgs_qc_lanes: no confirm.txt found under %s", base_path)
        return {"order_id": order_id, "samples": {}, "message": "no confirm.txt found"}

    def _cat_confirm_paths() -> list[dict[str, str]]:
        entries: list[dict[str, str]] = []
        with hook.get_conn() as client:
            for cp in confirm_paths:
                _, out, _ = client.exec_command(f"cat '{cp}' 2>/dev/null", timeout=timeout)
                entries.extend(parse_wgs_qc_confirm_txt(out.read().decode()))
        return entries

    all_entries: list[dict[str, str]] = _with_ssh_retry(_cat_confirm_paths, "cat confirm.txt")

    samples = build_qc_samples(all_entries)

    logger.info("parse_wgs_qc_lanes: order_id=%s found %d samples", order_id, len(samples))
    return {"order_id": order_id, "samples": samples, "message": "OK"}
