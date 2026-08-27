"""
SQS vs file size validation and confirm.txt-based lane QC for order delivery.

SQS files are tab-delimited fastq quality stats (nucleotide/read counts).
- Parse SQS to get total bases; predict compressed fastq size (compression ratio 1/4 from raw).
- Compare with actual file sizes; pass if within configured tolerance.

confirm.txt: tab-delimited QC results per lane/region.
- Parse confirm.txt to get PASS/FAIL per lane.
- Cat-merge PASS lane fastq files from LaneFastq/ into FINAL_merge/{sample_id}_{1,2}.fastq.gz.
- Generate MD5 for merged files.

Config via .env: LIFT_SQS_* (see validate_order_sqs_and_deliverables).
"""
from __future__ import annotations

import logging
import re
from collections import defaultdict
from typing import Any

logger = logging.getLogger(__name__)

# SQS first data line: Name<TAB>TotalBases<TAB>ReadCount<TAB>...
# e.g. HD827\t80299402120\t531784120\t0.0089\t...
_SQS_FIRST_LINE_RE = re.compile(r"^([^\s]+)\s+(\d+)\s+(\d+)")


def _extract_sqs_first_data_line(sqs_content: str) -> str | None:
    """Return the first non-header data line from .sqs content (used for stat.txt)."""
    for line in sqs_content.splitlines():
        line = line.strip()
        if not line or line.startswith("SampleName") or ":" in line[:20]:
            continue
        if _SQS_FIRST_LINE_RE.match(line):
            return line
    return None


def _write_remote_file(client: Any, path: str, content: str) -> None:
    safe_path = path.replace("'", "'\"'\"'")
    write_cmd = f"cat > '{safe_path}' << 'LIFT_EOF'\n{content}LIFT_EOF"
    # lims02 can lag under load; give a slow-but-healthy write room (was 30s).
    _, out_w, _ = client.exec_command(write_cmd, timeout=120)
    out_w.channel.recv_exit_status()


def parse_sqs_total_bases(sqs_content: str) -> int | None:
    """
    Parse SQS file content and return total bases from the first data line (aggregate).
    First line format: Name TotalBases ReadCount ...
    Returns None if no valid line found.
    """
    for line in sqs_content.splitlines():
        line = line.strip()
        if not line or line.startswith("SampleName") or ":" in line[:20]:
            continue
        m = _SQS_FIRST_LINE_RE.match(line)
        if m:
            try:
                return int(m.group(2))
            except ValueError:
                continue
    return None


def predict_compressed_size_from_sqs(
    total_bases: int,
    compression_ratio: float = 4.0,
) -> int:
    """
    Predict gzipped fastq size in bytes from total bases.
    Raw FASTQ ≈ 2 bytes per base (1 byte sequence + 1 byte quality score;
    header/separator lines are negligible). compressed = raw / ratio.
    Default ratio 4 → predicted_compressed = total_bases / 2.
    """
    raw_bytes = total_bases * 2
    return int(raw_bytes / compression_ratio)


def validate_sqs_vs_file_size(
    predicted_compressed_bytes: int,
    actual_size_bytes: int,
    tolerance_low: float = 0.7,
    tolerance_high: float = 1.3,
) -> tuple[bool, str]:
    """
    Check if actual size is within [predicted * tolerance_low, predicted * tolerance_high].
    Returns (passed, message).
    """
    if predicted_compressed_bytes <= 0:
        return False, "invalid predicted size (<=0)"
    low = predicted_compressed_bytes * tolerance_low
    high = predicted_compressed_bytes * tolerance_high
    if low <= actual_size_bytes <= high:
        return True, f"size OK (predicted={predicted_compressed_bytes}, actual={actual_size_bytes})"
    return False, (
        f"size out of range: predicted={predicted_compressed_bytes}, actual={actual_size_bytes}, "
        f"allowed=[{low:.0f}, {high:.0f}]"
    )


def validate_order_sqs_and_deliverables(
    order_id: str,
    ssh_conn_id: str,
    project_root: str,
    prepared_files: list[dict[str, Any]],
    *,
    compression_ratio: float | None = None,
    tolerance_low: float | None = None,
    tolerance_high: float | None = None,
    timeout: int = 120,
) -> dict[str, Any]:
    """
    Validate the FRESHLY-generated SQS for exactly the delivered fastqs.

    ``prepared_files`` is cat_merge_fastq's ``prepared_fastq_files`` XCom — the same list
    ``sqs_submit`` consumed — where each item is ``{sample_id, read, path, size}``. For each
    sample we mirror ``sqs_submit``'s grouping (one path/size per read, last wins), read the
    ``.sqs`` it wrote next to the merged fastq (``dirname(path)/{sample_id}.sqs``), parse
    total_bases, and compare the predicted compressed size against the summed size of that
    sample's delivered fastqs.

    This deliberately does NOT ``find`` every ``*.sqs`` under the order: doing so swept in
    empty per-lane ``LaneFastq/*.sqs`` placeholders (0 bytes → "could not parse") and stale
    prior-run merge dirs, and sourced sizes from a 500-file-capped listing that reported
    ``actual=0`` for large orders (>500 files) — all false negatives. Validating only the
    fresh, delivered outputs makes "fresh SQS ⇒ no spurious failure" hold, while a genuinely
    truncated fastq (size out of tolerance) or a missing/empty fresh ``.sqs`` still fails.

    Config from .env (via get_config_optional in caller):
    - LIFT_SQS_FASTQ_COMPRESSION_RATIO (default 4)
    - LIFT_SQS_SIZE_TOLERANCE_LOW (default 0.5)
    - LIFT_SQS_SIZE_TOLERANCE_HIGH (default 2.0)

    Returns:
        {
            "order_id": str,
            "passed": bool,
            "sqs_checks": [ {"path": str, "predicted_bytes": int, "actual_bytes": int, "passed": bool, "message": str} ],
            "deliverables_ok": bool,
            "deliverable_files_count": int,
            "message": str,
        }
    """
    from collections import defaultdict

    from airflow.providers.ssh.hooks.ssh import SSHHook

    ratio = compression_ratio if compression_ratio is not None else 4.0
    t_low = tolerance_low if tolerance_low is not None else 0.5
    t_high = tolerance_high if tolerance_high is not None else 2.0

    base_path = f"{project_root}/{order_id}"

    if not prepared_files:
        return {
            "order_id": order_id,
            "passed": False,
            "sqs_checks": [{
                "path": "", "predicted_bytes": 0, "actual_bytes": 0, "passed": False,
                "message": "no prepared fastq files — nothing to validate",
            }],
            "deliverables_ok": False,
            "deliverable_files_count": 0,
            "stat_txt_path": "",
            "message": "no deliverable files found",
        }

    # Group by sample, mirroring sqs_submit: one path+size per read (last wins), so the
    # summed size matches exactly the fastqs the .sqs was computed from (merge OR per-lane).
    by_sample: dict[str, dict[str, dict[str, Any]]] = defaultdict(dict)
    for f in prepared_files:
        sid = (f.get("sample_id") or "").strip()
        read = str(f.get("read") or "").strip()
        by_sample[sid][read] = {"path": f.get("path") or "", "size": int(f.get("size") or 0)}

    targets: list[tuple[str, str, int]] = []  # (sample_id, sqs_path, actual_bytes)
    for sid, reads in sorted(by_sample.items()):
        ref_path = (reads.get("1") or reads.get("2") or {}).get("path", "")
        if not sid or not ref_path:
            continue
        out_dir = ref_path.rsplit("/", 1)[0] if "/" in ref_path else base_path
        sqs_path = f"{out_dir}/{sid}.sqs"
        actual = sum(r["size"] for r in reads.values())
        targets.append((sid, sqs_path, actual))

    sqs_checks: list[dict[str, Any]] = []
    all_sqs_passed = True
    stat_lines: list[str] = []
    stat_txt_path = ""

    hook = SSHHook(ssh_conn_id=ssh_conn_id)
    with hook.get_conn() as client:
        for sid, sqs_path, actual in targets:
            _in, out_r, _err = client.exec_command(f"cat '{sqs_path}' 2>/dev/null", timeout=timeout)
            content = out_r.read().decode()

            first_line = _extract_sqs_first_data_line(content)
            if first_line:
                stat_lines.append(first_line)

            total_bases = parse_sqs_total_bases(content)
            if total_bases is None:
                sqs_checks.append({
                    "path": sqs_path,
                    "predicted_bytes": 0,
                    "actual_bytes": actual,
                    "passed": False,
                    "message": "freshly-generated SQS missing or unparseable",
                })
                all_sqs_passed = False
                continue
            predicted = predict_compressed_size_from_sqs(total_bases, ratio)
            passed, msg = validate_sqs_vs_file_size(predicted, actual, t_low, t_high)
            sqs_checks.append({
                "path": sqs_path,
                "predicted_bytes": predicted,
                "actual_bytes": actual,
                "passed": passed,
                "message": msg,
            })
            if not passed:
                all_sqs_passed = False

        # Generate stat.txt from the fresh per-sample .sqs first lines
        if stat_lines:
            stat_txt_path = f"{base_path}/stat.txt"
            stat_content = "\n".join(stat_lines) + "\n"
            write_cmd = f"cat > '{stat_txt_path}' << 'LIFT_EOF'\n{stat_content}LIFT_EOF"
            _, out_w, _ = client.exec_command(write_cmd, timeout=timeout)
            out_w.channel.recv_exit_status()
            logger.info("validate_sqs: wrote stat.txt (%d samples) → %s", len(stat_lines), stat_txt_path)

    # Guard: prepared files existed but none resolved to a checkable sample → fail loudly.
    if not targets:
        all_sqs_passed = False
        sqs_checks.append({
            "path": "",
            "predicted_bytes": 0,
            "actual_bytes": 0,
            "passed": False,
            "message": "no per-sample deliverables resolved from prepared fastq files",
        })

    deliverables_ok = len(prepared_files) > 0
    message = "OK" if (all_sqs_passed and deliverables_ok) else (
        "SQS size check failed" if not all_sqs_passed else "no deliverable files found"
    )

    return {
        "order_id": order_id,
        "passed": all_sqs_passed and deliverables_ok,
        "sqs_checks": sqs_checks,
        "deliverables_ok": deliverables_ok,
        "deliverable_files_count": len(prepared_files),
        "stat_txt_path": stat_txt_path,
        "message": message,
    }


def parse_confirm_txt(content: str) -> list[dict[str, str]]:
    """
    Parse confirm.txt (tab-delimited).
    Format: Project  SampleID  Demulti Path  region  Result
    Returns list of {project, sample_id, demulti_path, region, result}.
    """
    rows: list[dict[str, str]] = []
    for line in content.strip().splitlines():
        line = line.strip()
        if not line or line.startswith("Project"):
            continue
        parts = line.split("\t")
        if len(parts) >= 5:
            rows.append({
                "project": parts[0].strip(),
                "sample_id": parts[1].strip(),
                "demulti_path": parts[2].strip(),
                "region": parts[3].strip(),
                "result": parts[4].strip(),
            })
    return rows


def build_confirm_samples(entries: list[dict[str, str]]) -> dict[str, dict[str, Any]]:
    """Aggregate parsed confirm.txt entries into per-sample verdicts.

    Lane numbers are per-flowcell, so the same bare number recurs across run folders with
    independent PASS/FAIL. We resolve each physical (demulti_path, lane) unit fail-closed
    (PASS only if every row for it is PASS) and expose:
      - pass_units / fail_units: [[demulti_path, lane], ...] — drive the merge off these.
      - pass_lanes / fail_lanes: bare lane numbers, kept for the fail-closed DB gate
        (_write_lane_confirm_status), which marks a lane FAIL when it is in both.
    """
    unit_verdicts: dict[str, dict[tuple[str, str], set]] = defaultdict(lambda: defaultdict(set))
    demulti_paths: dict[str, set] = defaultdict(set)
    for e in entries:
        sid = (e.get("sample_id") or "").strip()
        lane = (e.get("region") or "").strip().lstrip("Rr")
        dp = (e.get("demulti_path") or "").strip()
        verdict = "PASS" if (e.get("result") or "").strip().upper() == "PASS" else "FAIL"
        unit_verdicts[sid][(dp, lane)].add(verdict)
        demulti_paths[sid].add(dp)

    samples: dict[str, dict[str, Any]] = {}
    for sid, units in unit_verdicts.items():
        pass_units = sorted([dp, lane] for (dp, lane), v in units.items() if v == {"PASS"})
        fail_units = sorted([dp, lane] for (dp, lane), v in units.items() if v != {"PASS"})
        if not fail_units:
            status = "PASS"
        elif not pass_units:
            status = "FAIL"
        else:
            status = "PARTIAL"
        samples[sid] = {
            "confirm_status": status,
            "pass_units": pass_units,
            "fail_units": fail_units,
            "pass_lanes": sorted({lane for _dp, lane in pass_units}),
            "fail_lanes": sorted({lane for _dp, lane in fail_units}),
            "demulti_paths": sorted(demulti_paths[sid]),
        }
    return samples


def unit_lane_fastq_path(root_dir: str, demulti_path: str, sample_id: str, lane: str, read: str) -> str:
    """LaneFastq path for one (demulti_path, lane, read). Prefix is derived from the unit's OWN
    demulti_path, so multi-flowcell samples read each lane from the flowcell it belongs to."""
    prefix = "_".join(demulti_path.rsplit("_", 1)[:-1]) if "_" in demulti_path else demulti_path
    lane_str = f"L{int(lane):03d}"
    return f"{root_dir}/{demulti_path}/{sample_id}/LaneFastq/{prefix}_{sample_id}_{lane_str}_{read}.fastq.gz"


def per_lane_lane_files(
    root_dir: str, sample_id: str, pass_units: list,
) -> list[tuple[str, str, str, str, str]]:
    """Per-lane (no-merge) delivery file list for one sample: (demulti_path, lane, read, path, basename).

    Fail-closed guard: two passing units that resolve to the SAME delivered basename (e.g. two
    reruns of the same flowcell for the same bare lane, whose stripped prefix collides) would
    silently overwrite each other in the flat per-sample delivery dir. Raise instead so the order
    holds for manual attention rather than dropping a lane.
    """
    out: list[tuple[str, str, str, str, str]] = []
    seen: dict[str, str] = {}
    for dp, lane in sorted(pass_units):
        for read in ("1", "2"):
            path = unit_lane_fastq_path(root_dir, dp, sample_id, lane, read)
            basename = path.rsplit("/", 1)[-1]
            if basename in seen:
                raise ValueError(
                    f"per-lane delivery name collision for sample {sample_id}: '{basename}' from "
                    f"both '{seen[basename]}' and '{dp}' (same-flowcell reruns whose stripped prefix "
                    f"collides). Holding the order to avoid silently overwriting a lane; "
                    f"pass_units={pass_units}"
                )
            seen[basename] = dp
            out.append((dp, lane, read, path, basename))
    return out


def parse_confirm_lanes(
    order_id: str,
    ssh_conn_id: str,
    project_root: str,
    *,
    timeout: int = 120,
) -> dict[str, Any]:
    """
    Parse confirm.txt files for an order and return PASS/FAIL lane info per sample.
    Does NOT perform any file merging — merging happens in deliver_ftp directly.

    Returns:
        {
            "order_id": str,
            "samples": {
                sample_id: {
                    "confirm_status": "PASS" | "FAIL" | "PARTIAL",
                    "pass_lanes": ["02", "03", ...],
                    "fail_lanes": [...],
                    "demulti_paths": ["20260327_23LJWWLT4_1", ...],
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

    base_path = f"{project_root}/{order_id}"
    hook = SSHHook(ssh_conn_id=ssh_conn_id)

    # lims02 SSH can be intermittently slow/unresponsive under load; a single
    # socket.timeout (which paramiko raises with a BLANK message) must not permanently
    # hold the ROL lane gate. Retry the read on transient SSH failures before giving up.
    _TRANSIENT = (socket.timeout, SSHException, EOFError, ConnectionError, OSError)

    def _with_ssh_retry(fn, what: str, attempts: int = 3):
        last = None
        for attempt in range(1, attempts + 1):
            try:
                return fn()
            except _TRANSIENT as e:
                last = e
                logger.warning(
                    "parse_confirm_lanes: %s transient SSH error (attempt %d/%d): %r",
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
        logger.warning("parse_confirm_lanes: no confirm.txt found under %s", base_path)
        return {"order_id": order_id, "samples": {}, "message": "no confirm.txt found"}

    def _cat_confirm_paths() -> list[dict[str, str]]:
        entries: list[dict[str, str]] = []
        with hook.get_conn() as client:
            for cp in confirm_paths:
                _, out, _ = client.exec_command(f"cat '{cp}' 2>/dev/null", timeout=timeout)
                entries.extend(parse_confirm_txt(out.read().decode()))
        return entries

    all_entries: list[dict[str, str]] = _with_ssh_retry(_cat_confirm_paths, "cat confirm.txt")

    samples = build_confirm_samples(all_entries)

    logger.info("parse_confirm_lanes: order_id=%s found %d samples", order_id, len(samples))
    return {"order_id": order_id, "samples": samples, "message": "OK"}


def gate_confirm_lane_info(
    confirm_lane_info: dict[str, Any], allowed_sample_ids: set[str] | None
) -> dict[str, Any]:
    """Restrict the per-sample merge input to samples that pass BOTH confirms.

    confirm_lane_info (from parse_confirm_lanes) is keyed by sample_id and reflects the demux
    confirm.txt only. For WGS orders, cat_merge must merge — and therefore deliver, since
    deliver_ftp ships cat_merge's prepared_fastq_files — only samples that are also WGS-QC PASS.
    Pass allowed_sample_ids (the demux-PASS AND WGS-QC-PASS set) to keep just those; pass None
    (non-WGS) to leave it unfiltered.
    """
    if allowed_sample_ids is None:
        return confirm_lane_info
    return {sid: info for sid, info in confirm_lane_info.items() if sid in allowed_sample_ids}


def missing_merged_samples(
    confirm_lane_info: dict[str, Any], prepared_fastq_files: list[dict[str, Any]]
) -> list[str]:
    """Samples that should have been merged but produced no file.

    cat_merge_fastq_for_order logs and `continue`s when a sample's mkdir or cat fails, yet still
    returns success — so a partially failed merge hands delivery a short prepared_fastq_files list
    under a green task, silently under-delivering. Callers raise on a non-empty result.

    Samples with no pass_units are excluded: those are deliberately skipped (no passing lane to
    merge), not failures.
    """
    expected = {
        sid for sid, info in (confirm_lane_info or {}).items() if (info or {}).get("pass_units")
    }
    produced = {
        (f.get("sample_id") or "").strip()
        for f in (prepared_fastq_files or [])
        if (f.get("sample_id") or "").strip()
    }
    return sorted(expected - produced)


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
    md5_entries: list[tuple[str, str]] = []
    dl_entries: list[tuple[str, str, int, str]] = []

    with hook.get_conn() as client:
        for sid, info in confirm_lane_info.items():
            # Merge only PASSING physical units, each from its own flowcell. A lane that
            # failed on any flowcell is never merged (fail-closed); a sample's data that
            # spans multiple flowcells is fully delivered (no demulti_paths[0]-only loss).
            pass_units = info.get("pass_units") or []
            if not pass_units:
                logger.warning("cat_merge_fastq: sample %s has no PASS units, skip", sid)
                continue

            if per_lane:
                # Per Lane: return lane file paths directly (no merge). per_lane_lane_files
                # raises fail-closed if two units would deliver the same basename.
                for dp, lane, read_num, lane_file, basename in per_lane_lane_files(base_path, sid, pass_units):
                    lane_str = f"L{int(lane):03d}"
                    _, out_ls, _ = client.exec_command(
                        f"md5=$(md5sum '{lane_file}' | awk '{{print $1}}'); "
                        f"size=$(stat -c '%s' '{lane_file}' 2>/dev/null); "
                        f"printf 'LANE_OK %s %s\\n' \"$md5\" \"$size\"",
                        timeout=timeout,
                    )
                    md5_hash, size = "", 0
                    for line in out_ls.read().decode().splitlines():
                        if line.startswith("LANE_OK "):
                            parts = line.split()
                            if len(parts) >= 2:
                                md5_hash = parts[1]
                            if len(parts) >= 3 and parts[2].isdigit():
                                size = int(parts[2])
                    if md5_hash:
                        md5_entries.append((md5_hash, basename))
                        dl_entries.append((sid, basename, size, md5_hash))
                    prepared.append({
                        "sample_id": sid,
                        "read": read_num,
                        "path": lane_file,
                        "size": size,
                        "lane": lane_str,
                    })
            else:
                # Merge: cat PASS lane files into LIFT_merge/{sample_id}/.
                # Force group-rwx so any group member can drop .sqs / .fq_stats
                # / FastQC outputs alongside the merged fastqs.
                merge_dir = f"{base_path}/LIFT_merge/{sid}"
                _, out_mkdir, err_mkdir = client.exec_command(
                    f"mkdir -p '{merge_dir}' && chmod -R g+rwX '{base_path}/LIFT_merge'",
                    timeout=120,
                )
                mkdir_status = out_mkdir.channel.recv_exit_status()
                if mkdir_status != 0:
                    mkdir_err = err_mkdir.read().decode().strip()
                    logger.error("cat_merge_fastq: mkdir failed for %s (exit=%d): %s", merge_dir, mkdir_status, mkdir_err)
                    continue

                for read_num in ["1", "2"]:
                    lane_files = [
                        unit_lane_fastq_path(base_path, dp, sid, lane, read_num)
                        for dp, lane in sorted(pass_units)
                    ]

                    merged_file = f"{merge_dir}/{sid}_{read_num}.fastq.gz"
                    cat_sources = " ".join(f"'{f}'" for f in lane_files)
                    logger.info(
                        "cat_merge_fastq: merging %d lane files for %s read_%s",
                        len(lane_files), sid, read_num,
                    )

                    # ONE SSH round-trip instead of four (was: cat, then md5sum, then write
                    # .md5, then stat). Each round-trip costs tens of seconds under lims02
                    # latency, so collapsing 4→1 is the dominant speed-up (~4x). `&&` chaining
                    # preserves cat-failure detection — a broken source aborts before md5 — and
                    # the I/O is unchanged (cat writes, md5sum re-reads). Emits 'MERGE_OK <md5> <size>'.
                    merge_cmd = (
                        f"cat {cat_sources} > '{merged_file}' && "
                        f"md5=$(md5sum '{merged_file}' | awk '{{print $1}}') && "
                        f"printf '%s\\n' \"$md5\" > '{merged_file}.md5' && "
                        f"size=$(stat -c '%s' '{merged_file}') && "
                        f"printf 'MERGE_OK %s %s\\n' \"$md5\" \"$size\""
                    )
                    _, out_merge, err_merge = client.exec_command(merge_cmd, timeout=timeout)
                    merge_out = out_merge.read().decode()
                    if out_merge.channel.recv_exit_status() != 0:
                        err_msg = err_merge.read().decode()
                        logger.error("cat_merge_fastq: merge failed for %s_%s: %s", sid, read_num, err_msg)
                        continue

                    md5_hash, size = "", 0
                    for line in merge_out.splitlines():
                        if line.startswith("MERGE_OK "):
                            parts = line.split()
                            if len(parts) >= 3:
                                md5_hash = parts[1]
                                size = int(parts[2]) if parts[2].isdigit() else 0

                    basename = merged_file.rsplit("/", 1)[-1]
                    if md5_hash:
                        md5_entries.append((md5_hash, basename))
                        dl_entries.append((sid, basename, size, md5_hash))

                    prepared.append({
                        "sample_id": sid,
                        "read": read_num,
                        "path": merged_file,
                        "size": size,
                    })

        # Write md5sum.txt and download.info to order root
        if md5_entries:
            md5sum_content = "\n".join(f"{h}  {f}" for h, f in md5_entries) + "\n"
            _write_remote_file(client, f"{base_path}/md5sum.txt", md5sum_content)
            logger.info("cat_merge_fastq: wrote md5sum.txt (%d entries) for %s", len(md5_entries), order_id)

        if dl_entries:
            dl_content = "\n".join(f"{sid}\t{fn}\t{sz}\t{h}" for sid, fn, sz, h in dl_entries) + "\n"
            _write_remote_file(client, f"{base_path}/download.info", dl_content)
            logger.info("cat_merge_fastq: wrote download.info (%d entries) for %s", len(dl_entries), order_id)

    logger.info(
        "cat_merge_fastq: order_id=%s per_lane=%s prepared_files=%d",
        order_id, per_lane, len(prepared),
    )
    return {
        "order_id": order_id,
        "prepared_fastq_files": prepared,
        "message": "OK",
    }
