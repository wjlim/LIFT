"""
FTP delivery plugin: SSH-based rsync transfer to FTP server for order deliverables.

Adapted from plugins/src/ftp_upload.py (local subprocess) to Airflow SSH-based remote execution.
Flow: collect deliverables → ensure user dir + password → mkdir order dir → rsync → MD5 verify.
Uses datatransfer_conn (shared, internet-connected host) for all operations.
"""
from __future__ import annotations

import hashlib
import logging
import os
import secrets
from typing import Any

from sqs_file_validation import unit_lane_fastq_path
from utils.config import get_config_optional

logger = logging.getLogger(__name__)


def _get_ftp_conn_id() -> str:
    return get_config_optional("fast_deliver", "conn", "datatransfer_conn").strip() or "datatransfer_conn"


def _get_ftp_base_path() -> str:
    return get_config_optional("fast_deliver", "ftp_path", "/local/customer/Files").strip() or "/local/customer/Files"


def _get_project_root() -> str:
    return (
        get_config_optional("ftp_upload", "project_deliverable_root", "").strip()
        or get_config_optional("deliverables", "project_deliverable_root", "/data/shared/Analysis/Project").strip()
        or "/data/shared/Analysis/Project"
    )


def _get_customer_info_path() -> str:
    return get_config_optional("fast_deliver", "customer_info_path", "/local/customer/account_info/customer_info.csv").strip() or "/local/customer/account_info/customer_info.csv"


def _get_timeout() -> int:
    return int(get_config_optional("fast_deliver", "timeout", "14400").strip() or "14400")


def _ssh_exec(ssh_hook: Any, command: str, timeout: int = 120) -> tuple[str, int]:
    """Execute command via SSH, return (stdout, exit_status).

    NOTE: Does NOT use paramiko's per-recv timeout (exec_command timeout=).
    For commands like ``cat ... > file``, stdout is empty until the command
    finishes; a per-recv timeout causes PipeTimeout even when the command is
    still running normally.  Instead we use blocking recv (settimeout(None))
    and rely on SSH keepalive (every 30s) to detect dead connections.
    """
    with ssh_hook.get_conn() as client:
        transport = client.get_transport()
        if transport:
            transport.set_keepalive(30)
        stdin, stdout, stderr = client.exec_command(command)
        stdout.channel.settimeout(None)
        out = stdout.read().decode()
        exit_status = stdout.channel.recv_exit_status()
    return out, exit_status


def _generate_password() -> str:
    return secrets.token_urlsafe(12)


def _generate_salt_and_hash(password: str) -> tuple[str, str]:
    salt = secrets.token_hex(16)
    hash_value = hashlib.sha512((password + salt).encode("ascii")).hexdigest()
    return salt, hash_value


def setup_ftp_user(
    ssh_hook: Any,
    email: str,
    ftp_base: str,
    customer_info_path: str,
    timeout: int = 120,
) -> dict[str, Any]:
    """
    Ensure FTP user directory and password file exist on the remote host.
    If the user dir doesn't exist, create it and generate a password file.

    Returns: {"email": str, "user_path": str, "new_user": bool, "password": str|None}
    """
    user_path = f"{ftp_base}/{email}"
    safe_path = user_path.replace("'", "'\"'\"'")

    out, status = _ssh_exec(ssh_hook, f"test -d '{safe_path}' && echo EXISTS || echo MISSING", timeout=timeout)
    new_user = out.strip() != "EXISTS"
    password: str | None = None

    if new_user:
        password = _generate_password()
        salt, hash_value = _generate_salt_and_hash(password)

        # Create user dir and per-user password file
        commands = [
            f"mkdir -p '{safe_path}'",
            f"printf '%s\\n%s\\n' '{salt}' '{hash_value}' > '{safe_path}/password'",
        ]
        for cmd in commands:
            _, st = _ssh_exec(ssh_hook, cmd, timeout=timeout)
            if st != 0:
                raise RuntimeError(f"setup_ftp_user: failed to execute: {cmd}")

        # Append to customer_info.csv
        safe_csv = customer_info_path.replace("'", "'\"'\"'")
        csv_dir = os.path.dirname(customer_info_path)
        safe_csv_dir = csv_dir.replace("'", "'\"'\"'")
        date_str_cmd = "$(date +%Y-%m-%d)"
        append_cmd = (
            f"mkdir -p '{safe_csv_dir}' && "
            f"[ -f '{safe_csv}' ] || echo 'user_email,user_pw,updated_date' > '{safe_csv}' && "
            f"echo '{email},{password},{date_str_cmd}' >> '{safe_csv}'"
        )
        _ssh_exec(ssh_hook, append_cmd, timeout=timeout)
        logger.info("setup_ftp_user: created new user dir and password for %s", email)
    else:
        logger.info("setup_ftp_user: user dir exists for %s", email)
        password = "Use previously generated password"

    # Always ensure global FTP password file exists at {ftp_base}/password
    global_pw_file = f"{ftp_base}/password"
    safe_gpw = global_pw_file.replace("'", "'\"'\"'")
    if new_user and password:
        salt_val, hash_val = _generate_salt_and_hash(password)
        gpw_cmd = (
            f"touch '{safe_gpw}' && "
            f"grep -q '^{email}:' '{safe_gpw}' || "
            f"echo '{email}:{salt_val}:{hash_val}' >> '{safe_gpw}'"
        )
    else:
        # Existing user: just ensure the file exists and has an entry
        gpw_cmd = f"touch '{safe_gpw}'"
    _ssh_exec(ssh_hook, gpw_cmd, timeout=timeout)

    return {"email": email, "user_path": user_path, "new_user": new_user, "password": password}


def create_order_directory(
    ssh_hook: Any,
    email: str,
    order_id: str,
    ftp_base: str,
    timeout: int = 120,
) -> str:
    """Create {ftp_base}/{email}/{order_id} on remote, return the path."""
    order_path = f"{ftp_base}/{email}/{order_id}"
    safe = order_path.replace("'", "'\"'\"'")
    _, status = _ssh_exec(ssh_hook, f"mkdir -p '{safe}'", timeout=timeout)
    if status != 0:
        raise RuntimeError(f"create_order_directory: mkdir failed for {order_path}")
    logger.info("create_order_directory: %s", order_path)
    return order_path


def generate_md5_for_files(
    ssh_hook: Any,
    file_paths: list[str],
    timeout: int = 600,
) -> dict[str, str]:
    """
    Generate MD5 checksums for a list of files on the remote host.
    Returns {path: md5_hex}.
    """
    if not file_paths:
        return {}
    # Batch md5sum for efficiency
    escaped = " ".join(f"'{p.replace(chr(39), chr(39)+chr(34)+chr(39)+chr(34)+chr(39))}'" for p in file_paths)
    cmd = f"md5sum {escaped} 2>/dev/null"
    out, status = _ssh_exec(ssh_hook, cmd, timeout=timeout)
    result: dict[str, str] = {}
    for line in out.strip().splitlines():
        parts = line.split(None, 1)
        if len(parts) == 2:
            md5, path = parts
            result[path.strip()] = md5.strip()
    return result


def rsync_files(
    ssh_hook: Any,
    source_paths: list[str],
    dest_dir: str,
    timeout: int = 3600,
) -> dict[str, Any]:
    """
    Rsync files from source paths to dest_dir on the same remote host.
    Uses rsync -azL (archive, compress, follow symlinks).

    Returns: {"transferred": int, "failed": int, "errors": list[str]}
    """
    transferred = 0
    failed = 0
    errors: list[str] = []
    safe_dest = dest_dir.replace("'", "'\"'\"'")

    for src in source_paths:
        safe_src = src.replace("'", "'\"'\"'")
        # Determine subdirectory: maintain sample_name structure
        # e.g. /shared/.../Project/AN00000009/run/sample/sample_1.fastq.gz → sample/
        cmd = f"rsync -azL '{safe_src}' '{safe_dest}/'"
        _, status = _ssh_exec(ssh_hook, cmd, timeout=timeout)
        if status == 0:
            transferred += 1
        else:
            failed += 1
            errors.append(f"rsync failed for {src}")

    return {"transferred": transferred, "failed": failed, "errors": errors}


def rsync_directory(
    ssh_hook: Any,
    source_dir: str,
    dest_dir: str,
    timeout: int = 3600,
) -> dict[str, Any]:
    """
    Rsync an entire directory tree preserving structure.
    Uses rsync -azL --relative to keep directory hierarchy.
    """
    safe_src = source_dir.rstrip("/").replace("'", "'\"'\"'")
    safe_dest = dest_dir.replace("'", "'\"'\"'")
    cmd = f"rsync -azL '{safe_src}/' '{safe_dest}/'"
    out, status = _ssh_exec(ssh_hook, cmd, timeout=timeout)
    if status != 0:
        return {"success": False, "error": f"rsync directory failed: {source_dir} -> {dest_dir}"}
    return {"success": True, "error": None}


def verify_md5_after_transfer(
    ssh_hook: Any,
    source_md5s: dict[str, str],
    dest_dir: str,
    timeout: int = 600,
) -> dict[str, Any]:
    """
    Verify MD5 of transferred files in dest_dir match source MD5s.
    source_md5s: {source_path: md5}. Dest files are looked up by basename.

    Returns: {"verified": int, "mismatched": int, "missing": int, "details": list}
    """
    if not source_md5s:
        return {"verified": 0, "mismatched": 0, "missing": 0, "details": []}

    # Build map: basename -> expected_md5
    expected: dict[str, str] = {}
    for src_path, md5 in source_md5s.items():
        basename = os.path.basename(src_path)
        expected[basename] = md5

    # Get MD5 of all files in dest_dir
    safe_dest = dest_dir.replace("'", "'\"'\"'")
    cmd = f"find '{safe_dest}' -type f -exec md5sum {{}} +"
    out, status = _ssh_exec(ssh_hook, cmd, timeout=timeout)
    dest_md5s: dict[str, str] = {}
    for line in out.strip().splitlines():
        parts = line.split(None, 1)
        if len(parts) == 2:
            md5, path = parts
            basename = os.path.basename(path.strip())
            dest_md5s[basename] = md5.strip()

    verified = 0
    mismatched = 0
    missing = 0
    details: list[dict[str, str]] = []
    for basename, exp_md5 in expected.items():
        actual = dest_md5s.get(basename)
        if actual is None:
            missing += 1
            details.append({"file": basename, "status": "missing"})
        elif actual == exp_md5:
            verified += 1
        else:
            mismatched += 1
            details.append({"file": basename, "status": "mismatch", "expected": exp_md5, "actual": actual})

    return {"verified": verified, "mismatched": mismatched, "missing": missing, "details": details}


def cat_lanes_to_ftp(
    ssh_hook: Any,
    lane_files: list[str],
    dest_path: str,
    timeout: int = 7200,
) -> dict[str, Any]:
    """
    Cat-merge lane fastq.gz files directly to FTP destination path on the same SSH host.
    Generates MD5 file alongside the merged output.

    Returns: {"success": bool, "path": str, "size": int, "error": str|None}
    """
    if not lane_files:
        return {"success": False, "path": dest_path, "size": 0, "error": "no lane files"}

    safe_dest = dest_path.replace("'", "'\"'\"'")
    safe_srcs = " ".join(
        "'{}'".format(f.replace("'", "'\"'\"'")) for f in lane_files
    )
    cmd = f"cat {safe_srcs} > '{safe_dest}'"
    _, status = _ssh_exec(ssh_hook, cmd, timeout=timeout)
    if status != 0:
        return {"success": False, "path": dest_path, "size": 0, "error": f"cat failed (exit {status})"}

    # MD5
    md5_cmd = f"md5sum '{safe_dest}' | awk '{{print $1}}' > '{safe_dest}.md5'"
    _ssh_exec(ssh_hook, md5_cmd, timeout=300)

    # File size
    size_out, _ = _ssh_exec(ssh_hook, f"stat -c '%s' '{safe_dest}' 2>/dev/null", timeout=30)
    size = int(size_out.strip()) if size_out.strip().isdigit() else 0

    return {"success": True, "path": dest_path, "size": size, "error": None}


def deliver_ftp_fast_lanes(
    order_id: str,
    email: str,
    ssh_hook: Any,
    confirm_lane_info: dict[str, Any],
    sample_sheet_rows: list[dict[str, Any]],
    *,
    project_root: str | None = None,
    ftp_base: str | None = None,
    customer_info_path: str | None = None,
    timeout: int | None = None,
) -> dict[str, Any]:
    """
    Deliver FLEX order by cat-merging PASS lane fastq files directly to FTP destination.

    Flow:
    1. Setup FTP user dir + global password file.
    2. Create order directory: {ftp_base}/{email}/{order_id}/
    3. For each sample_id with PASS (or PARTIAL) lanes:
       - Build LaneFastq source paths from project_root.
       - Cat all PASS lane files for read 1 and read 2 directly to FTP dest.
       - Output filenames use sample_id: {sample_id}_1.fastq.gz, {sample_id}_2.fastq.gz.
       - Generate MD5 files.
    4. Return summary.

    LaneFastq path pattern:
        {project_root}/{order_id}/{demulti_path}/{sample_id}/LaneFastq/
            {demulti_prefix}_{sample_id}_{lane_str}_{read}.fastq.gz
        where demulti_prefix = "_".join(demulti_path.rsplit("_", 1)[:-1])
              lane_str = f"L{int(lane):03d}"
    """
    ftp_base = ftp_base or _get_ftp_base_path()
    project_root = project_root or _get_project_root()
    customer_info_path = customer_info_path or _get_customer_info_path()
    timeout = timeout or _get_timeout()

    if not email:
        raise ValueError(f"deliver_ftp_fast_lanes: no email for order_id={order_id}")

    # Build sample_id → smpl_id map from DB rows
    smpl_id_map: dict[str, str] = {}
    for row in sample_sheet_rows:
        sid = (row.get("sample_id") or "").strip()
        smpl = (row.get("smpl_id") or "").strip()
        if sid:
            smpl_id_map[sid] = smpl if smpl else sid

    # 1. Setup FTP user
    user_info = setup_ftp_user(ssh_hook, email, ftp_base, customer_info_path, timeout=120)
    logger.info("deliver_ftp_fast_lanes: user setup done, new_user=%s", user_info["new_user"])

    # 2. Create order directory
    order_dest = create_order_directory(ssh_hook, email, order_id, ftp_base, timeout=120)

    # 3. Cat-merge PASS lane files grouped by sample_id
    # Collect: sample_id → {read_num → [lane_file_paths]}
    sample_lanes: dict[str, dict[str, list[str]]] = {}

    root_dir = f"{project_root}/{order_id}"
    for sample_id, info in confirm_lane_info.items():
        pass_units = info.get("pass_units") or []
        if not pass_units:
            logger.warning("deliver_ftp_fast_lanes: sample_id=%s has no PASS units, skipping", sample_id)
            continue

        if sample_id not in sample_lanes:
            sample_lanes[sample_id] = {"1": [], "2": []}

        # One passing (demulti_path, lane) at a time, each from its own flowcell; a failed
        # unit is absent from pass_units so its FASTQ is never delivered.
        for dp, lane in sorted(pass_units):
            for read_num in ("1", "2"):
                sample_lanes[sample_id][read_num].append(
                    unit_lane_fastq_path(root_dir, dp, sample_id, lane, read_num)
                )

    def _merge_one_sample(sid: str, reads: dict[str, list[str]]) -> list[dict[str, Any]]:
        """Merge both reads (forward + reverse) for one sample in a single SSH command."""
        sample_dir = f"{order_dest}/{sid}"
        safe_sample_dir = sample_dir.replace("'", "'\"'\"'")
        _ssh_exec(ssh_hook, f"mkdir -p '{safe_sample_dir}'", timeout=30)

        cmds: list[str] = []
        dest_files: dict[str, str] = {}

        for read_num in ("1", "2"):
            lane_files = reads[read_num]
            if not lane_files:
                continue
            dest_file = f"{sample_dir}/{sid}_{read_num}.fastq.gz"
            dest_files[read_num] = dest_file
            safe_dest = dest_file.replace("'", "'\"'\"'")
            safe_srcs = " ".join(
                "'{}'".format(f.replace("'", "'\"'\"'")) for f in lane_files
            )
            cmds.append(f"cat {safe_srcs} > '{safe_dest}'")
            cmds.append(f"md5sum '{safe_dest}' | awk '{{print $1}}' > '{safe_dest}.md5'")

        if not cmds:
            return []

        logger.info(
            "deliver_ftp_fast_lanes: merging sample %s reads %s (%d commands)",
            sid, list(dest_files.keys()), len(cmds),
        )
        compound_cmd = " && ".join(cmds)
        _, status = _ssh_exec(ssh_hook, compound_cmd, timeout=timeout)

        if status != 0:
            logger.error("deliver_ftp_fast_lanes: merge failed for sample %s (exit %d)", sid, status)

        # Get file sizes in one call
        results: list[dict[str, Any]] = []
        if dest_files:
            stat_targets = " ".join(
                "'{}'".format(d.replace("'", "'\"'\"'")) for d in dest_files.values()
            )
            size_out, _ = _ssh_exec(ssh_hook, f"stat -c '%s %n' {stat_targets} 2>/dev/null", timeout=30)
            size_map: dict[str, int] = {}
            for line in size_out.strip().splitlines():
                parts = line.split(None, 1)
                if len(parts) == 2 and parts[0].isdigit():
                    size_map[parts[1].strip()] = int(parts[0])

            for read_num, dest_file in dest_files.items():
                results.append({
                    "sample_id": sid,
                    "read": read_num,
                    "path": dest_file,
                    "size": size_map.get(dest_file, 0),
                    "success": status == 0,
                })

        return results

    from concurrent.futures import ThreadPoolExecutor, as_completed

    max_workers = min(8, len(sample_lanes)) or 1
    merged_files: list[dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        futures = {
            executor.submit(_merge_one_sample, sid, reads): sid
            for sid, reads in sample_lanes.items()
        }
        for future in as_completed(futures):
            sid = futures[future]
            try:
                merged_files.extend(future.result())
            except Exception as exc:
                logger.error("deliver_ftp_fast_lanes: sample_id=%s raised %s", sid, exc)

    ok_count = sum(1 for f in merged_files if f["success"])
    logger.info(
        "deliver_ftp_fast_lanes: order_id=%s merged %d/%d files to %s",
        order_id, ok_count, len(merged_files), order_dest,
    )

    # Rsync OrderInfo.txt to the customer's order directory (skips if already in sync)
    order_info_src = f"{project_root}/{order_id}/OrderInfo.txt"
    safe_src = order_info_src.replace("'", "'\"'\"'")
    safe_order_dest = order_dest.replace("'", "'\"'\"'")
    _, cp_status = _ssh_exec(ssh_hook, f"rsync -a '{safe_src}' '{safe_order_dest}/'", timeout=60)
    if cp_status == 0:
        logger.info("deliver_ftp_fast_lanes: rsynced OrderInfo.txt → %s/", order_dest)
    else:
        logger.warning("deliver_ftp_fast_lanes: OrderInfo.txt not found or rsync failed for order_id=%s", order_id)

    return {
        "type": "FTP",
        "order_id": order_id,
        "email": email,
        "path": order_dest,
        "verified": ok_count == len(merged_files) and len(merged_files) > 0,
        "files_transferred": ok_count,
        "new_user": user_info["new_user"],
        "password": user_info.get("password"),
        "merged_files": merged_files,
        "message": "OK" if ok_count == len(merged_files) else f"{len(merged_files) - ok_count} file(s) failed",
    }


def copy_order_info(
    ssh_hook: Any,
    order_id: str,
    order_dest: str,
    project_root: str,
    timeout: int = 60,
) -> None:
    """Rsync OrderInfo.txt from project_root/{order_id}/ to order_dest/ (skips if already in sync)."""
    src = f"{project_root}/{order_id}/OrderInfo.txt"
    safe_src = src.replace("'", "'\"'\"'")
    safe_dest = order_dest.replace("'", "'\"'\"'")
    _, status = _ssh_exec(ssh_hook, f"rsync -a '{safe_src}' '{safe_dest}/'", timeout=timeout)
    if status == 0:
        logger.info("copy_order_info: rsynced OrderInfo.txt → %s/", order_dest)
    else:
        logger.warning("copy_order_info: OrderInfo.txt not found or rsync failed for order_id=%s", order_id)


def deliver_ftp_for_order(
    order_id: str,
    email: str,
    fastq_deliverables: list[dict[str, Any]],
    ssh_hook: Any,
    *,
    ftp_base: str | None = None,
    project_root: str | None = None,
    customer_info_path: str | None = None,
    timeout: int | None = None,
) -> dict[str, Any]:
    """
    Full FTP delivery flow for one order:
    1. Collect deliverable file paths from fastq_deliverables XCom
    2. Generate MD5 for source files + write a <file>.md5 sidecar per file to deliver alongside it
    3. Setup FTP user (create dir + password if new)
    4. Create order directory on FTP
    5. Rsync files (+ .md5 sidecars) into per-sample subdirs {order_id}/{sample_id}/
       (files with no resolvable sample_id fall back to the order root)
    6. Verify MD5 post-transfer

    Args:
        order_id: Order identifier.
        email: Customer email for FTP user directory.
        fastq_deliverables: List of {"path": str, "size": int, "name": str} from collect_fastq_deliverables.
        ssh_hook: SSHHook for the datatransfer host.
        ftp_base: FTP base directory (default from config).
        project_root: Project deliverable root (default from config).
        customer_info_path: Path to customer_info.csv (default from config).
        timeout: SSH command timeout (default from config).

    Returns:
        {"type": "FTP", "order_id": str, "path": str, "verified": bool, "files_transferred": int, ...}
    """
    ftp_base = ftp_base or _get_ftp_base_path()
    project_root = project_root or _get_project_root()
    customer_info_path = customer_info_path or _get_customer_info_path()
    timeout = timeout or _get_timeout()

    if not email:
        raise ValueError(f"deliver_ftp_for_order: no email for order_id={order_id}")

    # 1. Collect source file paths
    source_paths = [f["path"] for f in fastq_deliverables if f.get("path")]
    if not source_paths:
        logger.warning("deliver_ftp_for_order: no deliverable files for order_id=%s", order_id)
        return {
            "type": "FTP", "order_id": order_id, "path": "", "verified": False,
            "files_transferred": 0, "message": "no deliverable files",
        }
    logger.info("deliver_ftp_for_order: order_id=%s %s files to transfer", order_id, len(source_paths))

    # 2. Generate MD5 for source files (used for post-transfer verification)
    source_md5s = generate_md5_for_files(ssh_hook, source_paths, timeout=min(timeout, 1800))
    logger.info("deliver_ftp_for_order: generated MD5 for %s/%s source files", len(source_md5s), len(source_paths))

    # 2b. Write a <file>.md5 sidecar next to each source file and deliver it alongside the fastq —
    #     customers expect one checksum file per delivered file. Same behavior as the prepared_files
    #     branch in order_delivery_transfer.deliver_ftp; skips files that already have a .md5.
    md5_cmds: list[str] = []
    for src in source_paths:
        safe = src.replace("'", "'\"'\"'")
        md5_cmds.append(f"[ -f '{safe}.md5' ] || md5sum '{safe}' | awk '{{print $1}}' > '{safe}.md5'")
    if md5_cmds:
        _ssh_exec(ssh_hook, " ; ".join(md5_cmds), timeout=min(timeout, 1800))

    # 3. Setup FTP user
    user_info = setup_ftp_user(ssh_hook, email, ftp_base, customer_info_path, timeout=120)
    logger.info("deliver_ftp_for_order: user setup done, new_user=%s", user_info["new_user"])

    # 4. Create order directory
    order_dest = create_order_directory(ssh_hook, email, order_id, ftp_base, timeout=120)

    # 5. Rsync deliverable files (+ their .md5 sidecars) into per-sample subdirectories
    #    ({order_dest}/{sample_id}/). Files whose sample_id can't be resolved from the
    #    deliverable metadata are delivered flat at the order root (fallback).
    path_to_sample: dict[str, str] = {}
    for f in fastq_deliverables:
        p = (f.get("path") or "").strip()
        sid = (f.get("sample_id") or "").strip()
        if p and sid:
            path_to_sample[p] = sid

    dest_to_paths: dict[str, list[str]] = {}
    for src in source_paths:
        sid = path_to_sample.get(src)
        dest = f"{order_dest}/{sid}" if sid else order_dest
        dest_to_paths.setdefault(dest, []).extend([src, f"{src}.md5"])

    files_transferred = 0
    rsync_failed = 0
    rsync_errors: list[str] = []
    for dest, paths in dest_to_paths.items():
        if dest != order_dest:
            safe_d = dest.replace("'", "'\"'\"'")
            _ssh_exec(ssh_hook, f"mkdir -p '{safe_d}'", timeout=60)
        r = rsync_files(ssh_hook, paths, dest, timeout=timeout)
        files_transferred += r.get("transferred", 0)
        rsync_failed += r.get("failed", 0)
        rsync_errors.extend(r.get("errors", []))
    if rsync_failed > 0:
        logger.error("deliver_ftp_for_order: %d files failed to rsync: %s", rsync_failed, rsync_errors)

    # 6. Verify MD5
    verify_result = verify_md5_after_transfer(ssh_hook, source_md5s, order_dest, timeout=min(timeout, 1800))
    all_verified = verify_result["mismatched"] == 0 and verify_result["missing"] == 0
    logger.info(
        "deliver_ftp_for_order: order_id=%s transferred=%s verified=%s/%s mismatched=%s missing=%s",
        order_id, files_transferred, verify_result["verified"], len(source_md5s),
        verify_result["mismatched"], verify_result["missing"],
    )

    if not all_verified and verify_result["details"]:
        logger.error("deliver_ftp_for_order: MD5 verification issues: %s", verify_result["details"][:10])

    # Rsync OrderInfo.txt to the customer's order directory (skips if already in sync)
    order_info_src = f"{project_root}/{order_id}/OrderInfo.txt"
    safe_src = order_info_src.replace("'", "'\"'\"'")
    safe_order_dest = order_dest.replace("'", "'\"'\"'")
    _, cp_status = _ssh_exec(ssh_hook, f"rsync -a '{safe_src}' '{safe_order_dest}/'", timeout=60)
    if cp_status == 0:
        logger.info("deliver_ftp_for_order: rsynced OrderInfo.txt → %s/", order_dest)
    else:
        logger.warning("deliver_ftp_for_order: OrderInfo.txt not found or rsync failed for order_id=%s", order_id)

    return {
        "type": "FTP",
        "order_id": order_id,
        "email": email,
        "path": order_dest,
        "verified": all_verified,
        "files_transferred": files_transferred,
        "md5_verified": verify_result["verified"],
        "md5_mismatched": verify_result["mismatched"],
        "md5_missing": verify_result["missing"],
        "new_user": user_info["new_user"],
        "password": user_info.get("password"),
        "message": "OK" if all_verified else f"MD5 issues: {verify_result['mismatched']} mismatched, {verify_result['missing']} missing",
    }
