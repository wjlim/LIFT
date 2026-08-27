"""
Sample report generation: build bash scripts for SGE jobs that call existing
Report_and_Transfer_manual.py + makeReportJson.py, and upload report to LIMS.

Config via .env:
- LIFT_REPORT_SCRIPT_PATH (default /data/shared/Tools/Raw_data_BTS/Manual_script)
- LIFT_REPORT_JSON_SCRIPT_PATH (default /data/shared/Tools/Trans_Epi_Analysis/00_BTS/reportJson)
- LIFT_REPORT_BASE_PATH (default /data/Reports) — where the file is physically copied on lims02
- LIFT_LIMS_REPORT_DIR (default /data/lims3_data_real/bi/Reports) — the path sent to the API as
  filePath; the LIMS backend sees the same file under this (different) mount point
- LIFT_LIMS_REPORT_API_URL (default https://api.example.com/api/private/ngsOrd/uploadAnalysisWorkReport)
- LIFT_LIMS_REPORT_API_KEY (default REPLACE_WITH_YOUR_LIMS_API_KEY)
"""
from __future__ import annotations

import json
import logging
import os
import tempfile
from datetime import datetime
from typing import Any

logger = logging.getLogger(__name__)


CANONICAL_RAWDATA_PATH = "/mnt/shared/Analysis/Project"


def _needs_symlink(abs_path: str) -> bool:
    """True when abs_path is outside the canonical RAWDATA_PATH used by makeReportJson.py."""
    normalised = abs_path.replace("/data/", "/mnt/")
    return not normalised.startswith(CANONICAL_RAWDATA_PATH)


def resolve_institute(db_value: str | None, default: str) -> str:
    """Pick the organization for Order.info's "Company / Institution" line.

    reportJson_forRaw.py maps that line to the REQUIRED clientOrganization key, so an empty
    value makes export_mg_report.jar fail ("Default Key Does Not Exist"). Prefer the LIMS value
    (order_info.institute) when present; otherwise fall back to a configured default so the
    required key is never empty.
    """
    return (db_value or "").strip() or (default or "").strip()


def build_order_info_content(
    order_id: str,
    customer_name: str,
    institute: str,
    read_len: str,
    se_pe: str,
    sample_count: int,
    *,
    lib_kit: str = "",
    run_scale: str = "",
) -> str:
    """Build Order.info file content matching Report_and_Transfer_manual.py output."""
    pair_code, pair_label = ("PE", "Paired-end") if se_pe == "pe" else ("SE", "Single-end")
    link_date = datetime.now().strftime("%y%m%d")
    lines = [
        f"HCS\tv2.2",
        f"RTA\tv1.18",
        f"BCL2FASTQ\tv2.20.0",
        f"Sequencing Control Software\tHCS v2.2",
        f"Service Domain\tHQ",
        f"CONTRACT\partner@example.com",
        f"SE/PE\t{pair_code}",
        f"LINK1\thttp://lims.example.com/~customer",
        f"LINK2\t{link_date}",
        f"LINK3\t{order_id}",
        f"Client Name\t{customer_name}",
        f"Company / Institution\t{institute}",
        f"Order Number\t{order_id}",
        f"Type of Read\t{pair_label}",
        f"Read Length\t{read_len}",
        f"Number of Samples\t{sample_count}",
        f"Library Kit\t{lib_kit}",
        f"Library Protocol\t",
        f"Reagent\t",
        f"Sequencing Protoco\t{run_scale}",
        f"Type of Sequencer\tIllumina platform",
    ]
    return "\n".join(lines) + "\n"


def build_report_script(
    order_id: str,
    abs_path: str,
    run_dir: str,
    read_len: str,
    se_pe: str,
    *,
    report_script_path: str = "/data/shared/Tools/Raw_data_BTS/Manual_script",
    report_json_script_path: str = "/data/shared/Tools/Trans_Epi_Analysis/00_BTS/reportJson",
    python2_bin: str = "/data/shared/shared/Tools/python/Python-2.7.7/bin/python",
    link_date: str | None = None,
    order_info_content: str | None = None,
    make_report: str = "yes",
) -> str:
    """Build bash script content for SGE report generation job.

    Report_and_Transfer_manual.py is python2-only (uses bare ``print`` statements
    and would SyntaxError under any python3); the SGE node's ``python`` resolves
    to /usr/bin/python or whatever conda env is active, so we hard-pin the
    python2 interpreter via python2_bin.

    If order_info_content is provided, Order.info is written by the script and
    Step 1 (Report_and_Transfer_manual.py) is skipped when all three
    prerequisite files already exist (Order.info, download.info, md5sum.txt).
    """
    if link_date is None:
        link_date = datetime.now().strftime("%Y%m")

    symlink_target = f"{CANONICAL_RAWDATA_PATH}/{order_id}"
    needs_link = _needs_symlink(abs_path)

    symlink_setup = ""
    if needs_link:
        symlink_setup = f"""
_LIFT_SYMLINK='{symlink_target}'
_LIFT_CREATED_SYMLINK=0
_lift_cleanup() {{ [ "$_LIFT_CREATED_SYMLINK" = "1" ] && [ -L "$_LIFT_SYMLINK" ] && rm -f "$_LIFT_SYMLINK"; }}
trap _lift_cleanup EXIT
if [ ! -e "$_LIFT_SYMLINK" ]; then
    ln -sfn '{abs_path}' "$_LIFT_SYMLINK"
    _LIFT_CREATED_SYMLINK=1
fi
"""

    # Optionally embed Order.info from DB data
    order_info_block = ""
    if order_info_content:
        escaped = order_info_content.replace("'", "'\"'\"'")
        order_info_block = f"""
# Write Order.info from DB (LIFT pre-generation)
if [ ! -f '{abs_path}/Order.info' ]; then
    cat > '{abs_path}/Order.info' << 'LIFT_ORDER_EOF'
{order_info_content.rstrip()}
LIFT_ORDER_EOF
fi
# Create stub download.info / md5sum.txt so Report_and_Transfer_manual.py is
# skipped entirely — LIFT already has Order.info from DB.
touch '{abs_path}/download.info' '{abs_path}/md5sum.txt'
"""

    read_ids = "1 2" if se_pe == "pe" else "1"

    return f"""#!/bin/bash
set -e
{symlink_setup}
mkdir -p '{abs_path}/{run_dir}'
cd {abs_path}/{run_dir}

# Ensure stat.txt is available in run_dir (makeReportJson.py reads from here)
if [ -f '{abs_path}/stat.txt' ] && [ ! -f '{abs_path}/{run_dir}/stat.txt' ]; then
    cp '{abs_path}/stat.txt' '{abs_path}/{run_dir}/stat.txt'
fi
{order_info_block}
# Step 1: Report_and_Transfer_manual.py (python2 only)
# Skip when LIFT pre-generated Order.info, download.info, md5sum.txt
if [ -f '{abs_path}/Order.info' ] && [ -f '{abs_path}/download.info' ] && [ -f '{abs_path}/md5sum.txt' ]; then
    echo "LIFT: Order.info, download.info, md5sum.txt exist — skipping Report_and_Transfer_manual.py"
    # makeReportJson.py reads all three from the run_dir, so copy them there
    for _f in Order.info download.info md5sum.txt; do
        if [ -f '{abs_path}/'$_f ] && [ ! -f '{abs_path}/{run_dir}/'$_f ]; then
            cp '{abs_path}/'$_f '{abs_path}/{run_dir}/'$_f
        fi
    done
else
    {python2_bin} {report_script_path}/Report_and_Transfer_manual.py \\
        '{order_id}' '{abs_path}' link '{read_len}' '{se_pe}'
fi

# Bridge LIFT_merge FastQC dirs into the run_dir tree makeReportJson.py expects.
# Sample dirs may already exist (created by cat_merge_fastq), so link the
# individual *_fastqc/ directories rather than the sample dir itself.
if [ -d '{abs_path}/LIFT_merge' ]; then
    for _sample_dir in '{abs_path}/LIFT_merge'/*/; do
        [ -d "$_sample_dir" ] || continue
        _sample=$(basename "$_sample_dir")
        mkdir -p '{abs_path}/{run_dir}/'$_sample
        for _fqc in "$_sample_dir"/*_fastqc; do
            [ -d "$_fqc" ] || continue
            _fqc_name=$(basename "$_fqc")
            if [ ! -e '{abs_path}/{run_dir}/'$_sample/$_fqc_name ]; then
                ln -sfn "$_fqc" '{abs_path}/{run_dir}/'$_sample/$_fqc_name
            fi
        done
    done
fi

# Stub FastQC dirs for samples without real FastQC (e.g. WGS).
# reportJson_forRaw.py crashes (KeyError) when the config has no fastqc_img entries.
_STUB_PNG='iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8/5+hHgAHggJ/PchI7wAAAABJRU5ErkJggg=='
if [ -d '{abs_path}/LIFT_merge' ]; then
    for _sample_dir in '{abs_path}/LIFT_merge'/*/; do
        [ -d "$_sample_dir" ] || continue
        _sample=$(basename "$_sample_dir")
        for _rid in {read_ids}; do
            _fqc_img='{abs_path}/{run_dir}/'$_sample/$_sample'_'$_rid'_fastqc/Images/per_base_quality.png'
            if [ ! -f "$_fqc_img" ]; then
                mkdir -p "$(dirname "$_fqc_img")"
                echo "$_STUB_PNG" | base64 -d > "$_fqc_img"
            fi
        done
    done
fi

# Step 2: makeReportJson.py
{report_json_script_path}/makeReportJson.py \\
    ROL Raw {order_id} {run_dir} \\
    --deliver_type CLOUD --makeReport {make_report} --link_date {link_date}
"""


def prepare_sample_report(
    order_id: str,
    project_root: str,
    run_dir: str,
    read_len: str,
    se_pe: str,
    *,
    report_script_path: str = "/data/shared/Tools/Raw_data_BTS/Manual_script",
    report_json_script_path: str = "/data/shared/Tools/Trans_Epi_Analysis/00_BTS/reportJson",
    python2_bin: str = "/data/shared/shared/Tools/python/Python-2.7.7/bin/python",
    order_info_content: str | None = None,
    make_report: str = "yes",
) -> str:
    """
    Generate report bash script and write to a temp file.
    Returns the local path to the bash script (for queue_submission).
    """
    abs_path = f"{project_root}/{order_id}"
    script_content = build_report_script(
        order_id=order_id,
        abs_path=abs_path,
        run_dir=run_dir,
        read_len=read_len,
        se_pe=se_pe,
        report_script_path=report_script_path,
        report_json_script_path=report_json_script_path,
        python2_bin=python2_bin,
        order_info_content=order_info_content,
        make_report=make_report,
    )

    fd, script_path = tempfile.mkstemp(prefix=f"report_{order_id}_", suffix=".sh")
    try:
        with os.fdopen(fd, "w") as f:
            f.write(script_content)
    except Exception:
        os.close(fd)
        raise

    logger.info("prepare_sample_report: wrote script to %s for order_id=%s", script_path, order_id)
    return script_path


def upload_report_to_lims(
    order_id: str,
    report_path: str,
    ssh_hook: Any,
    run_remote_fn: Any,
    *,
    dest_filename: str | None = None,
    lims_report_dir: str = "/data/Reports",
    lims_api_file_dir: str | None = None,
    lims_api_url: str = "https://api.example.com/api/private/ngsOrd/uploadAnalysisWorkReport",
    lims_api_key: str = "REPLACE_WITH_YOUR_LIMS_API_KEY",
    url_api: bool = False,
    file_path_field: str = "filePath",
    user_id: str | None = None,
    dry_run: bool = False,
    timeout: int = 120,
) -> dict[str, Any]:
    """
    Copy a report file to the LIMS report directory and call the upload API.

    Steps:
    1. Verify {lims_report_dir} exists (fail with a clear message if missing — we never create it),
       then cp report to {lims_report_dir}/{dest_filename or order_id.pdf}
    2. curl LIMS upload API
    3. Verify response signals success

    The physical copy target and the API `filePath` are DIFFERENT paths for the same file
    (the LIMS API is quirky here): lims02 places the file under lims_report_dir
    (/data/Reports), but the API must be called with filePath under lims_api_file_dir
    (/data/lims3_data_real/bi/Reports) — the mount point the LIMS backend resolves.
    lims_api_file_dir defaults to lims_report_dir when the two views coincide.

    dest_filename lets non-PDF reports (e.g. nf-core MultiQC HTML) use a custom name; it
    defaults to "{order_id}.pdf" to preserve existing callers.

    url_api selects the response contract: the legacy uploadAnalysisWorkReport endpoint returns
    {"Result": "Success"}, whereas the newer createAnalysisWork / uploadAnalysisWorkReportUrl
    endpoints return {"data": {"result": ...}, "error": <null on success>} — set url_api=True
    for the latter.

    file_path_field is the JSON key the API expects the report path under. The legacy endpoints
    use "filePath"; createAnalysisWork registers the HTML report viewer URL under "urlFilePath"
    (and a PDF attachment under "atchFilePath"). user_id, when set, is sent as "userId" (the LIMS
    analysis assignee); omitted -> the API defaults it to SYSTEM.

    dry_run performs the physical copy and returns the masked API command WITHOUT calling the
    API. createAnalysisWork registers the report and completes the order in one transaction, so
    there is no way to upload without completing; dry_run is how the completion freeze suppresses
    completion while still exercising the copy path, permissions and filename for real.

    Returns: {"uploaded": bool, "message": str, "api_command": str, "dry_run"?: bool}
    ("api_command" is the masked curl command (x-api-key replaced with ***), safe to
    persist/display; present whenever the cp succeeded — including dry-run — absent only on a
    cp failure. "dry_run": True is present only on the dry-run return, where it signals the
    API call was suppressed and the order was NOT completed.)
    """
    filename = dest_filename or f"{order_id}.pdf"
    dest_path = f"{lims_report_dir.rstrip('/')}/{filename}"  # physical copy target (lims02 view)
    api_file_path = f"{(lims_api_file_dir or lims_report_dir).rstrip('/')}/{filename}"  # LIMS backend view

    # Step 1: Copy report. lims_report_dir (/data/Reports on lims02) is a real, world-writable
    # dir LIMS reads report files from — it always exists, so we do NOT mkdir it. mkdir'ing is not
    # just redundant but harmful: /data is root-owned, so `mkdir -p /data/Reports` fails with EACCES
    # (Permission denied) and kills the cp — which is exactly what happens if this ever runs on the
    # wrong host (ssh_remote_server/lims01, which has no /data/Reports). Instead, GUARD that the
    # dir exists (exit 3 if not) so a missing dir fails with a clear message rather than a cryptic
    # cp "No such file or directory", then cp.
    safe_src = report_path.replace("'", "'\"'\"'")
    safe_dst = dest_path.replace("'", "'\"'\"'")
    safe_dir = lims_report_dir.rstrip("/").replace("'", "'\"'\"'")
    cp_cmd = f"if [ ! -d '{safe_dir}' ]; then exit 3; fi; cp '{safe_src}' '{safe_dst}'"
    out, exit_status = run_remote_fn(ssh_hook, cp_cmd, timeout=timeout)
    if exit_status == 3:
        return {"uploaded": False, "message": f"report dir does not exist: {lims_report_dir}"}
    if exit_status != 0:
        return {"uploaded": False, "message": f"cp failed: {out}"}

    # Step 2: Call LIMS API (the report path field is the LIMS backend's view, not the copy target)
    payload_dict: dict[str, Any] = {"ordNo": order_id, file_path_field: api_file_path}
    if user_id:
        payload_dict["userId"] = user_id
    payload = json.dumps(payload_dict)
    safe_payload = payload.replace("'", "'\"'\"'")
    curl_cmd = (
        f"curl -sk -X POST '{lims_api_url}' "
        f"-H 'Content-Type: application/json' "
        f"-H 'x-api-key: {lims_api_key}' "
        f"-d '{safe_payload}'"
    )
    # Surface the upload API call command in every post-curl return so callers can persist it
    # (e.g. to XCom) and re-run it by hand to check the upload's status — useful when LIMS
    # rejects the call (e.g. "Upload is allowed only for In-Progress(I) work"). The x-api-key
    # is MASKED here: XCom is stored in the metadata DB and rendered in the Airflow UI, so the
    # surfaced command must not leak the key (re-insert it by hand when re-running).
    # Built BEFORE the call so the dry-run path can surface it without issuing it.
    api_command = curl_cmd.replace(f"'x-api-key: {lims_api_key}'", "'x-api-key: ***'")

    if dry_run:
        logger.warning(
            "upload_report_to_lims: DRY RUN order_id=%s — copied %s to %s but did NOT call %s. "
            "Suppressed command: %s",
            order_id, report_path, dest_path, lims_api_url, api_command,
        )
        return {
            "uploaded": False,
            "dry_run": True,
            "message": "dry run: report copied, LIMS API call suppressed",
            "api_command": api_command,
        }

    out, exit_status = run_remote_fn(ssh_hook, curl_cmd, timeout=timeout)
    if exit_status != 0:
        return {"uploaded": False, "message": f"curl failed (exit={exit_status}): {out}", "api_command": api_command}

    # Step 3: Verify response
    try:
        resp = json.loads(out)
    except (json.JSONDecodeError, ValueError):
        return {"uploaded": False, "message": f"unexpected API response: {out}", "api_command": api_command}

    if url_api:
        # uploadAnalysisWorkReportUrl: success -> data present and error null;
        # failure (404/400/500) -> error carries a message (e.g. "File does not exist").
        if not resp.get("error") and resp.get("data"):
            logger.info("upload_report_to_lims: success (url) for order_id=%s", order_id)
            return {"uploaded": True, "message": "OK", "api_command": api_command}
        return {"uploaded": False, "message": f"API response: {out}", "api_command": api_command}

    if resp.get("Result") == "Success":
        logger.info("upload_report_to_lims: success for order_id=%s", order_id)
        return {"uploaded": True, "message": "OK", "api_command": api_command}
    return {"uploaded": False, "message": f"API response: {out}", "api_command": api_command}


def order_in_analysis_list(
    order_id: str,
    ssh_hook: Any,
    run_remote_fn: Any,
    *,
    app_code: str | None = None,
    lims_api_url: str = "https://api.example.com/api/private/ngsOrd/getAnalysisListOrd",
    lims_api_key: str = "REPLACE_WITH_YOUR_LIMS_API_KEY",
    timeout: int = 120,
) -> bool | None:
    """Check whether order_id is currently in the LIMS analysis wait list (getAnalysisListOrd).

    createAnalysisWork is NOT idempotent: a successful call removes the order from the analysis
    wait list, so a blind retry after a timed-out-but-succeeded POST fails with "not in the
    analysis list". Call this first to decide whether the POST is still needed.

    getAnalysisListOrd takes {"appCode": <filter>} and returns every order currently on the
    Analysis List as {"data": [{"appCode","ordNo"}, ...], "error": null}; we test membership by
    ordNo. Membership is app-code-agnostic, so app_code defaults to None -> {"appCode": null},
    which returns orders of EVERY app code (TRR, MSS, WGR, ...) exactly like the scheduler's
    fetch_active_orders_from_api. Passing a specific app_code filters server-side to [app_code];
    do this ONLY when you truly want a single app code, since a mismatch (e.g. an nf-core TRR
    order filtered by "ROL") silently returns False and the report is skipped.

    Returns:
      True  -> order is in the wait list (the createAnalysisWork POST is still needed)
      False -> order is NOT in the wait list (already registered/completed, or not yet ready)
      None  -> the check itself could not be completed (curl/parse/API error); the idempotency
               state is unknown, so the caller decides (e.g. fail open on the first attempt, but
               fail the task on a retry to avoid a blind double submit).
    """
    # app_code None/empty -> {"appCode": null} = all app codes; else filter to [app_code].
    payload = json.dumps({"appCode": [app_code] if app_code else None})
    safe_payload = payload.replace("'", "'\"'\"'")
    curl_cmd = (
        f"curl -sk -X POST '{lims_api_url}' "
        f"-H 'Content-Type: application/json' "
        f"-H 'x-api-key: {lims_api_key}' "
        f"-d '{safe_payload}'"
    )
    out, exit_status = run_remote_fn(ssh_hook, curl_cmd, timeout=timeout)
    if exit_status != 0:
        logger.warning("order_in_analysis_list: query failed (exit=%s): %s", exit_status, out)
        return None
    try:
        resp = json.loads(out)
    except (json.JSONDecodeError, ValueError):
        logger.warning("order_in_analysis_list: unexpected response: %s", out)
        return None
    if resp.get("error"):
        logger.warning("order_in_analysis_list: API error: %s", resp.get("error"))
        return None
    rows = resp.get("data")
    if not isinstance(rows, list):
        logger.warning("order_in_analysis_list: unexpected data shape: %s", out)
        return None
    return any(isinstance(row, dict) and row.get("ordNo") == order_id for row in rows)
