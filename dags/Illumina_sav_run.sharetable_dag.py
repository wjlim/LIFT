"""Illumina SAV Run ShareTable DAGs.

Discovery DAG (illumina_sav_run_discovery):
    Scheduled. Lists CopyComplete.txt files under NovaSeq run bases via SSH,
    maintains the novaseq_run_dir registry table, and triggers the Process DAG
    for runs that have not yet been processed by MultiQC.

Process DAG (illumina_sav_run_sharetable):
    Trigger-only. Receives (run_dir, run_base, instrument) via conf. Copies
    InterOp/XML data, runs MultiQC with SAV lane configuration, fetches the
    HTML report to the local Airflow server for hosting via the MultiQC
    static plugin, and updates a Google Sheet with the hosted report link.
"""

from __future__ import annotations

import json
import logging
import re
import time
import urllib.request
from urllib.error import HTTPError
from pathlib import Path
from typing import Any

import pendulum
from airflow.exceptions import AirflowSkipException
from airflow.sdk.bases.hook import BaseHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.ssh.hooks.ssh import SSHHook
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import DAG, task

from utils import (
    DAG_DEFAULT_ARGS,
    get_workspace_path,
    queue_submission,
    queue_submission_clean_up,
    run_remote,
    watch_sge_job,
)
from utils.config import get_config_optional

log = logging.getLogger(__name__)

# ── Configuration ─────────────────────────────────────────────────────────

TABLE_NAME = "novaseq_run_dir"


def _db_conn_id() -> str:
    return get_config_optional("database", "connection_id", "prod_db_conn")


def _ssh_conn_id() -> str:
    """SSH connection for /lustre1 operations (listing, copying)."""
    return get_config_optional("sample_sheet", "conn_id", "ssh_remote_server")


def _sample_sheet_conn_id() -> str:
    """Single SSH connection used for all remote filesystem operations in this DAG."""
    return get_config_optional("sample_sheet", "conn_id", "ssh_remote_server")


def _run_base_pattern() -> str:
    """Glob pattern for NovaSeq run base directories (``?`` expands to 01‒04)."""
    return get_config_optional("novaseq", "run_base", "/lustre1/NovaseqX0?")


def _multiqc_base() -> str:
    return get_config_optional(
        "multiqc", "for_runs_base", "/data/shared/Pipeline/Multiqc_for_runs",
    )


def _ssh_timeout() -> int:
    return int(get_config_optional("novaseq", "ssh_timeout", "120"))


def _multiqc_path() -> str:
    """Path to customized multiqc binary (used when running via queue_submission)."""
    return get_config_optional(
        "multiqc", "path", "/data/shared/BI_Analysis/bi2/anaconda3/bin/multiqc",
    ).strip()


def _multiqc_ssh_timeout() -> int:
    """Timeout (seconds) for SSH operations (copy, etc.)."""
    return int(get_config_optional("multiqc", "ssh_timeout", "300"))


def _sav_lanes_yaml() -> str:
    """Return SAV lanes as YAML list string, e.g. ``[1,2,3,4,5,6,7,8]``."""
    raw = get_config_optional("multiqc", "sav_lanes", "1,2,3,4,5,6,7,8")
    return "[" + ",".join(tok.strip() for tok in raw.split(",")) + "]"


def _interop_globs() -> list[str]:
    """Glob patterns for files/dirs to copy into the MultiQC working directory."""
    raw = get_config_optional("multiqc", "interop_glob", "InterOp,*.xml")
    return [g.strip() for g in raw.split(",")]


def _local_html_dir() -> str:
    """Local directory where HTML reports are stored for hosting by the plugin."""
    return get_config_optional("multiqc", "local_html_dir", "/opt/airflow/html")


def _report_base_url() -> str:
    """Public base URL for hosted MultiQC reports (plugin serves at /multiqc)."""
    custom = get_config_optional("multiqc", "report_base_url", "")
    if custom:
        return custom.rstrip("/")
    try:
        from airflow.configuration import conf
        base = (conf.get("webserver", "base_url", fallback="") or "").rstrip("/")
        return f"{base}/multiqc"
    except Exception:
        return "/multiqc"


def _gsheet_conn_id() -> str:
    """Airflow connection ID storing Google service-account credentials."""
    return get_config_optional("sav", "google_sheet_conn_id", "google_sheet_conn")


def _gsheet_queue() -> str:
    """Celery queue for tasks that need gspread (e.g. update_google_sheet). Use airflow-worker-gsheet."""
    return get_config_optional("sav", "gsheet_queue", "gsheet")


def _gsheet_id() -> str:
    """Google Sheet spreadsheet ID for SAV report data."""
    return get_config_optional("sav", "google_sheet_id", "")


def _gsheet_notify_webhook_conn_id() -> str:
    """Airflow connection ID storing the Google Chat webhook for SAV notifications."""
    return get_config_optional("sav", "gsheet_notify_webhook_conn_id", "").strip()


def _get_gspread_spreadsheet():
    """Authenticate and return the target Google spreadsheet."""
    import gspread
    from google.oauth2.service_account import Credentials

    conn = BaseHook.get_connection(_gsheet_conn_id())
    extras = conn.extra_dejson or {}

    def _parse_keyfile(raw: Any) -> dict | None:
        if raw is None:
            return None
        if isinstance(raw, dict):
            return raw
        if isinstance(raw, str):
            raw = raw.strip()
            return json.loads(raw) if raw else None
        return None

    creds_info = None
    for key in ("keyfile_dict", "extra__google_cloud_platform__keyfile_dict", "keyfile_json"):
        creds_info = _parse_keyfile(extras.get(key))
        if creds_info is not None:
            break
    if creds_info is None and extras.get("key_path"):
        with open(extras["key_path"]) as fk:
            creds_info = json.load(fk)
    if creds_info is None and isinstance(extras, dict) and extras.get("type") == "service_account":
        creds_info = extras
    if creds_info is None and hasattr(conn, "extra") and isinstance(conn.extra, str):
        raw = conn.extra.strip()
        if raw.startswith("{") and "service_account" in raw:
            creds_info = _parse_keyfile(raw)
    if not creds_info or not isinstance(creds_info, dict):
        raise ValueError(
            f"Connection {_gsheet_conn_id()} must have 'keyfile_dict' or "
            f"'extra__google_cloud_platform__keyfile_dict' (JSON), 'key_path', or Extra as full service account JSON.",
        )

    creds = Credentials.from_service_account_info(
        creds_info,
        scopes=[
            "https://www.googleapis.com/auth/spreadsheets",
            "https://www.googleapis.com/auth/drive",
        ],
    )
    gc = gspread.authorize(creds)
    return gc.open_by_key(_gsheet_id())


def _ensure_worksheet_with_headers(
    spreadsheet,
    title: str,
    headers: list[str],
    rows: int = 1000,
    reset_on_mismatch: bool = False,
):
    """Get or create worksheet by name; ensure the first row is the expected header."""
    try:
        ws = spreadsheet.worksheet(title)
    except gspread.exceptions.WorksheetNotFound:
        ws = spreadsheet.add_worksheet(title, rows=rows, cols=len(headers))

    existing_values = ws.get_all_values()
    if not existing_values:
        ws.resize(rows=max(rows, 1), cols=max(len(headers), 1))
        ws.update("A1", [headers], value_input_option="USER_ENTERED")
        log.info("Initialized worksheet %s with header row.", title)
    else:
        first_row = existing_values[0]
        normalized_first = first_row[: len(headers)]
        if normalized_first != headers:
            if reset_on_mismatch:
                ws.clear()
                ws.resize(rows=max(rows, 1), cols=max(len(headers), 1))
                ws.update("A1", [headers], value_input_option="USER_ENTERED")
                log.info("Reset worksheet %s with expected header row.", title)
            else:
                ws.update("A1", [headers], value_input_option="USER_ENTERED")
                log.info("Fixed header row in worksheet %s.", title)

    return ws


def _sav_summary_headers() -> list[str]:
    """Expected sav-summary worksheet headers."""
    return [
        "Sample",
        "run_dir",
        "Instrument",
        "RunDate",
        "RunMonth",
        "PF (%)",
        "Throughput (Gb)",
        "Q30R1(%)",
        "Q30R2(%)",
        "Q30Ave",
        "Q30I1",
        "Q30I2",
        "Intensity Cycle1(R1)",
        "Intensity Cycle1(R2)",
        "Aligned (%)",
        "% Occupied",
        "multiqc_link",
    ]


def _lane_metrics_headers() -> list[str]:
    """Expected lane-metrics-summary worksheet headers."""
    return [
        "run_dir",
        "Sample",
        "Clusters (M)",
        "Clusters PF (M)",
        "Error Rate (%)",
        "Intensity Cycle 1",
        "Aligned (%)",
        "% >= Q30",
        "Occupied (%)",
        "Projected Yield (Mb)",
        "M Reads",
        "M PF Reads",
        "Yield (Mb)",
    ]


def _sav_lane_summary_headers() -> list[str]:
    """Expected sav-lane-summary worksheet headers (from multiqc_sav.lane_splitted.txt + run_dir, multiqc_link)."""
    return [
        "run_dir",
        "Sample",
        "RunFolder",
        "Instrument",
        "RunDate",
        "RunMonth",
        "Lane",
        "PF",
        "Q30R1",
        "Q30R2",
        "Q30Ave",
        "Q30I1",
        "Q30I2",
        "Throughput",
        "Intensity Cycle1(R1)",
        "Intensity Cycle1(R2)",
        "Aligned (%)",
        "% Occupied",
        "Density",
        "multiqc_link",
    ]


def _init_google_sheet(**context: Any) -> None:
    """Initialize required worksheets and header rows before appending data."""
    spreadsheet = _get_gspread_spreadsheet()
    _ensure_worksheet_with_headers(spreadsheet, "sav-summary", _sav_summary_headers())
    _ensure_worksheet_with_headers(
        spreadsheet,
        "sav-lane-summary",
        _sav_lane_summary_headers(),
    )
    _ensure_worksheet_with_headers(
        spreadsheet,
        "lane-metrics-summary",
        _lane_metrics_headers(),
        reset_on_mismatch=False,
    )
    log.info("Initialized Google Sheet %s worksheets for SAV output.", _gsheet_id())


def _discovery_schedule() -> str:
    return get_config_optional(
        "novaseq", "discovery_schedule", "0 * * * *",
    ).strip('"')


def _stale_hours() -> int:
    """Hours after which an in-progress MultiQC is considered stale."""
    return int(get_config_optional("novaseq", "stale_hours", "24"))


def _time_zone() -> str:
    """Session timezone for novaseq_run_dir (LIFT_TIME_ZONE). Default America/New_York."""
    return get_config_optional("time", "zone", "America/New_York").strip() or "America/New_York"


# ── SQL ───────────────────────────────────────────────────────────────────

_CREATE_TABLE = f"""\
CREATE TABLE IF NOT EXISTS {TABLE_NAME} (
    run_dir            VARCHAR(512)  PRIMARY KEY,
    run_base           VARCHAR(1024),
    instrument         VARCHAR(32),
    copy_complete_at   TIMESTAMPTZ,
    multiqc_done_at    TIMESTAMPTZ,
    multiqc_started_at TIMESTAMPTZ,
    report_hosted_at   TIMESTAMPTZ,
    report_url         TEXT,
    created_at         TIMESTAMPTZ   DEFAULT now(),
    updated_at         TIMESTAMPTZ   DEFAULT now()
);
"""

# ── Shared helpers ────────────────────────────────────────────────────────


def _pg() -> PostgresHook:
    return PostgresHook(postgres_conn_id=_db_conn_id())


def _parse_copycomplete(stdout: str) -> list[dict[str, str]]:
    """Parse ``find`` output lines into ``[{run_dir, run_base, instrument}, …]``."""
    results: list[dict[str, str]] = []
    for line in stdout.strip().splitlines():
        line = line.strip()
        if not line or "CopyComplete.txt" not in line:
            continue
        # e.g. /lustre1/NovaseqX02/20260205_LH00160_0669_A23G72CLT4/CopyComplete.txt
        prefix = line.rsplit("/CopyComplete.txt", 1)[0]
        parts = prefix.rsplit("/", 1)
        if len(parts) != 2:
            continue
        run_base, run_dir = parts
        m = re.search(r"(Novaseq\w+)", run_base, re.IGNORECASE)
        instrument = m.group(1) if m else "unknown"
        results.append({
            "run_dir": run_dir,
            "run_base": run_base,
            "instrument": instrument,
        })
    return results


def _find_copycomplete_ssh() -> list[dict[str, str]]:
    """List all CopyComplete.txt files via SSH and return parsed entries."""
    hook = SSHHook(ssh_conn_id=_ssh_conn_id())
    base = _run_base_pattern()
    cmd = (
        f"find {base} -maxdepth 2 -name CopyComplete.txt "
        f"-type f 2>/dev/null || true"
    )
    out, status = run_remote(hook, cmd, timeout=_ssh_timeout())
    if status != 0:
        log.warning("find exited %d", status)
    return _parse_copycomplete(out)


def _insert_if_new(hook: PostgresHook, entry: dict[str, str]) -> bool:
    """Insert a row when *run_dir* does not yet exist.  Returns ``True`` if inserted."""
    exists = hook.get_first(
        f"SELECT 1 FROM {TABLE_NAME} WHERE run_dir = %s",
        parameters=(entry["run_dir"],),
    )
    if exists:
        return False
    hook.run(
        f"""INSERT INTO {TABLE_NAME}
               (run_dir, run_base, instrument, copy_complete_at,
                created_at, updated_at)
            VALUES (%s, %s, %s, now(), now(), now())
            ON CONFLICT (run_dir) DO NOTHING""",
        parameters=(entry["run_dir"], entry["run_base"], entry["instrument"]),
    )
    return True


# ── Discovery task callables ─────────────────────────────────────────────


def _ensure_table(**context: Any) -> None:
    tz = _time_zone()
    pg = _pg()
    pg.run(f"SET timezone = '{tz}'")
    pg.run(_CREATE_TABLE)
    pg.run(
        f"COMMENT ON TABLE {TABLE_NAME} IS "
        f"'NovaSeq run registry. Timestamps in ''{tz}'' (session timezone).'"
    )
    log.info("Ensured table %s (timezone=%s)", TABLE_NAME, tz)


def _init_table(**context: Any) -> bool:
    """Cold-start: if table is empty, populate from all CopyComplete.txt paths."""
    hook = _pg()
    row = hook.get_first(f"SELECT count(*) FROM {TABLE_NAME}")
    if row and row[0] > 0:
        log.info("Table has %d rows — skipping init.", row[0])
        return False

    entries = _find_copycomplete_ssh()
    if not entries:
        log.info("No CopyComplete.txt found during init.")
        return False

    for e in entries:
        _insert_if_new(hook, e)
    log.info("Init inserted up to %d rows.", len(entries))
    return True


def _discover_run_dirs(**context: Any) -> list[dict[str, str]]:
    """Incremental: list CopyComplete.txt via SSH, insert new runs into DB."""
    entries = _find_copycomplete_ssh()
    if not entries:
        log.info("No CopyComplete.txt found.")
        return []

    hook = _pg()
    new = sum(_insert_if_new(hook, e) for e in entries)
    log.info("Discovered %d runs (%d new).", len(entries), new)
    return entries


# ── Process task callables ───────────────────────────────────────────────


def _on_process_task_failure(context: Any) -> None:
    """Clear ``multiqc_started_at`` only on failure (and only when multiqc_done_at is NULL)
    so hourly discovery can retry. We never clear multiqc_started_at when multiqc succeeds.
    """
    dag_run = context.get("dag_run")
    if not dag_run:
        return
    run_dir = (dag_run.conf or {}).get("run_dir", "")
    if not run_dir:
        return
    try:
        _pg().run(
            f"""UPDATE {TABLE_NAME}
                SET multiqc_started_at = NULL, updated_at = now()
                WHERE run_dir = %s AND multiqc_done_at IS NULL""",
            parameters=(run_dir,),
        )
        log.info("Cleared multiqc_started_at for %s on failure.", run_dir)
    except Exception:
        log.exception("Could not clear multiqc_started_at for %s", run_dir)


def _mark_multiqc_running(**context: Any) -> dict[str, str]:
    """Upsert row and set ``multiqc_started_at`` to prevent duplicate triggers.

    Prefer run_base and instrument from upstream check_copy_complete (XCom), which
    resolves the NovaseqX0? glob to the actual instrument (e.g. NovaseqX03).
    """
    ti = context.get("ti")
    dag_run = context.get("dag_run")
    run_id = (dag_run.run_id or "").strip() if dag_run else ""
    conf = (dag_run.conf if dag_run else None) or {}

    run_dir = (conf.get("run_dir") or "").strip()
    run_base = (conf.get("run_base") or "").strip()
    instrument = (conf.get("instrument") or "").strip()

    if not run_dir and run_id.startswith("sav_"):
        run_dir = run_id.split("_", 1)[1]
    if not run_base:
        run_base = _run_base_pattern()
    if not instrument:
        instrument = get_config_optional("sav", "instrument", "")

    # Prefer resolved run_base and instrument from check_copy_complete (runs before this task)
    resolved = ti.xcom_pull(task_ids="check_copy_complete") if ti else None
    if isinstance(resolved, dict):
        if resolved.get("run_base"):
            run_base = resolved["run_base"]
        if resolved.get("instrument"):
            instrument = resolved["instrument"]
        if resolved.get("run_dir") and not run_dir:
            run_dir = resolved["run_dir"]

    if not run_dir:
        raise AirflowSkipException(
            "run_dir is required in dag_run.conf — "
            "provide {\"run_dir\": \"...\"} when triggering manually"
        )

    hook = _pg()
    hook.run(
        f"""INSERT INTO {TABLE_NAME}
               (run_dir, run_base, instrument, copy_complete_at,
                created_at, updated_at)
            VALUES (%s, %s, %s, now(), now(), now())
            ON CONFLICT (run_dir) DO NOTHING""",
        parameters=(run_dir, run_base, instrument),
    )
    hook.run(
        f"""UPDATE {TABLE_NAME}
            SET multiqc_started_at = now(), updated_at = now()
            WHERE run_dir = %s""",
        parameters=(run_dir,),
    )
    log.info("Marked multiqc running: %s (run_base=%s, instrument=%s)", run_dir, run_base, instrument)
    return {"run_dir": run_dir, "run_base": run_base, "instrument": instrument}


def _check_copy_complete(**context: Any) -> dict[str, str]:
    """Verify CopyComplete.txt exists and check RTAExited.txt for abnormal run termination.

    Resolves run_base glob (e.g. /lustre1/NovaseqX0?) to the actual path by locating
    CopyComplete.txt, then extracts run_base and instrument (e.g. NovaseqX03) for
    downstream tasks. Returns a dict for XCom so mark_multiqc_running and others
    can use the resolved run_base and instrument.

    If RTAExited.txt exists and contains a non-zero exit code, the NovaSeq run
    was interrupted (e.g., manually stopped). In that case, skip MultiQC and end successfully.
    """
    dag_run = context.get("dag_run")
    run_id = (dag_run.run_id or "").strip() if dag_run else ""
    conf = (dag_run.conf if dag_run else None) or {}

    run_dir = (conf.get("run_dir") or "").strip()
    if not run_dir and run_id.startswith("sav_"):
        run_dir = run_id.removeprefix("sav_").strip()
    if not run_dir:
        raise ValueError("run_dir is required (trigger with run_id sav_<run_dir> or conf.run_dir)")

    run_base = (conf.get("run_base") or "").strip() or _run_base_pattern()
    copy_complete_path = f"{run_base}/{run_dir}/CopyComplete.txt"
    rta_exited_path = f"{run_base}/{run_dir}/RTAExited.txt"

    hook = SSHHook(ssh_conn_id=_ssh_conn_id())

    # Resolve path: run_base may contain glob (e.g. NovaseqX0?); leave unquoted for shell expansion
    out, _ = run_remote(
        hook,
        f"ls -1 {copy_complete_path} 2>/dev/null | head -1",
        timeout=_ssh_timeout(),
    )
    resolved_path = out.strip()
    if not resolved_path:
        raise FileNotFoundError(f"CopyComplete.txt missing: {copy_complete_path}")
    log.info("CopyComplete.txt verified: %s", resolved_path)

    # Extract resolved run_base and instrument from path (e.g. /lustre1/NovaseqX03/run_dir/CopyComplete.txt)
    prefix = resolved_path.rsplit("/CopyComplete.txt", 1)[0]
    parts = prefix.rsplit("/", 1)
    if len(parts) != 2:
        raise ValueError(f"Could not parse run_base from path: {resolved_path}")
    resolved_run_base, _ = parts
    m = re.search(r"(Novaseq\w+)", resolved_run_base, re.IGNORECASE)
    instrument = m.group(1) if m else "unknown"

    # Check RTAExited.txt for abnormal run termination (path unquoted for glob)
    rta_out, _ = run_remote(
        hook,
        f"cat {rta_exited_path} 2>/dev/null || echo ''",
        timeout=_ssh_timeout(),
    )
    rta_exit_code = rta_out.strip()

    if rta_exit_code and rta_exit_code != "0":
        log.warning(
            "RTAExited.txt found with non-zero exit code (%s) for %s. "
            "NovaSeq run was interrupted; skipping MultiQC processing.",
            rta_exit_code, run_dir,
        )
        raise AirflowSkipException(
            f"NovaSeq run {run_dir} was interrupted (RTAExited.txt exit code: {rta_exit_code}). "
            "Skipping MultiQC processing."
        )

    if rta_exit_code == "0":
        log.info("RTAExited.txt verified with exit code 0: %s", rta_exited_path)
    else:
        log.info("RTAExited.txt not found or empty (normal for successful runs): %s", rta_exited_path)

    return {
        "run_dir": run_dir,
        "run_base": resolved_run_base,
        "instrument": instrument,
        "resolved_copy_complete_path": resolved_path,
    }


def _copy_interop_and_xml(**context: Any) -> str:
    """Create symlinks to InterOp dir and run-level XMLs in the queue submission workspace (no copy)."""
    ti = context.get("ti")
    dag_run = context.get("dag_run")
    conf = (dag_run.conf if dag_run else None) or {}
    run_id = (dag_run.run_id or "").strip() if dag_run else ""

    run_dir = (conf.get("run_dir") or "").strip()
    if not run_dir and run_id.startswith("sav_"):
        run_dir = run_id.removeprefix("sav_").strip()
    run_base = (conf.get("run_base") or "").strip() or _run_base_pattern()
    # Prefer resolved run_base from check_copy_complete so glob (NovaseqX0?) is expanded
    resolved = ti.xcom_pull(task_ids="check_copy_complete") if ti else None
    if isinstance(resolved, dict) and resolved.get("run_base"):
        run_base = resolved["run_base"]

    dag = context["dag"]
    # Must match the workspace multiqc_submit runs in: queue_submission hashes with
    # task_id, so stage the InterOp inputs into that same task_id="multiqc_submit" dir.
    workspace = get_workspace_path(dag.dag_id, dag_run.run_id, task_id="multiqc_submit")
    src = f"{run_base}/{run_dir}"
    dst = workspace
    globs = _interop_globs()

    cmds = [
        f"mkdir -p '{dst}'",
        f"chmod g+rwx '{dst}' 2>/dev/null || true",
    ]
    for g in globs:
        if g.lower() == "interop":
            cmds.append(f"ln -sf '{src}/{g}' '{dst}/{g}' 2>/dev/null || true")
        else:
            # Glob (e.g. *.xml): create symlink per matching file
            cmds.append(
                f"for f in '{src}'/{g}; do [ -e \"$f\" ] && ln -sf \"$f\" '{dst}/'; done 2>/dev/null || true"
            )

    hook = SSHHook(ssh_conn_id=_ssh_conn_id())
    out, status = run_remote(hook, " && ".join(cmds), timeout=_multiqc_ssh_timeout())
    if status != 0:
        log.warning("symlink exited %d: %s", status, out)
    log.info("Symlinked %s → %s", src, dst)
    return dst

def _get_multiqc_job_slots() -> int:
    """Get the number of slots for the MultiQC job."""
    return int(get_config_optional("multiqc", "job_slots", get_config_optional("multiqc", "job_slots", "24")))

def _get_multiqc_job_qname() -> str:
    """Get the queue name for the MultiQC job."""
    return get_config_optional("multiqc", "job_qname", get_config_optional("multiqc", "job_qname", "low.q"))

def _prepare_and_submit_multiqc(**context: Any) -> str | None:
    """Prepare multiqc script, submit via SGE; return job_id or 'SKIP' if already done."""
    import os
    import tempfile

    conf = context["dag_run"].conf or {}
    run_dir = conf["run_dir"]

    row = _pg().get_first(
        f"SELECT multiqc_done_at FROM {TABLE_NAME} WHERE run_dir = %s",
        parameters=(run_dir,),
    )
    if row and row[0] is not None:
        log.info("MultiQC already done for %s; skipping submit.", run_dir)
        return "SKIP"

    multiqc_path = _multiqc_path()
    job_slots = _get_multiqc_job_slots()
    sav_lanes = _sav_lanes_yaml()
    script_content = f"""#!/bin/bash
set -e
MULTIQC_PATH={multiqc_path!r}
RUN_DIR={run_dir!r}
SAV_LANES={sav_lanes!r}
export NUMEXPR_MAX_THREADS={job_slots}
"$MULTIQC_PATH" -d ./ -o ./ --filename "${{RUN_DIR}}.sav_report.multiqc" --verbose --cl-config "sav_lanes: ${{SAV_LANES}}"
"""
    fd, script_path = tempfile.mkstemp(suffix=".sh", prefix="lift_multiqc_")
    try:
        with open(fd, "w") as f:
            f.write(script_content)
        # Run MultiQC in the exact workspace copy_interop_and_xml staged InterOp
        # into (explicit XCom hand-off), not a recomputed path.
        staged_workspace = context["ti"].xcom_pull(task_ids="copy_interop_and_xml")
        job_id = queue_submission(
            bash_path=script_path,
            conn_id=_sample_sheet_conn_id(),
            num_slots=job_slots,
            qname=_get_multiqc_job_qname(),
            workspace=staged_workspace,
            **context,
        )
        return job_id
    finally:
        try:
            os.unlink(script_path)
        except OSError:
            pass


def _watch_multiqc_job(**context: Any) -> str | None:
    """Poll SGE job until done; no-op when job_id is SKIP. Poll every 3 min (MultiQC can run long)."""
    def _emit_remote_job_logs(workspace: str) -> None:
        """Read remote SGE stdout/stderr logs and copy them into the Airflow task log."""
        hook = SSHHook(ssh_conn_id=_sample_sheet_conn_id())
        ssh_client = hook.get_conn()
        try:
            sftp = ssh_client.open_sftp()
            try:
                for filename, level in (("stdout.log", "info"), ("stderr.log", "warning")):
                    remote_path = f"{workspace}/{filename}"
                    try:
                        with sftp.open(remote_path) as fh:
                            content = fh.read().decode(errors="replace")
                    except FileNotFoundError:
                        log.warning("Remote job log missing: %s", remote_path)
                        continue

                    if not content.strip():
                        log.info("Remote job log is empty: %s", remote_path)
                        continue

                    log_method = log.info if level == "info" else log.warning
                    log_method("Begin remote %s from %s", filename, remote_path)
                    for line in content.splitlines():
                        log_method("%s", line)
                    log_method("End remote %s from %s", filename, remote_path)
            finally:
                sftp.close()
        finally:
            ssh_client.close()

    job_id = context["ti"].xcom_pull(task_ids="multiqc_submit")
    if job_id == "SKIP" or not job_id:
        log.info("MultiQC was skipped or no job_id; skipping watch.")
        return job_id
    job_id = watch_sge_job(
        job_id=job_id,
        conn_id=_sample_sheet_conn_id(),
        poll_interval=180,
        **context,
    )
    workspace = context["ti"].xcom_pull(task_ids="multiqc_submit", key="workspace")
    if workspace:
        _emit_remote_job_logs(workspace)
    else:
        log.warning("No workspace found in XCom after multiqc_watch; skipping remote log dump.")
    return job_id


def _copy_multiqc_results(**context: Any) -> str:
    """Copy multiqc report and data from workspace to multiqc_base/{run_dir}; set multiqc_done_at.

    Uses the same SSH connection as queue_submission so the copy runs on the host
    where the SGE job wrote the workspace. Only sets multiqc_done_at on success.
    """
    conf = context["dag_run"].conf or {}
    run_dir = conf["run_dir"]
    ti = context["ti"]
    workspace = ti.xcom_pull(task_ids="multiqc_submit", key="workspace")
    job_id = ti.xcom_pull(task_ids="multiqc_submit")

    if job_id == "SKIP" or not workspace:
        row = _pg().get_first(
            f"SELECT multiqc_done_at FROM {TABLE_NAME} WHERE run_dir = %s",
            parameters=(run_dir,),
        )
        if row and row[0] is not None:
            return f"{_multiqc_base()}/{run_dir}/{run_dir}.sav_report.multiqc.html"
        raise ValueError(f"No workspace and multiqc_done_at not set for {run_dir}")

    dest_dir = f"{_multiqc_base()}/{run_dir}"
    filename_base = f"{run_dir}.sav_report.multiqc"
    html_file = f"{filename_base}.html"
    data_dir = f"{filename_base}_data"
    # Use the sample-sheet SSH connection so the workspace owner stays consistent.
    hook = SSHHook(ssh_conn_id=_sample_sheet_conn_id())
    cmds = [
        f"mkdir -p '{dest_dir}'",
        f"cp '{workspace}/{html_file}' '{dest_dir}/'",
        # Brace-group the optional data-dir copy so its `|| true` tolerates only its own
        # failure and does not swallow the mandatory HTML cp above in the && chain.
        f"{{ cp -r '{workspace}/{data_dir}' '{dest_dir}/' 2>/dev/null || true; }}",
        f"chmod -R a+rwX '{dest_dir}'",
    ]
    out, status = run_remote(hook, " && ".join(cmds), timeout=_multiqc_ssh_timeout())
    if status != 0:
        log.error("copy_results exited %d: %s", status, out)
        raise RuntimeError(
            f"Copy multiqc results failed for {run_dir}: exit status {status}. {out}"
        )
    report = f"{dest_dir}/{html_file}"
    verify_out, verify_status = run_remote(
        hook,
        f"test -f '{report}' && echo EXISTS || (echo MISSING && ls -la '{dest_dir}' 2>/dev/null || true)",
        timeout=_multiqc_ssh_timeout(),
    )
    if verify_status != 0 or "EXISTS" not in verify_out:
        raise FileNotFoundError(
            f"Copied multiqc results but destination HTML is missing for {run_dir}: {report}. "
            f"Destination contents/debug: {verify_out}"
        )
    _pg().run(
        f"""UPDATE {TABLE_NAME}
            SET multiqc_done_at = now(),
                updated_at = now()
            WHERE run_dir = %s""",
        parameters=(run_dir,),
    )
    log.info("Copied multiqc results to %s", dest_dir)
    return report


def _fetch_report_to_local(**context: Any) -> dict[str, str]:
    """Download MultiQC HTML report from remote server to local html directory.

    The multiqc_static_plugin serves files from ``/opt/airflow/html`` at
    ``{base_url}/multiqc/{filename}``, so fetching the report here makes it
    immediately available via the hosted URL.
    """
    conf = context["dag_run"].conf or {}
    run_dir = conf["run_dir"]
    filename = f"{run_dir}.sav_report.multiqc.html"
    remote_path = f"{_multiqc_base()}/{run_dir}/{filename}"

    local_dir = Path(_local_html_dir())
    local_dir.mkdir(parents=True, exist_ok=True)
    local_path = local_dir / filename

    hook = SSHHook(ssh_conn_id=_ssh_conn_id())
    ssh_client = hook.get_conn()
    try:
        sftp = ssh_client.open_sftp()
        try:
            sftp.stat(remote_path)
        except FileNotFoundError:
            parent = f"{_multiqc_base()}/{run_dir}"
            try:
                listing = sftp.listdir_attr(parent)
                names = [a.filename for a in listing]
                htmls = [n for n in names if n.endswith(".html")]
                raise FileNotFoundError(
                    f"Remote report not found: {remote_path}. "
                    f"Directory {parent} exists; contents ({len(names)}): {names[:20]}{'...' if len(names) > 20 else ''}. "
                    + (f"HTML files present: {htmls}." if htmls else "No .html files in directory.")
                ) from None
            except FileNotFoundError as e:
                if "Remote report not found" in str(e):
                    raise
                raise FileNotFoundError(
                    f"Remote report not found: {remote_path}. "
                    f"Remote directory does not exist or is not readable: {parent}"
                ) from e
        sftp.get(remote_path, str(local_path))
        sftp.close()
    finally:
        ssh_client.close()

    report_url = f"{_report_base_url()}/{filename}"
    _pg().run(
        f"""UPDATE {TABLE_NAME}
            SET report_hosted_at = now(),
                report_url = %s,
                updated_at = now()
            WHERE run_dir = %s""",
        parameters=(report_url, run_dir),
    )
    log.info("Fetched report: %s → %s (%s)", remote_path, local_path, report_url)
    return {"run_dir": run_dir, "report_path": str(local_path), "report_url": report_url}


def _update_google_sheet(**context: Any) -> None:
    """Append MultiQC results to Google Sheet.

    sav-summary — One row per run: all columns from ``multiqc_sav.txt`` (single-line
    record: Sample, RunFolder, Instrument, RunDate, RunMonth, X Number, FC ID,
    FC, Lane, PF, Q30R1, Throughput, Q30R2, Q30Ave, Intensity Cycle1(R1/R2),
    Aligned (%), etc.) plus ``run_dir`` and ``multiqc_link`` for the hosted report.

    sav-lane-summary — One row per lane from ``multiqc_sav.lane_splitted.txt``
    (lane-split SAV with Density). Same ``multiqc_link`` for all lanes of the run.

    lane-metrics-summary — Lane-level metrics (multiple rows per run from
    ``sav-lane-metrics-summary-table.txt``), continuously appended.
    """
    import json

    fetch_result = context["ti"].xcom_pull(task_ids="fetch_report_to_local") or {}
    conf = context["dag_run"].conf or {}
    run_dir = fetch_result.get("run_dir") or conf.get("run_dir", "")
    report_url = fetch_result.get("report_url", "")
    log.info(
        "update_google_sheet: run_dir=%s, report_url=%s, sheet_id=%s",
        run_dir, report_url or "(empty)", _gsheet_id(),
    )

    # ── Read MultiQC data files from remote via SFTP ─────────────────────
    data_dir = (
        f"{_multiqc_base()}/{run_dir}/"
        f"{run_dir}.sav_report.multiqc_data"
    )
    hook = SSHHook(ssh_conn_id=_ssh_conn_id())
    ssh_client = hook.get_conn()
    sav_lane_splitted_text = ""
    try:
        sftp = ssh_client.open_sftp()
        with sftp.open(f"{data_dir}/multiqc_sav.txt") as fh:
            sav_text = fh.read().decode()
        with sftp.open(
            f"{data_dir}/sav-lane-metrics-summary-table.txt",
        ) as fh:
            lane_metrics_text = fh.read().decode()
        try:
            with sftp.open(f"{data_dir}/multiqc_sav.lane_splitted.txt") as fh:
                sav_lane_splitted_text = fh.read().decode()
        except OSError:
            log.warning(
                "multiqc_sav.lane_splitted.txt not found in %s, skipping sav-lane-summary",
                data_dir,
            )
        sftp.close()
    finally:
        ssh_client.close()

    # ── Parse TSV ────────────────────────────────────────────────────────
    def _parse_tsv(text: str) -> tuple[list[str], list[list[str]]]:
        lines = text.strip().splitlines()
        if not lines:
            return [], []
        headers = lines[0].split("\t")
        rows: list[list[str]] = []
        for line in lines[1:]:
            if not line.strip():
                continue
            fields = line.split("\t")
            while len(fields) < len(headers):
                fields.append("")
            rows.append(fields)
        return headers, rows

    def _split_metrics_line(line: str) -> list[str]:
        """Split metrics lines that may be tab-delimited or padded with 2+ spaces."""
        if "\t" in line:
            return [part.strip() for part in line.rstrip("\n").split("\t")]
        return [part.strip() for part in re.split(r"\s{2,}", line.strip())]

    def _parse_lane_metrics(text: str) -> tuple[list[str], list[list[str]]]:
        """Parse sav-lane-metrics-summary-table.txt with only the columns we need."""
        lines = [line for line in text.splitlines() if line.strip()]
        if not lines:
            return [], []

        headers = _split_metrics_line(lines[0])
        wanted_headers = [
            "Sample",
            "Clusters (M)",
            "Clusters PF (M)",
            "Error Rate (%)",
            "Intensity Cycle 1",
            "Aligned (%)",
            "% >= Q30",
            "Occupied (%)",
            "Projected Yield (Mb)",
            "M Reads",
            "M PF Reads",
            "Yield (Mb)",
        ]
        header_idx = {header: idx for idx, header in enumerate(headers)}
        rows: list[list[str]] = []
        for line in lines[1:]:
            fields = _split_metrics_line(line)
            row: list[str] = []
            for header in wanted_headers:
                idx = header_idx.get(header)
                value = fields[idx] if idx is not None and idx < len(fields) else ""
                row.append("" if value == "None" else value)
            rows.append(row)
        return wanted_headers, rows

    sav_headers, sav_rows = _parse_tsv(sav_text)
    lm_headers, lm_rows = _parse_lane_metrics(lane_metrics_text)

    # ── Authenticate with Google Sheets ──────────────────────────────────
    spreadsheet = _get_gspread_spreadsheet()

    # ── Fetch instrument from DB ────────────────────────────────────────
    db_instrument = ""
    row_db = _pg().get_first(
        f"SELECT instrument FROM {TABLE_NAME} WHERE run_dir = %s",
        parameters=(run_dir,),
    )
    if row_db and row_db[0]:
        db_instrument = row_db[0]
    log.info("Instrument from DB for %s: %s", run_dir, db_instrument or "(empty)")

    # ── Parse RunDate / RunMonth from run_dir (YYYYMMDD_...) ─────────────
    run_date_str = ""
    run_month_str = ""
    if len(run_dir) >= 8 and run_dir[:8].isdigit():
        run_date_str = f"{run_dir[:4]}-{run_dir[4:6]}-{run_dir[6:8]}"
        run_month_str = f"{run_dir[:4]}-{run_dir[4:6]}"

    # ── sav-summary ──────────────────────────────────────────────────────
    skip_sav_cols = {"Sample", "_run_dir", "RunFolder", "X Number", "FC ID", "FC", "Lane"}
    s1_headers = _sav_summary_headers()

    ws1 = _ensure_worksheet_with_headers(spreadsheet, "sav-summary", s1_headers)

    sav_summary_value_map = {
        "PF (%)": "PF",
        "Throughput (Gb)": "Throughput",
        "Q30R1(%)": "Q30R1",
        "Q30R2(%)": "Q30R2",
        "Q30Ave": "Q30Ave",
        "Q30I1": "Q30I1",
        "Q30I2": "Q30I2",
        "Intensity Cycle1(R1)" :"Intensity Cycle1(R1)",
        "Intensity Cycle1(R2)" :"Intensity Cycle1(R2)",
        "Aligned (%)" :"Aligned (%)",
        "% occupied": "% Occupied ",
    }

    def _sav_val(row: list[str], header: str) -> str:
        source_header = sav_summary_value_map.get(header, header)
        if source_header not in sav_headers:
            return ""
        idx = sav_headers.index(source_header)
        v = row[idx] if idx < len(row) else ""
        return "" if v == "None" else v

    sav_summary_rows: list[list[str]] = []
    for row in sav_rows:
        while len(row) < len(sav_headers):
            row.append("")
        rest_vals = []
        for h in s1_headers[2:-1]:
            if h in skip_sav_cols:
                continue
            if h == "Instrument":
                rest_vals.append(db_instrument)
            elif h == "RunDate":
                rest_vals.append(run_date_str)
            elif h == "RunMonth":
                rest_vals.append(run_month_str)
            else:
                rest_vals.append(_sav_val(row, h))
        values = [run_dir, run_dir] + rest_vals + [report_url]
        sav_summary_rows.append(values)
        ws1.append_row(values, value_input_option="USER_ENTERED")

    if not sav_rows:
        log.warning("sav-summary: multiqc_sav.txt had no data rows for %s", run_dir)

    # ── sav-lane-summary (lane-split SAV + Density, same multiqc_link per run) ─
    s_lane_headers = _sav_lane_summary_headers()
    data_cols = [h for h in s_lane_headers if h not in ("run_dir", "multiqc_link")]
    sav_lane_summary_rows: list[list[str]] = []
    if sav_lane_splitted_text.strip():
        sls_headers, sls_rows = _parse_tsv(sav_lane_splitted_text)
        sls_idx = {h: i for i, h in enumerate(sls_headers)}
        for row in sls_rows:
            while len(row) < len(sls_headers):
                row.append("")
            out: list[str] = [run_dir]
            for col in data_cols:
                idx = sls_idx.get(col)
                if idx is not None and idx < len(row):
                    v = (row[idx] or "").strip()
                    if not v and col == "RunDate":
                        v = run_date_str
                    elif not v and col == "RunMonth":
                        v = run_month_str
                    elif not v and col == "Instrument":
                        v = db_instrument
                    out.append("" if v == "None" else v)
                else:
                    if col == "RunDate":
                        out.append(run_date_str)
                    elif col == "RunMonth":
                        out.append(run_month_str)
                    elif col == "Instrument":
                        out.append(db_instrument)
                    else:
                        out.append("")
            out.append(report_url)
            sav_lane_summary_rows.append(out)
    ws_sav_lane = _ensure_worksheet_with_headers(
        spreadsheet, "sav-lane-summary", s_lane_headers
    )
    if sav_lane_summary_rows:
        ws_sav_lane.append_rows(sav_lane_summary_rows, value_input_option="USER_ENTERED")
    if not sav_lane_summary_rows and sav_lane_splitted_text.strip():
        log.warning(
            "sav-lane-summary: multiqc_sav.lane_splitted.txt had no data rows for %s",
            run_dir,
        )

    # ── Sheet2: lane-level metrics (multiple rows per run) ───────────────
    s2_headers = _lane_metrics_headers()
    lane_metrics_rows = []
    for row in lm_rows:
        while len(row) < len(lm_headers):
            row.append("")
        lane_metrics_rows.append([run_dir, *row])

    ws2 = _ensure_worksheet_with_headers(
        spreadsheet,
        "lane-metrics-summary",
        s2_headers,
        reset_on_mismatch=False,
    )

    if lane_metrics_rows:
        ws2.append_rows(lane_metrics_rows, value_input_option="USER_ENTERED")
    else:
        log.warning("lane-metrics-summary: sav-lane-metrics-summary-table.txt had no data rows for %s", run_dir)

    # ── Push full payload to XCom for inspection ─────────────────────────
    ti = context["ti"]
    xcom_payload = {
        "run_dir": run_dir,
        "report_url": report_url,
        "sheet_id": _gsheet_id(),
        "sav_summary": {
            "headers": s1_headers,
            "rows": sav_summary_rows,
        },
        "sav_lane_summary": {
            "headers": s_lane_headers,
            "rows": sav_lane_summary_rows,
        },
        "lane_metrics_summary": {
            "headers": s2_headers,
            "rows": lane_metrics_rows,
        },
    }
    ti.xcom_push(key="sheet_update_payload", value=xcom_payload)

    log.info(
        "Updated Google Sheet %s (sav_results): sav-summary +%d, sav-lane-summary +%d, lane-metrics-summary +%d row(s) for %s",
        _gsheet_id(), len(sav_rows), len(sav_lane_summary_rows), len(lane_metrics_rows), run_dir,
    )


def _get_gchat_webhook_url() -> str:
    """Return the Google Chat webhook URL from an Airflow connection."""
    conn_id = _gsheet_notify_webhook_conn_id()
    if not conn_id:
        raise ValueError("LIFT_SAV_GSHEET_NOTIFY_WEBHOOK_CONN_ID is required for Google Chat notifications.")
    conn = BaseHook.get_connection(conn_id)
    if conn.host and conn.host.strip().lower().startswith("http"):
        return conn.host.strip()
    scheme = (conn.schema or "https").strip() or "https"
    host = (conn.host or "").strip()
    path = (getattr(conn, "path", None) or "").strip()
    if not host:
        raise ValueError(f"{conn_id} connection must have Host (or full URL in Host)")
    base = f"{scheme}://{host}"
    if path:
        base = base.rstrip("/") + "/" + path.lstrip("/")
    return base


def _notify_google_chat(**context: Any) -> None:
    """Send final SAV summary details to Google Chat as a card."""
    ti = context["ti"]
    dag_run = context.get("dag_run")
    payload = ti.xcom_pull(task_ids="update_google_sheet", key="sheet_update_payload") or {}
    sav_summary = payload.get("sav_summary") or {}
    headers = sav_summary.get("headers") or []
    rows = sav_summary.get("rows") or []
    if not rows:
        log.warning("notify_google_chat: no sav_summary rows found; skipping notification.")
        return

    row = rows[0]
    row_map = {header: (row[idx] if idx < len(row) else "") for idx, header in enumerate(headers)}
    run_dir = payload.get("run_dir") or row_map.get("run_dir") or ((dag_run.conf or {}).get("run_dir") if dag_run else "")
    report_url = row_map.get("multiqc_link") or payload.get("report_url") or ""
    sheet_id = payload.get("sheet_id") or ""
    shared_sheet_url = f"https://docs.google.com/spreadsheets/d/{sheet_id}/edit?usp=sharing" if sheet_id else ""

    def _decorated_text(top_label: str, text: str, wrap: bool = False) -> dict:
        w = {"topLabel": top_label, "text": text}
        if wrap:
            w["wrapText"] = True
        return {"decoratedText": w}

    widgets = [
        _decorated_text("Run Date", str(row_map.get("RunDate") or "—")),
        _decorated_text("Run Directory", str(run_dir or "—"), wrap=True),
        _decorated_text("Instrument", str(row_map.get("Instrument") or "—")),
        _decorated_text("Throughput (GB)", str(row_map.get("Throughput (Gb)") or "—")),
        _decorated_text("Q30Ave", str(row_map.get("Q30Ave") or "—")),
        _decorated_text("PF (%)", str(row_map.get("PF (%)") or "—")),
        _decorated_text("% Occupied", str(row_map.get("% Occupied") or "—")),
        _decorated_text("multiqc link", str(report_url or "—"), wrap=True),
        _decorated_text("shared google sheet link", str(shared_sheet_url or "—"), wrap=True),
    ]
    if report_url:
        widgets.append({
            "buttonList": {
                "buttons": [{
                    "text": "Open MultiQC Report",
                    "onClick": {"openLink": {"url": report_url}},
                }],
            },
        })
    if shared_sheet_url:
        widgets.append({
            "buttonList": {
                "buttons": [{
                    "text": "Open Shared Sheet",
                    "onClick": {"openLink": {"url": shared_sheet_url}},
                }],
            },
        })

    body = json.dumps({
        "cardsV2": [{
            "cardId": "sav-multiqc-result",
            "card": {
                "header": {
                    "title": "LIFT · illumina_sav_run_sharetable",
                    "subtitle": "SAV processing completed",
                },
                "sections": [{"widgets": widgets}],
            },
        }],
    }).encode("utf-8")
    req = urllib.request.Request(
        _get_gchat_webhook_url(),
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    max_retries = 3
    for attempt in range(max_retries):
        try:
            with urllib.request.urlopen(req, timeout=300) as resp:
                if resp.status not in (200, 204):
                    log.warning("notify_google_chat: unexpected status %s", resp.status)
            log.info("notify_google_chat: sent SAV card for run_dir=%s", run_dir)
            return
        except HTTPError as e:
            if e.code == 429 and attempt < max_retries - 1:
                wait_sec = (2 ** (attempt + 1)) * 2
                log.warning(
                    "notify_google_chat: 429 Too Many Requests, retry %s/%s in %ss",
                    attempt + 1, max_retries, wait_sec,
                )
                time.sleep(wait_sec)
                continue
            if e.code == 429:
                log.warning("notify_google_chat: 429 after %s retries; skipping notification", max_retries)
                return
            log.exception("notify_google_chat failed: %s", e)
            raise
        except Exception as e:
            log.exception("notify_google_chat failed: %s", e)
            raise


# ═════════════════════════════════════════════════════════════════════════
#  Discovery DAG  (illumina_sav_run_discovery)
# ═════════════════════════════════════════════════════════════════════════

with DAG(
    dag_id="illumina_sav_run_discovery",
    description="Discover NovaSeq runs with CopyComplete.txt and trigger MultiQC",
    schedule=_discovery_schedule(),
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    default_args=DAG_DEFAULT_ARGS,
    tags=["novaseq", "multiqc", "discovery"],
    max_active_runs=1,
    access_control={
        "sav_operator": {
            "DAGs": {"can_read", "can_edit"},
            "DAG Runs": {"can_read", "can_create"},
        },
        "sav_viewer": {
            "DAGs": {"can_read"},
            "DAG Runs": {"can_read"},
        },
    },
) as discovery_dag:

    t_ensure = PythonOperator(
        task_id="ensure_table",
        python_callable=_ensure_table,
    )
    t_init = PythonOperator(
        task_id="init_table",
        python_callable=_init_table,
    )
    t_discover = PythonOperator(
        task_id="discover_run_dirs",
        python_callable=_discover_run_dirs,
    )

    @task(task_id="build_trigger_requests")
    def _build_trigger_requests() -> list[dict[str, Any]]:
        """Claim runs needing MultiQC by setting multiqc_started_at, then build trigger list.

        We UPDATE eligible rows (copy_complete, multiqc not done, not in-progress/stale)
        and RETURN the claimed run_dir so only those are triggered. This prevents
        duplicate Process DAG runs for the same run_dir (race before mark_multiqc_running).
        """
        stale = _stale_hours()
        hook = _pg()
        conn = hook.get_conn()
        try:
            cursor = conn.cursor()
            cursor.execute(
                f"""UPDATE {TABLE_NAME}
                    SET multiqc_started_at = now(), updated_at = now()
                    WHERE copy_complete_at IS NOT NULL
                      AND multiqc_done_at IS NULL
                      AND (multiqc_started_at IS NULL
                           OR multiqc_started_at < now() - interval '1 hour' * %s)
                    RETURNING run_dir, run_base, instrument""",
                (stale,),
            )
            rows = cursor.fetchall()
            conn.commit()
        finally:
            conn.close()

        reqs: list[dict[str, Any]] = []
        for run_dir, run_base, instrument in rows:
            reqs.append({
                "trigger_run_id": f"sav_{run_dir}",
                "conf": {
                    "run_dir": run_dir,
                    "run_base": run_base or "",
                    "instrument": instrument or "",
                },
            })
        log.info("Claimed and built %d trigger request(s).", len(reqs))
        return reqs

    trigger_reqs = _build_trigger_requests()

    t_trigger = TriggerDagRunOperator.partial(
        task_id="trigger_process",
        trigger_dag_id="illumina_sav_run_sharetable",
        wait_for_completion=False,
        reset_dag_run=False,
        skip_when_already_exists=True,
    ).expand_kwargs(trigger_reqs)

    t_ensure >> t_init >> t_discover >> trigger_reqs >> t_trigger


# ═════════════════════════════════════════════════════════════════════════
#  Process DAG  (illumina_sav_run_sharetable)
# ═════════════════════════════════════════════════════════════════════════

_process_args: dict[str, Any] = {
    **DAG_DEFAULT_ARGS,
    "on_failure_callback": _on_process_task_failure,
}

with DAG(
    dag_id="illumina_sav_run_sharetable",
    description="Run MultiQC with SAV config for a single NovaSeq run",
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    default_args=_process_args,
    tags=["novaseq", "multiqc", "process"],
    access_control={
        "sav_operator": {
            "DAGs": {"can_read", "can_edit"},
            "DAG Runs": {"can_read", "can_create"},
        },
        "sav_viewer": {
            "DAGs": {"can_read"},
            "DAG Runs": {"can_read"},
        },
    },
) as process_dag:

    p_ensure = PythonOperator(
        task_id="ensure_table",
        python_callable=_ensure_table,
        
    )
    p_mark = PythonOperator(
        task_id="mark_multiqc_running",
        python_callable=_mark_multiqc_running,
    )
    p_check = PythonOperator(
        task_id="check_copy_complete",
        python_callable=_check_copy_complete,
    )
    p_copy = PythonOperator(
        task_id="copy_interop_and_xml",
        python_callable=_copy_interop_and_xml,
    )
    p_mqc_submit = PythonOperator(
        task_id="multiqc_submit",
        python_callable=_prepare_and_submit_multiqc,
    )
    p_mqc_watch = PythonOperator(
        task_id="multiqc_watch",
        python_callable=_watch_multiqc_job,
    )
    p_copy_results = PythonOperator(
        task_id="copy_multiqc_results",
        python_callable=_copy_multiqc_results,
    )
    p_mqc_clean_up = PythonOperator(
        task_id="multiqc_clean_up",
        python_callable=queue_submission_clean_up,
        op_kwargs={
            "upstream_task_id": "multiqc_submit",
            "conn_id": _sample_sheet_conn_id(),
        },
    )
    p_fetch = PythonOperator(
        task_id="fetch_report_to_local",
        python_callable=_fetch_report_to_local,
    )
    p_sheet_init = PythonOperator(
        task_id="init_google_sheet",
        python_callable=_init_google_sheet,
        queue=_gsheet_queue(),
    )
    p_sheet = PythonOperator(
        task_id="update_google_sheet",
        python_callable=_update_google_sheet,
        queue=_gsheet_queue(),
    )
    p_notify = PythonOperator(
        task_id="notify_google_chat",
        python_callable=_notify_google_chat,
        queue=_gsheet_queue(),
    )

    (
        p_ensure
        >> p_check
        >> p_mark
        >> p_copy
        >> p_mqc_submit
        >> p_mqc_watch
        >> p_copy_results
        >> p_fetch
        >> p_sheet_init
        >> p_sheet
        >> p_mqc_clean_up
        >> p_notify
    )
