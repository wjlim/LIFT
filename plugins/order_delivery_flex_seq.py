"""
Fast-seq delivery task callables: Google Sheet update, prepare, poller.

Used by:
  - dags/flex_seq_delivery_dag.py  (delivery pipeline)
  - dags/flex_seq_poller_dag.py    (DB poller → Asset emitter)
"""
from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any

import pendulum
from airflow.providers.postgres.hooks.postgres import PostgresHook

from order_delivery_common import (
    ORDER_LEVEL_DELIVERABLES_INFO_TABLE,
    ORDER_LEVEL_DELIVERABLES_INFO_DDL,
    SAMPLE_SHEET_FOR_DELIVERY_TABLE,
    _get_db_conn_id,
)
from utils.config import get_config_optional

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Fast-seq Google Sheet helpers
# ---------------------------------------------------------------------------


def _fast_gsheet_conn_id() -> str:
    return get_config_optional("fast", "google_sheet_conn_id", "google_sheet_conn").strip() or "google_sheet_conn"


def _fast_gsheet_id() -> str:
    return get_config_optional("fast", "google_sheet_id", "").strip()


def _fast_gsheet_queue() -> str:
    return get_config_optional("fast", "gsheet_queue", "gsheet").strip() or "gsheet"


def fast_gsheet_url() -> str | None:
    """Public URL of the FLEX orders Google Sheet, or None when the sheet id isn't configured."""
    sheet_id = _fast_gsheet_id()
    if not sheet_id:
        return None
    return f"https://docs.google.com/spreadsheets/d/{sheet_id}/edit"


def _fast_order_gsheet_headers() -> list[str]:
    return [
        "order_id",
        "delivery_method",
        "run_id",
        "state",
        "lib_cnt",
        "yield_pass_cnt",
        "ftp_account",
        "ftp_password",
        "ftp_path",
        "files_transferred",
        "triggered_at",
    ]


def _get_fast_gspread_spreadsheet():
    """Authenticate and return the FLEX order Google spreadsheet."""
    import gspread
    from airflow.sdk.bases.hook import BaseHook
    from google.oauth2.service_account import Credentials
    import json as _json

    conn = BaseHook.get_connection(_fast_gsheet_conn_id())
    extras = conn.extra_dejson or {}

    def _parse_keyfile(raw: Any) -> dict | None:
        if raw is None:
            return None
        if isinstance(raw, dict):
            return raw
        if isinstance(raw, str):
            raw = raw.strip()
            return _json.loads(raw) if raw else None
        return None

    creds_info = None
    for key in ("keyfile_dict", "extra__google_cloud_platform__keyfile_dict", "keyfile_json"):
        creds_info = _parse_keyfile(extras.get(key))
        if creds_info is not None:
            break
    if creds_info is None and extras.get("key_path"):
        with open(extras["key_path"]) as fk:
            creds_info = _json.load(fk)
    if creds_info is None and isinstance(extras, dict) and extras.get("type") == "service_account":
        creds_info = extras
    if creds_info is None and hasattr(conn, "extra") and isinstance(conn.extra, str):
        raw = conn.extra.strip()
        if raw.startswith("{") and "service_account" in raw:
            creds_info = _parse_keyfile(raw)
    if not creds_info or not isinstance(creds_info, dict):
        raise ValueError(
            f"Connection {_fast_gsheet_conn_id()} must have 'keyfile_dict' or "
            f"'extra__google_cloud_platform__keyfile_dict' (JSON), 'key_path', or Extra as full service account JSON."
        )

    creds = Credentials.from_service_account_info(
        creds_info,
        scopes=[
            "https://www.googleapis.com/auth/spreadsheets",
            "https://www.googleapis.com/auth/drive",
        ],
    )
    gc = gspread.authorize(creds)
    return gc.open_by_key(_fast_gsheet_id())


def _ensure_fast_worksheet_with_headers(spreadsheet, title: str, headers: list[str], rows: int = 1000):
    """Get or create worksheet by title; ensure first row matches expected headers."""
    import gspread
    try:
        ws = spreadsheet.worksheet(title)
    except gspread.exceptions.WorksheetNotFound:
        ws = spreadsheet.add_worksheet(title, rows=rows, cols=len(headers))
    existing = ws.get_all_values()
    if not existing:
        ws.resize(rows=max(rows, 1), cols=max(len(headers), 1))
        ws.update("A1", [headers], value_input_option="USER_ENTERED")
        logger.info("Initialized FLEX gsheet worksheet '%s' with header row.", title)
    elif existing[0][: len(headers)] != headers:
        ws.update("A1", [headers], value_input_option="USER_ENTERED")
        logger.info("Fixed header row in FLEX gsheet worksheet '%s'.", title)
    return ws


def update_fast_google_sheet(**context: Any) -> None:
    """Append delivery result row to the FLEX Google Sheet after successful delivery."""
    sheet_id = _fast_gsheet_id()
    if not sheet_id:
        logger.info("update_fast_google_sheet: LIFT_FAST_GOOGLE_SHEET_ID not configured; skipping.")
        return

    dag_run = context.get("dag_run")
    conf = (dag_run.conf if dag_run else None) or {}

    ti = context["ti"]
    prepare_data = ti.xcom_pull(task_ids="prepare") or {}
    lib_count_data = ti.xcom_pull(task_ids="validate_lib_count") or {}
    ftp_result = ti.xcom_pull(task_ids="ftp") or {}

    order_id = prepare_data.get("order_id", "")
    run_id = dag_run.run_id if dag_run else ""
    delivery_method = ti.xcom_pull(task_ids="resolve_delivery_method", key="delivery_method") or ""
    lib_cnt = str(lib_count_data.get("lib_id_count", ""))
    yield_pass_cnt = str(lib_count_data.get("yield_pass_cnt", ""))

    ftp_account = ""
    ftp_password = ""
    ftp_path = ""
    files_transferred = ""
    if isinstance(ftp_result, dict) and ftp_result.get("type") == "FTP":
        ftp_account = str(ftp_result.get("email", ""))
        ftp_password = str(ftp_result.get("password", "") or "")
        ftp_path = str(ftp_result.get("path", ""))
        files_transferred = str(ftp_result.get("files_transferred", ""))

    triggered_at = pendulum.now("America/New_York").to_datetime_string()

    row = [
        order_id,
        str(delivery_method),
        run_id,
        "SUCCESS",
        lib_cnt,
        yield_pass_cnt,
        ftp_account,
        ftp_password,
        ftp_path,
        files_transferred,
        triggered_at,
    ]

    spreadsheet = _get_fast_gspread_spreadsheet()
    ws = _ensure_fast_worksheet_with_headers(spreadsheet, "FLEX orders", _fast_order_gsheet_headers())
    ws.append_row(row, value_input_option="USER_ENTERED")
    logger.info("update_fast_google_sheet: appended delivery result for order %s.", order_id)


def init_fast_google_sheet(**context: Any) -> None:
    """Initialize the FLEX order Google Sheet (create worksheet + header row if needed)."""
    sheet_id = _fast_gsheet_id()
    if not sheet_id:
        logger.info("init_fast_google_sheet: LIFT_FAST_GOOGLE_SHEET_ID not configured; skipping.")
        return
    spreadsheet = _get_fast_gspread_spreadsheet()
    _ensure_fast_worksheet_with_headers(spreadsheet, "FLEX orders", _fast_order_gsheet_headers())
    logger.info("Initialized FLEX Google Sheet %s.", sheet_id)


# ---------------------------------------------------------------------------
# Fast-seq specific task callables
# ---------------------------------------------------------------------------


def prepare_flex_seq(**context: Any) -> dict[str, Any]:
    """
    Read order_id from conf (manual trigger) or Asset event extra (poller trigger).
    Update order_level_deliverables_info: status='delivery_triggered', dag_run_id, triggered_dag_id.
    Fetch cstmrId + email1 from conf or DB (cstmrId/email1 columns).
    Push cstmrId (key='cstmrId') and email1 (key='email1') to XCom. email1 is the customer
    contact email used to build the FTP delivery path (see deliver_ftp).
    Return {"order_id": order_id, "deliverables": ["fastq"]}.
    """
    dag_run = context["dag_run"]
    conf = dag_run.conf or {}
    order_id = (conf.get("order_id") or "").strip()

    # Fall back to Asset event if no conf order_id (newest event first,
    # verify order exists in DB to skip stale events from previous failed runs)
    if not order_id:
        candidates = []
        for event_list in (context.get("triggering_asset_events") or {}).values():
            for event in reversed(event_list):
                oid = ((event.extra or {}).get("order_id") or "").strip()
                if oid:
                    candidates.append(oid)
        if candidates:
            hook = PostgresHook(postgres_conn_id=_get_db_conn_id())
            conn = hook.get_conn()
            try:
                with conn.cursor() as cur:
                    for oid in candidates:
                        cur.execute(
                            f'SELECT 1 FROM "{ORDER_LEVEL_DELIVERABLES_INFO_TABLE}" WHERE order_id = %s',
                            (oid,),
                        )
                        if cur.fetchone():
                            order_id = oid
                            break
                        logger.info("prepare_flex_seq: skipping stale event order_id=%s (not in DB)", oid)
            finally:
                conn.close()

    if not order_id:
        raise ValueError("prepare_flex_seq: no order_id in conf or Asset event")

    run_id = dag_run.run_id
    triggered_dag_id = context["dag"].dag_id
    try:
        hook = PostgresHook(postgres_conn_id=_get_db_conn_id())
        conn = hook.get_conn()
        with conn.cursor() as cur:
            cur.execute(ORDER_LEVEL_DELIVERABLES_INFO_DDL)
            conn.commit()
            cur.execute(
                f'UPDATE "{ORDER_LEVEL_DELIVERABLES_INFO_TABLE}" SET status = %s, dag_run_id = %s, triggered_dag_id = %s, updated_at = %s WHERE order_id = %s',
                ("delivery_triggered", run_id, triggered_dag_id, datetime.now(timezone.utc), order_id),
            )
            conn.commit()
        conn.close()
    except Exception as e:
        logger.warning("prepare_flex_seq: failed to update DB for %s: %s", order_id, e)

    cstmrId = (conf.get("cstmrId") or "").strip()
    email1 = (conf.get("email1") or "").strip()
    if not cstmrId or not email1:
        try:
            hook2 = PostgresHook(postgres_conn_id=_get_db_conn_id())
            conn2 = hook2.get_conn()
            with conn2.cursor() as cur2:
                cur2.execute(
                    f'SELECT cstmrId, email1 FROM "{ORDER_LEVEL_DELIVERABLES_INFO_TABLE}" WHERE order_id = %s',
                    (order_id,),
                )
                row = cur2.fetchone()
                if row:
                    if not cstmrId:
                        cstmrId = (row[0] or "").strip()
                    if not email1:
                        email1 = (row[1] or "").strip()
            conn2.close()
        except Exception as e:
            logger.warning("prepare_flex_seq: failed to fetch cstmrId/email1 for %s: %s", order_id, e)

    ti = context["ti"]
    ti.xcom_push(key="cstmrId", value=cstmrId)
    ti.xcom_push(key="email1", value=email1)
    logger.info("prepare_flex_seq: order_id=%s run_id=%s cstmrId=%s email1=%s", order_id, run_id, cstmrId, email1)
    return {"order_id": order_id, "deliverables": ["fastq"]}


def resolve_delivery_method_flex_seq(**context: Any) -> str:
    """Fast-seq orders always use FTP delivery."""
    ti = context["ti"]
    ti.xcom_push(key="delivery_method", value="ftp")
    order_id = ((ti.xcom_pull(task_ids="prepare") or {}).get("order_id") or "").strip()
    logger.info("resolve_delivery_method_flex_seq: order_id=%s → ftp", order_id)
    return "ftp"


# ---------------------------------------------------------------------------
# Poller task callable
# ---------------------------------------------------------------------------


def poll_flex_seq_orders(**context: Any) -> list[dict]:
    """
    Poll order_level_deliverables_info for FLEX-family orders with status='ready'.
    For each found order: UPDATE status='triggered', return trigger items for TriggerDagRunOperator.
    """
    hook = PostgresHook(postgres_conn_id=_get_db_conn_id())
    conn = hook.get_conn()
    try:
        with conn.cursor() as cur:
            # Gate on sample_sheet_for_delivery being populated: status='ready' alone does
            # NOT guarantee the sample-sheet sync has run yet. Triggering before the sheet
            # exists makes resolve_fastq_paths/get_worksheet_data see 0 rows and
            # validate_lib_count fail (lib_id_count=0 != yield_pass_cnt). An order without a
            # sheet is simply left for the next 5-min poll, once the sync has inserted it.
            cur.execute(
                f"""SELECT o.order_id FROM "{ORDER_LEVEL_DELIVERABLES_INFO_TABLE}" o
                WHERE UPPER(o.ord_grde_nm) LIKE 'FLEX%' AND o.status = 'ready'
                  AND EXISTS (
                      SELECT 1 FROM "{SAMPLE_SHEET_FOR_DELIVERY_TABLE}" s
                      WHERE s.project = o.order_id
                  )
                ORDER BY o.ready_at ASC"""
            )
            order_ids = [(r[0] or "").strip() for r in cur.fetchall() if r and (r[0] or "").strip()]
    finally:
        conn.close()

    if not order_ids:
        logger.info("poll_flex_seq_orders: no ready FLEX orders found")
        return []

    hook2 = PostgresHook(postgres_conn_id=_get_db_conn_id())
    conn2 = hook2.get_conn()
    try:
        with conn2.cursor() as cur2:
            for oid in order_ids:
                cur2.execute(
                    f'UPDATE "{ORDER_LEVEL_DELIVERABLES_INFO_TABLE}" SET status = %s, updated_at = now() WHERE order_id = %s',
                    ("triggered", oid),
                )
        conn2.commit()
    finally:
        conn2.close()

    run_date = pendulum.now("America/New_York").format("YYYY-MM-DD")
    items = [{"trigger_run_id": f"{oid}_{run_date}", "conf": {"order_id": oid}} for oid in order_ids]
    logger.info("poll_flex_seq_orders: prepared %d triggers: %s", len(order_ids), order_ids)
    return items
