"""
Scheduler DAG: hourly ETL for order info (aligned with order_delivery_implementation_plan).

1. get_active_orders: run bin/getActiveOrders.sh or API, get list of ordNo.
2. get_order_details_and_upsert_orders: per order run getOrderDetails; if experiment is done,
   upsert into order_level_deliverables_info (status, dag_run_id). lib_resl_rsn_nm in that table
   drives delivery method in the triggerer (sFTP→ftp, Google→gcp, AWS→aws, Globus→globus).
3. sync_sample_sheet_for_delivery: fetch sample sheet CSVs via SSH (no fq path resolution), keep only rows
   whose project (order_id) exists in order_level_deliverables_info, insert into sample_sheet_for_delivery.
4. trigger_delivery: trigger order_delivery_triggerer per ready order; run_id = order_id_YYYY-MM-DD (no prefix).
   Sample-sheet enrichment (smpl_id, lib_id via getWorksheetData) is done per order in order_delivery_triggerer (get_worksheet_data).
"""
from __future__ import annotations

import json
import logging
import os
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from datetime import timedelta
from typing import Any

import pendulum
from airflow.sdk import DAG, get_current_context, task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.ssh.hooks.ssh import SSHHook
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator

from utils import DAG_DEFAULT_ARGS
from utils.config import get_config_optional

from order_scheduler import (
    fetch_active_orders_from_api,
    fetch_order_details_from_api,
    set_parsing_status,
    upsert_order_detail,
    ACTIVE_ORDERS_TABLE,
    ACTIVE_ORDERS_DDL,
    ACTIVE_ORDERS_MIGRATION_SQL,
    ORDER_LEVEL_DELIVERABLES_INFO_TABLE,
    ORDER_LEVEL_DELIVERABLES_INFO_DDL,
    ORDER_LEVEL_DELIVERABLES_INFO_MIGRATION_SQL,
)
from sample_sheet_sync import (
    sync_sample_sheets,
    SAMPLE_SHEET_FOR_DELIVERY_TABLE,
    SAMPLE_SHEET_FOR_DELIVERY_DDL,
    SAMPLE_SHEET_HEADER,
    SAMPLE_SHEET_COLUMN_MAX_LEN,
    FILE_DELIMITER,
)
from order_info_sync import (
    sync_order_info,
    ORDER_INFO_TABLE,
    ORDER_INFO_DDL,
)

try:
    from plugins.gchat_task_failure_notify import send_task_failure_to_gchat
except ImportError:
    send_task_failure_to_gchat = None

def _order_scheduler_default_args():
    """Order scheduler DAG default_args: add Google Chat failure notification (task log link)."""
    out = dict(DAG_DEFAULT_ARGS)
    if send_task_failure_to_gchat:
        out["on_failure_callback"] = list(out.get("on_failure_callback") or []) + [send_task_failure_to_gchat]
    return out

logger = logging.getLogger(__name__)

_dags = os.path.dirname(os.path.abspath(__file__))
_root = os.path.dirname(_dags)
if _dags not in sys.path:
    sys.path.insert(0, _dags)
if _root not in sys.path:
    sys.path.insert(0, _root)

# parsing_status lifecycle:
#   'pending'    → inserted or processing started (default for new orders)
#   'incomplete' → API fetched but experiment not done (libCnt != cancelCnt+yieldPassCnt); retried next run
#   'ready'      → experiment done, but trigger condition not yet met (e.g. non-FLEX); parked until supported
#   'triggered'  → delivery triggered (FLEX orders currently; General orders will be added later)
# Next scheduler run processes orders with parsing_status IN ('pending', 'incomplete').
#
# Note: rol_order_poller's lane-completeness gate sets the stable hold on
# order_level_deliverables_info.status='lane_incomplete' (NOT parsing_status) when a
# Multiplexing Run order still has lanes pending. The poller re-checks that status every
# run (it selects status IN ('ready','lane_incomplete')), and upsert_order_detail excludes
# 'status' on conflict, so the hold persists until all lanes pass. The poller also flips
# parsing_status back to 'incomplete' once; the next scheduler run re-fetches and (because
# the buggy yieldPassCnt still satisfies the done-check) re-parks it at 'ready' — so the
# dashboard's held state comes from order_level_deliverables_info.status, not parsing_status.

def _get_db_conn_id() -> str:
    return get_config_optional("database", "connection_id", "prod_db_conn").strip() or "prod_db_conn"


def _get_sample_sheet_base() -> str:
    v = get_config_optional("sample_sheet", "sample_sheet_base", "/shared/Pipeline/SampleSheets").strip()
    return v or "/shared/Pipeline/SampleSheets"


def _get_sample_sheet_file_glob() -> str:
    return get_config_optional("sample_sheet", "file_glob", "*Directory_*.csv").strip() or "*Directory_*.csv"


def _get_sample_sheet_conn_id() -> str:
    v = get_config_optional("sample_sheet", "conn_id", "").strip() or get_config_optional("sample_sheet", "sge_conn_id", "ssh_remote_server").strip()
    return v or "ssh_remote_server"


def _get_ssh_list_timeout() -> int:
    return int(get_config_optional("sample_sheet", "ssh_list_timeout", "60").strip() or "60")


def _get_project_deliverable_root() -> str:
    # Mirror ftp_delivery._get_project_root() resolution so the scheduler reads the
    # SAME project root the delivery code uses (dev sets ftp_upload.project_deliverable_root).
    return (
        get_config_optional("ftp_upload", "project_deliverable_root", "").strip()
        or get_config_optional("deliverables", "project_deliverable_root", "/data/shared/Analysis/Project").strip()
        or "/data/shared/Analysis/Project"
    )


def _get_order_info_conn_id() -> str:
    return get_config_optional("order_info", "conn_id", "ssh_remote_server").strip() or "ssh_remote_server"


def _get_order_info_force_refresh() -> bool:
    return get_config_optional("order_info", "force_refresh", "0").strip() in ("1", "true", "True")


def _get_bin_dir() -> str:
    return get_config_optional("active_orders", "bin_dir", os.path.join(_root, "bin")).strip() or os.path.join(_root, "bin")


def _get_api_key() -> str:
    return get_config_optional("active_orders", "api_key", "").strip()


def get_active_orders(**context: Any) -> list[str]:
    """
    Get ALL active orders (null appCode), upsert into active_orders table (with app_code).
    Returns order_ids where parsing_status IN ('pending', 'incomplete').
    'incomplete' orders are retried until experiment is done.
    Orders with parsing_status 'ready' or 'triggered' are skipped.
    """
    api_key = _get_api_key() or "REPLACE_WITH_YOUR_LIMS_API_KEY"
    bin_dir = _get_bin_dir()
    script = os.path.join(bin_dir, "getActiveOrders.sh")

    # Fetch from API — returns list of {"order_id", "app_code"}
    orders: list[dict[str, str]] = []
    if os.path.isfile(script):
        cmd = [script, "", api_key] if api_key else [script]
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=60, cwd=bin_dir)
        if result.returncode == 0:
            raw_out = (result.stdout or "").strip()
            # Shell script outputs raw JSON; parse it for appCode
            try:
                raw_json = json.loads(raw_out)
                data = raw_json.get("data") or []
                orders = [
                    {"order_id": str(item["ordNo"]).strip(), "app_code": str(item.get("appCode") or "").strip()}
                    for item in data if item.get("ordNo")
                ]
            except (json.JSONDecodeError, KeyError):
                # Fallback: old format (one ordNo per line)
                for line in raw_out.splitlines():
                    s = line.strip().strip('"')
                    if s:
                        orders.append({"order_id": s, "app_code": ""})
        elif result.returncode != 127 and "jq: command not found" not in (result.stderr or ""):
            logger.warning("getActiveOrders.sh failed: %s", result.stderr or result.stdout)

    if not orders:
        orders = fetch_active_orders_from_api(api_key)

    # Upsert into active_orders table; detect new orders; return only parsing_status='new'
    new_orders: list[str] = []
    processable: list[str] = []
    if orders:
        hook = PostgresHook(postgres_conn_id=_get_db_conn_id())
        conn = hook.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(ACTIVE_ORDERS_DDL)
                cur.execute(ACTIVE_ORDERS_MIGRATION_SQL)
                conn.commit()
                # Get existing order IDs and their parsing_status
                cur.execute(f'SELECT order_id, parsing_status FROM "{ACTIVE_ORDERS_TABLE}"')
                existing = {r[0].strip(): (r[1] or "pending").strip() for r in cur.fetchall() if r and r[0]}
                for item in orders:
                    ord_no = item["order_id"]
                    app_code = item["app_code"]
                    if ord_no not in existing:
                        new_orders.append(ord_no)
                    cur.execute(
                        f"""INSERT INTO "{ACTIVE_ORDERS_TABLE}" (order_id, app_code)
                            VALUES (%s, %s)
                            ON CONFLICT (order_id) DO UPDATE SET
                                app_code = COALESCE(NULLIF(EXCLUDED.app_code, ''), "{ACTIVE_ORDERS_TABLE}".app_code),
                                last_seen_at = now()""",
                        (ord_no, app_code or None),
                    )
                conn.commit()
                # Fetch orders with parsing_status IN ('pending', 'incomplete')
                cur.execute(
                    f"""SELECT order_id FROM "{ACTIVE_ORDERS_TABLE}"
                        WHERE parsing_status IN ('pending', 'incomplete')"""
                )
                processable = [r[0].strip() for r in cur.fetchall() if r and r[0]]
        finally:
            conn.close()

    all_ord_nos = [item["order_id"] for item in orders]
    skipped_count = len(all_ord_nos) - len(processable)
    logger.info(
        "get_active_orders: %s total from API, %s new, %s processable (parsing_status='pending'|'incomplete'), %s skipped (ready/triggered)",
        len(all_ord_nos), len(new_orders), len(processable), skipped_count,
    )
    if new_orders:
        logger.info("get_active_orders: new orders: %s", new_orders)
    if processable:
        logger.info("get_active_orders: processable orders: %s", processable)
    return processable


def get_order_details_and_upsert_orders(**context: Any) -> list[dict[str, Any]]:
    """
    For each ordNo (parsing_status='pending'|'incomplete' from get_active_orders):
    - Mark as 'pending' in active_orders before processing
    - Run getOrderDetails; if experiment done (libCnt == cancelCnt+yieldPassCnt):
        - FLEX orders → upsert + 'triggered'
        - non-FLEX   → upsert + 'ready' (parked until supported)
    - Otherwise → 'incomplete' (retried next run)
    Returns list of {"conf", "trigger_run_id"} for downstream trigger_delivery.
    """
    ti = context["ti"]
    order_ids = ti.xcom_pull(task_ids="get_active_orders") or []
    if not order_ids:
        logger.info("order_info_scheduler: no processable orders (all pending/prepared)")
        ti.xcom_push(key="all_active_orders", value=[])
        ti.xcom_push(key="triggered_active_orders", value=[])
        ti.xcom_push(key="untriggered_active_orders", value=[])
        return []

    bin_dir = _get_bin_dir()
    script = os.path.join(bin_dir, "getOrderDetails.sh")
    api_key = _get_api_key() or "REPLACE_WITH_YOUR_LIMS_API_KEY"
    use_api_fallback = not os.path.isfile(script)
    hook = PostgresHook(postgres_conn_id=_get_db_conn_id())
    conn = hook.get_conn()
    triggered: list[str] = []
    ready: list[str] = []
    order_details_cache: dict[str, dict[str, Any]] = {}
    try:
        with conn.cursor() as cur:
            cur.execute(ORDER_LEVEL_DELIVERABLES_INFO_DDL)
            cur.execute(ORDER_LEVEL_DELIVERABLES_INFO_MIGRATION_SQL)
            conn.commit()

        # Mark all incoming orders as 'pending' before processing
        set_parsing_status(conn, order_ids, "pending")
        logger.info("order_info_scheduler: marked %s orders as 'pending'", len(order_ids))

        # --- Parallel API fetch (4 workers) ---
        max_workers = int(get_config_optional("active_orders", "max_workers", "4").strip() or "4")

        def _fetch_detail(ord_no: str) -> tuple[str, dict | None]:
            """Fetch order detail via shell script or API. Thread-safe (no shared mutable state)."""
            _raw = None
            if not use_api_fallback and os.path.isfile(script):
                _cmd = [script, ord_no] if not api_key else [script, ord_no, api_key]
                try:
                    _result = subprocess.run(_cmd, capture_output=True, text=True, timeout=30, cwd=bin_dir)
                    if _result.returncode == 0:
                        try:
                            _raw = json.loads(_result.stdout or "{}")
                        except json.JSONDecodeError:
                            pass
                    elif _result.returncode != 127 and "jq: command not found" not in (_result.stderr or ""):
                        logger.warning("getOrderDetails.sh failed for %s: %s", ord_no, _result.stderr or _result.stdout)
                except Exception as exc:
                    logger.warning("getOrderDetails.sh exception for %s: %s", ord_no, exc)
            if _raw is None:
                _raw = fetch_order_details_from_api(ord_no, api_key) or {}
            return ord_no, _raw

        fetched: dict[str, dict] = {}
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            futures = {executor.submit(_fetch_detail, oid): oid for oid in order_ids}
            for future in as_completed(futures):
                try:
                    ord_no, raw = future.result()
                    if raw:
                        fetched[ord_no] = raw
                except Exception as exc:
                    logger.warning("order_info_scheduler: fetch failed for %s: %s", futures[future], exc)
        logger.info("order_info_scheduler: fetched details for %s/%s orders (workers=%s)", len(fetched), len(order_ids), max_workers)

        # --- Sequential DB upsert (single connection, not thread-safe) ---
        for ord_no in order_ids:
            raw = fetched.get(ord_no)
            if not raw:
                continue
            data_list = raw.get("data") or []
            if not data_list:
                continue
            detail = data_list[0]
            lib_cnt = detail.get("libCnt")
            cancel_cnt = detail.get("cancelCnt") or 0
            yield_pass_cnt = detail.get("yieldPassCnt") or 0
            if lib_cnt is None or (cancel_cnt + yield_pass_cnt) != lib_cnt:
                continue

            with conn.cursor() as cur:
                upsert_order_detail(cur, detail, ord_no)
                conn.commit()

            ord_grde_nm = str(detail.get("ordGrdeNm") or "").strip()
            # Trigger all FLEX-family orders (FLEX, FLEX-seq, etc.); General orders added later.
            if ord_grde_nm.upper().startswith("FLEX"):
                triggered.append(ord_no)
                order_details_cache[ord_no] = {
                    "ord_grde_nm": ord_grde_nm,
                    "cstmrId": str(detail.get("cstmrId") or "").strip(),
                    "email1": str(detail.get("email1") or "").strip(),
                }
                logger.info("order_info_scheduler: upserted FLEX order %s → 'triggered'", ord_no)
            else:
                ready.append(ord_no)
                logger.info("order_info_scheduler: upserted order %s (ord_grde_nm=%s) → 'ready'", ord_no, ord_grde_nm)

        triggered_set = set(triggered)
        ready_set = set(ready)
        incomplete = [o for o in order_ids if o not in triggered_set and o not in ready_set]
        set_parsing_status(conn, triggered, "triggered")
        set_parsing_status(conn, ready, "ready")
        set_parsing_status(conn, incomplete, "incomplete")
        logger.info("order_info_scheduler: %s triggered, %s ready, %s incomplete", len(triggered), len(ready), len(incomplete))
    finally:
        conn.close()

    logger.info("order_info_scheduler: upserted %s orders (ready): %s", len(triggered), triggered)
    untriggered = [o for o in order_ids if o not in set(triggered)]
    ti.xcom_push(key="all_active_orders", value=order_ids)
    ti.xcom_push(key="triggered_active_orders", value=triggered)
    ti.xcom_push(key="untriggered_active_orders", value=untriggered)
    # run_id = order_id_YYYY-MM-DD (no scheduled_/manual_ prefix); align with OrderDeliveryTimetable.generate_run_id
    run_date = pendulum.now("America/New_York").format("YYYY-MM-DD")
    # Build per-order trigger conf with ord_grde_nm and email from API detail.
    # FLEX orders get is_fast=True and deliverables=["fastq"] pre-set so the
    # triggerer does not need to detect the order grade itself.
    trigger_items: list[dict[str, Any]] = []
    for ord_no in triggered:
        conf: dict[str, Any] = {"order_id": ord_no}
        detail_info = order_details_cache.get(ord_no, {})
        ord_grde_nm = (detail_info.get("ord_grde_nm") or "").strip()
        if ord_grde_nm:
            conf["ord_grde_nm"] = ord_grde_nm
        if detail_info.get("cstmrId"):
            conf["cstmrId"] = detail_info["cstmrId"]
        if detail_info.get("email1"):
            conf["email1"] = detail_info["email1"]
        if ord_grde_nm.upper().startswith("FLEX"):
            conf["is_fast"] = True
            conf["deliverables"] = ["fastq"]
        trigger_items.append({"conf": conf, "trigger_run_id": f"{ord_no}_{run_date}"})
    return trigger_items


def sync_sample_sheet_for_delivery(**context: Any) -> dict[str, Any]:
    """
    Fetch sample sheet CSVs via SSH (no fq path resolution). Only insert rows whose project (order_id)
    exists in order_level_deliverables_info into sample_sheet_for_delivery.
    """
    base = _get_sample_sheet_base()
    file_glob = _get_sample_sheet_file_glob()
    script_timeout = _get_ssh_list_timeout() * 20
    ssh_hook = SSHHook(ssh_conn_id=_get_sample_sheet_conn_id())
    pg_hook = PostgresHook(postgres_conn_id=_get_db_conn_id())
    return sync_sample_sheets(ssh_hook, pg_hook, base, file_glob, script_timeout)


def sync_order_info_for_delivery(**context: Any) -> dict[str, Any]:
    """Read OrderInfo.txt for new orders over SSH and sync into the order_info table.

    Reporting-only: this is a leaf task and never gates delivery. A failure here
    must not block trigger_delivery.
    """
    project_root = _get_project_deliverable_root()
    script_timeout = _get_ssh_list_timeout() * 20
    ssh_hook = SSHHook(ssh_conn_id=_get_order_info_conn_id())
    pg_hook = PostgresHook(postgres_conn_id=_get_db_conn_id())
    return sync_order_info(
        ssh_hook, pg_hook, project_root, script_timeout,
        force_refresh=_get_order_info_force_refresh(),
    )


@task(task_id="build_trigger_requests")
def build_trigger_requests() -> list[dict[str, Any]]:
    """
    Build mapped parameters for TriggerDagRunOperator to trigger `order_delivery_triggerer`.
    This uses Airflow's internal triggering (no REST, no 401).
    """
    context = get_current_context()
    ti = context["ti"]
    items = ti.xcom_pull(task_ids="get_order_details_and_upsert_orders") or []
    if not items:
        logger.info("build_trigger_requests: no orders to trigger")
        return []
    requests: list[dict[str, Any]] = []
    for item in items:
        if not isinstance(item, dict):
            continue
        conf = item.get("conf") or {}
        run_id = (item.get("trigger_run_id") or "").strip()
        if not run_id:
            order_id = (conf.get("order_id") or "").strip()
            if order_id:
                run_date = pendulum.now("America/New_York").format("YYYY-MM-DD")
                run_id = f"{order_id}_{run_date}"
        if not run_id:
            continue
        requests.append({"trigger_run_id": run_id, "conf": conf})
    logger.info("build_trigger_requests: prepared %s triggers", len(requests))
    return requests


with DAG(
    dag_id="order_info_scheduler",
    default_args=_order_scheduler_default_args(),
    schedule="*/30 * * * *",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    tags=["order", "scheduler", "api", "etl"],
) as dag:
    get_active_orders_task = PythonOperator(
        task_id="get_active_orders",
        python_callable=get_active_orders,
    )
    get_order_details_and_upsert_orders_task = PythonOperator(
        task_id="get_order_details_and_upsert_orders",
        python_callable=get_order_details_and_upsert_orders,
    )
    sync_sample_sheet_for_delivery_task = PythonOperator(
        task_id="sync_sample_sheet_for_delivery",
        python_callable=sync_sample_sheet_for_delivery,
        execution_timeout=timedelta(minutes=90),
    )
    sync_order_info_for_delivery_task = PythonOperator(
        task_id="sync_order_info_for_delivery",
        python_callable=sync_order_info_for_delivery,
        execution_timeout=timedelta(minutes=30),
    )
    trigger_requests = build_trigger_requests()
    trigger_delivery_task = TriggerDagRunOperator.partial(
        task_id="trigger_delivery",
        trigger_dag_id="order_delivery_triggerer",
        wait_for_completion=False,
        reset_dag_run=False,
        skip_when_already_exists=True,
    ).expand_kwargs(trigger_requests)

    (
        get_active_orders_task
        >> get_order_details_and_upsert_orders_task
        >> sync_sample_sheet_for_delivery_task
    )
    sync_sample_sheet_for_delivery_task >> trigger_requests >> trigger_delivery_task
    get_order_details_and_upsert_orders_task >> sync_order_info_for_delivery_task
