"""
Prepare and routing task callables for order delivery triggerer DAG.

DB access: reads/writes order_level_deliverables_info.

Used by:
  - dags/order_delivery_triggerer_dag.py
  - dags/rol_order_poller_dag.py
  - dags/wgs_order_poller_dag.py
  - dags/ILMN_raw_data_only_delivery_dag.py
"""
from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any

from airflow.exceptions import AirflowSkipException
from airflow.providers.postgres.hooks.postgres import PostgresHook

from order_delivery_common import (
    ORDER_LEVEL_DELIVERABLES_INFO_TABLE,
    ORDER_LEVEL_DELIVERABLES_INFO_DDL,
    SAMPLE_SHEET_FOR_DELIVERY_TABLE,
    _get_db_conn_id,
    _get_gchat_webhook_url,
)
from lane_completeness import (
    SAMPLE_LIB_DETAILS_TABLE,
    SAMPLE_LIB_DETAILS_DDL,
    normalize_lane,
    build_libs_for_evaluation,
    evaluate_order_lane_completeness,
)
from utils import DAG_DEFAULT_ARGS
from order_notify import handle_custom_order_requests as _handle_custom_order_requests

logger = logging.getLogger(__name__)

# Map order_level_deliverables_info.lib_resl_rsn_nm to delivery branch task_id (one method per order).
# sFTP → FTP, Google → GCP, AWS → AWS, Globus → Globus.
LIB_RESL_RSN_NM_TO_DELIVERY_TASK: dict[str, str] = {
    "sftp": "ftp",
    "google": "gcp",
    "aws": "aws",
    "globus": "globus",
}


def _order_delivery_default_args() -> dict:
    """Order delivery DAG default_args: add Google Chat failure notification (task log link)."""
    out = dict(DAG_DEFAULT_ARGS)
    try:
        from gchat_task_failure_notify import send_task_failure_to_gchat
        out["on_failure_callback"] = list(out.get("on_failure_callback") or []) + [send_task_failure_to_gchat]
    except ImportError:
        pass
    return out


def prepare(**context: Any) -> dict[str, Any]:
    """
    Read order_id from trigger conf; set dag_run_id (run_id = order_id_YYYY-MM-DD) and status
    in order_level_deliverables_info; push to XCom.
    """
    import jsonschema
    from pydantic import ValidationError as PydanticValidationError

    dag_run = context["dag_run"]
    conf = dag_run.conf or {}
    order_id = (conf.get("order_id") or "").strip()

    # Fall back to Asset event extra when triggered by ROL poller (newest first,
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
                        logger.info("prepare_rol: skipping stale event order_id=%s (not in DB)", oid)
            finally:
                conn.close()

    if not order_id:
        raise ValueError("Trigger with conf containing order_id (e.g. {\"order_id\": \"AN00000009\"})")

    # Optional: validate DeliverablesInfo payload if provided (JSON schema + Pydantic)
    data = conf.get("data")
    if data is not None and isinstance(data, dict):
        try:
            from schema.validation import validate_deliverables_info
            from owner_email_callback import send_validation_failure_to_operators

            validate_deliverables_info(data)
        except (jsonschema.ValidationError, PydanticValidationError) as e:
            subject = "LIFT: DeliverablesInfo validation failed (order_delivery_triggerer DAG)"
            body = (
                f"<p>The DeliverablesInfo payload for order <b>{order_id or 'unknown'}</b> did not pass schema validation.</p>"
                f"<p><b>Error:</b></p><pre>{type(e).__name__}: {e!s}</pre>"
                f"<p>Please fix the payload and re-trigger the DAG. Check the task logs in Airflow for full details.</p>"
            )
            send_validation_failure_to_operators(subject, body)
            raise
        order_info = data.get("orderInfo") or {}
        custom_requests = order_info.get("customOrderRequests") or []
        if custom_requests:
            _handle_custom_order_requests(order_id, custom_requests, _get_gchat_webhook_url())

    run_id = dag_run.run_id
    triggered_dag_id = context.get("dag") and context["dag"].dag_id or "order_delivery_triggerer"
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
        logger.warning("prepare: failed to update order_level_deliverables_info (dag_run_id/triggered_dag_id) for %s: %s", order_id, e)

    deliverables = [d.strip().lower() for d in (conf.get("deliverables") or []) if isinstance(d, str) and d.strip()]

    # Query ord_unt_rpt_nm for merge decision (Per Lane vs merged)
    ord_unt_rpt_nm = ""
    try:
        hook2 = PostgresHook(postgres_conn_id=_get_db_conn_id())
        conn2 = hook2.get_conn()
        with conn2.cursor() as cur2:
            cur2.execute(
                f'SELECT ord_unt_rpt_nm FROM "{ORDER_LEVEL_DELIVERABLES_INFO_TABLE}" WHERE order_id = %s',
                (order_id,),
            )
            row2 = cur2.fetchone()
            ord_unt_rpt_nm = (row2[0] or "").strip() if row2 else ""
        conn2.close()
    except Exception as e:
        logger.warning("prepare: failed to query ord_unt_rpt_nm for %s: %s", order_id, e)

    # WGS detection: active_orders.app_code == 'WGR'. Drives the WGS-QC gate/filter
    # in the WGS_raw_data_delivery DAG (collect_fastq_deliverables reads is_wgs).
    is_wgs = False
    try:
        from order_scheduler import ACTIVE_ORDERS_TABLE
        hook3 = PostgresHook(postgres_conn_id=_get_db_conn_id())
        conn3 = hook3.get_conn()
        with conn3.cursor() as cur3:
            cur3.execute(
                f'SELECT app_code FROM "{ACTIVE_ORDERS_TABLE}" WHERE order_id = %s',
                (order_id,),
            )
            row3 = cur3.fetchone()
            is_wgs = bool(row3 and (row3[0] or "").strip().upper() == "WGR")
        conn3.close()
    except Exception as e:
        logger.warning("prepare: failed to look up app_code/is_wgs for %s: %s", order_id, e)

    is_fast = bool(conf.get("is_fast"))
    cstmrId = (conf.get("cstmrId") or "").strip()

    ti = context["ti"]
    ti.xcom_push(key="is_fast", value=is_fast)
    ti.xcom_push(key="cstmrId", value=cstmrId)
    ti.xcom_push(key="ord_unt_rpt_nm", value=ord_unt_rpt_nm)
    ti.xcom_push(key="is_wgs", value=is_wgs)

    logger.info("order_delivery_triggerer: order_id=%s run_id=%s triggered_dag_id=%s deliverables=%s is_fast=%s is_wgs=%s", order_id, run_id, triggered_dag_id, deliverables, is_fast, is_wgs)
    return {"order_id": order_id, "deliverables": deliverables, "ord_unt_rpt_nm": ord_unt_rpt_nm, "is_wgs": is_wgs}


def deliverables_ready_sensor_fn(**context: Any) -> bool:
    """After check_deliverables; placeholder: succeed (assume deliverables ready)."""
    return True


def resolve_delivery_method(**context: Any) -> str:
    """
    Read lib_resl_rsn_nm from order_level_deliverables_info for this order_id;
    map to delivery_method, push to XCom (key=delivery_method).
    Mapping: sFTP→ftp, Google→gcp, AWS→aws, Globus→globus.
    """
    ti = context["ti"]
    prepare_data = ti.xcom_pull(task_ids="prepare") or {}
    order_id = (prepare_data.get("order_id") or "").strip()
    if not order_id:
        raise ValueError("resolve_delivery_method: no order_id from prepare")

    hook = PostgresHook(postgres_conn_id=_get_db_conn_id())
    conn = hook.get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                f'SELECT lib_resl_rsn_nm FROM "{ORDER_LEVEL_DELIVERABLES_INFO_TABLE}" WHERE order_id = %s',
                (order_id,),
            )
            row = cur.fetchone()
    finally:
        conn.close()

    raw = (row[0] or "").strip() if row and row[0] else ""
    key = raw.lower().strip() if raw else ""

    if key == "cloud":
        logger.info("resolve_delivery_method: order_id=%s lib_resl_rsn_nm='Cloud' → skipping delivery", order_id)
        raise AirflowSkipException(
            f"resolve_delivery_method: order_id={order_id} lib_resl_rsn_nm='Cloud' — no delivery action; skipping all downstream."
        )

    if key in ("gcp", "globus"):
        logger.info("resolve_delivery_method: order_id=%s lib_resl_rsn_nm=%r → disabled; skipping delivery", order_id, raw)
        raise AirflowSkipException(
            f"resolve_delivery_method: order_id={order_id} lib_resl_rsn_nm={raw!r} — {key} delivery is disabled."
        )

    task_id = LIB_RESL_RSN_NM_TO_DELIVERY_TASK.get(key)
    if not task_id:
        raise ValueError(
            f"resolve_delivery_method: order_id={order_id} lib_resl_rsn_nm={raw!r} is not one of "
            f"sFTP, Google, AWS, Globus (case-insensitive). Fix order_level_deliverables_info.lib_resl_rsn_nm."
        )
    ti.xcom_push(key="delivery_method", value=task_id)
    logger.info("resolve_delivery_method: order_id=%s lib_resl_rsn_nm=%s → delivery_method=%s", order_id, raw, task_id)
    return task_id


# getSampleDetails JSON key -> sample_lib_details column
_SAMPLE_DETAIL_COLUMNS: list[tuple[str, str]] = [
    ("smplId", "smpl_id"),
    ("libId", "lib_id"),
    ("ordSmplNm", "ord_smpl_nm"),
    ("libNm", "lib_nm"),
    ("geneTypeNm", "gene_type_nm"),
    ("libTypeNm", "lib_type_nm"),
    ("libKitNm", "lib_kit_nm"),
    ("applionTypeNm", "applion_type_nm"),
    ("phiPt", "phi_pt"),
    ("idxSeq7", "idx_seq7"),
    ("idxSeq5", "idx_seq5"),
    ("idxCycle", "idx_cycle"),
    ("runTypeNm", "run_type_nm"),
    ("runGropNo", "run_grop_no"),
    ("runScaleNm", "run_scale_nm"),
    ("runCt", "run_ct"),
    ("runDpth", "run_dpth"),
    ("sameLibYn", "same_lib_yn"),
    ("libPrgrStatNm", "lib_prgr_stat_nm"),
    ("lastLibWshId", "last_lib_wsh_id"),
    ("libWshCrtnYn", "lib_wsh_crtn_yn"),
    ("libBiStatNm", "lib_bi_stat_nm"),
    ("libPrenOrdNo", "lib_pren_ord_no"),
]


def _upsert_sample_lib_details(cur: Any, order_id: str, rows: list[dict]) -> None:
    """Upsert getSampleDetails rows into sample_lib_details (keyed order_id, lib_id)."""
    data_cols = [c for _, c in _SAMPLE_DETAIL_COLUMNS]
    all_cols = ["order_id"] + data_cols + ["updated_at"]
    placeholders = ", ".join(["%s"] * len(all_cols))
    col_str = ", ".join(f'"{c}"' for c in all_cols)
    update_str = ", ".join(f'"{c}" = EXCLUDED."{c}"' for c in data_cols + ["updated_at"])
    sql = (
        f'INSERT INTO "{SAMPLE_LIB_DETAILS_TABLE}" ({col_str}) VALUES ({placeholders}) '
        f'ON CONFLICT (order_id, lib_id) DO UPDATE SET {update_str}'
    )
    for r in rows:
        lib_id = (r.get("libId") or "").strip()
        if not lib_id:
            continue
        values: list[Any] = [order_id]
        for api_key, _col in _SAMPLE_DETAIL_COLUMNS:
            v = r.get(api_key)
            values.append(str(v).strip() if v is not None else None)
        values.append(datetime.now(timezone.utc))
        cur.execute(sql, values)


def _write_lane_confirm_status(cur: Any, order_id: str, confirm_samples: dict) -> None:
    """Set sample_sheet_for_delivery.confirm_status per (sample_id, lane) row using
    parse_confirm_lanes output (pass_lanes / fail_lanes are lane numbers per sample).

    parse_confirm_lanes collapses lanes across run directories, so a lane number can
    appear in BOTH pass_lanes and fail_lanes for a multi-run sample. A lane that failed
    in any run means that library is not fully delivered, so an ambiguous lane is marked
    FAIL (the order holds). Fully per-(run_dir, lane) PASS/FAIL resolution requires
    matching confirm.txt demulti_path to sample_sheet run_dir — see the plan's open items.
    """
    cur.execute(
        f'SELECT sample_id, lane FROM "{SAMPLE_SHEET_FOR_DELIVERY_TABLE}" WHERE project = %s',
        (order_id,),
    )
    sheet_rows = cur.fetchall()
    for sample_id, lane in sheet_rows:
        sid = (sample_id or "").strip()
        info = confirm_samples.get(sid)
        if not info:
            continue
        ln = normalize_lane(lane)
        pass_set = {normalize_lane(x) for x in info.get("pass_lanes", [])}
        fail_set = {normalize_lane(x) for x in info.get("fail_lanes", [])}
        if ln in fail_set:
            status = "FAIL"
        elif ln in pass_set:
            status = "PASS"
        else:
            continue
        cur.execute(
            f'UPDATE "{SAMPLE_SHEET_FOR_DELIVERY_TABLE}" SET confirm_status = %s '
            f'WHERE project = %s AND sample_id = %s AND lane = %s',
            (status, order_id, sample_id, lane),
        )


def _load_lane_counts(cur: Any, order_id: str) -> dict[str, dict[str, int]]:
    """Return {sample_id: {'required': distinct (run_dir, lane), 'pass': distinct PASS (run_dir, lane)}}."""
    cur.execute(
        f"""SELECT sample_id,
                   COUNT(DISTINCT run_dir || '|' || COALESCE(lane, '')) AS required_cnt,
                   COUNT(DISTINCT run_dir || '|' || COALESCE(lane, ''))
                       FILTER (WHERE confirm_status = 'PASS') AS pass_cnt
            FROM "{SAMPLE_SHEET_FOR_DELIVERY_TABLE}"
            WHERE project = %s
            GROUP BY sample_id""",
        (order_id,),
    )
    out: dict[str, dict[str, int]] = {}
    for sample_id, required_cnt, pass_cnt in cur.fetchall():
        out[(sample_id or "").strip()] = {
            "required": int(required_cnt or 0),
            "pass": int(pass_cnt or 0),
        }
    return out


# --- WGR Service Group gate ------------------------------------------------------------------
# WGR orders may only be delivered by this research pipeline when the LIMS Service Group is not
# CLIA. That fact is not in the LIMS API or any DB table (verified: 86 text columns / 4 tables
# contain no "CLIA"); it lives only in the per-order OrderInfo.txt that LIMS writes under the
# project root. See docs/wgr-delivery-gating-service-group-species.md.
#
# The gate is fail-closed: anything that is not provably non-CLIA holds the order rather than
# delivering it, because the failure it guards against is leaking clinical data.
ORDER_INFO_FILENAME = "OrderInfo.txt"
#: Held because Service Group could not be determined. Re-checked on every poll, so an order
#: polled before LIMS wrote the file recovers by itself once the file appears.
STATUS_SERVICE_GROUP_HOLD = "service_group_hold"
#: Confirmed clinical. Terminal on purpose — this pipeline must never deliver it, and re-polling
#: would re-read the file forever. Clearing it is a deliberate operator action.
STATUS_CLIA_EXCLUDED = "clia_excluded"

# Owned by order_info_file so the species/Service Group vocabulary lives in exactly one place
# (and stays importable without Airflow). Re-exported here because this module is where the
# poller-side filter reads it.
from order_info_file import HUMAN_SPECIES  # noqa: E402


def _read_order_info_files(order_ids: list[str], ssh_conn_id: str, project_root: str,
                           timeout: int = 120) -> dict[str, str]:
    """Read OrderInfo.txt for many orders over ONE SSH connection.

    A poller runs every 5 minutes, so a fresh TCP+auth handshake per order would hammer the
    login host; run_remote's ``client`` parameter exists for exactly this. Returns
    {order_id: contents}; orders whose file is missing or unreadable are simply absent, which
    the caller treats as UNKNOWN (held).
    """
    from airflow.providers.ssh.hooks.ssh import SSHHook
    from utils import run_remote

    out: dict[str, str] = {}
    hook = SSHHook(ssh_conn_id=ssh_conn_id)
    with hook.get_conn() as client:
        for oid in order_ids:
            path = f"{project_root.rstrip('/')}/{oid}/{ORDER_INFO_FILENAME}"
            try:
                content, rc = run_remote(hook, f"cat {path} 2>/dev/null", timeout=timeout, client=client)
            except Exception as e:  # noqa: BLE001
                logger.warning("_read_order_info_files: read failed for %s (%s): %s", oid, path, e)
                continue
            if rc == 0 and (content or "").strip():
                out[oid] = content
            else:
                logger.info("_read_order_info_files: %s not readable for %s (exit=%s)", path, oid, rc)
    return out


def _wgr_service_group_gate(order_ids: list[str]) -> dict[str, tuple[str, str]]:
    """Classify each order as deliver / clia / unknown from its OrderInfo.txt.

    Returns {order_id: (verdict, reason)} covering every input order — an order whose file could
    not be read is reported UNKNOWN rather than omitted, so the caller can never mistake a read
    failure for a pass.
    """
    from order_info_file import service_group_verdict, UNKNOWN
    from utils.config import get_config_optional

    project_root = (
        get_config_optional("ftp_upload", "project_deliverable_root", "").strip()
        or "/data/shared/Analysis/Project"
    )
    ssh_conn_id = (
        get_config_optional("sample_sheet", "conn_id", "").strip()
        or get_config_optional("sample_sheet", "sge_conn_id", "ssh_remote_server").strip()
        or "ssh_remote_server"
    )

    try:
        contents = _read_order_info_files(order_ids, ssh_conn_id, project_root)
    except Exception as e:  # noqa: BLE001
        # SSH itself is down: hold everything rather than deliver blind.
        logger.warning("_wgr_service_group_gate: SSH unavailable (%s) — holding all %d order(s)", e, len(order_ids))
        return {oid: (UNKNOWN, f"could not reach {ssh_conn_id}: {e}") for oid in order_ids}

    return {
        oid: service_group_verdict(contents.get(oid))
        for oid in order_ids
    }


def _rol_lane_gate(order_id: str) -> bool:
    """Return True if the ROL order may be triggered (all Multiplexing Run libs lane-complete),
    False if it must be held. Side effects: upserts sample_lib_details, writes per-lane
    confirm_status, persists required/pass/lane_complete back to sample_lib_details."""
    from order_scheduler import fetch_sample_details_from_api
    from sqs_file_validation import parse_confirm_lanes
    from utils.config import get_config_optional

    api_key = get_config_optional("active_orders", "api_key", "").strip() or "REPLACE_WITH_YOUR_LIMS_API_KEY"
    project_root = get_config_optional(
        "ftp_upload", "project_deliverable_root", "/data/shared/Analysis/Project"
    ).strip() or "/data/shared/Analysis/Project"
    ssh_conn_id = get_config_optional("sample_sheet", "conn_id", "").strip() \
        or get_config_optional("sample_sheet", "sge_conn_id", "ssh_remote_server").strip() \
        or "ssh_remote_server"

    # 1. getSampleDetails — best-effort refresh. The persisted sample_lib_details
    # table is the source of truth for the decision, so an API error does not hold
    # the order; we proceed with whatever was last persisted (transient-API resilience).
    sample_rows: list[dict] = []
    try:
        raw = fetch_sample_details_from_api(order_id, api_key) or {}
        sample_rows = raw.get("data") or []
    except Exception as e:  # noqa: BLE001
        logger.warning("_rol_lane_gate: getSampleDetails failed for %s: %s — using persisted sample_lib_details", order_id, e)

    # 2. confirm.txt PASS/FAIL per sample (required signal; hold if it cannot be read)
    try:
        confirm = parse_confirm_lanes(order_id, ssh_conn_id, project_root, timeout=120)
        confirm_samples = confirm.get("samples", {})
    except Exception as e:  # noqa: BLE001
        logger.warning("_rol_lane_gate: parse_confirm_lanes failed for %s: %s — holding", order_id, e)
        return False

    hook = PostgresHook(postgres_conn_id=_get_db_conn_id())
    conn = hook.get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(SAMPLE_LIB_DETAILS_DDL)
            conn.commit()
            _upsert_sample_lib_details(cur, order_id, sample_rows)
            _write_lane_confirm_status(cur, order_id, confirm_samples)
            conn.commit()
            lane_counts = _load_lane_counts(cur, order_id)
            # Evaluate from the persisted table (source of truth), not the raw API
            # response — so a refreshed-but-empty or failed API call still uses the
            # last-known sample/library classification.
            cur.execute(
                f'SELECT lib_id, ord_smpl_nm, run_type_nm FROM "{SAMPLE_LIB_DETAILS_TABLE}" WHERE order_id = %s',
                (order_id,),
            )
            sld_rows = [
                {
                    "lib_id": (row[0] or "").strip(),
                    "ord_smpl_nm": (row[1] or "").strip(),
                    "run_type_nm": row[2],
                }
                for row in cur.fetchall()
            ]
            libs = build_libs_for_evaluation(sld_rows, lane_counts)
            result = evaluate_order_lane_completeness(libs)
            for lib in result["libs"]:
                cur.execute(
                    f'UPDATE "{SAMPLE_LIB_DETAILS_TABLE}" '
                    f'SET required_lane_cnt = %s, pass_lane_cnt = %s, lane_complete = %s, updated_at = %s '
                    f'WHERE order_id = %s AND lib_id = %s',
                    (lib["required_lane_cnt"], lib["pass_lane_cnt"], lib["lane_complete"],
                     datetime.now(timezone.utc), order_id, lib["lib_id"]),
                )
            conn.commit()
        logger.info(
            "_rol_lane_gate: order_id=%s mux_libs=%s order_lane_complete=%s",
            order_id, result["multiplexing_lib_count"], result["order_lane_complete"],
        )
        return bool(result["order_lane_complete"])
    finally:
        conn.close()


def _poll_orders_by_app_code(
    app_code: str, *, anly_info_nm: str | None = None, lane_gate: bool = False,
    service_group_gate: bool = False, human_only: bool = False,
) -> list[dict]:
    """Poll order_level_deliverables_info (joined with active_orders) for orders
    with the given app_code and status='ready'. When lane_gate is True (ROL),
    also re-check 'lane_incomplete' orders, run the multiplexing lane gate, and
    hold orders that are not yet lane-complete instead of triggering them.

    Each held/ready ROL order incurs one getSampleDetails API call and one
    confirm.txt SSH read per poll via _rol_lane_gate; on API/SSH errors the
    order is held.

    When human_only is True, orders whose smpl_spe_nm is not the human species are left in
    'ready' and never triggered (same treatment as a non-FTP delivery method).

    When service_group_gate is True (WGR), each candidate order's OrderInfo.txt is read and
    classified: CLIA orders are parked terminally, orders whose Service Group cannot be
    determined are held and re-checked on the next poll (so an order polled before LIMS wrote
    the file recovers on its own), and only provably non-CLIA orders are triggered."""
    import pendulum
    from order_scheduler import ACTIVE_ORDERS_TABLE

    if lane_gate:
        status_clause = "o.status IN ('ready', 'lane_incomplete')"
    elif service_group_gate:
        # Re-check held orders every poll; without this an order held because LIMS had not yet
        # written OrderInfo.txt would never be looked at again and would stall forever.
        status_clause = f"o.status IN ('ready', '{STATUS_SERVICE_GROUP_HOLD}')"
    else:
        status_clause = "o.status = 'ready'"

    hook = PostgresHook(postgres_conn_id=_get_db_conn_id())
    conn = hook.get_conn()
    try:
        with conn.cursor() as cur:
            query = (
                f"""SELECT o.order_id, o.lib_resl_rsn_nm, o.smpl_spe_nm
                FROM "{ORDER_LEVEL_DELIVERABLES_INFO_TABLE}" o
                JOIN "{ACTIVE_ORDERS_TABLE}" a ON a.order_id = o.order_id
                WHERE a.app_code = %s AND {status_clause}"""
            )
            params: list = [app_code]
            if anly_info_nm is not None:
                query += " AND o.anly_info_nm = %s"
                params.append(anly_info_nm)
            query += " ORDER BY o.ready_at ASC"
            cur.execute(query, params)
            rows = cur.fetchall()
    finally:
        conn.close()

    # Only FTP (sFTP) deliveries are auto-triggered by the pollers. Orders whose
    # delivery method resolves to something else (Google/AWS/Globus/Cloud) are left
    # in status='ready' and never trigger a delivery DAG here — matches
    # resolve_delivery_method, which skips/disables non-FTP methods anyway.
    order_ids: list[str] = []
    skipped_non_ftp: list[str] = []
    skipped_non_human: list[str] = []
    for r in rows:
        oid = (r[0] or "").strip() if r else ""
        if not oid:
            continue
        method = LIB_RESL_RSN_NM_TO_DELIVERY_TASK.get((r[1] or "").strip().lower())
        if method != "ftp":
            skipped_non_ftp.append(oid)
            continue
        # Species is order-level in LIMS (smplSpeNm). Non-human orders are left in 'ready' and
        # simply not triggered, exactly like a non-FTP delivery method — never silently dropped.
        if human_only and (r[2] or "").strip() != HUMAN_SPECIES:
            skipped_non_human.append(f"{oid}({(r[2] or '').strip() or 'NULL'})")
            continue
        order_ids.append(oid)
    if skipped_non_ftp:
        logger.info(
            "poll_%s_orders: skipping %d non-FTP order(s) (delivery_method != FTP): %s",
            app_code, len(skipped_non_ftp), skipped_non_ftp,
        )
    if skipped_non_human:
        logger.info(
            "poll_%s_orders: skipping %d non-human order(s) (smpl_spe_nm != %r): %s",
            app_code, len(skipped_non_human), HUMAN_SPECIES, skipped_non_human,
        )

    if not order_ids:
        label = "ready/lane_incomplete" if lane_gate else "ready"
        logger.info("poll_%s_orders: no %s orders found", app_code, label)
        return []

    # Lane gate: partition into trigger-now vs hold (ROL only).
    excluded: list[str] = []
    if lane_gate:
        triggerable: list[str] = []
        held: list[str] = []
        for oid in order_ids:
            try:
                ok = _rol_lane_gate(oid)
            except Exception as e:  # noqa: BLE001
                logger.warning("poll_%s_orders: lane gate error for %s: %s — holding", app_code, oid, e)
                ok = False
            (triggerable if ok else held).append(oid)
    elif service_group_gate:
        from order_info_file import DELIVER, EXCLUDE_CLIA

        triggerable = []
        held = []
        verdicts = _wgr_service_group_gate(order_ids)
        for oid in order_ids:
            verdict, reason = verdicts.get(oid, ("unknown", "no verdict returned"))
            if verdict == DELIVER:
                triggerable.append(oid)
            elif verdict == EXCLUDE_CLIA:
                logger.warning("poll_%s_orders: EXCLUDING %s — %s", app_code, oid, reason)
                excluded.append(oid)
            else:
                logger.info("poll_%s_orders: holding %s — %s", app_code, oid, reason)
                held.append(oid)
    else:
        triggerable = list(order_ids)
        held = []

    hold_status = STATUS_SERVICE_GROUP_HOLD if service_group_gate else "lane_incomplete"

    hook2 = PostgresHook(postgres_conn_id=_get_db_conn_id())
    conn2 = hook2.get_conn()
    try:
        with conn2.cursor() as cur2:
            for oid in triggerable:
                cur2.execute(
                    f'UPDATE "{ORDER_LEVEL_DELIVERABLES_INFO_TABLE}" SET status = %s, updated_at = now() WHERE order_id = %s',
                    ("triggered", oid),
                )
            for oid in held:
                cur2.execute(
                    f'UPDATE "{ORDER_LEVEL_DELIVERABLES_INFO_TABLE}" SET status = %s, updated_at = now() WHERE order_id = %s',
                    (hold_status, oid),
                )
            for oid in excluded:
                cur2.execute(
                    f'UPDATE "{ORDER_LEVEL_DELIVERABLES_INFO_TABLE}" SET status = %s, updated_at = now() WHERE order_id = %s',
                    (STATUS_CLIA_EXCLUDED, oid),
                )
            # Only the lane gate rewinds parsing_status; the service-group hold is re-driven by
            # the poller's own status clause, and rewinding would make the scheduler re-fetch
            # the order from the LIMS API every 5 minutes for nothing.
            if lane_gate:
                for oid in held:
                    cur2.execute(
                        f'UPDATE "{ACTIVE_ORDERS_TABLE}" SET parsing_status = %s WHERE order_id = %s',
                        ("incomplete", oid),
                    )
        conn2.commit()
    finally:
        conn2.close()

    if held:
        logger.info("poll_%s_orders: held %d order(s) (%s): %s", app_code, len(held), hold_status, held)
    if excluded:
        logger.warning(
            "poll_%s_orders: excluded %d CLIA order(s) — not deliverable by this pipeline: %s",
            app_code, len(excluded), excluded,
        )
    if not triggerable:
        return []

    run_date = pendulum.now("America/New_York").format("YYYY-MM-DD")
    items = [{"trigger_run_id": f"{oid}_{run_date}", "conf": {"order_id": oid}} for oid in triggerable]
    logger.info("poll_%s_orders: prepared %d triggers: %s", app_code, len(triggerable), triggerable)
    return items


def poll_rol_orders(**context: Any) -> list[dict]:
    """Poll for ROL orders (app_code='ROL') with the multiplexing lane-completeness gate."""
    return _poll_orders_by_app_code("ROL", lane_gate=True)


def poll_wgs_orders(**context: Any) -> list[dict]:
    """Poll for WGS orders (app_code='WGR', anly_info_nm='[Raw data only] Raw data').

    Two extra gates beyond app_code, both required before delivery:
      * genome is human — order_level_deliverables_info.smpl_spe_nm == 'Homo sapiens(human)';
      * research group is not CLIA — Service Group in the order's OrderInfo.txt.

    See docs/wgr-delivery-gating-service-group-species.md for why Service Group has to come
    from a file on the cluster rather than the LIMS API or the database.
    """
    return _poll_orders_by_app_code(
        "WGR",
        anly_info_nm="[Raw data only] Raw data",
        service_group_gate=True,
        human_only=True,
    )


# ---------------------------------------------------------------------------
# Unified poller — single DB read, classify, trigger appropriate delivery DAG
# ---------------------------------------------------------------------------
ULTIMA_DV_ANLY_INFO_NM = "[Analysis] Ultima DeepVariant"
ILMN_RAW_DATA_ANLY_INFO_NM = "[Raw data only] Raw data"
ILMN_RAW_DATA_PLTFOM_NM = "NovaSeqX"

ORDER_ROUTING_RULES: list[tuple[str, ...]] = [
    # (delivery_dag_id, conf_key, description)
    # Order matters — first match wins.
    # Evaluated by _classify_order below.
]


def _classify_order(
    order_id: str,
    ord_grde_nm: str | None,
    anly_info_nm: str | None,
    app_code: str | None,
    pltfom_nm: str | None,
) -> tuple[str, str] | None:
    """Return (delivery_dag_id, conf_key) or None if unrecognized."""
    if anly_info_nm == ULTIMA_DV_ANLY_INFO_NM:
        return ("ultima_dv_analysis_delivery", "order_number")
    if (ord_grde_nm or "").upper().startswith("FLEX"):
        return ("flex_seq_delivery", "order_id")
    if (pltfom_nm == ILMN_RAW_DATA_PLTFOM_NM
            and anly_info_nm == ILMN_RAW_DATA_ANLY_INFO_NM):
        return ("ILMN_raw_data_only_delivery", "order_id")
    if app_code == "ROL":
        return ("ILMN_raw_data_only_delivery", "order_id")
    return None


def poll_all_orders(**context: Any) -> list[dict]:
    """Unified poller: single DB query, classify each order, return trigger items
    with per-order trigger_dag_id for TriggerDagRunOperator.expand_kwargs.

    NOTE: this unified path does NOT apply the ROL multiplexing lane-completeness
    gate (see _rol_lane_gate / poll_rol_orders). It triggers on status='ready' alone.
    If ROL orders are ever routed through this poller, wire _rol_lane_gate here first
    to avoid premature delivery of multi-lane Multiplexing Run orders.
    """
    import pendulum
    from order_scheduler import ACTIVE_ORDERS_TABLE

    hook = PostgresHook(postgres_conn_id=_get_db_conn_id())
    conn = hook.get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                f"""SELECT o.order_id, o.ord_grde_nm, o.anly_info_nm, a.app_code, o.pltfom_nm
                FROM "{ORDER_LEVEL_DELIVERABLES_INFO_TABLE}" o
                LEFT JOIN "{ACTIVE_ORDERS_TABLE}" a ON a.order_id = o.order_id
                WHERE o.status = 'ready'
                ORDER BY o.ready_at ASC"""
            )
            rows = cur.fetchall()
    finally:
        conn.close()

    classified: list[tuple[str, str, str]] = []  # (order_id, dag_id, conf_key)
    for row in rows:
        oid = (row[0] or "").strip()
        if not oid:
            continue
        result = _classify_order(oid, row[1], row[2], row[3], row[4])
        if result is None:
            logger.warning("poll_all_orders: unrecognized order %s (ord_grde=%s, anly=%s, app=%s, pltfom=%s) — skipped",
                           oid, row[1], row[2], row[3], row[4])
            continue
        classified.append((oid, result[0], result[1]))

    if not classified:
        logger.info("poll_all_orders: no ready orders found")
        return []

    order_ids = [c[0] for c in classified]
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
    items = [
        {
            "trigger_dag_id": dag_id,
            "trigger_run_id": f"{oid}_{run_date}",
            "conf": {conf_key: oid},
        }
        for oid, dag_id, conf_key in classified
    ]
    logger.info("poll_all_orders: prepared %d triggers: %s",
                len(items), [(i["trigger_dag_id"], i["conf"]) for i in items])
    return items
