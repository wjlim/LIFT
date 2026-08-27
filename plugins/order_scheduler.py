"""order_scheduler — pure-Python helpers for active-order API fetch and DB upsert.

No Airflow imports. Depends only on the standard library and psycopg2.
"""
from __future__ import annotations

import json
import ssl
import urllib.request
from datetime import datetime, timezone
from typing import Any

from psycopg2.extras import Json

# ---------------------------------------------------------------------------
# Table names & DDL
# ---------------------------------------------------------------------------

ACTIVE_ORDERS_TABLE = "active_orders"
ACTIVE_ORDERS_DDL = f"""
CREATE TABLE IF NOT EXISTS "{ACTIVE_ORDERS_TABLE}" (
    order_id        VARCHAR(255) NOT NULL PRIMARY KEY,
    app_code        VARCHAR(32),
    parsing_status  VARCHAR(32) NOT NULL DEFAULT 'pending',
    first_seen_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_seen_at    TIMESTAMPTZ NOT NULL DEFAULT now()
)
"""
ACTIVE_ORDERS_MIGRATION_SQL = f"""
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_name = '{ACTIVE_ORDERS_TABLE}' AND column_name = 'app_code'
    ) THEN
        ALTER TABLE "{ACTIVE_ORDERS_TABLE}" ADD COLUMN app_code VARCHAR(32);
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_name = '{ACTIVE_ORDERS_TABLE}' AND column_name = 'parsing_status'
    ) THEN
        ALTER TABLE "{ACTIVE_ORDERS_TABLE}" ADD COLUMN parsing_status VARCHAR(32) NOT NULL DEFAULT 'pending';
    END IF;
END $$;
"""

ORDER_LEVEL_DELIVERABLES_INFO_TABLE = "order_level_deliverables_info"
ORDER_LEVEL_DELIVERABLES_INFO_DDL = f"""
CREATE TABLE IF NOT EXISTS "{ORDER_LEVEL_DELIVERABLES_INFO_TABLE}" (
    order_id          VARCHAR(255) NOT NULL PRIMARY KEY,
    before_ord_no     VARCHAR(255),
    ord_grde_nm       VARCHAR(255),
    ord_grde_cd       VARCHAR(64),
    outsrcng_ord_no   VARCHAR(255),
    cstmr_name        VARCHAR(255),
    pltfom_nm         VARCHAR(255),
    lib_resl_rsn_nm   VARCHAR(255),
    expc_mems         VARCHAR(64),
    cmpl_prearnge_dt  TIMESTAMPTZ,
    bi_tat            TIMESTAMPTZ,
    pilot_yn_nm       VARCHAR(255),
    ord_unt_rpt_nm    VARCHAR(255),
    dataqc_div_nm     VARCHAR(255),
    smpl_spe_nm       VARCHAR(255),
    applion_type_nm   VARCHAR(255),
    lib_kit_nm        VARCHAR(512),
    otd4_m            VARCHAR(64),
    smpl_stat_cd      VARCHAR(64),
    smpl_cnt          INTEGER,
    lib_cnt           INTEGER,
    cancel_cnt        INTEGER,
    resrve_cnt        INTEGER,
    yield_pass_cnt    INTEGER,
    an_lib_cnt        INTEGER,
    cnft_dttm         TIMESTAMPTZ,
    anly_work_user_nm VARCHAR(255),
    plate_stat_flag   VARCHAR(32),
    yield_check_flag  VARCHAR(32),
    anly_work_user_id VARCHAR(255),
    anly_info_nm      VARCHAR(512),
    prfm_unus_cntn    VARCHAR(512),
    cntn              TEXT,
    rlib_completed    INTEGER,
    cstmrId          VARCHAR(255),
    email1            VARCHAR(255),
    delivery_info     VARCHAR(512),
    applion_type_cd   VARCHAR(64),
    bi_comment        TEXT,
    auto_tran_yn      VARCHAR(32),
    lib_info          JSONB,
    status            VARCHAR(64) NOT NULL DEFAULT 'ready',
    dag_run_id        VARCHAR(512),
    triggered_dag_id  VARCHAR(255),
    ready_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now()
)
"""
# cstmrId (and later email1) were added after some deployments already had the table,
# and the CREATE above is IF NOT EXISTS (won't add columns to an existing table). This
# idempotent migration backfills the columns on pre-existing tables so every stack matches
# the schema the delivery code queries (SELECT cstmrId, email1 FROM order_level_deliverables_info).
# email1 is the customer contact email used to build the FTP delivery path.
ORDER_LEVEL_DELIVERABLES_INFO_MIGRATION_SQL = f"""
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_name = '{ORDER_LEVEL_DELIVERABLES_INFO_TABLE}' AND column_name = 'cstmrid'
    ) THEN
        ALTER TABLE "{ORDER_LEVEL_DELIVERABLES_INFO_TABLE}" ADD COLUMN cstmrId VARCHAR(255);
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_name = '{ORDER_LEVEL_DELIVERABLES_INFO_TABLE}' AND column_name = 'email1'
    ) THEN
        ALTER TABLE "{ORDER_LEVEL_DELIVERABLES_INFO_TABLE}" ADD COLUMN email1 VARCHAR(255);
    END IF;
END $$;
"""

R2GO_DETAIL_COLUMNS = [
    ("ordNo", "order_id"),
    ("beforeOrdNo", "before_ord_no"),
    ("ordGrdeNm", "ord_grde_nm"),
    ("ordGrdeCd", "ord_grde_cd"),
    ("outsrcngOrdNo", "outsrcng_ord_no"),
    ("cstmrName", "cstmr_name"),
    ("pltfomNm", "pltfom_nm"),
    ("libReslRsnNm", "lib_resl_rsn_nm"),
    ("expcMems", "expc_mems"),
    ("cmplPrearngeDt", "cmpl_prearnge_dt"),
    ("biTat", "bi_tat"),
    ("pilotYnNm", "pilot_yn_nm"),
    ("ordUntRptNm", "ord_unt_rpt_nm"),
    ("dataqcDivNm", "dataqc_div_nm"),
    ("smplSpeNm", "smpl_spe_nm"),
    ("applionTypeNm", "applion_type_nm"),
    ("libKitNm", "lib_kit_nm"),
    ("otd4M", "otd4_m"),
    ("smplStatCd", "smpl_stat_cd"),
    ("smplCnt", "smpl_cnt"),
    ("libCnt", "lib_cnt"),
    ("cancelCnt", "cancel_cnt"),
    ("resrveCnt", "resrve_cnt"),
    ("yieldPassCnt", "yield_pass_cnt"),
    ("anLibCnt", "an_lib_cnt"),
    ("cnftDttm", "cnft_dttm"),
    ("anlyWorkUserNm", "anly_work_user_nm"),
    ("plateStatFlag", "plate_stat_flag"),
    ("yieldCheckFlag", "yield_check_flag"),
    ("anlyWorkUserId", "anly_work_user_id"),
    ("anlyInfoNm", "anly_info_nm"),
    ("prfmUnusCntn", "prfm_unus_cntn"),
    ("cntn", "cntn"),
    ("rlibCompleted", "rlib_completed"),
    # DB column is lowercase cstmrid: upsert_order_detail quotes every column, so
    # "cstmrId" would demand a case-sensitive mixed-case column that doesn't exist.
    ("cstmrId", "cstmrid"),
    # email1: customer contact email used to build the FTP delivery path (see deliver_ftp).
    ("email1", "email1"),
    ("deliveryInfo", "delivery_info"),
    ("applionTypeCd", "applion_type_cd"),
    ("biComment", "bi_comment"),
    ("autoTranYn", "auto_tran_yn"),
    ("libInfo", "lib_info"),
]

# ---------------------------------------------------------------------------
# API helpers
# ---------------------------------------------------------------------------


def fetch_active_orders_from_api(api_key: str) -> list[dict[str, str]]:
    """Return active orders from the Acme NGS order API."""
    url = "https://api.example.com/api/private/ngsOrd/getAnalysisListOrd"
    payload = json.dumps({"appCode": None}).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=payload,
        headers={
            "accept": "application/json",
            "x-api-key": api_key,
            "Content-Type": "application/json;charset=UTF-8",
        },
        method="POST",
    )
    ctx = ssl.create_default_context()
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    with urllib.request.urlopen(req, timeout=60, context=ctx) as resp:
        raw = json.loads(resp.read().decode())
    data = raw.get("data") or []
    return [
        {"order_id": str(item["ordNo"]).strip(), "app_code": str(item.get("appCode") or "").strip()}
        for item in data if item.get("ordNo")
    ]


def fetch_order_details_from_api(ord_no: str, api_key: str) -> dict | None:
    """Return full order detail from the Acme NGS order API."""
    url = "https://api.example.com/api/private/ngsOrd/getAnalysisListDetails"
    payload = json.dumps({"ordNo": ord_no}).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=payload,
        headers={
            "accept": "application/json",
            "x-api-key": api_key,
            "Content-Type": "application/json;charset=UTF-8",
        },
        method="POST",
    )
    ctx = ssl.create_default_context()
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    with urllib.request.urlopen(req, timeout=30, context=ctx) as resp:
        return json.loads(resp.read().decode())


def fetch_sample_details_from_api(ord_no: str, api_key: str) -> dict | None:
    """Return per-sample/library detail (getSampleDetails) from the Acme NGS order API."""
    url = "https://api.example.com/api/private/ngsOrd/getSampleDetails"
    payload = json.dumps({"ordNo": ord_no}).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=payload,
        headers={
            "accept": "application/json",
            "x-api-key": api_key,
            "Content-Type": "application/json;charset=UTF-8",
        },
        method="POST",
    )
    ctx = ssl.create_default_context()
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    with urllib.request.urlopen(req, timeout=30, context=ctx) as resp:
        return json.loads(resp.read().decode())


# ---------------------------------------------------------------------------
# DB helpers
# ---------------------------------------------------------------------------


def set_parsing_status(conn: Any, order_ids: list[str], status: str) -> None:
    """UPDATE parsing_status for each order_id in *order_ids*."""
    if not order_ids:
        return
    with conn.cursor() as cur:
        for oid in order_ids:
            cur.execute(
                f'UPDATE "{ACTIVE_ORDERS_TABLE}" SET parsing_status = %s WHERE order_id = %s',
                (status, oid),
            )
    conn.commit()


def build_order_detail_row(detail: dict[str, Any], ord_no: str) -> tuple[list[str], list[Any]]:
    """Build (columns, values) lists for upserting into order_level_deliverables_info."""
    columns = ["order_id"]
    values: list[Any] = [ord_no]
    for api_key, col_name in R2GO_DETAIL_COLUMNS:
        if col_name == "order_id":
            continue
        columns.append(col_name)
        val = detail.get(api_key)
        if val is None:
            values.append(None)
        elif isinstance(val, (dict, list)):
            values.append(Json(val))
        elif isinstance(val, (int, float)):
            values.append(int(val) if isinstance(val, float) and val == int(val) else val)
        else:
            values.append(str(val) if val is not None else None)
    columns.extend(["status", "updated_at"])
    values.extend(["ready", datetime.now(timezone.utc)])
    return columns, values


def upsert_order_detail(cur: Any, detail: dict[str, Any], ord_no: str) -> None:
    """INSERT … ON CONFLICT DO UPDATE for one order into order_level_deliverables_info."""
    columns, values = build_order_detail_row(detail, ord_no)
    placeholders = ", ".join("%s" for _ in values)
    cols_str = ", ".join(f'"{c}"' for c in columns)
    updates = ", ".join(f'"{c}" = EXCLUDED."{c}"' for c in columns if c not in ("order_id", "status"))
    sql = f'INSERT INTO "{ORDER_LEVEL_DELIVERABLES_INFO_TABLE}" ({cols_str}) VALUES ({placeholders}) ON CONFLICT (order_id) DO UPDATE SET {updates}'
    cur.execute(sql, values)
