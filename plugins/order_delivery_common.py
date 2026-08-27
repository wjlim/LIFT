"""
Shared constants, DDLs, and config helpers for order delivery DAGs.

No task callables here — only data definitions and lightweight helpers
that can be imported by any delivery plugin without side-effects.
"""
from __future__ import annotations

import logging
import os
from datetime import datetime, timedelta, timezone

from airflow.sdk import Asset
from airflow.sdk.bases.hook import BaseHook

from utils.config import get_config_optional

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Asset
# ---------------------------------------------------------------------------

FLEX_SEQ_ASSET = Asset("flex_seq_order_ready")
ROL_ORDER_ASSET = Asset("rol_order_ready")
WGS_ORDER_ASSET = Asset("wgs_order_ready")
ULTIMA_DV_ASSET = Asset("ultima_dv_order_ready")

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

ORDER_LEVEL_DELIVERABLES_INFO_TABLE = "order_level_deliverables_info"
# Table populated by order_info_scheduler sync_sample_sheet_for_delivery; triggerer reads rows by project (order_id).
SAMPLE_SHEET_FOR_DELIVERY_TABLE = "sample_sheet_for_delivery"

GCHAT_WEBHOOK_CONN_ID = os.environ.get("LIFT_FAST_DELIVER_GCHAT_WEBHOOK_CONN_ID", "gchat_webhook")

SAMPLE_SHEET_FOR_DELIVERY_DDL = f"""
CREATE TABLE IF NOT EXISTS "{SAMPLE_SHEET_FOR_DELIVERY_TABLE}" (
    run_dir           VARCHAR(512) NOT NULL,
    source_file       VARCHAR(1024) NOT NULL,
    dir_num           INTEGER NOT NULL,
    fcid              VARCHAR(64),
    lane              VARCHAR(32),
    sample_id         VARCHAR(255),
    sample_ref        VARCHAR(255),
    index_seq         VARCHAR(255),
    description       VARCHAR(512),
    control           VARCHAR(32),
    recipe            VARCHAR(128),
    operator          VARCHAR(128),
    project           VARCHAR(255),
    library_type      VARCHAR(128),
    species           VARCHAR(255),
    application_type  VARCHAR(128),
    order_grade       VARCHAR(128),
    run_scale         VARCHAR(128),
    unique_key        VARCHAR(255) NOT NULL PRIMARY KEY,
    sex               VARCHAR(32),
    smpl_id           VARCHAR(255) NULL,
    lib_id            VARCHAR(255) NULL,
    fq1               VARCHAR(1024) NULL,
    fq2               VARCHAR(1024) NULL,
    library_layout    VARCHAR(32) NULL,
    confirm_status    VARCHAR(32) NULL,
    qc_confirm_status VARCHAR(32) NULL,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now()
)
"""

SAMPLE_SHEET_FOR_DELIVERY_MIGRATION_SQL = f"""
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_name = '{SAMPLE_SHEET_FOR_DELIVERY_TABLE}' AND column_name = 'qc_confirm_status'
    ) THEN
        ALTER TABLE "{SAMPLE_SHEET_FOR_DELIVERY_TABLE}" ADD COLUMN qc_confirm_status VARCHAR(32);
    END IF;
END $$;
"""

# DDL aligned with order_info_scheduler_dag; ensure table exists when triggerer runs (e.g. manual trigger before scheduler).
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

# ---------------------------------------------------------------------------
# Config helpers
# ---------------------------------------------------------------------------


def _get_db_conn_id() -> str:
    return get_config_optional("database", "connection_id", "prod_db_conn").strip() or "prod_db_conn"


def _get_sample_sheet_conn_id() -> str:
    return get_config_optional("sample_sheet", "conn_id", "ssh_remote_server").strip() or "ssh_remote_server"


def _get_report_transfer_conn_id() -> str:
    """SSH connection for the LIMS report physical copy + upload API.

    The report file must land under /data/Reports on lims02 (the host that shares that
    dir with the LIMS backend). ssh_remote_server was moved off lims02 to the faster
    lims01 (which does NOT host /data/Reports), so the report cp/upload has its own
    connection, report_transfer_server, still pointed at lims02. Overridable via
    LIFT_REPORT_TRANSFER_CONN_ID.
    """
    return get_config_optional("report", "transfer_conn_id", "report_transfer_server").strip() or "report_transfer_server"


def _get_sample_sheet_retention_days() -> int:
    return int(get_config_optional("sample_sheet", "retention_days", "90").strip() or "90")


def _get_airflow_base_url() -> str:
    """Base URL for Airflow UI (e.g. for links in notifications)."""
    return (
        get_config_optional("airflow", "api_base_url", "").strip()
        or os.environ.get("AIRFLOW_WEBSERVER_BASE_URL", "").strip()
        or os.environ.get("AIRFLOW__WEBSERVER__BASE_URL", "").strip()
    ).rstrip("/")


def _get_gchat_webhook_url(conn_id: str = GCHAT_WEBHOOK_CONN_ID) -> str:
    """Return the Google Chat webhook URL from the given Airflow connection (HTTP).
    Returns empty string if the connection does not exist (e.g. dev/CI)."""
    try:
        conn = BaseHook.get_connection(conn_id)
    except Exception:
        return ""
    if conn.host and conn.host.strip().lower().startswith("http"):
        return conn.host.strip()
    scheme = (conn.schema or "https").strip() or "https"
    host = (conn.host or "").strip()
    path = (getattr(conn, "path", None) or "").strip()
    if not host:
        return ""
    base = f"{scheme}://{host}"
    if path:
        base = base.rstrip("/") + "/" + path.lstrip("/")
    return base


# ---------------------------------------------------------------------------
# LIMS order-completion / delivery test-period freeze
# ---------------------------------------------------------------------------
# createAnalysisWork registers the report AND completes the order in a single transaction
# (docs/API_spec.md), and no separate completion endpoint exists — so completion cannot be
# suppressed on its own. During the test period we suppress the whole call and perform only the
# physical copy (see upload_report_to_lims(dry_run=True)), which still exercises the report path,
# host routing, permissions and filename against production without completing any order.
# The same window also freezes the ILMN/ROL sFTP customer transfer (see delivery_frozen).
# Bounds are INCLUSIVE dates in UTC, overridable via .env; both bounds empty disables the freeze.
_LIMS_FREEZE_START_DEFAULT = "2026-08-18"
_LIMS_FREEZE_END_DEFAULT = "2026-08-28"


def _lims_completion_frozen(now: datetime | None = None) -> bool:
    """True when `now` (UTC) falls inside the LIMS order-completion freeze window.

    The window is [START 00:00:00, END 23:59:59.999999] UTC — both bounds are inclusive dates.
    Raises rather than defaulting to "not frozen" for any misconfiguration: a freeze that
    silently lapses would complete real orders during the test period.
    Both bounds empty is the documented way to disable the freeze; exactly one empty is an error.
    """
    start_raw = os.environ.get("LIFT_LIMS_COMPLETION_FREEZE_START", _LIMS_FREEZE_START_DEFAULT).strip()
    end_raw = os.environ.get("LIFT_LIMS_COMPLETION_FREEZE_END", _LIMS_FREEZE_END_DEFAULT).strip()
    # Both empty: freeze explicitly disabled — the only silent path.
    if not start_raw and not end_raw:
        return False
    # Exactly one empty: half-finished edit — raise so the misconfiguration is visible.
    if not start_raw or not end_raw:
        raise ValueError(
            "invalid LIMS completion freeze window: "
            f"LIFT_LIMS_COMPLETION_FREEZE_START={start_raw!r}, "
            f"LIFT_LIMS_COMPLETION_FREEZE_END={end_raw!r} (both must be set or both empty)"
        )
    try:
        start = datetime.strptime(start_raw, "%Y-%m-%d").replace(tzinfo=timezone.utc)
        end = datetime.strptime(end_raw, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    except ValueError as exc:
        raise ValueError(
            "invalid LIMS completion freeze window: "
            f"LIFT_LIMS_COMPLETION_FREEZE_START={start_raw!r}, "
            f"LIFT_LIMS_COMPLETION_FREEZE_END={end_raw!r} (expected YYYY-MM-DD)"
        ) from exc
    # Inverted bounds: transposition typo that would silently disable the freeze.
    if end < start:
        raise ValueError(
            "invalid LIMS completion freeze window: "
            f"LIFT_LIMS_COMPLETION_FREEZE_START={start_raw!r}, "
            f"LIFT_LIMS_COMPLETION_FREEZE_END={end_raw!r} (end precedes start)"
        )
    current = now or datetime.now(timezone.utc)
    return start <= current < end + timedelta(days=1)


def delivery_frozen(order_id: str, now: datetime | None = None) -> bool:
    """True when the test-period freeze suppresses outward delivery for this order.

    CI_ orders are exempt so integration tests keep delivering during the window.
    An empty/unknown order_id is treated as a real order (fail-closed).
    """
    return not (order_id or "").startswith("CI_") and _lims_completion_frozen(now)
