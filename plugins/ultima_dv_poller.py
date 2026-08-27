"""
Ultima DeepVariant order poller task callable.

DB access: reads/writes order_level_deliverables_info.
Polls for orders where anly_info_nm = '[Analysis] Ultima DeepVariant' and status = 'ready'.

Used by:
  - dags/ultima_dv_poller_dag.py
"""
from __future__ import annotations

import logging
from typing import Any

from airflow.providers.postgres.hooks.postgres import PostgresHook

from order_delivery_common import (
    ORDER_LEVEL_DELIVERABLES_INFO_TABLE,
    _get_db_conn_id,
)

logger = logging.getLogger(__name__)

ULTIMA_DV_ANL_INFO_NM = "[Analysis] Ultima DeepVariant"


def poll_ultima_dv_orders(**context: Any) -> list[dict]:
    """
    Poll order_level_deliverables_info for orders where
    anly_info_nm = '[Analysis] Ultima DeepVariant' and status = 'ready'.

    For each found order: UPDATE status = 'triggered', return trigger items
    for TriggerDagRunOperator.
    """
    import pendulum

    hook = PostgresHook(postgres_conn_id=_get_db_conn_id())
    conn = hook.get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                f"""SELECT order_id FROM "{ORDER_LEVEL_DELIVERABLES_INFO_TABLE}"
                WHERE anly_info_nm = %s AND status = 'ready'
                ORDER BY ready_at ASC""",
                (ULTIMA_DV_ANL_INFO_NM,),
            )
            order_ids = [(r[0] or "").strip() for r in cur.fetchall() if r and (r[0] or "").strip()]
    finally:
        conn.close()

    if not order_ids:
        logger.info("poll_ultima_dv_orders: no ready Ultima DV orders found")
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
    items = [{"trigger_run_id": f"{oid}_{run_date}", "conf": {"order_number": oid}} for oid in order_ids]
    logger.info("poll_ultima_dv_orders: prepared %d triggers: %s", len(order_ids), order_ids)
    return items
