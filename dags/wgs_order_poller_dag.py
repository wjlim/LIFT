"""
WGS order poller DAG: runs every 5 minutes, polls order_level_deliverables_info
(joined with active_orders) for orders with app_code='WGR' and
anly_info_nm='[Raw data only] Raw data' with status='ready', and triggers
WGS_raw_data_delivery with run_id={order_id}_{date}.

Only orders whose delivery method resolves to FTP (lib_resl_rsn_nm='sFTP') are
triggered; other delivery methods are left in status='ready' (see
_poll_orders_by_app_code).
"""
from __future__ import annotations

import pendulum
from airflow.models.xcom_arg import XComArg
from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator

from order_delivery_prepare import poll_wgs_orders

with DAG(
    dag_id="wgs_order_poller",
    schedule="*/5 * * * *",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    tags=["wgs", "poller"],
) as dag:
    poll_task = PythonOperator(
        task_id="poll_wgs_orders",
        python_callable=poll_wgs_orders,
    )
    trigger_task = TriggerDagRunOperator.partial(
        task_id="trigger_delivery",
        trigger_dag_id="WGS_raw_data_delivery",
        wait_for_completion=False,
        reset_dag_run=False,
        skip_when_already_exists=True,
    ).expand_kwargs(XComArg(poll_task))

    poll_task >> trigger_task
