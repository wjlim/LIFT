"""
Fast-seq poller DAG: runs every 5 minutes, polls order_level_deliverables_info
for FLEX-family orders with status='ready', and triggers flex_seq_delivery
with run_id={order_id}_{date}.
"""
from __future__ import annotations

import pendulum
from airflow.models.xcom_arg import XComArg
from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator

from order_delivery_flex_seq import poll_flex_seq_orders

with DAG(
    dag_id="flex_seq_poller",
    schedule="*/5 * * * *",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    tags=["flex-seq", "poller"],
) as dag:
    poll_task = PythonOperator(
        task_id="poll_flex_seq_orders",
        python_callable=poll_flex_seq_orders,
    )
    trigger_task = TriggerDagRunOperator.partial(
        task_id="trigger_delivery",
        trigger_dag_id="flex_seq_delivery",
        wait_for_completion=False,
        reset_dag_run=False,
        skip_when_already_exists=True,
    ).expand_kwargs(XComArg(poll_task))

    poll_task >> trigger_task
