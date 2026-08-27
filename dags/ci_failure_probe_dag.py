"""CI-only probe DAG: a single task that always fails, used to verify the
DAG-failure notifier posts a Google Chat webhook alert. Not scheduled;
triggered manually by the integration test."""
from __future__ import annotations

import pendulum
from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator


def _raise(**_context):
    raise RuntimeError("CI failure probe: intentional failure to trigger notifier")


with DAG(
    dag_id="ci_failure_probe",
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    tags=["ci", "probe"],
) as dag:
    PythonOperator(
        task_id="always_fail",
        python_callable=_raise,
        retries=0,
    )
