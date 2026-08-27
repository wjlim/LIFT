"""
Ultima DeepVariant analysis + delivery DAG.

Triggered by ULTIMA_DV_ASSET (emitted by ultima_dv_poller when
order_level_deliverables_info.anly_info_nm = '[Analysis] Ultima DeepVariant').
Can also be triggered manually via conf: {"order_number": "AN00000001"}.

Pipeline:
    parse_order_info
        → get_sample_list
        → deploy_cap_script
        → [per sample] samtools_pipeline_one → upload_one_sample → start_dv_one
        → collect_run_info
        → monitor_dv_runs
        → check_deliverables
        → download_results
        → verify_file_sizes
        → delete_s3_data
        → resolve_ultima_dv_delivery_method
        → validate_ultima_dv_delivery_info
        → branch_transfer_method
            ├── ftp
            ├── aws
            ├── gcp
            └── globus
        → verify_ultima_dv_delivery
        → notify_ultima_dv_complete
"""
from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.models.xcom_arg import XComArg
from airflow.providers.standard.operators.python import BranchPythonOperator, PythonOperator
from airflow.sdk import DAG

from ultima_dv_tasks import (
    _default_args,
    _parse_order_info,
    _get_sample_list,
    _deploy_cap_script,
    _samtools_pipeline_one,
    _upload_one_sample,
    _start_dv_one,
    _collect_run_info,
    _monitor_dv_runs,
    _check_deliverables,
    _download_results,
    _verify_file_sizes,
    _delete_s3_data,
    resolve_ultima_dv_delivery_method,
    validate_ultima_dv_delivery_info,
    deliver_ultima_dv_ftp,
    deliver_ultima_dv_aws,
    deliver_ultima_dv_gcp,
    deliver_ultima_dv_globus,
    verify_ultima_dv_delivery,
    notify_ultima_dv_complete,
)

with DAG(
    dag_id="ultima_dv_analysis_delivery",
    default_args=_default_args(),
    description="Ultima Genomics DeepVariant analysis + delivery pipeline per order",
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=10,
    tags=["ultima", "healthomics", "analysis", "deepvariant", "delivery"],
) as dag:

    t_parse = PythonOperator(
        task_id="parse_order_info",
        python_callable=_parse_order_info,
        execution_timeout=timedelta(minutes=10),
    )

    t_get_samples = PythonOperator(
        task_id="get_sample_list",
        python_callable=_get_sample_list,
        execution_timeout=timedelta(minutes=5),
    )

    t_deploy_cap = PythonOperator(
        task_id="deploy_cap_script",
        python_callable=_deploy_cap_script,
        execution_timeout=timedelta(minutes=10),
    )

    t_samtools_one = PythonOperator.partial(
        task_id="samtools_pipeline_one",
        python_callable=_samtools_pipeline_one,
        execution_timeout=timedelta(hours=12),
        retries=1,
    ).expand(op_kwargs=XComArg(t_get_samples))

    t_upload_one = PythonOperator.partial(
        task_id="upload_one_sample",
        python_callable=_upload_one_sample,
        execution_timeout=timedelta(hours=6),
        retries=2,
    ).expand(op_kwargs=XComArg(t_get_samples))

    t_start_one = PythonOperator.partial(
        task_id="start_dv_one",
        python_callable=_start_dv_one,
        execution_timeout=timedelta(minutes=15),
        retries=2,
    ).expand(op_kwargs=XComArg(t_get_samples))

    t_collect_run_info = PythonOperator(
        task_id="collect_run_info",
        python_callable=_collect_run_info,
        execution_timeout=timedelta(minutes=5),
    )

    t_monitor = PythonOperator(
        task_id="monitor_dv_runs",
        python_callable=_monitor_dv_runs,
        execution_timeout=timedelta(hours=25),
    )

    t_check = PythonOperator(
        task_id="check_deliverables",
        python_callable=_check_deliverables,
        execution_timeout=timedelta(minutes=30),
        retries=2,
    )

    t_download = PythonOperator(
        task_id="download_results",
        python_callable=_download_results,
        execution_timeout=timedelta(hours=6),
        retries=1,
    )

    t_verify_s3 = PythonOperator(
        task_id="verify_file_sizes",
        python_callable=_verify_file_sizes,
        execution_timeout=timedelta(hours=2),
    )

    t_delete = PythonOperator(
        task_id="delete_s3_data",
        python_callable=_delete_s3_data,
        execution_timeout=timedelta(hours=1),
        retries=2,
    )

    t_resolve_delivery = PythonOperator(
        task_id="resolve_ultima_dv_delivery_method",
        python_callable=resolve_ultima_dv_delivery_method,
        execution_timeout=timedelta(minutes=5),
    )

    t_validate_delivery = PythonOperator(
        task_id="validate_ultima_dv_delivery_info",
        python_callable=validate_ultima_dv_delivery_info,
        execution_timeout=timedelta(minutes=5),
    )

    t_branch = BranchPythonOperator(
        task_id="branch_transfer_method",
        python_callable=lambda **ctx: ctx["ti"].xcom_pull(task_ids="resolve_ultima_dv_delivery_method") or "ftp",
    )

    t_ftp = PythonOperator(
        task_id="ftp",
        python_callable=deliver_ultima_dv_ftp,
        execution_timeout=timedelta(hours=6),
        retries=1,
    )

    t_aws = PythonOperator(
        task_id="aws",
        python_callable=deliver_ultima_dv_aws,
        execution_timeout=timedelta(hours=6),
        retries=1,
    )

    t_gcp = PythonOperator(
        task_id="gcp",
        python_callable=deliver_ultima_dv_gcp,
        execution_timeout=timedelta(hours=6),
        retries=1,
    )

    t_globus = PythonOperator(
        task_id="globus",
        python_callable=deliver_ultima_dv_globus,
        execution_timeout=timedelta(hours=6),
        retries=1,
    )

    t_verify_delivery = PythonOperator(
        task_id="verify_ultima_dv_delivery",
        python_callable=verify_ultima_dv_delivery,
        execution_timeout=timedelta(minutes=30),
        trigger_rule="none_failed_min_one_success",
    )

    t_notify = PythonOperator(
        task_id="notify_ultima_dv_complete",
        python_callable=notify_ultima_dv_complete,
        execution_timeout=timedelta(minutes=5),
        trigger_rule="none_failed_min_one_success",
    )

    # === Dependencies ===
    (
        t_parse
        >> t_get_samples
        >> t_deploy_cap
        >> t_samtools_one
        >> t_upload_one
        >> t_start_one
        >> t_collect_run_info
        >> t_monitor
        >> t_check
        >> t_download
        >> t_verify_s3
        >> t_delete
        >> t_resolve_delivery
        >> t_validate_delivery
        >> t_branch
        >> [t_ftp, t_aws, t_gcp, t_globus]
        >> t_verify_delivery
        >> t_notify
    )
