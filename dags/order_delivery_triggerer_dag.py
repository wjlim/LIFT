"""
DEACTIVATED (2026-07-13): superseded by flex_seq_delivery. Ships `is_paused_upon_creation=True`
so it never runs; kept for reference and any legacy trigger path. Do not build new work on it.

Triggerer DAG: run per order when triggered (conf order_id).
Run ID = order_id_YYYY-MM-DD; set by the trigger (order_info_scheduler passes trigger_run_id).
Stored in order_level_deliverables_info.dag_run_id.
Schedule: None (trigger-only); no custom timetable to avoid serialization issues.
1. prepare - read order_id from conf; update order_level_deliverables_info (status, dag_run_id, triggered_dag_id); push to XCom.
2. resolve_fastq_paths - query sample_sheet_for_delivery by order_id, resolve fq1, fq2, libLayout.
3. check_deliverables, resolve_delivery_method, get_worksheet_data - run in parallel after resolve_fastq_paths. get_worksheet_data enriches sample_sheet_for_delivery with smpl_id, lib_id per uniqLibNo (getWorksheetData API); further sample_sheet–level work is done here.
4. prepare_bcl_and_sav_deliverables, prepare_undetermined_deliverables - after check_deliverables; if conf deliverables list includes "bcl"/"undetermined", run corresponding plugin.
4a. collect_fastq_deliverables - after resolve_fastq_paths; collect fq1/fq2 paths from sample_sheet_rows, verify via SSH, push fastq_deliverables to XCom for final deliverables (see plugins/fastq_deliverables.py).
5. parse_confirm_lanes → cat_merge_fastq → SGE jobs (sqs/fastqc/report) → HITL approval → delivery.
6. branch_transfer_method - runs after deliverables_ready_sensor, resolve_delivery_method, get_worksheet_data (one branch per order).
7. aws / gcp / globus / ftp
8. verify_file_sizes
9. notify_google_chat
"""
from __future__ import annotations

import pendulum
from airflow.sdk import DAG
from airflow.providers.standard.operators.hitl import ApprovalOperator
from airflow.providers.standard.operators.python import BranchPythonOperator, PythonOperator

from order_delivery_prepare import (
    _order_delivery_default_args,
    prepare,
    deliverables_ready_sensor_fn,
    resolve_delivery_method,
)
from order_delivery_fastq import (
    resolve_fastq_paths,
    check_deliverables,
    collect_fastq_deliverables,
    get_worksheet_data,
    validate_lib_count_task_fn,
    parse_confirm_lanes_task_fn,
    cat_merge_fastq,
)
from order_delivery_qc import (
    prepare_bcl_and_sav_deliverables,
    prepare_undetermined_deliverables,
    prepare_demux_summary,
    sqs_submit,
    sqs_watch,
    sqs_clean_up,
    fastqc_submit,
    fastqc_watch,
    fastqc_clean_up,
    validate_sqs,
    report_submit,
    report_watch,
    report_clean_up,
    OPERATOR_APPROVAL_BODY,
    upload_report_to_lims_task_fn,
)
from order_delivery_transfer import (
    validate_delivery_info_syntax,
    deliver_ftp,
    deliver_aws,
    deliver_gcp,
    deliver_globus,
    verify_file_sizes,
    notify_google_chat,
)
from order_delivery_flex_seq import update_fast_google_sheet, _fast_gsheet_queue


with DAG(
    dag_id="order_delivery_triggerer",
    default_args=_order_delivery_default_args(),
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    # DEACTIVATED — superseded by flex_seq_delivery. Ships paused so it never runs on
    # (re)creation; an already-registered copy must be paused once in the Airflow UI.
    is_paused_upon_creation=True,
    tags=["order", "triggerer", "delivery", "deactivated"],
) as dag:
    prepare_task = PythonOperator(
        task_id="prepare",
        python_callable=prepare,
    )
    resolve_fastq_paths_task = PythonOperator(
        task_id="resolve_fastq_paths",
        python_callable=resolve_fastq_paths,
    )
    collect_fastq_deliverables_task = PythonOperator(
        task_id="collect_fastq_deliverables",
        python_callable=collect_fastq_deliverables,
    )
    check_deliverables_task = PythonOperator(
        task_id="check_deliverables",
        python_callable=check_deliverables,
    )
    prepare_bcl_and_sav_task = PythonOperator(
        task_id="prepare_bcl_and_sav_deliverables",
        python_callable=prepare_bcl_and_sav_deliverables,
    )
    prepare_undetermined_task = PythonOperator(
        task_id="prepare_undetermined_deliverables",
        python_callable=prepare_undetermined_deliverables,
    )
    prepare_demux_summary_task = PythonOperator(
        task_id="prepare_demux_summary",
        python_callable=prepare_demux_summary,
    )
    parse_confirm_lanes_task = PythonOperator(
        task_id="parse_confirm_lanes",
        python_callable=parse_confirm_lanes_task_fn,
    )
    cat_merge_fastq_task = PythonOperator(
        task_id="cat_merge_fastq",
        python_callable=cat_merge_fastq,
    )
    # SGE tasks: SQS
    sqs_submit_task = PythonOperator(
        task_id="sqs_submit",
        python_callable=sqs_submit,
    )
    sqs_watch_task = PythonOperator(
        task_id="sqs_watch",
        python_callable=sqs_watch,
    )
    sqs_clean_up_task = PythonOperator(
        task_id="sqs_clean_up",
        python_callable=sqs_clean_up,
        trigger_rule="all_done",
    )
    # SGE tasks: FastQC
    fastqc_submit_task = PythonOperator(
        task_id="fastqc_submit",
        python_callable=fastqc_submit,
    )
    fastqc_watch_task = PythonOperator(
        task_id="fastqc_watch",
        python_callable=fastqc_watch,
    )
    fastqc_clean_up_task = PythonOperator(
        task_id="fastqc_clean_up",
        python_callable=fastqc_clean_up,
        trigger_rule="all_done",
    )
    # SQS validation (after SGE)
    validate_sqs_task = PythonOperator(
        task_id="validate_sqs",
        python_callable=validate_sqs,
    )
    # SGE tasks: Report
    report_submit_task = PythonOperator(
        task_id="report_submit",
        python_callable=report_submit,
    )
    report_watch_task = PythonOperator(
        task_id="report_watch",
        python_callable=report_watch,
    )
    report_clean_up_task = PythonOperator(
        task_id="report_clean_up",
        python_callable=report_clean_up,
        trigger_rule="all_done",
    )
    # HITL approval
    operator_approval_task = ApprovalOperator(
        task_id="operator_approval",
        subject="Report Review & Delivery Approval",
        body=OPERATOR_APPROVAL_BODY,
        fail_on_reject=True,
    )
    # LIMS upload
    upload_report_task = PythonOperator(
        task_id="upload_report_to_lims",
        python_callable=upload_report_to_lims_task_fn,
    )
    deliverables_ready_sensor = PythonOperator(
        task_id="deliverables_ready_sensor",
        python_callable=deliverables_ready_sensor_fn,
    )
    resolve_delivery_method_task = PythonOperator(
        task_id="resolve_delivery_method",
        python_callable=resolve_delivery_method,
    )
    get_worksheet_data_task = PythonOperator(
        task_id="get_worksheet_data",
        python_callable=get_worksheet_data,
    )
    validate_lib_count_task = PythonOperator(
        task_id="validate_lib_count",
        python_callable=validate_lib_count_task_fn,
    )
    validate_delivery_info_syntax_task = PythonOperator(
        task_id="validate_delivery_info_syntax",
        python_callable=validate_delivery_info_syntax,
    )
    branch_transfer_method_task = BranchPythonOperator(
        task_id="branch_transfer_method",
        python_callable=lambda **ctx: (ctx["ti"].xcom_pull(task_ids="resolve_delivery_method") or "ftp"),
    )
    aws_task = PythonOperator(
        task_id="aws",
        python_callable=deliver_aws,
    )
    gcp_task = PythonOperator(
        task_id="gcp",
        python_callable=deliver_gcp,
    )
    globus_task = PythonOperator(
        task_id="globus",
        python_callable=deliver_globus,
    )
    ftp_task = PythonOperator(
        task_id="ftp",
        python_callable=deliver_ftp,
    )
    verify_task = PythonOperator(
        task_id="verify_file_sizes",
        python_callable=verify_file_sizes,
        trigger_rule="none_failed_min_one_success",
    )
    notify_google_chat_task = PythonOperator(
        task_id="notify_google_chat",
        python_callable=notify_google_chat,
        trigger_rule="none_failed_min_one_success",
    )
    update_fast_gsheet_task = PythonOperator(
        task_id="update_fast_google_sheet",
        python_callable=update_fast_google_sheet,
        trigger_rule="none_failed_min_one_success",
        queue=_fast_gsheet_queue(),
    )

    # === Dependencies ===
    prepare_task >> resolve_fastq_paths_task
    resolve_fastq_paths_task >> collect_fastq_deliverables_task
    resolve_fastq_paths_task >> get_worksheet_data_task >> validate_lib_count_task >> check_deliverables_task
    resolve_fastq_paths_task >> resolve_delivery_method_task >> validate_delivery_info_syntax_task

    # Deliverable prep (parallel, after check_deliverables)
    check_deliverables_task >> [prepare_bcl_and_sav_task, prepare_undetermined_task, prepare_demux_summary_task]

    # confirm.txt → cat-merge → SGE jobs (parallel)
    check_deliverables_task >> parse_confirm_lanes_task >> cat_merge_fastq_task
    cat_merge_fastq_task >> [sqs_submit_task, fastqc_submit_task]

    # SGE chains
    sqs_submit_task >> sqs_watch_task >> validate_sqs_task
    fastqc_submit_task >> fastqc_watch_task

    # Report depends on FastQC + validate_sqs
    [fastqc_watch_task, validate_sqs_task] >> report_submit_task >> report_watch_task

    # HITL approval after report
    report_watch_task >> operator_approval_task >> upload_report_task

    # SGE cleanups after upload (or skip)
    upload_report_task >> [sqs_clean_up_task, fastqc_clean_up_task, report_clean_up_task]

    # Deliverables ready after cleanups + deliverable prep tasks
    [sqs_clean_up_task, fastqc_clean_up_task, report_clean_up_task, prepare_bcl_and_sav_task, prepare_undetermined_task, prepare_demux_summary_task] >> deliverables_ready_sensor

    # Transfer
    [deliverables_ready_sensor, validate_delivery_info_syntax_task, get_worksheet_data_task, collect_fastq_deliverables_task] >> branch_transfer_method_task
    branch_transfer_method_task >> [aws_task, gcp_task, globus_task, ftp_task] >> verify_task >> notify_google_chat_task >> update_fast_gsheet_task
