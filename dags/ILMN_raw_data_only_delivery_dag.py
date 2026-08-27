"""
Illumina raw-data-only delivery DAG: triggered by order_poller for any order where
pltfom_nm='NovaSeqX', anly_info_nm='[Raw data only] Raw data', and ord_grde_nm
does NOT start with 'FLEX'; also triggered by rol_order_poller (sFTP ROL orders).

Mirrors WGS_raw_data_delivery minus the WGS-QC gate: demux confirm alone gates the
merge/transfer (parse_confirm_lanes -> cat_merge_fastq; no wgs_qc_check /
validate_qc_lib_count). Delivery is not gated by the report chain or by any HITL;
the only HITL sits at the end, in front of the LIMS submission.

Test-period freeze: the ftp task runs deliver_ftp(honor_completion_freeze=True), so
inside the shared LIFT_LIMS_COMPLETION_FREEZE window real orders are NOT transferred
(CI_ orders are exempt) — the skip cascades so verify/notify/HITL/LIMS-submit all
skip too. After the window, clear the held ftp task instances to deliver and resume
the tail. submit_report_to_lims additionally honors the freeze itself (dry-run cp +
skip), covering manual re-runs of the submit task alone.

Task graph:
  prepare
    └─▶ resolve_fastq_paths
           ├─▶ collect_fastq_deliverables
           ├─▶ get_worksheet_data → validate_lib_count → check_deliverables
           │     ├─▶ prepare_bcl_and_sav_deliverables ─┐
           │     ├─▶ prepare_undetermined_deliverables ─┼─▶ deliverables_ready_sensor
           │     ├─▶ prepare_demux_summary ─────────────┘
           │     └─▶ parse_confirm_lanes → cat_merge_fastq
           │           ├─▶ sqs_submit → sqs_watch → validate_sqs
           │           └─▶ fastqc_submit → fastqc_watch
           │                 └─▶ [fastqc+validate_sqs] → report_submit → report_watch
           └─▶ resolve_delivery_method → validate_delivery_info_syntax
  [deliverables_ready_sensor + validate_delivery_info_syntax + get_worksheet_data
   + collect_fastq_deliverables + cat_merge_fastq]
    └─▶ branch_transfer_method → [aws|gcp|globus|ftp] → verify_file_sizes → notify_google_chat
  [notify_google_chat + report_watch]
    └─▶ lims_upload_approval (HITL) → submit_report_to_lims

The report chain gates ONLY the LIMS branch, never delivery. There are no SGE clean_up
tasks — submit_report_to_lims must find the report zip in report_submit's run_dir, so
workspaces under /data/shared/Analysis/BI/tmp are intentionally left in place
(mirrors WGS_raw_data_delivery).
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
    fastqc_submit,
    fastqc_watch,
    validate_sqs,
    report_submit,
    report_watch,
    LIMS_UPLOAD_APPROVAL_BODY,
    submit_report_to_lims_task_fn,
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


with DAG(
    dag_id="ILMN_raw_data_only_delivery",
    default_args=_order_delivery_default_args(),
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    tags=["illumina", "raw_data", "delivery"],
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
    sqs_submit_task = PythonOperator(
        task_id="sqs_submit",
        python_callable=sqs_submit,
    )
    sqs_watch_task = PythonOperator(
        task_id="sqs_watch",
        python_callable=sqs_watch,
    )
    fastqc_submit_task = PythonOperator(
        task_id="fastqc_submit",
        python_callable=fastqc_submit,
    )
    fastqc_watch_task = PythonOperator(
        task_id="fastqc_watch",
        python_callable=fastqc_watch,
    )
    validate_sqs_task = PythonOperator(
        task_id="validate_sqs",
        python_callable=validate_sqs,
    )
    report_submit_task = PythonOperator(
        task_id="report_submit",
        python_callable=report_submit,
    )
    report_watch_task = PythonOperator(
        task_id="report_watch",
        python_callable=report_watch,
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
        # Test-period freeze applies to THIS DAG's sFTP transfer only — other DAGs call
        # deliver_ftp without the flag and are unaffected. CI_ orders are exempt inside.
        op_kwargs={"honor_completion_freeze": True},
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
    lims_upload_approval_task = ApprovalOperator(
        task_id="lims_upload_approval",
        subject="ROL delivery complete — approve LIMS report upload & order completion?",
        body=LIMS_UPLOAD_APPROVAL_BODY,
        fail_on_reject=True,
    )
    submit_report_task = PythonOperator(
        task_id="submit_report_to_lims",
        python_callable=submit_report_to_lims_task_fn,
    )

    # === Dependencies ===
    prepare_task >> resolve_fastq_paths_task
    resolve_fastq_paths_task >> collect_fastq_deliverables_task
    resolve_fastq_paths_task >> get_worksheet_data_task >> validate_lib_count_task >> check_deliverables_task
    resolve_fastq_paths_task >> resolve_delivery_method_task >> validate_delivery_info_syntax_task

    check_deliverables_task >> [prepare_bcl_and_sav_task, prepare_undetermined_task, prepare_demux_summary_task]

    # Demux-confirm gate only (no WGS-QC): cat_merge merges samples strictly PASS on
    # confirm_status, which parse_confirm_lanes writes.
    check_deliverables_task >> parse_confirm_lanes_task >> cat_merge_fastq_task
    cat_merge_fastq_task >> [sqs_submit_task, fastqc_submit_task]

    sqs_submit_task >> sqs_watch_task >> validate_sqs_task
    fastqc_submit_task >> fastqc_watch_task

    [fastqc_watch_task, validate_sqs_task] >> report_submit_task >> report_watch_task

    # The report chain deliberately does NOT gate delivery: the sensor depends on the
    # prepare_* tasks alone, so a report failure skips the LIMS branch but still delivers.
    [prepare_bcl_and_sav_task, prepare_undetermined_task, prepare_demux_summary_task] >> deliverables_ready_sensor

    # Delivery must wait for cat_merge_fastq: deliver_ftp/aws/globus read its
    # prepared_fastq_files XCom as the primary source. The clean_up tasks that used to
    # enforce this ordering are gone, so without this edge the delivery branch (gated only
    # on the fast prepare_* sensor) races ahead of the ~30-min merge, reads an empty XCom,
    # and silently falls back to delivering the RAW per-lane fastq (same race as WGS 78556af).
    [deliverables_ready_sensor, validate_delivery_info_syntax_task, get_worksheet_data_task, collect_fastq_deliverables_task, cat_merge_fastq_task] >> branch_transfer_method_task
    branch_transfer_method_task >> [aws_task, gcp_task, globus_task, ftp_task] >> verify_task >> notify_google_chat_task

    # LIMS submission needs both a successful delivery notification and a successful report.
    [notify_google_chat_task, report_watch_task] >> lims_upload_approval_task >> submit_report_task
