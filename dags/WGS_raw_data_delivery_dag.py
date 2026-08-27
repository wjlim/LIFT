"""
WGS raw-data delivery DAG: triggered by wgs_order_poller for WGS orders
(active_orders.app_code='WGR', anly_info_nm='[Raw data only] Raw data').

Mirrors ILMN_raw_data_only_delivery but adds a WGS-QC gate and a HITL gate
at the end for LIMS report upload and order completion (no HITL on delivery):
  - wgs_qc_check parses the WGS-QC confirm.txt and writes qc_confirm_status.
  - validate_qc_lib_count re-checks the PASS+PASS lib count vs yield_pass_cnt.
  - cat_merge_fastq merges ONLY samples strictly PASS on BOTH demux
    (confirm_status) and WGS-QC (qc_confirm_status).
  - collect_fastq_deliverables (use_merged_fastq=True) republishes those merged
    files as fastq_deliverables, so every delivery method ships the merged data
    rather than the raw per-lane fq1/fq2 from the sample sheet.

Unlike the other delivery DAGs, collect_fastq_deliverables here hangs off
cat_merge_fastq instead of resolve_fastq_paths — that ordering edge is what makes
reading the merge output safe, so do not detach it while use_merged_fastq is set.

Task graph:
  prepare
    └─▶ resolve_fastq_paths
           ├─▶ get_worksheet_data → validate_lib_count → check_deliverables
           │     ├─▶ prepare_bcl_and_sav_deliverables ─┐
           │     ├─▶ prepare_undetermined_deliverables ─┼─▶ deliverables_ready_sensor
           │     ├─▶ prepare_demux_summary ─────────────┘
           │     ├─▶ wgs_qc_check ─────┐
           │     └─▶ parse_confirm_lanes ─┴─▶ validate_qc_lib_count → cat_merge_fastq
           │           ├─▶ collect_fastq_deliverables
           │           ├─▶ sqs_submit → sqs_watch → validate_sqs
           │           └─▶ fastqc_submit → fastqc_watch
           │                 └─▶ [fastqc+validate_sqs] → report_submit → report_watch
           └─▶ resolve_delivery_method → validate_delivery_info_syntax
  [deliverables_ready_sensor + validate_delivery_info_syntax + get_worksheet_data + collect_fastq_deliverables]
    └─▶ branch_transfer_method → [aws|gcp|globus|ftp] → verify_file_sizes → notify_google_chat
  [notify_google_chat + report_watch]
    └─▶ lims_upload_approval (HITL) → submit_wgs_report_to_lims

The report chain gates ONLY the LIMS branch, never delivery: a report failure skips the LIMS
submission but still delivers the customer's data (the behaviour the removed all_done clean_up
tasks used to produce). There are no SGE clean_up tasks — workspaces under
/data/shared/Analysis/BI/tmp are intentionally left in place for WGS runs.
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
    wgs_qc_check_task_fn,
    validate_qc_lib_count_task_fn,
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
    submit_wgs_report_to_lims_task_fn,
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
    dag_id="WGS_raw_data_delivery",
    default_args=_order_delivery_default_args(),
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    tags=["wgs", "raw_data", "delivery"],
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
        # Deliver cat_merge_fastq's LIFT_merge output (or the pass-through lane files for
        # "Per Lane"), not the raw unmerged fq1/fq2 from the sample sheet. Safe only because
        # cat_merge_fastq is an upstream of this task below.
        op_kwargs={"use_merged_fastq": True},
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
    wgs_qc_check_task = PythonOperator(
        task_id="wgs_qc_check",
        python_callable=wgs_qc_check_task_fn,
    )
    validate_qc_lib_count_task = PythonOperator(
        task_id="validate_qc_lib_count",
        python_callable=validate_qc_lib_count_task_fn,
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
        subject="WGS delivery complete — approve LIMS report upload & order completion?",
        body=LIMS_UPLOAD_APPROVAL_BODY,
        fail_on_reject=True,
    )
    submit_wgs_report_task = PythonOperator(
        task_id="submit_wgs_report_to_lims",
        python_callable=submit_wgs_report_to_lims_task_fn,
    )

    # === Dependencies ===
    prepare_task >> resolve_fastq_paths_task
    resolve_fastq_paths_task >> get_worksheet_data_task >> validate_lib_count_task >> check_deliverables_task
    resolve_fastq_paths_task >> resolve_delivery_method_task >> validate_delivery_info_syntax_task

    check_deliverables_task >> [prepare_bcl_and_sav_task, prepare_undetermined_task, prepare_demux_summary_task]

    # WGS-QC gate, fully serialized ahead of the merge: parse_confirm_lanes lands the demux
    # confirm_status and wgs_qc_check the WGS-QC qc_confirm_status (cat_merge reads both, so it
    # must sit downstream of both), then validate_qc_lib_count re-checks the PASS+PASS lib count
    # and raises to hold the order on a mismatch — running it before (not beside) cat_merge avoids
    # burning a ~30-min merge on an order that is already being held. Only then does
    # cat_merge_fastq run, merging PASS+PASS samples only. Gating before the merge (rather than
    # filtering after) also keeps the SGE QC chain — sqs/fastqc/report — scoped to exactly the
    # samples being delivered.
    check_deliverables_task >> [parse_confirm_lanes_task, wgs_qc_check_task]
    [parse_confirm_lanes_task, wgs_qc_check_task] >> validate_qc_lib_count_task >> cat_merge_fastq_task

    # collect_fastq_deliverables (use_merged_fastq=True) republishes cat_merge's merged files as
    # fastq_deliverables, so ftp/aws/gcp/globus and verify_file_sizes all ship the same gated,
    # merged list — never the raw per-lane fq1/fq2 from the sample sheet.
    cat_merge_fastq_task >> collect_fastq_deliverables_task
    cat_merge_fastq_task >> [sqs_submit_task, fastqc_submit_task]

    sqs_submit_task >> sqs_watch_task >> validate_sqs_task
    fastqc_submit_task >> fastqc_watch_task

    [fastqc_watch_task, validate_sqs_task] >> report_submit_task >> report_watch_task

    # The report chain deliberately does NOT gate delivery. Previously the all_done clean_up
    # tasks sat between report_watch and this sensor, so a report failure still let delivery
    # proceed; keeping the sensor on the prepare_* tasks alone preserves that behaviour.
    [prepare_bcl_and_sav_task, prepare_undetermined_task, prepare_demux_summary_task] >> deliverables_ready_sensor

    # Delivery must wait for cat_merge_fastq: deliver_ftp/aws/globus read its prepared_fastq_files
    # XCom (the merged per-sample files) as the primary source. Without that ordering the delivery
    # branch (gated only on the fast prepare_* sensor) races ahead of the ~30-min merge, reads an
    # empty XCom, and silently falls back to delivering the RAW per-lane fastq instead of merged.
    # The collect_fastq_deliverables upstream provides it — collect hangs off cat_merge above, so
    # do not detach that edge while use_merged_fastq is set.
    [deliverables_ready_sensor, validate_delivery_info_syntax_task, get_worksheet_data_task, collect_fastq_deliverables_task] >> branch_transfer_method_task
    branch_transfer_method_task >> [aws_task, gcp_task, globus_task, ftp_task] >> verify_task >> notify_google_chat_task

    # LIMS submission needs both a successful delivery notification and a successful report.
    [notify_google_chat_task, report_watch_task] >> lims_upload_approval_task >> submit_wgs_report_task
