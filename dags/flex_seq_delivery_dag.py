"""
Fast-seq delivery DAG: triggered by FLEX_SEQ_ASSET (poller) or manual conf with order_id.
Delivers FASTQ files to FTP for FLEX-family orders.

Task graph:
  prepare (prepare_flex_seq)
    └─▶ resolve_fastq_paths
           ├─▶ check_deliverables ───────────────┐
           ├─▶ resolve_delivery_method ──────────┤
           ├─▶ get_worksheet_data                │
           │     └─▶ validate_lib_count ─────────┤
           └─▶ collect_fastq_deliverables        │
                  └─▶ nfcore_resolve (applion_type_nm → [{pipeline}] | [])
                        └─▶ nfcore_samplesheet ▶ nfcore_run ▶ nfcore_zip ▶ nfcore_clean_up
                            (single dynamically-mapped chain: one instance for the selected
                             pipeline, zero → skipped; adding a pipeline never grows the graph.
                             run = submit+monitor+verify in one task; retries re-submit w/ -resume)
                                                                         (zip) │
                                                                               ▼
                                       [check, resolve, validate] ─────────▶ ftp (deliver_ftp,
                                          delivers fastqs + the nf-core analysis zip)
                                             └─▶ verify_file_sizes
                                                   ├─▶ notify_google_chat ▶ update_fast_google_sheet
                                                   └─▶ multiqc_lims  (submit MultiQC report to LIMS)
"""
from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator

from order_delivery_flex_seq import (
    prepare_flex_seq,
    resolve_delivery_method_flex_seq,
    update_fast_google_sheet,
    init_fast_google_sheet,
    _fast_gsheet_queue,
)
from order_delivery_fastq import (
    resolve_fastq_paths,
    check_deliverables,
    get_worksheet_data,
    validate_lib_count_task_fn,
    collect_fastq_deliverables,
)
from order_delivery_transfer import deliver_ftp, verify_file_sizes, notify_google_chat
from lift_nfcore_common import build_nfcore_branch

with DAG(
    dag_id="flex_seq_delivery",
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    tags=["flex-seq", "delivery"],
    # Every task here does remote SSH work against the loaded lims02 login host, whose
    # transient lag surfaces as a paramiko PipeTimeout (see queue_submission._exec_on_client).
    # Without a default, tasks like nfcore_samplesheet inherit Airflow's retries=0 and die on
    # the first timeout — permanently failing the run and firing the DAG-failure webhook instead
    # of self-recovering. A DAG-level default gives every task a retry budget; the remote ops are
    # idempotent (mkdir -p, base64 write, -resume runs). nfcore_run keeps its own task-level
    # retries=RUN_RETRIES, which overrides this default.
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
    },
) as dag:
    prepare_task = PythonOperator(
        task_id="prepare",
        python_callable=prepare_flex_seq,
    )
    resolve_fastq_paths_task = PythonOperator(
        task_id="resolve_fastq_paths",
        python_callable=resolve_fastq_paths,
    )
    check_deliverables_task = PythonOperator(
        task_id="check_deliverables",
        python_callable=check_deliverables,
    )
    resolve_delivery_method_task = PythonOperator(
        task_id="resolve_delivery_method",
        python_callable=resolve_delivery_method_flex_seq,
    )
    get_worksheet_data_task = PythonOperator(
        task_id="get_worksheet_data",
        python_callable=get_worksheet_data,
    )
    validate_lib_count_task = PythonOperator(
        task_id="validate_lib_count",
        python_callable=validate_lib_count_task_fn,
    )
    collect_fastq_deliverables_task = PythonOperator(
        task_id="collect_fastq_deliverables",
        python_callable=collect_fastq_deliverables,
    )
    ftp_task = PythonOperator(
        task_id="ftp",
        python_callable=deliver_ftp,
        # ftp now sits downstream of the nf-core branch (one path runs, the siblings skip),
        # so it must not require all upstreams to succeed.
        trigger_rule="none_failed_min_one_success",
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
    init_fast_gsheet_task = PythonOperator(
        task_id="init_fast_google_sheet",
        python_callable=init_fast_google_sheet,
        queue=_fast_gsheet_queue(),
    )

    # === Dependencies ===
    prepare_task >> resolve_fastq_paths_task
    resolve_fastq_paths_task >> check_deliverables_task
    resolve_fastq_paths_task >> resolve_delivery_method_task
    resolve_fastq_paths_task >> get_worksheet_data_task >> validate_lib_count_task
    resolve_fastq_paths_task >> collect_fastq_deliverables_task

    # FTP delivery waits on these three; the fastq deliverables reach ftp via the nf-core branch
    # below (collect -> nfcore_resolve -> mapped chain -> ftp), NOT directly, so the analysis is
    # delivered together with the fastqs.
    [check_deliverables_task, resolve_delivery_method_task, validate_lib_count_task] >> ftp_task

    ftp_task >> verify_task >> notify_google_chat_task >> update_fast_gsheet_task
    # init the FLEX sheet (create worksheet + headers if missing) before update writes its row
    init_fast_gsheet_task >> update_fast_gsheet_task

    # nf-core analysis: collect_fastq_deliverables -> nfcore_resolve -> single mapped chain
    # (samplesheet ▶ run ▶ zip ▶ clean_up) -> ftp. nfcore_resolve maps applion_type_nm to exactly
    # one pipeline (or none → skipped), so the graph shows ONE chain however many pipelines exist.
    # The zip is delivered by the single ftp task (deliver_ftp picks it up). The order's MultiQC
    # report is submitted to LIMS after verify_file_sizes (multiqc_lims). Logic in lift_nfcore_common.
    build_nfcore_branch(dag, collect_fastq_deliverables_task, ftp_task, verify_task)
