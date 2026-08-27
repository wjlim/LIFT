"""
Transfer, verification, and notification task callables for order delivery.

Covers: FTP, AWS, GCP, Globus delivery; file size verification; Google Chat notification.
DB access: reads order_level_deliverables_info (email1, delivery_info). FTP
delivery is keyed on email1 (the customer contact email), never cstmrId.

Used by:
  - dags/order_delivery_triggerer_dag.py
  - dags/flex_seq_delivery_dag.py
"""
from __future__ import annotations

import logging
from collections import defaultdict
from typing import Any

from airflow.exceptions import AirflowSkipException
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.ssh.hooks.ssh import SSHHook

from order_delivery_common import (
    ORDER_LEVEL_DELIVERABLES_INFO_TABLE,
    GCHAT_WEBHOOK_CONN_ID,
    _get_db_conn_id,
    _get_airflow_base_url,
    _get_gchat_webhook_url,
    _get_sample_sheet_conn_id,
    delivery_frozen,
)
from utils import DATATRANSFER_CONN_ID
from utils.config import get_config_optional
from utils.delivery_context import pull_delivery_context
from ftp_delivery import deliver_ftp_for_order, _get_ftp_base_path, _get_ftp_conn_id, _ssh_exec
from aws_delivery import deliver_aws_for_order, parse_aws_delivery_info, validate_aws_delivery_info, send_gchat_delivery_info_alert
from gcp_delivery import deliver_gcp_for_order, parse_gcp_delivery_info, validate_gcp_delivery_info
from globus_delivery import deliver_globus_for_order, build_file_mappings_from_deliverables, resolve_globus_endpoints, parse_endpoint_from_delivery_info, validate_endpoint_uuid
from order_notify import send_delivery_result_card
from delivery_verify import verify_delivery_file_sizes

logger = logging.getLogger(__name__)


def deliver_ftp(*, honor_completion_freeze: bool = False, **context: Any) -> dict[str, Any]:
    """
    FTP delivery: transfer prepared FASTQ files (already merged or lane) to FTP destination.
    Uses prepared_fastq_files from cat_merge_fastq XCom, or fastq_deliverables fallback.
    """
    ti = context["ti"]

    # FTP delivery is keyed entirely on the customer contact email (email1), never the
    # client id (cstmrId). Poller-triggered orders (WGS/ROL) carry only {order_id} in conf,
    # so cstmrId is absent — do NOT require it (email1 is validated below instead).
    ctx = pull_delivery_context(
        ti,
        db_conn_id=_get_db_conn_id(),
        order_table=ORDER_LEVEL_DELIVERABLES_INFO_TABLE,
        require_cstmrId=False,
    )
    order_id = ctx.order_id
    # FTP path is keyed by the customer contact email (email1), not the client id (cstmrId).
    # email1 is required for FTP delivery — fail loudly rather than deliver to a wrong/empty dir.
    email1 = ctx.email1
    if not email1:
        raise ValueError(f"deliver_ftp: no email1 for order_id={order_id}; cannot build FTP path")

    ftp_conn_id = _get_ftp_conn_id()
    ftp_base = _get_ftp_base_path().rstrip("/")
    ssh_hook = SSHHook(ssh_conn_id=ftp_conn_id)
    project_root = (
        get_config_optional("ftp_upload", "project_deliverable_root", "").strip()
        or get_config_optional("deliverables", "project_deliverable_root", "/shared/Analysis/Project").strip()
        or "/shared/Analysis/Project"
    )

    # Try prepared_fastq_files from cat_merge_fastq (new flow)
    prepared_files = ti.xcom_pull(task_ids="cat_merge_fastq", key="prepared_fastq_files") or []

    # Test-period freeze (opt-in per DAG via op_kwargs): suppress the customer transfer but log
    # exactly what would have shipped. The skip cascades through verify_file_sizes /
    # notify_google_chat / lims_upload_approval / submit_report_to_lims, so freezing this one
    # task suppresses every outward effect of the run. CI_ orders are exempt (delivery_frozen).
    # Recovery: after the window, clear this task instance in the Airflow UI to deliver.
    if honor_completion_freeze and delivery_frozen(order_id):
        frozen_paths = [f.get("path") for f in prepared_files if f.get("path")]
        logger.warning(
            "deliver_ftp: order %s is inside the delivery test-period freeze window; NOT "
            "transferring %d prepared file(s) to FTP user %s. Files: %s",
            order_id, len(frozen_paths), email1, frozen_paths,
        )
        raise AirflowSkipException(
            f"deliver_ftp: delivery test-period freeze active — order {order_id} was NOT "
            f"transferred ({len(frozen_paths)} prepared files logged above). Skipped tasks are "
            f"not retried automatically: once the freeze ends, clear this task instance in the "
            f"Airflow UI and re-run it to deliver."
        )

    if prepared_files:
        from ftp_delivery import setup_ftp_user, create_order_directory, rsync_files
        customer_info_path = get_config_optional("fast_deliver", "customer_info_path", "/local/customer/account_info/customer_info.csv").strip()
        setup_ftp_user(ssh_hook, email1, ftp_base, customer_info_path, timeout=120)
        order_dest = create_order_directory(ssh_hook, email1, order_id, ftp_base, timeout=120)

        by_sample: dict[str, list[str]] = defaultdict(list)
        for f in prepared_files:
            if f.get("path") and f.get("sample_id"):
                by_sample[f["sample_id"]].append(f["path"])

        total_transferred = 0
        total_failed = 0
        for sid, src_paths in by_sample.items():
            sample_dest = f"{order_dest}/{sid}"
            safe_sd = sample_dest.replace("'", "'\"'\"'")
            _ssh_exec(ssh_hook, f"mkdir -p '{safe_sd}'", timeout=30)
            for src in src_paths:
                safe = src.replace("'", "'\"'\"'")
                _ssh_exec(ssh_hook, f"[ -f '{safe}.md5' ] || md5sum '{safe}' | awk '{{print $1}}' > '{safe}.md5'")
            paths_with_md5 = src_paths + [f"{s}.md5" for s in src_paths]
            r = rsync_files(ssh_hook, paths_with_md5, sample_dest, timeout=14400)
            total_transferred += r.get("transferred", 0)
            total_failed += r.get("failed", 0)

        result = {
            "type": "FTP",
            "order_id": order_id,
            "email": email1,
            "path": order_dest,
            "verified": total_failed == 0,
            "files_transferred": total_transferred,
            "message": "OK" if total_failed == 0 else f"{total_failed} files failed",
        }
    else:
        # Fallback: rsync pre-collected fastq deliverables
        fastq_deliverables = ti.xcom_pull(task_ids="collect_fastq_deliverables", key="fastq_deliverables") or []
        if not fastq_deliverables:
            collect_data = ti.xcom_pull(task_ids="collect_fastq_deliverables") or {}
            fastq_deliverables = collect_data.get("fastq_deliverables", [])

        result = deliver_ftp_for_order(
            order_id=order_id,
            email=email1,
            fastq_deliverables=fastq_deliverables,
            ssh_hook=ssh_hook,
            ftp_base=ftp_base,
        )

    # Rsync OrderInfo.txt from project source to customer FTP directory (skips if already in sync)
    order_info_src = f"{project_root}/{order_id}/OrderInfo.txt"
    order_dest_dir = f"{ftp_base}/{email1}/{order_id}"
    safe_src = order_info_src.replace("'", "'\"'\"'")
    safe_dest = order_dest_dir.replace("'", "'\"'\"'")
    try:
        with ssh_hook.get_conn() as client:
            _, stdout, _ = client.exec_command(f"rsync -a '{safe_src}' '{safe_dest}/'", timeout=60)
            stdout.channel.recv_exit_status()
        logger.info("deliver_ftp: rsynced OrderInfo.txt → %s/", order_dest_dir)
    except Exception as exc:
        logger.warning("deliver_ftp: failed to rsync OrderInfo.txt for order_id=%s: %s", order_id, exc)

    # nf-core analysis result: if the mapped nf-core chain ran in this DAG (nfcore_zip pushed the
    # deliverable zip), deliver it alongside the fastqs so the analysis is part of the order's
    # deliverables. nfcore_zip is a mapped task, so this pull returns a (non-empty) list when a
    # pipeline ran and an empty/None value when the chain was skipped. No-op for DAGs without an
    # nf-core chain (XCom is absent).
    nfcore_ran = ti.xcom_pull(task_ids="nfcore_zip", key="deliverable_zip")
    if nfcore_ran:
        nfcore_zip = f"{project_root}/{order_id}/lift_results_{order_id}.zip"
        # Analysis results (the lift_results zip) go under {order_id}/Analysis_results/,
        # separate from the per-sample fastq subdirectories.
        analysis_dest = f"{order_dest_dir}/Analysis_results"
        safe_zip = nfcore_zip.replace("'", "'\"'\"'")
        safe_analysis_dest = analysis_dest.replace("'", "'\"'\"'")
        with ssh_hook.get_conn() as client:
            _, stdout, _ = client.exec_command(
                f"mkdir -p '{safe_analysis_dest}' && rsync -a '{safe_zip}' '{safe_analysis_dest}/'",
                timeout=900,
            )
            zrc = stdout.channel.recv_exit_status()
        if zrc != 0:
            raise RuntimeError(f"deliver_ftp: failed to deliver nf-core analysis zip {nfcore_zip} (rc={zrc})")
        logger.info("deliver_ftp: delivered nf-core analysis zip %s → %s/", nfcore_zip, analysis_dest)

    logger.info("deliver_ftp: order_id=%s result=%s", order_id, {k: v for k, v in result.items() if k not in ("details", "merged_files")})
    return result


def validate_delivery_info_syntax(**context: Any) -> dict[str, Any]:
    """Validate delivery_info syntax for the resolved delivery method.

    Runs after resolve_delivery_method. Sends a Google Chat webhook alert on invalid syntax.
    FTP delivery (no delivery_info needed) is skipped.
    """
    ti = context["ti"]
    prepare_data = ti.xcom_pull(task_ids="prepare") or {}
    order_id = (prepare_data.get("order_id") or "").strip()
    if not order_id:
        raise ValueError("validate_delivery_info_syntax: no order_id from prepare")

    delivery_method = ti.xcom_pull(task_ids="resolve_delivery_method") or ""
    if isinstance(delivery_method, dict):
        delivery_method = delivery_method.get("delivery_method", "")
    delivery_method = delivery_method.strip().lower()

    if delivery_method == "ftp":
        logger.info("validate_delivery_info_syntax: ftp does not require delivery_info; skip")
        return {"order_id": order_id, "method": "ftp", "valid": True}

    hook = PostgresHook(postgres_conn_id=_get_db_conn_id())
    conn = hook.get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                f'SELECT delivery_info FROM "{ORDER_LEVEL_DELIVERABLES_INFO_TABLE}" WHERE order_id = %s',
                (order_id,),
            )
            row = cur.fetchone()
            delivery_info = (row[0] or "").strip() if row and row[0] else ""
    finally:
        conn.close()

    errors: list[str] = []

    if delivery_method == "aws":
        parsed = parse_aws_delivery_info(delivery_info)
        errors = validate_aws_delivery_info(parsed)

    elif delivery_method == "gcp":
        parsed = parse_gcp_delivery_info(delivery_info)
        errors = validate_gcp_delivery_info(parsed)

    elif delivery_method == "globus":
        raw_endpoint = parse_endpoint_from_delivery_info(delivery_info) or ""
        if not raw_endpoint:
            errors.append("Globus endpoint not found in delivery_info")
        elif not validate_endpoint_uuid(raw_endpoint):
            errors.append(f"Globus endpoint UUID syntax invalid: '{raw_endpoint}'")

    else:
        errors.append(f"Unknown delivery method: '{delivery_method}'")

    if errors:
        logger.error(
            "validate_delivery_info_syntax: order_id=%s method=%s FAILED: %s",
            order_id, delivery_method, "; ".join(errors),
        )
        send_gchat_delivery_info_alert(order_id, delivery_method, delivery_info, errors)
        raise ValueError(
            f"validate_delivery_info_syntax: order_id={order_id} method={delivery_method} — "
            f"delivery_info validation failed: {'; '.join(errors)}. "
            f"Fix delivery_info in order_level_deliverables_info and Clear this task to retry."
        )

    logger.info("validate_delivery_info_syntax: order_id=%s method=%s valid", order_id, delivery_method)
    return {"order_id": order_id, "method": delivery_method, "valid": True}


def deliver_aws(**context: Any) -> dict[str, Any]:
    """AWS S3 delivery: parse credentials from delivery_info -> upload via aws s3 cp."""
    ti = context["ti"]

    ctx = pull_delivery_context(
        ti,
        db_conn_id=_get_db_conn_id(),
        order_table=ORDER_LEVEL_DELIVERABLES_INFO_TABLE,
        require_cstmrId=False,
    )
    order_id = ctx.order_id
    delivery_info = ctx.delivery_info

    project_root = (
        get_config_optional("ftp_upload", "project_deliverable_root", "").strip()
        or get_config_optional("deliverables", "project_deliverable_root", "/data/shared/Analysis/Project").strip()
        or "/data/shared/Analysis/Project"
    )
    source_path = f"{project_root}/{order_id}"

    ssh_hook = SSHHook(ssh_conn_id=_get_sample_sheet_conn_id())
    result = deliver_aws_for_order(
        order_id=order_id,
        ssh_hook=ssh_hook,
        source_path=source_path,
        delivery_info=delivery_info,
    )

    logger.info("deliver_aws: order_id=%s result=%s", order_id, {k: v for k, v in result.items() if k != "details"})
    return result


def deliver_gcp(**context: Any) -> dict[str, Any]:
    """GCP Cloud Storage delivery: upload via gcloud_upload script over SSH."""
    ti = context["ti"]

    ctx = pull_delivery_context(
        ti,
        db_conn_id=_get_db_conn_id(),
        order_table=ORDER_LEVEL_DELIVERABLES_INFO_TABLE,
        require_cstmrId=False,
    )
    order_id = ctx.order_id
    delivery_info = ctx.delivery_info

    project_root = (
        get_config_optional("ftp_upload", "project_deliverable_root", "").strip()
        or get_config_optional("deliverables", "project_deliverable_root", "/data/shared/Analysis/Project").strip()
        or "/data/shared/Analysis/Project"
    )
    source_path = f"{project_root}/{order_id}"

    ssh_hook = SSHHook(ssh_conn_id=_get_sample_sheet_conn_id())
    result = deliver_gcp_for_order(
        order_id=order_id,
        ssh_hook=ssh_hook,
        source_path=source_path,
        delivery_info=delivery_info,
    )

    logger.info("deliver_gcp: order_id=%s result=%s", order_id, {k: v for k, v in result.items() if k != "details"})
    return result


def deliver_globus(**context: Any) -> dict[str, Any]:
    """Globus delivery: validate endpoint → build batch → submit → monitor → verify."""
    ti = context["ti"]

    ctx = pull_delivery_context(
        ti,
        db_conn_id=_get_db_conn_id(),
        order_table=ORDER_LEVEL_DELIVERABLES_INFO_TABLE,
        require_cstmrId=False,
    )
    order_id = ctx.order_id
    delivery_info = ctx.delivery_info
    all_files = ctx.all_files()

    prepared_fastq_files = ti.xcom_pull(task_ids="cat_merge_fastq", key="prepared_fastq_files") or []

    src_endpoint, dst_endpoint = resolve_globus_endpoints(order_id, delivery_info)
    logger.info("deliver_globus: order_id=%s src=%s dst=%s", order_id, src_endpoint, dst_endpoint)

    ssh_hook = SSHHook(ssh_conn_id=_get_sample_sheet_conn_id())
    file_mappings = build_file_mappings_from_deliverables(
        order_id=order_id,
        all_files=all_files,
        pre_merged_files=prepared_fastq_files,
        fastq_deliverables=None,
    )

    if not file_mappings:
        logger.warning("deliver_globus: no file mappings for order_id=%s", order_id)
        return {"type": "Globus", "order_id": order_id, "verified": False, "message": "no files to transfer"}

    result = deliver_globus_for_order(
        order_id=order_id,
        ssh_hook=ssh_hook,
        file_mappings=file_mappings,
        src_endpoint=src_endpoint,
        dst_endpoint=dst_endpoint,
    )

    ti.xcom_push(key="globus_logs", value=result.get("logs", ""))
    logger.info("deliver_globus: order_id=%s result=%s", order_id, {k: v for k, v in result.items() if k not in ("verification", "logs")})
    return result


def verify_file_sizes(**context: Any) -> dict[str, Any]:
    """
    Verify file sizes: compare source vs destination.
    AWS: uses verify_s3_transfer. FTP/GCP/Globus: uses SSH find on both sides.
    """
    from aws_delivery import verify_s3_transfer

    ti = context["ti"]
    prepare_data = ti.xcom_pull(task_ids="prepare") or {}
    order_id = (prepare_data.get("order_id") or "").strip()
    if not order_id:
        raise ValueError("verify_file_sizes: no order_id from prepare")

    ftp_result = ti.xcom_pull(task_ids="ftp") or {}
    aws_result = ti.xcom_pull(task_ids="aws") or {}
    gcp_result = ti.xcom_pull(task_ids="gcp") or {}
    globus_result = ti.xcom_pull(task_ids="globus") or {}

    dest_path = ""
    delivery_type = ""
    for result, dtype in [(ftp_result, "FTP"), (aws_result, "AWS"), (gcp_result, "GCP"), (globus_result, "Globus")]:
        if isinstance(result, dict) and result.get("path"):
            dest_path = result["path"]
            delivery_type = dtype
            break

    if not dest_path:
        logger.info("verify_file_sizes: no dest_path from delivery tasks; skip verification for order_id=%s", order_id)
        return {"order_id": order_id, "verified": True, "message": "no dest_path, skipped"}

    project_root = (
        get_config_optional("ftp_upload", "project_deliverable_root", "").strip()
        or get_config_optional("deliverables", "project_deliverable_root", "/data/shared/Analysis/Project").strip()
        or "/data/shared/Analysis/Project"
    )
    source_path = f"{project_root}/{order_id}"

    ftp_conn_id = get_config_optional("fast_deliver", "conn", DATATRANSFER_CONN_ID).strip() or DATATRANSFER_CONN_ID
    ssh_hook = SSHHook(ssh_conn_id=ftp_conn_id)
    timeout = int(get_config_optional("fast_deliver", "timeout", "600").strip() or "600")

    # --- AWS: delegate to verify_s3_transfer plugin ---
    if delivery_type == "AWS":
        ctx = pull_delivery_context(
            ti,
            db_conn_id=_get_db_conn_id(),
            order_table=ORDER_LEVEL_DELIVERABLES_INFO_TABLE,
            require_cstmrId=False,
        )
        parsed = parse_aws_delivery_info(ctx.delivery_info)
        verification = verify_s3_transfer(
            ssh_hook=ssh_hook,
            source_path=source_path,
            bucket=parsed["bucket"],
            dest_prefix=order_id,
            access_key=parsed["access_key"],
            secret_key=parsed["secret_key"],
            timeout=timeout,
        )

        logger.info(
            "verify_file_sizes: order_id=%s type=AWS source=%s files s3=%s files verified=%s %s",
            order_id, verification["source_count"], verification["s3_count"],
            verification["verified"], verification["message"],
        )
        return {
            "order_id": order_id,
            "verified": verification["verified"],
            "delivery_type": "AWS",
            "source_count": verification["source_count"],
            "dest_count": verification["s3_count"],
            "missing_count": len(verification["missing"]),
            "size_mismatch_count": len(verification["size_mismatch"]),
            "file_details": verification["file_details"],
            "message": verification["message"],
        }

    # --- FTP / GCP / Globus: SSH find on both sides ---
    return verify_delivery_file_sizes(delivery_type, order_id, source_path, dest_path, ssh_hook, timeout)


def notify_google_chat(**context: Any) -> None:
    """Send final run result to Google Chat as a card using gchat_webhook."""
    ti = context["ti"]
    dag_run = context.get("dag_run")
    dag_id = context["dag"].dag_id
    prepare_data = ti.xcom_pull(task_ids="prepare") or {}
    lib_count_data = ti.xcom_pull(task_ids="validate_lib_count") or {}
    ftp_result = ti.xcom_pull(task_ids="ftp") or {}
    order_id = prepare_data.get("order_id", "?")
    run_id = dag_run.run_id if dag_run else "?"
    delivery_method = ti.xcom_pull(task_ids="resolve_delivery_method", key="delivery_method") or "—"

    # FLEX orders Google Sheet link (None for non-flex-seq DAGs / when unconfigured).
    try:
        from order_delivery_flex_seq import fast_gsheet_url
        gsheet_url = fast_gsheet_url()
    except Exception:  # noqa: BLE001
        gsheet_url = None

    # MultiQC report path — shown only when an nf-core analysis ran for this order
    # (nfcore_resolve returns a non-empty list). Computed independently of multiqc_lims
    # (a sibling task) so a LIMS-upload failure never suppresses this notification.
    multiqc_path = None
    try:
        resolved = ti.xcom_pull(task_ids="nfcore_resolve")
        if resolved:
            # nfcore_resolve returns [{"pipeline": <name>}]; the MultiQC subdir is aligner-specific
            # (rnaseq -> star_salmon), so pass the pipeline through for the correct path.
            pipeline = (resolved[0] or {}).get("pipeline", "") if isinstance(resolved, list) else ""
            from lift_nfcore_common import multiqc_report_path
            multiqc_path = multiqc_report_path(order_id, pipeline)
    except Exception:  # noqa: BLE001
        multiqc_path = None

    send_delivery_result_card(
        order_id=order_id,
        run_id=run_id,
        state="SUCCESS",
        delivery_method=str(delivery_method),
        lib_count=lib_count_data.get("lib_id_count", "—"),
        yield_pass=lib_count_data.get("yield_pass_cnt", "—"),
        ftp_result=ftp_result if isinstance(ftp_result, dict) else {},
        airflow_base=_get_airflow_base_url(),
        webhook_url=_get_gchat_webhook_url(),
        dag_id=dag_id,
        gsheet_url=gsheet_url,
        multiqc_path=multiqc_path,
    )
