# LIFT Plugins Guide

Usage reference for LIFT plugin modules. Import paths assume `plugins/` is on `sys.path` (standard for Airflow workers in this deployment).

---

## order_scheduler

**Use when:** fetching active orders or order details from the LIMS API, or upserting into `active_orders` / `order_level_deliverables_info`.

```python
from order_scheduler import (
    fetch_active_orders_from_api,
    fetch_order_details_from_api,
    set_parsing_status,
    upsert_order_detail,
    ACTIVE_ORDERS_TABLE,
    ORDER_LEVEL_DELIVERABLES_INFO_TABLE,
    ACTIVE_ORDERS_DDL,
    ORDER_LEVEL_DELIVERABLES_INFO_DDL,
)

# Fetch all active orders from the NGS API
orders = fetch_active_orders_from_api(api_key="...")
# returns [{"order_id": "AN001", "app_code": "WGS"}, ...]

# Fetch full detail for one order
detail = fetch_order_details_from_api("AN001", api_key="...")
# returns raw API JSON dict (use detail["data"][0] for the order record)

# DB helpers take a live psycopg2 connection (caller manages lifecycle):
set_parsing_status(conn, ["AN001", "AN002"], "triggered")
upsert_order_detail(cur, detail["data"][0], "AN001")
```

---

## sample_sheet_sync

**Use when:** syncing sample sheets from the HPC filesystem into `sample_sheet_for_delivery`.

```python
from sample_sheet_sync import (
    sync_sample_sheets,
    SAMPLE_SHEET_FOR_DELIVERY_TABLE,
    SAMPLE_SHEET_FOR_DELIVERY_DDL,
    FILE_DELIMITER,
)

result = sync_sample_sheets(
    ssh_hook=SSHHook(ssh_conn_id="ssh_remote_server"),
    pg_hook=PostgresHook(postgres_conn_id="prod_db_conn"),
    base="/shared/Pipeline/SampleSheets",
    file_glob="*Directory_*.csv",
    script_timeout=1200,
)
# returns {"parsed": 120, "inserted": 10, "order_ids_count": 3}
# Guard: if parsed == 0, DB is not touched (skips TRUNCATE on empty SSH output)
```

---

## order_notify

**Use when:** sending a Google Chat delivery result card or a custom-request alert.

```python
from order_notify import send_delivery_result_card, handle_custom_order_requests

send_delivery_result_card(
    order_id="AN001",
    run_id="AN001_2026-04-15",
    state="SUCCESS",
    delivery_method="ftp",
    lib_count=3,
    yield_pass=3,
    ftp_result={"type": "FTP", "path": "/ftp/AN001", "email": "x@y.com", "files_transferred": 6},
    airflow_base="https://airflow.acme.internal",
    webhook_url="https://chat.googleapis.com/v1/spaces/.../messages?key=...",
    # max_retries=3 (default, handles 429 with exponential backoff)
)

handle_custom_order_requests("AN001", ["special handling"], webhook_url)
# Phase 1: no-op. Phase 2 will send a GChat alert automatically.
```

**Note:** `webhook_url` must be non-empty; the function logs an error and returns without sending if it is empty or `None`.

---

## delivery_verify

**Use when:** verifying file counts/sizes after FTP, GCP, or Globus delivery; or validating lib_id count against yield_pass_cnt.

```python
from delivery_verify import verify_delivery_file_sizes, validate_order_lib_count

# SSH file-size comparison (FTP / GCP / Globus deliveries)
result = verify_delivery_file_sizes(
    delivery_type="FTP",
    order_id="AN001",
    source_path="/shared/Analysis/Project/AN001",
    dest_path="/local/customer/Files/user@email.com/AN001",
    ssh_hook=SSHHook(ssh_conn_id="datatransfer_conn"),
    timeout=600,
)
# returns {
#   "verified": True,
#   "delivery_type": "FTP",
#   "source_count": 6,
#   "dest_count": 6,
#   "missing_count": 0,
#   "size_mismatch_count": 0,
#   "file_details": [...],
#   "message": "OK",
# }

# Lib count validation (call after get_worksheet_data populates lib_id)
# NOTE: caller is responsible for conn.close() after this call.
count_result = validate_order_lib_count(
    order_id="AN001",
    conn=pg_hook.get_conn(),
    sample_sheet_table="sample_sheet_for_delivery",
    deliverables_table="order_level_deliverables_info",
)
# returns {"order_id": "AN001", "lib_id_count": 3, "yield_pass_cnt": 3}
# raises ValueError if counts mismatch or yield_pass_cnt is NULL
```

---

## Existing plugins (unchanged)

| Plugin | Import | Use for |
|--------|--------|---------|
| `ftp_delivery` | `from ftp_delivery import deliver_ftp_for_order, deliver_ftp_fast_lanes` | FTP file transfer, MD5, rsync |
| `aws_delivery` | `from aws_delivery import deliver_aws_for_order, verify_s3_transfer` | AWS S3 upload and size verification |
| `gcp_delivery` | `from gcp_delivery import deliver_gcp_for_order` | GCP Cloud Storage upload |
| `globus_delivery` | `from globus_delivery import deliver_globus_for_order` | Globus batch transfer |
| `sqs_file_validation` | `from sqs_file_validation import validate_order_sqs_and_deliverables` | Pre-delivery SQS size check |
| `fastq_deliverables` | `from fastq_deliverables import prepare_fastq_deliverables_for_order` | Collect fastq paths for delivery |
| `bcl_sav_deliverables` | `from bcl_sav_deliverables import prepare_bcl_and_sav_for_order` | BCL/SAV symlink + merge |
| `undetermined_deliverables` | `from undetermined_deliverables import prepare_undetermined_for_order` | Undetermined FASTQ symlink |
