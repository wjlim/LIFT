# Fast-seq DAG Refactor Design

**Date:** 2026-04-30  
**Branch:** `feat/order_delivery_triggerer_improvements`  
**Status:** Approved

---

## Summary

`dags/order_delivery_triggerer_dag.py` has grown to ~2100 lines. Fast-seq orders follow a fundamentally different (simpler) pipeline than general orders, yet both are handled in the same DAG via `is_fast` skip guards scattered throughout. This refactor:

1. Splits Fast-seq into a dedicated DAG with a clean FTP-only pipeline.
2. Introduces a DB-polling DAG that emits an Airflow Asset when Fast-seq orders become ready.
3. Cleans up `order_delivery_triggerer_dag.py` by removing all `is_fast` branches.
4. Refactors `order_scheduler.py` to expose explicit FLEX-detection helpers.

---

## Architecture

```
order_info_scheduler (hourly)
  └─ get_order_details_and_upsert
       ├─ FLEX order  → status='ready'  (was 'triggered'; poller now owns dispatch)
       └─ General     → status='ready'  (unchanged)
       └─ TriggerDagRunOperator → order_delivery_triggerer (General only)

flex_seq_poller_dag (every 5 min)
  └─ poll_flex_seq_orders
       ├─ SELECT order_id FROM order_level_deliverables_info
       │    WHERE ord_grde_nm ILIKE 'FLEX%' AND status='ready'
       ├─ UPDATE status='triggered', updated_at=now()
       └─ emit Asset("flex_seq_order_ready")

flex_seq_delivery_dag (schedule=[Asset("flex_seq_order_ready")])
  └─ FTP-only pipeline

order_delivery_triggerer (schedule=None, trigger-only)
  └─ General order pipeline (no is_fast checks)
```

---

## Files Changed

| File | Action | Description |
|------|--------|-------------|
| `dags/flex_seq_poller_dag.py` | **Create** | DB polling + Asset emit |
| `dags/flex_seq_delivery_dag.py` | **Create** | Fast-seq FTP delivery pipeline |
| `dags/order_delivery_triggerer_dag.py` | **Modify** | Remove all `is_fast` logic |
| `dags/order_info_scheduler_dag.py` | **Modify** | Remove FLEX trigger dispatch |
| `plugins/order_scheduler.py` | **Modify** | Add `is_flex_seq_order()` helper |

---

## Section 1: `flex_seq_poller_dag.py`

**DAG config:**
- `dag_id`: `flex_seq_poller`
- `schedule`: `"*/5 * * * *"`
- `catchup`: `False`
- `tags`: `["flex-seq", "poller", "asset"]`

**Single task — `poll_flex_seq_orders`:**

```python
FLEX_SEQ_ASSET = Asset("flex_seq_order_ready")

def poll_flex_seq_orders(**context):
    # 1. Query DB
    SELECT order_id FROM order_level_deliverables_info
    WHERE ord_grde_nm ILIKE 'FLEX%' AND status = 'ready'
    ORDER BY ready_at ASC

    # 2. For each found order:
    UPDATE order_level_deliverables_info
    SET status = 'triggered', updated_at = now()
    WHERE order_id = %s

    # 3. Emit Asset (once if any found)
    context["outlet_events"][FLEX_SEQ_ASSET].add(extra={"order_ids": [...]})

    # 4. No-op if none found
```

The Asset carries `order_ids` list in its `extra` dict. The delivery DAG processes **one order per DAG run**: `prepare` takes `order_ids[0]` from the Asset event extra. If multiple orders are ready in one poll cycle, the poller emits the Asset once per order (separate `outlet_events.add()` calls), resulting in separate DAG runs.

---

## Section 2: `flex_seq_delivery_dag.py`

**DAG config:**
- `dag_id`: `flex_seq_delivery`
- `schedule`: `[Asset("flex_seq_order_ready")]`
- `catchup`: `False`
- `tags`: `["flex-seq", "delivery"]`
- Also supports manual trigger with `conf={"order_id": "AN000XXXXX"}`

**Task pipeline:**

```
prepare
  └─▶ resolve_fastq_paths
         ├─▶ check_deliverables
         ├─▶ resolve_delivery_method  (always returns "ftp", no DB lookup)
         ├─▶ get_worksheet_data
         │     └─▶ validate_lib_count
         └─▶ collect_fastq_deliverables
                └─▶ [join] ──▶ ftp
                                 └─▶ verify_file_sizes
                                       └─▶ notify_google_chat
                                             └─▶ update_fast_google_sheet
```

**`prepare` task:** If `conf.order_id` is present, use it directly. Otherwise, read `order_ids` from the triggering Asset event's `extra` field. Pushes `order_id` to XCom.

**Removed from general DAG flow:**
- `parse_confirm_lanes`, `cat_merge_fastq`
- SGE jobs: `sqs_*`, `fastqc_*`, `report_*`
- `operator_approval` (HITL)
- `upload_report_to_lims`
- `prepare_bcl_and_sav_deliverables`, `prepare_undetermined_deliverables`, `prepare_demux_summary`
- `validate_delivery_info_syntax` (FTP-only, not needed)
- `aws`, `gcp`, `globus` transfer tasks
- `branch_transfer_method` (FTP is the only method)

**`update_fast_google_sheet`** and all `_fast_gsheet_*` helpers move from `order_delivery_triggerer_dag.py` into this file.

---

## Section 3: `order_delivery_triggerer_dag.py` Cleanup

**Removed:**
- All `is_fast = ti.xcom_pull(task_ids="prepare", key="is_fast")` calls
- All `if is_fast: raise AirflowSkipException(...)` guards (in every task function)
- `ti.xcom_push(key="is_fast", ...)` in `prepare()`
- `update_fast_google_sheet` task and function
- `_fast_gsheet_*` helper functions
- `update_fast_gsheet_task` from DAG dependencies
- `deliver_ftp_fast_lanes` import
- In `resolve_delivery_method`: remove `if is_fast: return "ftp"` shortcut

**Result:** All task functions become unconditional. The DAG shrinks significantly (~400–500 lines removed).

---

## Section 4: `order_info_scheduler_dag.py` Changes

**In `get_order_details_and_upsert_orders`:**
- FLEX orders upserted with `status='ready'` (same as general) — poller owns dispatch
- Remove `triggered` list and `order_details_cache` FLEX-specific accumulation
- Remove `is_fast=True`, `deliverables=["fastq"]` injection into trigger conf
- `TriggerDagRunOperator` targets `order_delivery_triggerer` for **non-FLEX** `ready` orders only

**Remove:**
- `_fast_gsheet_*` helpers (moved to `flex_seq_delivery_dag.py`)
- `_init_fast_google_sheet` task and its DAG dependency
- `init_fast_gsheet_task` from task graph

---

## Section 5: `plugins/order_scheduler.py` Changes

Add two helpers:

```python
def is_flex_seq_order(ord_grde_nm: str) -> bool:
    """True for FLEX-family orders (FLEX, FLEX-seq, FLEX-Pro, etc.)"""
    return str(ord_grde_nm or "").strip().upper().startswith("FLEX")

def get_upsert_status_after_experiment(experiment_done: bool) -> str:
    """Return parsing_status after detail upsert: 'ready' if done, 'incomplete' otherwise."""
    return "ready" if experiment_done else "incomplete"
```

Both functions used in `order_info_scheduler_dag.py` to replace inline string logic.

---

## Key Decisions

| Decision | Rationale |
|----------|-----------|
| Single shared Asset URI `flex_seq_order_ready` | Dynamic per-order Assets require static DAG-time definitions; shared Asset + `extra` dict carries order list |
| Poller updates status to `triggered` before emitting Asset | Prevents double-processing on next poll cycle |
| Manual trigger via `conf.order_id` still supported | Operators may need to re-trigger individual orders |
| `order_info_scheduler` still triggers general orders directly | No reason to change working general order flow |
| FLEX detection: `startswith("FLEX")` (case-insensitive) | Covers FLEX, FLEX-seq, FLEX-Pro family consistently |
