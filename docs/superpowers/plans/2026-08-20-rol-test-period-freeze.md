# ROL Test-Period Freeze + WGS-Style LIMS Gate Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** During 2026-08-24→28 (inside the extended 08-18→28 freeze window) the ILMN/ROL sFTP pipeline runs end-to-end but performs no customer file transfer and no LIMS report upload; the ILMN DAG gains the WGS-style `lims_upload_approval → submit_report_to_lims` tail.

**Architecture:** Extend the existing shared completion-freeze window (env-driven, UTC-inclusive) and move its checker to `order_delivery_common` so both the QC plugin and the transfer plugin can use it. `deliver_ftp` gets an opt-in freeze flag wired only in the ILMN DAG; the skip cascades through trigger rules to suppress the whole outward tail. The ILMN DAG is restructured to mirror `WGS_raw_data_delivery` minus the WGS-QC gate.

**Tech Stack:** Airflow 3 (PythonOperator/ApprovalOperator/BranchPythonOperator), pytest (stubbed-airflow harness in `tests/test_wgs_lims_completion.py`), dev-stack Docker container for DagBag validation.

**Spec:** `docs/superpowers/specs/2026-08-20-rol-test-period-freeze-design.md`
**Branch:** `feat/rol-test-period-freeze` (already created; spec committed as b05444b)
**Worktree note:** run everything from the current directory (a git worktree). Container DagBag validation copies files in via `docker cp` — never touch `/opt/airflow/dags` directly.

---

### Task 1: Extend freeze window + move checker to order_delivery_common + `delivery_frozen`

**Files:**
- Modify: `tests/test_wgs_lims_completion.py` (bounds test ~line 101; add `delivery_frozen` tests after it)
- Modify: `plugins/order_delivery_common.py` (add freeze section)
- Modify: `plugins/order_delivery_qc.py` (delete moved block lines ~85–133; re-import)

- [ ] **Step 1: Update the failing bounds test + add `delivery_frozen` tests**

In `tests/test_wgs_lims_completion.py`, replace the body of `test_freeze_window_bounds_are_inclusive_dates`:

```python
def test_freeze_window_bounds_are_inclusive_dates():
    # Window is 2026-08-18 00:00:00 .. 2026-08-28 23:59:59 UTC, both dates inclusive
    # (extended through 08-28 for the ROL sFTP test period).
    assert qc._lims_completion_frozen(_utc(2026, 8, 17, 23, 59, 59)) is False
    assert qc._lims_completion_frozen(_utc(2026, 8, 18, 0, 0, 0)) is True
    assert qc._lims_completion_frozen(_utc(2026, 8, 28, 23, 59, 59)) is True
    assert qc._lims_completion_frozen(_utc(2026, 8, 29, 0, 0, 0)) is False
```

Immediately after that test, add (note: `import order_delivery_common as common` next to the existing `import order_delivery_qc as qc` line ~87):

```python
def test_delivery_frozen_inside_window():
    assert common.delivery_frozen("HN00012345", now=_utc(2026, 8, 25)) is True


def test_delivery_frozen_outside_window():
    assert common.delivery_frozen("HN00012345", now=_utc(2026, 9, 1)) is False


def test_delivery_frozen_exempts_ci_orders():
    # integration:test:rol must keep delivering during the window.
    assert common.delivery_frozen("CI_12345_ROL", now=_utc(2026, 8, 25)) is False


def test_delivery_frozen_empty_order_id_is_frozen():
    # Fail-closed: an order we cannot identify as CI is treated as a real order.
    assert common.delivery_frozen("", now=_utc(2026, 8, 25)) is True
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `python3 -m pytest tests/test_wgs_lims_completion.py -x -q` (use the interpreter that has pytest; if the host lacks deps, run inside the dev container: `docker exec -i lift_dev-airflow-worker-1 python -m pytest ...` after `docker cp` — same sandbox pattern as Task 4 Step 4).
Expected: FAIL — `_utc(2026, 8, 28, ...)` asserts False-vs-True on the old 08-21 default, and `common.delivery_frozen` does not exist.

- [ ] **Step 3: Move the freeze block into `plugins/order_delivery_common.py`**

Append to the imports at the top of `order_delivery_common.py`:

```python
from datetime import datetime, timedelta, timezone
```

Then add (after the `_get_gchat_webhook_url` function, end of file is fine):

```python
# ---------------------------------------------------------------------------
# LIMS order-completion / delivery test-period freeze
# ---------------------------------------------------------------------------
# createAnalysisWork registers the report AND completes the order in a single transaction
# (docs/API_spec.md), and no separate completion endpoint exists — so completion cannot be
# suppressed on its own. During the test period we suppress the whole call and perform only the
# physical copy (see upload_report_to_lims(dry_run=True)), which still exercises the report path,
# host routing, permissions and filename against production without completing any order.
# The same window also freezes the ILMN/ROL sFTP customer transfer (see delivery_frozen).
# Bounds are INCLUSIVE dates in UTC, overridable via .env; both bounds empty disables the freeze.
_LIMS_FREEZE_START_DEFAULT = "2026-08-18"
_LIMS_FREEZE_END_DEFAULT = "2026-08-28"


def _lims_completion_frozen(now: datetime | None = None) -> bool:
    """True when `now` (UTC) falls inside the LIMS order-completion freeze window.

    The window is [START 00:00:00, END 23:59:59.999999] UTC — both bounds are inclusive dates.
    Raises rather than defaulting to "not frozen" for any misconfiguration: a freeze that
    silently lapses would complete real orders during the test period.
    Both bounds empty is the documented way to disable the freeze; exactly one empty is an error.
    """
    start_raw = os.environ.get("LIFT_LIMS_COMPLETION_FREEZE_START", _LIMS_FREEZE_START_DEFAULT).strip()
    end_raw = os.environ.get("LIFT_LIMS_COMPLETION_FREEZE_END", _LIMS_FREEZE_END_DEFAULT).strip()
    # Both empty: freeze explicitly disabled — the only silent path.
    if not start_raw and not end_raw:
        return False
    # Exactly one empty: half-finished edit — raise so the misconfiguration is visible.
    if not start_raw or not end_raw:
        raise ValueError(
            "invalid LIMS completion freeze window: "
            f"LIFT_LIMS_COMPLETION_FREEZE_START={start_raw!r}, "
            f"LIFT_LIMS_COMPLETION_FREEZE_END={end_raw!r} (both must be set or both empty)"
        )
    try:
        start = datetime.strptime(start_raw, "%Y-%m-%d").replace(tzinfo=timezone.utc)
        end = datetime.strptime(end_raw, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    except ValueError as exc:
        raise ValueError(
            "invalid LIMS completion freeze window: "
            f"LIFT_LIMS_COMPLETION_FREEZE_START={start_raw!r}, "
            f"LIFT_LIMS_COMPLETION_FREEZE_END={end_raw!r} (expected YYYY-MM-DD)"
        ) from exc
    # Inverted bounds: transposition typo that would silently disable the freeze.
    if end < start:
        raise ValueError(
            "invalid LIMS completion freeze window: "
            f"LIFT_LIMS_COMPLETION_FREEZE_START={start_raw!r}, "
            f"LIFT_LIMS_COMPLETION_FREEZE_END={end_raw!r} (end precedes start)"
        )
    current = now or datetime.now(timezone.utc)
    return start <= current < end + timedelta(days=1)


def delivery_frozen(order_id: str, now: datetime | None = None) -> bool:
    """True when the test-period freeze suppresses outward delivery for this order.

    CI_ orders are exempt so integration tests keep delivering during the window.
    An empty/unknown order_id is treated as a real order (fail-closed).
    """
    return not (order_id or "").startswith("CI_") and _lims_completion_frozen(now)
```

The moved function body is IDENTICAL to the one currently in `order_delivery_qc.py:96-133` except the comment gains the `delivery_frozen` sentence — do not change its logic. Note `_lims_completion_frozen` gains no new behavior; `delivery_frozen` is the only new function.

- [ ] **Step 4: Delete the moved block from `plugins/order_delivery_qc.py` and re-import**

Delete lines 85–133 (the `# --- LIMS order-completion freeze ---` comment block, `_LIMS_FREEZE_START_DEFAULT`, `_LIMS_FREEZE_END_DEFAULT`, and `def _lims_completion_frozen`). Add to the existing `from order_delivery_common import (...)` block:

```python
    _lims_completion_frozen,
```

(keep the alphabetical-ish placement with the other `_get_*` names; `qc._lims_completion_frozen` must remain importable — tests use it.) Leave `datetime/timedelta/timezone` imports in `order_delivery_qc.py` untouched (other code uses them).

- [ ] **Step 5: Run tests to verify they pass**

Run: `python3 -m pytest tests/test_wgs_lims_completion.py -q`
Expected: all PASS (bounds now 08-18→08-28; `delivery_frozen` tests green; existing freeze-misconfig and submit tests untouched).

- [ ] **Step 6: Commit**

```bash
git add tests/test_wgs_lims_completion.py plugins/order_delivery_common.py plugins/order_delivery_qc.py
git commit -m "feat: extend completion freeze to 08-28, add delivery_frozen in order_delivery_common"
```

---

### Task 2: `deliver_ftp` opt-in freeze flag

**Files:**
- Modify: `plugins/order_delivery_transfer.py` (imports + `deliver_ftp` head)

No new unit test file: the decision logic (window + CI exemption) is fully covered by Task 1's `delivery_frozen` tests; the 6-line wiring below is validated by DagBag import (Task 4) and `integration:test:rol` (CI orders exempt → still delivers).

- [ ] **Step 1: Add imports**

In `plugins/order_delivery_transfer.py`, add below the existing airflow imports (next to `from airflow.providers.postgres...`):

```python
from airflow.exceptions import AirflowSkipException
```

and add `delivery_frozen` to the existing `from order_delivery_common import (...)` block.

- [ ] **Step 2: Add the flag and the gate to `deliver_ftp`**

Change the signature (line ~42):

```python
def deliver_ftp(*, honor_completion_freeze: bool = False, **context: Any) -> dict[str, Any]:
```

Then insert the gate immediately AFTER the line `prepared_files = ti.xcom_pull(task_ids="cat_merge_fastq", key="prepared_fastq_files") or []` and BEFORE `if prepared_files:` (before any remote side effect — `setup_ftp_user` is the first mutation):

```python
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
```

Keyword-only `honor_completion_freeze` is safe: PythonOperator merges `op_kwargs` with the context kwargs when calling, and every existing caller passes no such kwarg → default `False`, behavior unchanged for flex_seq/WGS/triggerer DAGs.

- [ ] **Step 3: Sanity-compile**

Run: `python3 -m py_compile plugins/order_delivery_transfer.py`
Expected: exit 0. Then `python3 -m pytest tests/ -q -k "ftp or transfer"` — expected: no regressions (existing ftp tests target `ftp_delivery`, not this wrapper).

- [ ] **Step 4: Commit**

```bash
git add plugins/order_delivery_transfer.py
git commit -m "feat: opt-in test-period freeze gate in deliver_ftp"
```

---

### Task 3: DAG-agnostic alias for the zip-report submit task fn

**Files:**
- Modify: `plugins/order_delivery_qc.py` (one line after `submit_wgs_report_to_lims_task_fn`)

- [ ] **Step 1: Add the alias**

Directly after the end of `def submit_wgs_report_to_lims_task_fn` (after its final `return result`), add at module level:

```python
# DAG-agnostic alias: ILMN_raw_data_only_delivery submits the same zip report through the same
# createAnalysisWork flow (find zip → cp on report_transfer_server → API), including the CI skip
# and the completion-freeze dry-run path. Log prefixes still say "submit_wgs_report_to_lims" —
# grep for that string when debugging either DAG.
submit_report_to_lims_task_fn = submit_wgs_report_to_lims_task_fn
```

(The fn already pulls only from `prepare` / `report_submit` task ids, which exist identically in the ILMN DAG — no body change needed. Renaming the fn + all its ~15 log/exception prefixes is NOT worth the test churn; YAGNI.)

- [ ] **Step 2: Verify + commit**

Run: `python3 -m pytest tests/test_wgs_lims_completion.py -q` — expected: PASS (alias adds nothing observable).

```bash
git add plugins/order_delivery_qc.py
git commit -m "feat: DAG-agnostic submit_report_to_lims_task_fn alias"
```

---

### Task 4: Restructure `ILMN_raw_data_only_delivery` (WGS structure minus WGS-QC)

**Files:**
- Modify: `dags/ILMN_raw_data_only_delivery_dag.py` (full rewrite below)

- [ ] **Step 1: Replace the file content**

Write `dags/ILMN_raw_data_only_delivery_dag.py` with exactly:

```python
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
```

Removed vs the old file: `sqs_clean_up`, `fastqc_clean_up`, `report_clean_up`, `operator_approval`, `upload_report_to_lims` (tasks, imports, and their edges). `OPERATOR_APPROVAL_BODY` / `upload_report_to_lims_task_fn` / `*_clean_up` stay in `order_delivery_qc.py` — other DAGs use them.

- [ ] **Step 2: Compile locally**

Run: `python3 -m py_compile dags/ILMN_raw_data_only_delivery_dag.py`
Expected: exit 0.

- [ ] **Step 3: DagBag-validate in the dev container (sandbox copy)**

```bash
docker exec lift_dev-airflow-dag-processor-1 rm -rf /tmp/rol_check
docker exec lift_dev-airflow-dag-processor-1 mkdir -p /tmp/rol_check/dags
docker cp plugins lift_dev-airflow-dag-processor-1:/tmp/rol_check/plugins
docker cp dags/ILMN_raw_data_only_delivery_dag.py lift_dev-airflow-dag-processor-1:/tmp/rol_check/dags/
docker cp dags/WGS_raw_data_delivery_dag.py lift_dev-airflow-dag-processor-1:/tmp/rol_check/dags/
docker exec -i lift_dev-airflow-dag-processor-1 python - <<'EOF'
import sys
sys.path.insert(0, "/tmp/rol_check/plugins")
from airflow.models.dagbag import DagBag
db = DagBag(dag_folder="/tmp/rol_check/dags", include_examples=False)
assert not db.import_errors, db.import_errors
dag = db.dags["ILMN_raw_data_only_delivery"]
ids = {t.task_id for t in dag.tasks}
assert "lims_upload_approval" in ids and "submit_report_to_lims" in ids
assert not ids & {"operator_approval", "upload_report_to_lims", "sqs_clean_up", "fastqc_clean_up", "report_clean_up"}, ids
assert sorted(dag.get_task("branch_transfer_method").upstream_task_ids) == [
    "cat_merge_fastq", "collect_fastq_deliverables", "deliverables_ready_sensor",
    "get_worksheet_data", "validate_delivery_info_syntax"]
assert sorted(dag.get_task("lims_upload_approval").upstream_task_ids) == ["notify_google_chat", "report_watch"]
assert sorted(dag.get_task("deliverables_ready_sensor").upstream_task_ids) == [
    "prepare_bcl_and_sav_deliverables", "prepare_demux_summary", "prepare_undetermined_deliverables"]
assert dag.get_task("ftp").op_kwargs == {"honor_completion_freeze": True}
print("OK", len(dag.tasks), "tasks; WGS dag also parsed:", "WGS_raw_data_delivery" in db.dags)
EOF
docker exec lift_dev-airflow-dag-processor-1 rm -rf /tmp/rol_check
```

Expected: `OK 30 tasks; WGS dag also parsed: True` (old 33 tasks − 5 removed + 2 added = 30; equivalently WGS's 32 minus its 2 QC-gate tasks).

- [ ] **Step 4: Commit**

```bash
git add dags/ILMN_raw_data_only_delivery_dag.py
git commit -m "feat(rol): WGS-style LIMS gate + test-period ftp freeze in ILMN delivery DAG"
```

---

### Task 5: Update integration test HITL handling

**Files:**
- Modify: `scripts/integration_test.py` (lines ~1087, ~1126, ~1170-1189)

The script force-approves the ILMN DAG's HITL task, which is now `lims_upload_approval`, not `operator_approval`.

- [ ] **Step 1: Apply three edits**

1. `_approve_hitl_task` default (line ~1087): `task_id: str = "lims_upload_approval"`.
2. Docstring line ~1126: `ILMN_raw_data_only_delivery: auto-approve lims_upload_approval (HITL)`.
3. In the monitor loop (~1170-1189): replace both occurrences of the task id —
   the GET path `f"/taskInstances/operator_approval"` → `f"/taskInstances/lims_upload_approval"`,
   the comment `the operator_approval HITL gate` → `the lims_upload_approval HITL gate`, and
   the fast-fail filter `if not f.startswith("operator_approval ")` → `if not f.startswith("lims_upload_approval ")`.

Run `grep -n "operator_approval" scripts/integration_test.py` afterwards — expected: no hits.

- [ ] **Step 2: Commit**

```bash
git add scripts/integration_test.py
git commit -m "test: integration monitor approves lims_upload_approval in ILMN DAG"
```

---

### Task 6: Docs + env check

**Files:**
- Modify: `CLAUDE.md` (freeze table + WGS zip section)
- Check (do not blindly edit): `/home/airflow/LIFT_dev/.env`, report on `/home/airflow/LIFT/.env`

- [ ] **Step 1: CLAUDE.md freeze table default**

In the freeze table, change the `LIFT_LIMS_COMPLETION_FREEZE_END` default from `2026-08-21` to `2026-08-28`.

- [ ] **Step 2: CLAUDE.md — note the ROL scope in the freeze section**

After the paragraph beginning `**Clearing the backlog after the freeze.**`, append a new paragraph:

```markdown
The same window also freezes the **ILMN/ROL sFTP customer transfer**: `ILMN_raw_data_only_delivery`
runs `deliver_ftp(honor_completion_freeze=True)`, so inside the window real orders' `ftp` task
skips (CI_ orders exempt) and the skip cascades through verify/notify/`lims_upload_approval`/
`submit_report_to_lims`. Clearing that backlog means clearing the held **`ftp`** task instances
(delivery + LIMS tail then resume); frozen `submit_report_to_lims`/`submit_wgs_report_to_lims`
skips are cleared the same way as before.
```

- [ ] **Step 3: env check**

Run: `grep -n "LIFT_LIMS_COMPLETION_FREEZE" /home/airflow/LIFT_dev/.env /home/airflow/LIFT/.env 2>/dev/null || echo "not set in .env (code defaults apply)"`
- If unset anywhere → code defaults (08-18→08-28) apply; nothing to do.
- If set in `/home/airflow/LIFT_dev/.env` with an END before `2026-08-28` → update that file's END to `2026-08-28`.
- If set in `/home/airflow/LIFT/.env` (production) → do NOT edit; report to the user in the final summary (production change happens at deploy).

- [ ] **Step 4: Commit**

```bash
git add CLAUDE.md
git commit -m "docs: extend freeze window to 08-28 and document ILMN ftp freeze scope"
```

---

### Task 7: Full verification

- [ ] **Step 1: Full unit suite**

Run: `python3 -m pytest tests/ -q` (or the container fallback from Task 1 Step 2).
Expected: all PASS, no new failures vs `git stash`-free baseline.

- [ ] **Step 2: Re-run the Task 4 Step 3 DagBag sandbox check** (it exercises the final state of ALL touched plugins + both DAGs together).

- [ ] **Step 3: Push and open MR**

```bash
git push origin feat/rol-test-period-freeze
```

Then create the MR (`source_branch=feat/rol-test-period-freeze`, target `main`) via the GitLab API as in the babysit-mr-ci skill config, and monitor CI. Note in the MR description: production `.env` freeze keys must be checked at deploy; `graphify plugins/ --update --output graphify-plugins-out/` must be run in the main checkout after merge (function moved between plugin files; the worktree has no graph).
```
