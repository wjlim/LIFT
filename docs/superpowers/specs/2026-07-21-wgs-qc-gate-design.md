# WGS-QC delivery gate — new `WGS_raw_data_delivery` DAG

**Date:** 2026-07-21
**Status:** Approved (brainstorming)
**New DAG:** `dags/WGS_raw_data_delivery_dag.py`
**Poller change:** `dags/wgs_order_poller_dag.py`
**Unchanged:** `dags/ILMN_raw_data_only_delivery_dag.py` (left exactly as-is)

## Goal

Create a **new dedicated DAG** `WGS_raw_data_delivery` for WGS orders
(`active_orders.app_code == 'WGR'`, `anly_info_nm='[Raw data only] Raw data'`).
It mirrors the `ILMN_raw_data_only_delivery` graph and adds a WGS-QC gate on top
of the existing demux `confirm.txt` check:

1. Parse the per-sample WGS-QC `confirm.txt` and store its PASS/FAIL result in a
   new `sample_sheet_for_delivery.qc_confirm_status` column (mirroring the
   existing `confirm_status`).
2. A sample's FASTQ files are delivered only when **both** demux
   (`confirm_status`) and WGS-QC (`qc_confirm_status`) are strictly `PASS`.
3. After the QC gate, **re-validate** that the number of QC-passed libraries
   equals the customer-ordered count (`yield_pass_cnt`); hold the whole order on
   mismatch.

The `wgs_order_poller` DAG is repointed to trigger `WGS_raw_data_delivery`
instead of `ILMN_raw_data_only_delivery`.

The new DAG has **no human-in-the-loop**: the `operator_approval` `ApprovalOperator`
that `ILMN_raw_data_only_delivery` has is **removed**. Report generation
(SQS/FastQC/report → LIMS) is kept and runs fully automated —
`report_watch >> upload_report_to_lims` directly, with no approval gate in
between. `ILMN_raw_data_only_delivery` itself is **not modified**.

## Inputs / constants

- `wgs_dest_path` (config `wgs_qc.dest_path`, default
  `/data/shared/Analysis/BI/WholeGenomeReSeq`)
- WGS-QC file glob: `{wgs_dest_path}/{order_id}/{sample_id}/*/confirm.txt`
  (discovered via `find {wgs_dest_path}/{order_id} -name confirm.txt`).
- SSH connection for the WGS-QC read: `ssh_remote_server`
  (`_get_sample_sheet_conn_id()`) — the path is under `/shared`.

### WGS-QC `confirm.txt` format (6 columns, tab-delimited)

```
Project      SampleID           AnalysisPath           Lane   Index Seq            PASS/FAIL
AN00000018   PPMI-N_006262_s1   20260618_23TH7VLT4_1   L003   AGTTGGCT-GGCACTCC    PASS
AN00000018   PPMI-N_006262_s1   20260618_23TH7VLT4_1   L004   AGTTGGCT-GGCACTCC    PASS
```

This differs from the demux `confirm.txt` (5 columns, result at index 4), so it
needs its own parser. `PASS/FAIL` is the **last** column (index 5). The header
line (starts with `Project`) is skipped.

## Components

### 1. New module `plugins/wgs_qc.py` (pure parse + SSH read, unit-testable)

- `parse_wgs_qc_confirm_txt(content) -> list[dict]`
  Returns rows of `{project, sample_id, analysis_path, lane, index_seq, result}`.
  Splits on `\t`, requires `>= 6` parts, skips the header / blank lines.

- `parse_wgs_qc_lanes(order_id, ssh_conn_id, wgs_dest_path, *, timeout=120) -> dict`
  Returns:
  ```
  {
    "order_id": str,
    "samples": {
      sample_id: {
        "qc_confirm_status": "PASS" | "FAIL" | "PARTIAL",
        "pass_lanes": [...], "fail_lanes": [...], "analysis_paths": [...],
      }
    },
    "message": str,
  }
  ```
  `find {wgs_dest_path}/{order_id} -name confirm.txt -type f`, `cat` each,
  attribute rows to samples by the `SampleID` column (dir layout irrelevant),
  aggregate per sample: `PASS` iff no fail lanes, `FAIL` iff no pass lanes, else
  `PARTIAL`. Uses the same transient-SSH-retry helper style as
  `sqs_file_validation.parse_confirm_lanes` (retry on socket.timeout / SSHException
  / EOFError / ConnectionError / OSError).

### 2. `prepare()` — detect WGS (`order_delivery_prepare.py`)

Look up `active_orders.app_code` for the order_id (import `ACTIVE_ORDERS_TABLE`
from `order_scheduler`, as `_poll_orders_by_app_code` already does). Push
`is_wgs = (app_code == 'WGR')` to XCom (key `is_wgs`) and add it to the return
dict. Cheap single-row query; other DAGs sharing `prepare` ignore the extra key.

This drives the WGS filter in the shared `collect_fastq_deliverables` task
(component 6). In the new DAG all orders are WGR → `is_wgs=True`;
`ILMN_raw_data_only_delivery` no longer receives WGR orders → `is_wgs=False` →
its `collect` behaviour is unchanged.

### 3. DDL / migration (`order_delivery_common.py`)

- Add `qc_confirm_status VARCHAR(32) NULL` to `SAMPLE_SHEET_FOR_DELIVERY_DDL`
  (`CREATE TABLE`, for fresh tables).
- Add `SAMPLE_SHEET_FOR_DELIVERY_MIGRATION_SQL` — a `DO $$ ... ADD COLUMN IF NOT
  EXISTS` block mirroring `order_scheduler.ACTIVE_ORDERS_MIGRATION_SQL` — for
  existing tables.
- Execute the migration alongside the DDL in `resolve_fastq_paths`
  (which already runs `SAMPLE_SHEET_FOR_DELIVERY_DDL`).

### 4. New task `wgs_qc_check_task_fn` (`order_delivery_fastq.py`)

Alongside `parse_confirm_lanes_task_fn`.
- Read `is_wgs` from `prepare` XCom. If not WGS → log + `return {"is_wgs": False}`
  (a **success no-op**, so downstream `all_success` still fires — no skip). In the
  new DAG this is always WGS; the guard is defensive for reuse.
- Else → `parse_wgs_qc_lanes(...)`, then per sample
  `UPDATE sample_sheet_for_delivery SET qc_confirm_status=%s WHERE project=%s AND
  sample_id=%s`. Push `wgs_qc_info` to XCom. Config + SSH conn as in "Inputs".

### 5. Post-QC re-validation

- Helper `validate_order_qc_lib_count(order_id, conn, sample_sheet_table,
  deliverables_table)` in `delivery_verify.py` — like `validate_order_lib_count`
  but the count is restricted to QC-passed rows:
  ```sql
  SELECT COUNT(DISTINCT lib_id)
    FROM "<sample_sheet>"
   WHERE project = %s
     AND confirm_status = 'PASS'
     AND qc_confirm_status = 'PASS'
     AND lib_id IS NOT NULL AND TRIM(lib_id) != ''
  ```
  Compared to `yield_pass_cnt`. Raise `ValueError` on mismatch or NULL
  `yield_pass_cnt` (holds the whole order).
- Task `validate_qc_lib_count_task_fn` (`order_delivery_fastq.py`): if not WGS →
  no-op return; else call the helper.

### 6. `collect_fastq_deliverables` filtering (`order_delivery_fastq.py`)

Shared task; behaviour keyed on `is_wgs`.
- **WGS:** query `{sample_id: (confirm_status, qc_confirm_status)}` from
  `sample_sheet_for_delivery`; build the allowed set = sample_ids with
  `confirm_status == 'PASS' AND qc_confirm_status == 'PASS'` (strictly PASS —
  `PARTIAL` excluded). Filter `sample_sheet_rows` to allowed sample_ids before
  `prepare_fastq_deliverables_for_order`. Log excluded samples; warn if zero
  samples remain.
- **Non-WGS:** unchanged (all rows) — keeps `ILMN_raw_data_only_delivery` and
  every other caller identical.

### 7. New DAG file `dags/WGS_raw_data_delivery_dag.py`

`dag_id="WGS_raw_data_delivery"`, tags `["wgs", "raw_data", "delivery"]`. Same
imports/operators as `ILMN_raw_data_only_delivery_dag.py`, PLUS two new
`PythonOperator`s (`wgs_qc_check`, `validate_qc_lib_count`), and **minus** the
`operator_approval` `ApprovalOperator` (no HITL — do not import `ApprovalOperator`
or `OPERATOR_APPROVAL_BODY`). Wiring differs around `collect_fastq_deliverables`
and the report chain:

```
check_deliverables ─┬─ parse_confirm_lanes ─┐   (parse_confirm_lanes also
                    └─ wgs_qc_check ────────┤    continues to cat_merge_fastq …)
                                            ▼
                                  validate_qc_lib_count
                                            ▼
                              collect_fastq_deliverables ──▶ branch_transfer_method
```

- Instead of `resolve_fastq_paths >> collect_fastq_deliverables` (as in ILMN),
  use `[parse_confirm_lanes, wgs_qc_check] >> validate_qc_lib_count >> collect_fastq_deliverables`.
- Add `check_deliverables >> wgs_qc_check`.
- **Report chain without HITL:** replace ILMN's
  `report_watch >> operator_approval >> upload_report_to_lims` with
  `report_watch >> upload_report_to_lims` (drop `operator_approval` entirely).
  `upload_report_to_lims >> [sqs_clean_up, fastqc_clean_up, report_clean_up]` and
  the `deliverables_ready_sensor` fan-in are unchanged.
- Everything else (`prepare → resolve_fastq_paths`, the
  `get_worksheet_data → validate_lib_count → check_deliverables` chain, the
  SQS/FastQC/report → `upload_report_to_lims` chain,
  `deliverables_ready_sensor`, `resolve_delivery_method`, `branch_transfer_method`
  → aws/gcp/globus/ftp → verify → notify) is identical to
  `ILMN_raw_data_only_delivery`.

### 8. Poller change (`dags/wgs_order_poller_dag.py`)

Change `TriggerDagRunOperator.partial(trigger_dag_id=...)` from
`"ILMN_raw_data_only_delivery"` to `"WGS_raw_data_delivery"`. Update the module
docstring accordingly. `poll_wgs_orders` is unchanged.

### 9. CI integration test (`scripts/integration_test.py`)

The `integration:test:wgs` job (`.gitlab-ci.yml`, `CI_ORDERS=wgs`) seeds one WGS
order and monitors its delivery DAG. It must now route to `WGS_raw_data_delivery`
and stage a WGS-QC `confirm.txt` so the new gate passes. `.gitlab-ci.yml` needs
**no change** — it keys on `CI_ORDERS`, never the DAG id.

Concrete edits (all guarded by `RUN_WGS`, so ROL/flex-seq paths are untouched):

- **`DELIVERY_RUNS`** — map `WGS_ORDER_ID` to `("WGS_raw_data_delivery", WGS_ORDER_ID)`
  instead of `("ILMN_raw_data_only_delivery", …)`. (ROL stays on `ILMN_raw_data_only_delivery`.)
- **`CI_DAGS`** (unpause list) — unpause `WGS_raw_data_delivery` when `RUN_WGS`;
  keep `ILMN_raw_data_only_delivery` only for `RUN_ROL`.
- **`phase_trigger`** `delivery_dags` — same split: WGS → `WGS_raw_data_delivery`,
  ROL → `ILMN_raw_data_only_delivery`.
- **New constant `CI_WGS_QC_DIR`** = `{wgs_dest_base}/{WGS_ORDER_ID}` where
  `wgs_dest_base` defaults to `/data/shared/Analysis/BI/WholeGenomeReSeq`
  (matching the plugin `wgs_qc.dest_path` default).
- **`phase_stage`** — for the WGS order, additionally write a 6-column WGS-QC
  `confirm.txt` per sample at `{CI_WGS_QC_DIR}/{sample_id}/{CI_DEMULTI_PATH}/confirm.txt`
  (so the plugin glob `{dest}/{order_id}/{sample_id}/*/confirm.txt` matches),
  header + one `PASS` row per (sample, lane):
  `Project\tSampleID\tAnalysisPath\tLane\tIndex Seq\tPASS/FAIL`. This makes
  `wgs_qc_check` write `qc_confirm_status='PASS'`, so the `collect` filter keeps
  the sample and delivery proceeds.
- **`cleanup_remote`** — add `CI_WGS_QC_DIR` to the parallel-`rm` path list so the
  staged WGS-QC tree is removed.

**No seeding change for the re-validation:** the WGS order is already seeded with
`yield_pass_cnt=0` and CI has no `getWorksheetData`, so `lib_id` stays NULL →
`COUNT(DISTINCT lib_id WHERE PASS+PASS) = 0 == yield_pass_cnt = 0` →
`validate_qc_lib_count` passes, exactly as the existing `validate_lib_count` does.

## Edge cases

- **Strictly PASS:** demux `PARTIAL` is excluded for WGS — only full `PASS`+`PASS`
  delivers.
- **Missing WGS-QC `confirm.txt` for a sample** → that sample has NULL
  `qc_confirm_status` → excluded → the re-validation count falls short of
  `yield_pass_cnt` → order held (raise).
- **`ILMN_raw_data_only_delivery`** keeps running unchanged for any order still
  routed to it; the shared plugin edits are no-ops there (`is_wgs=False`, and the
  two new tasks are not wired into its graph).

## Testing (TDD)

- `parse_wgs_qc_confirm_txt`: header skip, 6-col parse, short/blank lines ignored,
  case-insensitive PASS/FAIL.
- `parse_wgs_qc_lanes`: aggregation → PASS / FAIL / PARTIAL; multiple confirm.txt
  under one order; no confirm.txt found → empty samples.
- `validate_order_qc_lib_count`: match passes; short count raises; NULL
  yield_pass_cnt raises; only PASS+PASS rows counted.
- `collect_fastq_deliverables` WGS filter: excludes FAIL / PARTIAL / NULL-qc
  samples; non-WGS unfiltered.
- DAG import / `validate:dags` parse check for the new `WGS_raw_data_delivery`
  DAG and the modified poller.
- CI: `integration:test:wgs` runs end-to-end against `WGS_raw_data_delivery` with a
  staged WGS-QC `confirm.txt`, proving the poller → new DAG → WGS-QC gate →
  re-validation → delivery path.

## Out of scope

- No changes to `ILMN_raw_data_only_delivery` or the demux `confirm_status`
  semantics or the ROL lane gate.
- No changes to non-WGS delivery behaviour.
- Per-(run_dir, lane) resolution beyond per-sample aggregation.
