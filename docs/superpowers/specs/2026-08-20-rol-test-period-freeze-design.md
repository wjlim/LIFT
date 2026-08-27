# ROL (ILMN) test-period freeze + WGS-style LIMS gate — design

Date: 2026-08-20
Branch: `feat/rol-test-period-freeze`
Scope: `dags/ILMN_raw_data_only_delivery_dag.py`, `plugins/order_delivery_common.py`,
`plugins/order_delivery_qc.py`, `plugins/order_delivery_transfer.py`, `CLAUDE.md`, tests.
`dags/rol_order_poller_dag.py` is unchanged (it already triggers only sFTP orders).

## Goal

Run a production test period for the ROL sFTP delivery path from **2026-08-24 to 2026-08-28**
(inclusive, UTC) during which the pipeline runs end-to-end **except** the two outward-facing
effects: the customer file transfer (`ftp` task) and the LIMS report upload. At the same time,
implement the currently missing `lims_upload_approval` (HITL) and `submit_report_to_lims`
tasks in `ILMN_raw_data_only_delivery`, mirroring `WGS_raw_data_delivery` — the only intended
difference between the two DAGs is that ROL has no WGS-QC gate (demux confirm alone gates the
merge/transfer).

## 1. Freeze window — extend the shared completion freeze

- Reuse `LIFT_LIMS_COMPLETION_FREEZE_START` / `LIFT_LIMS_COMPLETION_FREEZE_END` (user
  decision). Change the code default END from `2026-08-21` to `2026-08-28`; START stays
  `2026-08-18`. One shared window now covers both the WGS completion test (8/18–8/21) and the
  ROL sFTP test (8/24–8/28).
- Window semantics unchanged: inclusive UTC dates, evaluated at task execution time. All
  existing misconfiguration guards stay (both empty = disabled; one empty / bad format /
  inverted = raise).
- Move `_lims_completion_frozen()` (and the two default constants) from
  `plugins/order_delivery_qc.py` to `plugins/order_delivery_common.py`;
  `order_delivery_qc` re-imports it so existing callers/tests keep working. Reason:
  `order_delivery_transfer` also needs the check and transfer→qc would risk an import cycle.
- Deployment note: `.env` values override code defaults. Check dev and prod `.env` for these
  keys at deploy time and update them to `2026-08-18` / `2026-08-28` if set. Update the
  CLAUDE.md freeze table defaults.

## 2. ftp transfer freeze (ILMN only, opt-in)

- `deliver_ftp` gains a keyword parameter `honor_completion_freeze: bool = False`. Only the
  `ftp` task of `ILMN_raw_data_only_delivery` sets
  `op_kwargs={"honor_completion_freeze": True}` — flex_seq, WGS, and every other caller are
  unaffected.
- Order of checks inside `deliver_ftp` when the flag is set:
  1. `CI_` orders are **exempt** from the freeze (checked first) so `integration:test:rol`
     still delivers and passes during the window.
  2. If `_lims_completion_frozen()`: log the would-be transfer (file list + destination dir),
     then raise `AirflowSkipException`.
- Cascade: the skipped `ftp` propagates through `verify_file_sizes` and `notify_google_chat`
  (`none_failed_min_one_success` → skip) and on to `lims_upload_approval` /
  `submit_report_to_lims` (default `all_success` → skip). Freezing the single `ftp` task
  therefore suppresses both outward effects; the submit task's own freeze check is defense in
  depth (and covers manual re-runs of submit alone).
- Recovery after the window: for each held run, clear the `ftp` task instance in the Airflow
  UI; transfer → verify → notify → HITL → LIMS submit then resume normally. Nothing does this
  automatically — same operational contract as the WGS backlog note in CLAUDE.md, which will
  be extended to mention the `ftp` backlog.

## 3. ILMN DAG restructure (= WGS structure minus the WGS-QC gate)

Removed:
- `operator_approval` (ApprovalOperator before delivery) and `upload_report_to_lims`.
- `sqs_clean_up`, `fastqc_clean_up`, `report_clean_up` — they would delete the report run_dir
  (and its zip) before `submit_report_to_lims` finds it. As in WGS, workspaces under
  `/data/shared/Analysis/BI/tmp` are intentionally left in place (manual cleanup).

Kept (explicit user requirement):
- `prepare_bcl_and_sav_deliverables`, `prepare_undetermined_deliverables`,
  `prepare_demux_summary` — they alone gate `deliverables_ready_sensor`, so a report failure
  skips the LIMS branch but never blocks customer data delivery.
- The demux-confirm gate stays exactly as today: `parse_confirm_lanes → cat_merge_fastq`.
  No `wgs_qc_check` / `validate_qc_lib_count` tasks are added.
- `collect_fastq_deliverables` keeps hanging off `resolve_fastq_paths` (no
  `use_merged_fastq`), as today.

New ordering edge (race guard):
- `cat_merge_fastq >> branch_transfer_method`. Today the delivery branch implicitly waits for
  the merge because the clean_up tasks (downstream of the whole QC chain) gate
  `deliverables_ready_sensor`. Removing them re-opens the exact race fixed in WGS (78556af):
  the branch, gated only on the fast `prepare_*` sensor, races ahead of the ~30-min merge,
  reads an empty `prepared_fastq_files` XCom, and deliver_* silently falls back to the raw
  per-lane fastq. A direct edge preserves today's ordering without changing what
  `fastq_deliverables` contains.

Added tail (mirrors WGS):
- `[notify_google_chat, report_watch] >> lims_upload_approval (ApprovalOperator,
  fail_on_reject=True, body=LIMS_UPLOAD_APPROVAL_BODY) >> submit_report_to_lims`.
- `submit_report_to_lims_task_fn` is added as a module-level ALIAS of
  `submit_wgs_report_to_lims_task_fn` in `order_delivery_qc.py` (the fn already pulls only
  from the `prepare` / `report_submit` task ids present in both DAGs). A full rename would
  churn ~15 log prefixes and six test call sites for no behavior change; the alias plus a
  comment noting the shared log prefix is enough. `WGS_raw_data_delivery_dag.py` is
  untouched; the ILMN task_id is `submit_report_to_lims`.
- The zip-report submission behavior is inherited unchanged: zip discovered with `find`,
  sent as `atchFilePath` via `createAnalysisWork`, app-code-agnostic wait-list pre-check,
  CI skip, and the completion-freeze dry-run-cp + skip path.

Resulting tail graph:

```
[prepare_bcl_and_sav, prepare_undetermined, prepare_demux_summary] >> deliverables_ready_sensor
[deliverables_ready_sensor, validate_delivery_info_syntax, get_worksheet_data,
 collect_fastq_deliverables, cat_merge_fastq] >> branch_transfer_method >> [aws|gcp|globus|ftp]
 >> verify_file_sizes >> notify_google_chat
[notify_google_chat, report_watch] >> lims_upload_approval >> submit_report_to_lims
```

## Error handling

- Frozen `ftp`: `AirflowSkipException` with the full would-be file list in the log; the run
  stays green (skipped tail), the order stays undelivered and open until manually cleared.
- Frozen `submit_report_to_lims`: existing behavior — dry-run cp (fails loudly if the cp
  breaks), then skip with the backlog-clearing instruction in the message.
- Freeze misconfiguration raises (never silently disables) — unchanged.

## Testing

- Unit: freeze-window tests keep passing against the moved helper (update import paths);
  new tests for `deliver_ftp` freeze behavior (flag off = untouched, flag on + CI order =
  delivers, flag on + real order in window = skips with logged file list, outside window =
  delivers).
- DagBag import of both DAGs in the dev-stack container (no import errors, expected task
  list/edges for the new ILMN tail).
- CI: `validate:dags` + `unit:plugins` on the MR; `integration:test:rol` must stay green
  (CI exemption).
- `scripts/integration_test.py` force-approves the ILMN DAG's HITL task by hardcoded id
  (`operator_approval`); it must be updated to `lims_upload_approval` or the monitor phase
  hangs on the new gate.

## Deployment checklist

1. Merge MR, deploy to dev stack, verify DAG parse + one CI ROL run.
2. Check/update `LIFT_LIMS_COMPLETION_FREEZE_*` in dev and prod `.env` (8/18–8/28).
3. After 2026-08-28 (UTC): clear held `ftp` task instances for runs frozen during the window;
   then clear any `submit_report_to_lims` / `submit_wgs_report_to_lims` skips that remain.
4. Set both freeze keys empty (or leave defaults to lapse naturally) once the test period is
   fully closed.
