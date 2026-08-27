# ROL Multiplexing-Run Lane-Completeness Gate — Design

**Date:** 2026-06-09
**Status:** Approved (pending spec review)
**Scope:** `rol_order_poller` → `ILMN_raw_data_only_delivery` trigger path only.

## Problem

`order_info_scheduler` marks an order `ready` when the experiment is "done":
`libCnt == cancelCnt + yieldPassCnt` (from `getAnalysisListDetails`). `rol_order_poller`
(every 5 min) then picks `app_code='ROL'` orders whose
`order_level_deliverables_info.status='ready'` and triggers `ILMN_raw_data_only_delivery`.

For a `Multiplexing Run` library that is spread across multiple lanes, LIMS increments
`yieldPassCnt` as soon as **one** lane passes its yield check, instead of requiring **all**
lanes of that library to pass. Consequently `yieldPassCnt` reaches the
`libCnt - cancelCnt` threshold prematurely, the order is marked `ready` early, and delivery
is triggered before every lane's FASTQ exists.

LIMS has informed us this cannot be fixed on their side, so LIFT must add its own
lane-completeness gate before triggering delivery for ROL orders.

## Goal

Before `rol_order_poller` triggers `ILMN_raw_data_only_delivery` for a ROL order, verify that
**every** `Multiplexing Run` library has had **all** of its lanes pass yield. Orders that are
not yet lane-complete are held (not triggered) and re-checked on subsequent polls, and are
shown unambiguously on the delivery dashboard.

## Non-Goals

- No change to the WGS, FLEX, or Ultima poller paths.
- No change to the LIMS-side `yieldPassCnt` computation (not possible).
- No change to the scheduler's `ready` decision logic (kept out of scope to limit blast
  radius; the gate lives entirely in the ROL poller path).

## Approach

A LIFT-side lane gate inside the ROL poller (`poll_rol_orders`). No new DAG; the gate is
self-correcting because held orders stay re-checkable and are re-evaluated every 5 minutes.

### Data sources

| Need | Source | Notes |
|------|--------|-------|
| Which libs are `Multiplexing Run` | `getSampleDetails` API (`runTypeNm`) | New fetch; not yet wired into LIFT |
| Required lane count per sample | `sample_sheet_for_delivery`: distinct `(run_dir, lane)` per `sample_id` | Populated at scheduler sync time |
| Passed lanes per sample | `parse_confirm_lanes(order_id, …)` → per-sample `pass_lanes`/`fail_lanes` | Reads remote `confirm.txt`; callable at poll time, independent of the delivery DAG |

**Join key:** `getSampleDetails.ordSmplNm` ↔ `sample_sheet_for_delivery.sample_id`.
At poll time `sample_sheet_for_delivery.lib_id`/`smpl_id` are still NULL (they are only
enriched later by `get_worksheet_data` inside the delivery DAG), but `sample_id` (the CSV
SampleID, e.g. `CGLI651P_5B_lib3`) is populated at sync time and is the key
`parse_confirm_lanes` already matches on. The exact name-equality between `ordSmplNm` and
`sample_id` is to be verified against live data during implementation.

## Components

### 1. New table `sample_lib_details`

Stores the full `getSampleDetails` payload, one row per sample-library, keyed
`(order_id, lib_id)`. Created idempotently (DDL `CREATE TABLE IF NOT EXISTS`) like the other
delivery tables, defined in `order_delivery_common.py`.

Columns (from `getSampleDetails`):
`order_id, smpl_id, lib_id, ord_smpl_nm, lib_nm, gene_type_nm, lib_type_nm, lib_kit_nm,
applion_type_nm, phi_pt, idx_seq7, idx_seq5, idx_cycle, run_type_nm, run_grop_no,
run_scale_nm, run_ct, run_dpth, same_lib_yn, lib_prgr_stat_nm, last_lib_wsh_id,
lib_wsh_crtn_yn, lib_bi_stat_nm, lib_pren_ord_no`

Computed/bookkeeping columns:
`required_lane_cnt INTEGER, pass_lane_cnt INTEGER, lane_complete BOOLEAN, updated_at TIMESTAMPTZ`

Primary key: `(order_id, lib_id)`. Upsert (`ON CONFLICT (order_id, lib_id) DO UPDATE`) so each
poll refreshes the row.

### 2. `getSampleDetails` fetch

- `fetch_sample_details_from_api(ord_no, api_key)` in `order_scheduler.py`, mirroring
  `fetch_order_details_from_api`: POST `{"ordNo": ord_no}` to
  `https://api.example.com/api/private/ngsOrd/getSampleDetails`, same SSL/header handling,
  returns the parsed JSON (`{"data": [...], "error": ...}`).
- `bin/getSampleDetails.sh` for parity with `getOrderDetails.sh` / `getWorksheetData.sh`.

### 3. Lane gate (in `poll_rol_orders`)

The gate is applied **only** to the ROL poller path. `_poll_orders_by_app_code` is
parameterized (e.g. an optional gate hook / flag) so the WGS and other callers are unchanged.

Per candidate ROL order (those with `status IN ('ready','lane_incomplete')`):

1. Fetch `getSampleDetails` → upsert all rows into `sample_lib_details`.
2. Call `parse_confirm_lanes(order_id, conn_id, project_root)` → per-sample
   `pass_lanes` / `fail_lanes` / `confirm_status`.
3. For each library where `run_type_nm == 'Multiplexing Run'`:
   - `required_lane_cnt` = distinct `(run_dir, lane)` in `sample_sheet_for_delivery` for that
     sample.
   - `pass_lane_cnt` = distinct `(run_dir, lane)` that passed (from `parse_confirm_lanes`).
   - `lane_complete = (required_lane_cnt >= 1) and (pass_lane_cnt >= required_lane_cnt)`.
   - Persist `required_lane_cnt`, `pass_lane_cnt`, `lane_complete` to `sample_lib_details`.
   - Non-`Multiplexing Run` libraries keep current single-lane semantics → treated as complete.
4. Decision:
   - **All libraries `lane_complete`** → mark `order_level_deliverables_info.status='triggered'`
     and emit the trigger item (current behavior).
   - **Otherwise** → set `order_level_deliverables_info.status='lane_incomplete'` **and**
     `active_orders.parsing_status='incomplete'`; emit **no** trigger item.

### 4. Status / dashboard

- Poller candidate SELECT widened from `status='ready'` to
  `status IN ('ready','lane_incomplete')`, so held orders keep being re-evaluated every poll.
- The scheduler's `upsert_order_detail` already excludes `status` on `ON CONFLICT`
  (`order_scheduler.py:239`), so re-enrolling a held order (via `parsing_status='incomplete'`)
  never clobbers `order_level_deliverables_info.status='lane_incomplete'`.
- `parsing_status='incomplete'` re-enrolls the order in the scheduler loop
  (`get_active_orders` reprocesses `pending`/`incomplete`), keeping its API data fresh. It may
  oscillate `incomplete`↔`ready` across scheduler/poller runs; the stable held marker the
  dashboard reads is `order_level_deliverables_info.status='lane_incomplete'`.
- Update the parsing_status lifecycle comment to document `lane_incomplete` interaction.
- `order_delivery_dashboard_plugin.py`: add a `lane_incomplete` status-badge style and a
  filter option so the held state is unambiguous on the dashboard (which reads
  `order_level_deliverables_info.status`).

## Data Flow

```
order_info_scheduler (30m)
  └─ getAnalysisListDetails: libCnt == cancelCnt + yieldPassCnt  → status='ready' (premature for multi-lane)

rol_order_poller.poll_rol_orders (5m)
  ├─ SELECT ROL orders WHERE status IN ('ready','lane_incomplete')
  ├─ getSampleDetails → upsert sample_lib_details
  ├─ parse_confirm_lanes(confirm.txt) → pass/fail lanes per sample
  ├─ per Multiplexing Run lib: required_lane_cnt vs pass_lane_cnt → lane_complete
  ├─ all complete?
  │     YES → status='triggered', emit trigger → ILMN_raw_data_only_delivery
  │     NO  → status='lane_incomplete', parsing_status='incomplete', no trigger (re-checked next poll)
```

## Testing

Unit tests with mocked `getSampleDetails` API, mocked `parse_confirm_lanes`, and a test DB
(or mocked DB layer):

1. **Single-lane order** (no multiplexing) → triggers, `status='triggered'`.
2. **2-lane multiplexing, 1 lane passed** → held, `status='lane_incomplete'`,
   `parsing_status='incomplete'`, no trigger emitted.
3. **2-lane multiplexing, both lanes passed** → triggers, `status='triggered'`.
4. **Mixed** (one multiplexing lib incomplete + one non-multiplexing lib complete) → held,
   because not all libraries are complete.
5. **Re-check transition**: an order previously `lane_incomplete` whose lanes now all pass →
   triggers on the next poll.

Verify `sample_lib_details` is upserted with correct `required_lane_cnt`/`pass_lane_cnt`/
`lane_complete` in each case.

## Open Items (verify at implementation time)

- Exact name equality between `getSampleDetails.ordSmplNm` and
  `sample_sheet_for_delivery.sample_id` (fall back to `libNm`/`lib_id` mapping if they differ).
- Lane identity granularity: confirm `(run_dir, lane)` is the correct unique-lane key for
  multi-run multiplexing orders (vs. lane alone within a single run).
