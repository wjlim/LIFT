# WGR delivery gating: Service Group (CLIA) and Species (human)

**Date:** 2026-08-17
**Question:** for `appCode == 'WGR'`, deliver only when the research group is **not CLIA** and the
genome is **human**. Which columns hold those two facts?

**Answer in one line:** species is `order_level_deliverables_info.smpl_spe_nm`; Service Group is
**not in the database or the LIMS API at all** — it exists only in a cluster file that is absent
for every WGR order at poll time.

---

## 1. Species / genome — resolved

| | |
| --- | --- |
| DB column | `order_level_deliverables_info.smpl_spe_nm` |
| LIMS API field | `smplSpeNm` — "Sample species name" (`getAnalysisListDetails`, `getOrderDetails`, `getSampleDetails`) |
| Human value | exactly `Homo sapiens(human)` |
| Also mirrored in | `sample_sheet_for_delivery.species` (identical string) |

Observed values across `order_level_deliverables_info` (130 rows):

| value | rows |
| --- | --- |
| `Homo sapiens(human)` | 127 |
| `Other` | 2 |
| `NULL` | 1 |

Restricted to `active_orders.app_code = 'WGR'` (50 rows with a deliverables row):

| value | rows |
| --- | --- |
| `Homo sapiens(human)` | 48 |
| `Other` | 1 |
| `NULL` | 1 |

So a human-only gate excludes 2 of 50 current WGR orders.

**Two different species vocabularies exist — do not mix them.** The DB/LIMS use
`Homo sapiens(human)`; `OrderInfo.txt` on the cluster uses the bare token `Human`. A comparison
written against the wrong vocabulary silently matches nothing.

| source | human token | other observed values |
| --- | --- | --- |
| `smpl_spe_nm` / `smplSpeNm` | `Homo sapiens(human)` | `Other` |
| `OrderInfo.txt` `Species` column | `Human` | `Animal`, `Other`, `Bacteria`, `Plants`, `Fungi`, `Virus` |

## 2. Service Group / CLIA — not available where the poller runs

### It is not in the database

Scanned **86 text columns across all 4 tables** (`active_orders`,
`order_level_deliverables_info`, `sample_lib_details`, `sample_sheet_for_delivery`) for the
literal `CLIA`: **zero matches**.

`dataqc_div_nm` ("Data QC division or classification") is the only division-like column and is
`NULL` in **130 of 130** rows. `sample_sheet_for_delivery.operator` is `N`, not a group.

### It is not in the LIMS API

- `getOrderDetails` live response for `AN00000015`: 43 fields, none research-group-like.
- `getActiveOrders`: returns only `ordNo` and `appCode`.
- `getAnalysisListDetails` / `getSampleDetails` (`docs/API_spec.md`): no such field.

### It is in `OrderInfo.txt`, which is a different format than expected

`/data/shared/Analysis/Project/{order_id}/OrderInfo.txt` is a **TSV with a header row and one
row per sample** — *not* the `Key<TAB>Value` layout that
`plugins/sample_report.py::build_order_info_content` writes. (That function emits
`Service Domain`, a different field; it does not emit `Service Group`.)

Header (1419 of 1462 files):

```
SampleID  Project  Institute  Customer  Librarytype  Description  Platform  Species
SampleType  ApplicationType  RunningType  RunScale  Count  GasketID  Ref_ver
SSBaitDesignID  Contract  Library Kit  Library Protocol  Service Group  pl Id
```

**Parse by header name, never by column index.** Three header variants exist: the standard one,
28 files with a trailing `Business Partner` column, and one file whose header is malformed
(`Project Institute` merged into a single cell).

Value vocabulary across all sample rows:

| `Service Group` | rows |
| --- | --- |
| `RESEARCH` | 87287 |
| `CLIA` | 987 |
| `NGS_HybridizationTE_15NOV21_Rev3.0` | 17 |

The 17 anomalous rows are column-shifted — a `Library Protocol` value has landed in the
`Service Group` cell, and those same rows show `Species = NovaSeqX`. Any implementation must
treat an unrecognised `Service Group` as unknown rather than as "not CLIA".

## 3. File availability, and why the gate retries instead of failing

LIMS generates `OrderInfo.txt` automatically; it is present by the time the order is actually
worked. LIFT never writes it — it only reads it, in `plugins/order_delivery_transfer.py:127`,
where `deliver_ftp` rsyncs it to the customer directory.

A snapshot taken while building this gate showed the file absent for all 50 WGR orders then
sitting at `delivery_triggered`/`triggered`. That snapshot is **not** evidence that the file
arrives late: `WGS_raw_data_delivery` has only ever had 3 runs, all of them CI
(`CI_WGS_*`), so no real WGR order has ever gone through this pipeline. Those statuses were set
by other paths (e.g. `ILMN_raw_data_only_delivery`), so the orders never reached the stage that
produces the file. The sample was unrepresentative.

Timing could not be positively confirmed either, because only 4 active orders have both a file
and a `ready_at`: three TAG orders whose file predates `ready_at` by ~3 days, and one TGS order
whose file arrived ~3 weeks after. (Those `ready_at` values are also identical across orders and
equal to `created_at`, so they look like a backfill rather than a true per-order ready moment.)

The gate therefore does not assume either way. An order whose Service Group cannot be determined
is **held, not failed**, with status `service_group_hold`, and the poller's status clause
includes that status — so the order is re-examined every 5 minutes and recovers by itself the
moment the file appears. That makes the gate correct whether the file is early or late, and it
means a wrong assumption about timing costs a delay rather than an outage or a leak.

## 4. Implementation

| Concern | Where |
| --- | --- |
| Pure parsing + verdict | `plugins/order_info_file.py::service_group_verdict` (no Airflow/SSH/DB, so it is unit-testable without a cluster) |
| SSH read, one connection reused across all candidate orders | `plugins/order_delivery_prepare.py::_read_order_info_files` |
| Per-order classification | `plugins/order_delivery_prepare.py::_wgr_service_group_gate` |
| Wiring | `poll_wgs_orders` → `_poll_orders_by_app_code(service_group_gate=True, human_only=True)` |

Verdicts and the status each produces:

| Verdict | Condition | Order status | Re-polled? |
| --- | --- | --- | --- |
| `deliver` | every sample row has a recognised non-CLIA group | `triggered` | — |
| `clia` | **any** sample row is `CLIA` | `clia_excluded` | no — terminal on purpose |
| `unknown` | file missing/unreadable, no `Service Group` column, no rows, blank cell, or any unrecognised value | `service_group_hold` | yes, every poll |

Non-human orders are filtered in the poller query and left in `ready` with a log line — the same
treatment a non-FTP delivery method already gets. They are neither held nor excluded.

Design points that are load-bearing:

- **Fail-closed, and "not CLIA" is not the same as "safe".** Only a cleanly-parsed file with
  every row recognised delivers. The 17 column-shifted rows on the cluster would sail through a
  naive `!= 'CLIA'` check.
- **Cell-level parsing matters in both directions.** `AN00000016` has a Customer literally named
  `CLIA TEST` while its Service Group is `RESEARCH`; a substring search over the file would
  wrongly block a research order.
- **`CLIA` beats `unknown`.** An order with one clinical sample is clinical however the other
  rows parse, and must not become deliverable later just because the garbage rows were cleaned.
- **Resolve columns by header name.** Position is not stable across the 1462 files.
- **One SSH connection per poll**, via `run_remote(..., client=...)` — the poller runs every 5
  minutes and a handshake per order would hammer the login host.
- **`clia_excluded` is terminal.** Re-polling would re-read the file forever for an order that
  can never be delivered here. Clearing it is a deliberate operator action.
- **The service-group hold does not rewind `parsing_status`.** Only the lane gate does that;
  rewinding here would make the scheduler re-fetch the order from the LIMS API every 5 minutes
  for no reason.

## 5. Verification

- `tests/test_order_info_file.py` — 13 tests over the parser, fixtures mirroring all three real
  header variants and the column-shifted rows. Pure; runs anywhere.
- `tests/test_wgr_service_group_poller.py` — 10 tests over the poller wiring with DB and SSH
  mocked (CLIA excluded, missing file held, held orders re-polled, non-human skipped, SSH outage
  holds everything, mixed batch partitioned correctly).
- **Replayed against 36 real cluster files** (every `CLIA`-containing file found, the
  malformed-header file, the column-shifted files, plus normal ones): 20/20 CLIA excluded,
  15 delivered, 1 column-shifted file held, **zero misclassifications in either direction**.
- Mutation tested. Killed: "not CLIA ⇒ deliverable", "missing file ⇒ deliver", "held orders not
  re-polled", "species filter removed", "CLIA triggered instead of excluded". The two
  SSH-outage mutants survive individually because that path is defended twice (the gate's
  `try/except` and the poller's `.get()` default); removing **both** layers does fail a test, so
  the behaviour is genuinely pinned.

## 6. Still open

Service Group is only obtainable by reading a file over SSH. If LIMS ever exposes it through the
order API (for example by populating `dataqcDivNm`), the gate should move to the existing ETL and
drop the per-poll SSH read entirely — that would be strictly better than what is implemented
here. Until then, `plugins/order_info_file.py` is the single place that knows the file format.
