# GitLab CI Integration Test — Design Spec

**Date:** 2026-05-01
**Branch:** `feat/order_delivery_triggerer_improvements`

---

## Goal

Upgrade the GitLab CI pipeline from static DAG-import validation to a full end-to-end integration test that:

1. Stages real FASTQ test data on the shared shared filesystem
2. Forces `flex_seq_poller` and `rol_order_poller` to fire via DB manipulation
3. Monitors the Asset-triggered delivery DAGs through the full pipeline (including SGE jobs)
4. Auto-approves the `operator_approval` HITL gate via the Airflow REST API
5. Verifies all test files arrive at the FTP destination (`test@test.com`)
6. Deletes all test artifacts unconditionally at the end

---

## Scope

**In scope:** `flex_seq_poller` → `flex_seq_delivery_dag` and `rol_order_poller` → `rol_order_delivery_dag`

**Out of scope:** `ultima_dv_poller` (requires CRAM files + AWS HealthOmics — incompatible with FASTQ test data)

---

## CI Pipeline Structure

```yaml
stages:
  - validate      # existing
  - integration   # new

integration:test:
  stage: integration
  script:
    - /usr/bin/python3 scripts/integration_test.py
  rules:
    - if: $CI_PIPELINE_SOURCE == "merge_request_event"
    - if: $CI_COMMIT_BRANCH == "main"
```

The `validate:dags` job (existing) is unchanged. The `integration:test` job runs after it, against the live Docker Compose stack on `gatekeeper`.

---

## Required CI Environment Variables

Configured in GitLab → Settings → CI/CD → Variables:

| Variable | Description |
|---|---|
| `AIRFLOW_API_URL` | e.g. `http://localhost:8091` |
| `AIRFLOW_API_USER` | Airflow admin username |
| `AIRFLOW_API_PASSWORD` | Airflow admin password |
| `PRODUCTION_DB_HOST` | Prod DB host (already in `.env`) |
| `PRODUCTION_DB_PORT` | e.g. `5443` |
| `PRODUCTION_DB_USER` | Prod DB user |
| `PRODUCTION_DB_PASSWORD` | Prod DB password |
| `PRODUCTION_DB_NAME` | Prod DB name |

**SSH and FTP connections** (`datatransfer_conn`, `ssh_remote_server`, and the FTP delivery connection) are pre-configured in the Airflow dev server via **Admin → Connections** GUI. The integration test script retrieves connection credentials at runtime via `GET /api/v2/connections/{conn_id}` using the Airflow API credentials above — no separate CI variables needed.

---

## Test Data

**Source:** `resources/AN00000005/` in the repository

```
resources/AN00000005/
    1028_2n_10P_SCM1/     ← 2 FASTQ .gz + .md5
    1363_2n_10P_SCM2/     ← 2 FASTQ .gz + .md5
    Undetermined_L005/    ← staged but not seeded into sample_sheet (undetermined type)
    OrderInfo.txt
```

**Staged path on remote:**
```
/data/shared/tmp/ci_AN00024818_{CI_PIPELINE_ID}/
```

Copied via `datatransfer_conn` SSH at the start of the test. Deleted via `datatransfer_conn` SSH in cleanup. The path is mounted on both `datatransfer_conn` and `ssh_remote_server`, so all pipeline steps can access it.

---

## Test Order IDs

Two test orders are created per CI run, keyed by `CI_PIPELINE_ID` to prevent collisions:

| Order ID | Poller | DAG triggered |
|---|---|---|
| `CI_FLEXSEQ_{CI_PIPELINE_ID}` | `flex_seq_poller` | `flex_seq_delivery_dag` |
| `CI_ROL_{CI_PIPELINE_ID}` | `rol_order_poller` | `rol_order_delivery_dag` |

---

## DB Seeding Schema

### `order_level_deliverables_info`

Two rows (one per test order):

| Column | CI_FLEXSEQ row | CI_ROL row |
|---|---|---|
| `order_id` | `CI_FLEXSEQ_{id}` | `CI_ROL_{id}` |
| `ord_grde_nm` | `'Fast-seq'` | *(null)* |
| `email1` | `'test@test.com'` | `'test@test.com'` |
| `lib_resl_rsn_nm` | `'sFTP'` | `'sFTP'` |
| `status` | `'ready'` | `'ready'` |

### `active_orders`

One row (ROL only — required by `rol_order_poller` JOIN):

| Column | Value |
|---|---|
| `order_id` | `CI_ROL_{id}` |
| `app_code` | `'ROL'` |

### `sample_sheet_for_delivery`

Four rows (2 samples × 2 orders):

| Column | Value |
|---|---|
| `project` | `CI_FLEXSEQ_{id}` or `CI_ROL_{id}` |
| `sample_id` | `1028_2n_10P_SCM1` or `1363_2n_10P_SCM2` |
| `fq1` | `/data/shared/tmp/ci_AN00024818_{id}/{sample}/<first .fastq.gz>` (resolved at runtime via glob) |
| `fq2` | `/data/shared/tmp/ci_AN00024818_{id}/{sample}/<second .fastq.gz>` (resolved at runtime via glob) |
| `unique_key` | `{order_id}_{sample_id}` |

---

## Test Script Phases (`scripts/integration_test.py`)

All phases run inside a single `try/finally`. Cleanup always fires.

```
try:
    Phase 1 — STAGE    scp resources/AN00000005/* → /data/shared/tmp/ci_AN00024818_{id}/
                        via datatransfer_conn SSH (timeout: 2 min)

    Phase 2 — SEED     INSERT rows into order_level_deliverables_info,
                        active_orders, sample_sheet_for_delivery
                        via psycopg2 to PRODUCTION_DB (timeout: 30 s)

    Phase 3 — TRIGGER  POST /api/v2/dags/flex_seq_poller/dagRuns
                        POST /api/v2/dags/rol_order_poller/dagRuns
                        Poll both runs → success (timeout: 3 min)

    Phase 4 — MONITOR  Poll GET /api/v2/dags/*/dagRuns until delivery runs appear
                        When operator_approval task = "deferred":
                          POST approval via Airflow HITL API
                        Poll until both delivery runs → success (timeout: 30 min)

    Phase 5 — VERIFY   Connect to FTP, list directories for test@test.com:
                          test@test.com/CI_FLEXSEQ_{id}/
                          test@test.com/CI_ROL_{id}/
                        Assert all FASTQ files from AN00000005/ are present
                        (timeout: 2 min)

    sys.exit(0)

except Exception as e:
    print(f"INTEGRATION TEST FAILED: {e}")
    exit_code = 1

finally:
    # Each step wrapped in bare except — one failure does not block the others
    cleanup_db(test_order_ids)           # DELETE FROM order_level_deliverables_info WHERE order_id IN (...)
                                         # DELETE FROM active_orders WHERE order_id IN (...)
                                         # DELETE FROM sample_sheet_for_delivery WHERE project IN (...)
    cleanup_remote(staged_path)          # rm -rf via datatransfer_conn SSH
    cleanup_ftp("test@test.com", ...)    # remove FTP dirs for both test orders
    sys.exit(exit_code if defined else 0)
```

---

## Phase Timeouts

| Phase | Timeout | Reason |
|---|---|---|
| Stage files | 2 min | Small FASTQ test files |
| Seed DB | 30 s | Simple INSERTs |
| Trigger + poller | 3 min | Poller runs are lightweight |
| Monitor delivery | 30 min | SGE jobs (sqs, fastqc, report) dominate |
| Verify FTP | 2 min | File listing only |

---

## FTP Verification Criteria

Pass condition: for each test order, the FTP directory `{ftp_base}/test@test.com/{order_id}/` must contain **all FASTQ files** from the corresponding sample directories in `resources/AN00000005/` (filenames match, sizes > 0).

`Undetermined_L005/` files and `OrderInfo.txt` are excluded from the assertion (not seeded as FASTQ deliverables).

---

## Cleanup Guarantee

Cleanup runs unconditionally via `finally`. Each of the three cleanup steps (`cleanup_db`, `cleanup_remote`, `cleanup_ftp`) is wrapped in its own `try/except` with a `logger.warning` so that a failure in one step does not prevent the others from running.

**DB cleanup deletes all rows seeded by this run:**
- `DELETE FROM order_level_deliverables_info WHERE order_id IN (CI_FLEXSEQ_{id}, CI_ROL_{id})`
- `DELETE FROM active_orders WHERE order_id IN (CI_ROL_{id})`
- `DELETE FROM sample_sheet_for_delivery WHERE project IN (CI_FLEXSEQ_{id}, CI_ROL_{id})`

If cleanup itself fails (e.g. SSH unreachable), a warning is printed — the CI job still exits with the test result code, not the cleanup error code.

---

## Files to Create / Modify

| File | Action |
|---|---|
| `.gitlab-ci.yml` | Add `integration` stage + `integration:test` job |
| `scripts/integration_test.py` | New — full test script |
