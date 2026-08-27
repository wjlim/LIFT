# GitLab CI Integration Test — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add an end-to-end integration test to the GitLab CI pipeline that stages FASTQ test data, triggers both `flex_seq_poller` and `rol_order_poller` via DB seeding, monitors delivery DAGs through SGE + HITL gates, verifies FTP delivery, and cleans up unconditionally.

**Architecture:** A single Python script (`scripts/integration_test.py`) runs five phases sequentially inside a `try/finally` block. Phase 1 stages files via SSH, Phase 2 seeds the production DB, Phase 3 triggers pollers via Airflow API, Phase 4 monitors delivery DAGs and auto-approves HITL, Phase 5 verifies FTP results. Cleanup in `finally` deletes DB rows, remote files, and FTP artifacts. SSH/FTP credentials are fetched from Airflow connections (pre-configured via GUI) using the Airflow REST API.

**Tech Stack:** Python 3, psycopg2, paramiko (SSH from Airflow connection creds), ftplib, requests (Airflow REST API)

**Spec:** `docs/superpowers/specs/2026-05-01-gitlab-ci-integration-test-design.md`

---

## File Structure

| File | Action | Responsibility |
|------|--------|----------------|
| `scripts/integration_test.py` | Create | Main integration test script — all 5 phases + cleanup |
| `.gitlab-ci.yml` | Modify | Add `integration` stage + `integration:test` job |

The test script is a single self-contained file. No helper modules — the phases are linear and run once. All functions are private to the script.

---

### Task 1: Scaffold integration test script with config + helpers

**Files:**
- Create: `scripts/integration_test.py`

This task creates the script skeleton: argument parsing, logging, config loading from environment variables, Airflow API helper, and SSH/FTP connection credential fetching.

- [ ] **Step 1: Create the script with imports, config, and Airflow API helper**

```python
#!/usr/bin/env python3
"""
LIFT GitLab CI Integration Test.

Stages FASTQ test data, triggers pollers, monitors delivery DAGs,
auto-approves HITL, verifies FTP delivery, and cleans up.

Usage: python3 scripts/integration_test.py
Env vars: AIRFLOW_API_URL, AIRFLOW_API_USER, AIRFLOW_API_PASSWORD,
          PRODUCTION_DB_HOST, PRODUCTION_DB_PORT, PRODUCTION_DB_USER,
          PRODUCTION_DB_PASSWORD, PRODUCTION_DB_NAME
"""
from __future__ import annotations

import ftplib
import json
import logging
import os
import subprocess
import sys
import time
from pathlib import Path

import psycopg2
import requests
from requests.auth import HTTPBasicAuth

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("integration_test")

# ---------------------------------------------------------------------------
# Config from environment
# ---------------------------------------------------------------------------
AIRFLOW_API_URL = os.environ["AIRFLOW_API_URL"]  # e.g. http://localhost:8091
AIRFLOW_API_USER = os.environ["AIRFLOW_API_USER"]
AIRFLOW_API_PASSWORD = os.environ["AIRFLOW_API_PASSWORD"]
AIRFLOW_AUTH = HTTPBasicAuth(AIRFLOW_API_USER, AIRFLOW_API_PASSWORD)

DB_HOST = os.environ["PRODUCTION_DB_HOST"]
DB_PORT = int(os.environ["PRODUCTION_DB_PORT"])  # 5443
DB_USER = os.environ["PRODUCTION_DB_USER"]
DB_PASSWORD = os.environ["PRODUCTION_DB_PASSWORD"]
DB_NAME = os.environ["PRODUCTION_DB_NAME"]

CI_PIPELINE_ID = os.environ.get("CI_PIPELINE_ID", "local")

# Test order IDs (unique per CI run)
FLEXSEQ_ORDER_ID = f"CI_FLEXSEQ_{CI_PIPELINE_ID}"
ROL_ORDER_ID = f"CI_ROL_{CI_PIPELINE_ID}"
TEST_ORDER_IDS = [FLEXSEQ_ORDER_ID, ROL_ORDER_ID]

# Test data
REPO_ROOT = Path(__file__).resolve().parent.parent
TEST_DATA_DIR = REPO_ROOT / "resources" / "AN00000005"
SAMPLE_DIRS = ["1028_2n_10P_SCM1", "1363_2n_10P_SCM2"]
REMOTE_STAGED_DIR = f"/data/shared/tmp/ci_AN00024818_{CI_PIPELINE_ID}"
TEST_EMAIL = "test@test.com"

# Phase timeouts (seconds)
TIMEOUT_STAGE = 120
TIMEOUT_SEED = 30
TIMEOUT_TRIGGER = 180
TIMEOUT_MONITOR = 1800
TIMEOUT_VERIFY = 120


# ---------------------------------------------------------------------------
# Airflow API helpers
# ---------------------------------------------------------------------------
def airflow_api(method: str, endpoint: str, **kwargs) -> requests.Response:
    """Call Airflow REST API. Raises on non-2xx."""
    url = f"{AIRFLOW_API_URL}/api/v2/{endpoint.lstrip('/')}"
    resp = requests.request(method, url, auth=AIRFLOW_AUTH, timeout=30, **kwargs)
    resp.raise_for_status()
    return resp


def get_airflow_connection(conn_id: str) -> dict:
    """Fetch connection details from Airflow REST API."""
    resp = airflow_api("GET", f"connections/{conn_id}")
    return resp.json()


# ---------------------------------------------------------------------------
# DB helper
# ---------------------------------------------------------------------------
def get_db_conn():
    """Return a psycopg2 connection to the production DB."""
    return psycopg2.connect(
        host=DB_HOST,
        port=DB_PORT,
        user=DB_USER,
        password=DB_PASSWORD,
        dbname=DB_NAME,
    )
```

- [ ] **Step 2: Verify syntax**

Run: `python3 -c "import ast; ast.parse(open('scripts/integration_test.py').read()); print('OK')"`
Expected: `OK`

- [ ] **Step 3: Commit**

```bash
git add scripts/integration_test.py
git commit -m "feat(ci): scaffold integration test with config and API helpers"
```

---

### Task 2: Implement Phase 1 — Stage test data on remote

**Files:**
- Modify: `scripts/integration_test.py`

Stages `resources/AN00000005/` to `/data/shared/tmp/ci_AN00024818_{id}/` on the remote server via SSH (`datatransfer_conn`). Uses `scp` via subprocess since the files are on the CI runner's local disk and need to go to the remote.

- [ ] **Step 1: Add Phase 1 function**

Append to `scripts/integration_test.py`:

```python
# ---------------------------------------------------------------------------
# Phase 1: STAGE — copy test data to remote via datatransfer_conn SSH
# ---------------------------------------------------------------------------
def phase_stage():
    """Copy resources/AN00000005/ to remote /data/shared/tmp/ci_AN00024818_{id}/."""
    logger.info("=== Phase 1: STAGE ===")
    conn_info = get_airflow_connection("datatransfer_conn")
    host = conn_info["host"]
    login = conn_info.get("login", "")
    port = conn_info.get("port") or 22
    extra = json.loads(conn_info.get("extra") or "{}")
    key_file = extra.get("key_file", "")

    # Build SSH options
    ssh_opts = ["-o", "StrictHostKeyChecking=no", "-o", "BatchMode=yes", "-p", str(port)]
    if key_file:
        ssh_opts += ["-i", key_file]
    remote_target = f"{login}@{host}" if login else host

    # Create remote directory
    logger.info("Creating remote directory: %s", REMOTE_STAGED_DIR)
    subprocess.run(
        ["ssh"] + ssh_opts + [remote_target, f"mkdir -p {REMOTE_STAGED_DIR}"],
        check=True,
        timeout=TIMEOUT_STAGE,
    )

    # scp the entire AN00000005 contents
    logger.info("Copying %s to %s:%s", TEST_DATA_DIR, host, REMOTE_STAGED_DIR)
    scp_opts = ["-o", "StrictHostKeyChecking=no", "-o", "BatchMode=yes", "-P", str(port), "-r"]
    if key_file:
        scp_opts += ["-i", key_file]
    # Copy all subdirs + OrderInfo.txt
    items = [str(TEST_DATA_DIR / d) for d in os.listdir(TEST_DATA_DIR)]
    subprocess.run(
        ["scp"] + scp_opts + items + [f"{remote_target}:{REMOTE_STAGED_DIR}/"],
        check=True,
        timeout=TIMEOUT_STAGE,
    )
    logger.info("Phase 1 complete: files staged at %s", REMOTE_STAGED_DIR)
```

- [ ] **Step 2: Verify syntax**

Run: `python3 -c "import ast; ast.parse(open('scripts/integration_test.py').read()); print('OK')"`
Expected: `OK`

- [ ] **Step 3: Commit**

```bash
git add scripts/integration_test.py
git commit -m "feat(ci): add Phase 1 — stage test data on remote via SSH"
```

---

### Task 3: Implement Phase 2 — Seed database

**Files:**
- Modify: `scripts/integration_test.py`

Inserts test rows into `order_level_deliverables_info`, `active_orders`, and `sample_sheet_for_delivery`. FASTQ paths (fq1/fq2) are resolved by listing the remote directory via SSH.

- [ ] **Step 1: Add Phase 2 function**

Append to `scripts/integration_test.py`:

```python
# ---------------------------------------------------------------------------
# Phase 2: SEED — insert test rows into production DB
# ---------------------------------------------------------------------------
def _resolve_remote_fastq_paths(sample_id: str) -> tuple[str, str]:
    """List the remote staged dir for a sample and return (fq1, fq2) paths sorted."""
    conn_info = get_airflow_connection("datatransfer_conn")
    host = conn_info["host"]
    login = conn_info.get("login", "")
    port = conn_info.get("port") or 22
    extra = json.loads(conn_info.get("extra") or "{}")
    key_file = extra.get("key_file", "")

    ssh_opts = ["-o", "StrictHostKeyChecking=no", "-o", "BatchMode=yes", "-p", str(port)]
    if key_file:
        ssh_opts += ["-i", key_file]
    remote_target = f"{login}@{host}" if login else host

    result = subprocess.run(
        ["ssh"] + ssh_opts + [remote_target, f"ls {REMOTE_STAGED_DIR}/{sample_id}/*.fastq.gz"],
        check=True,
        capture_output=True,
        text=True,
        timeout=30,
    )
    fastq_files = sorted(result.stdout.strip().split("\n"))
    if len(fastq_files) < 2:
        raise RuntimeError(f"Expected 2 FASTQ files for {sample_id}, found {len(fastq_files)}")
    return fastq_files[0], fastq_files[1]


def phase_seed():
    """Insert test rows into order_level_deliverables_info, active_orders, sample_sheet_for_delivery."""
    logger.info("=== Phase 2: SEED ===")
    conn = get_db_conn()
    try:
        with conn.cursor() as cur:
            # 1. order_level_deliverables_info — two rows
            for order_id, ord_grde in [(FLEXSEQ_ORDER_ID, "Fast-seq"), (ROL_ORDER_ID, None)]:
                cur.execute(
                    """
                    INSERT INTO "order_level_deliverables_info"
                        (order_id, ord_grde_nm, email1, lib_resl_rsn_nm, status)
                    VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT (order_id) DO NOTHING
                    """,
                    (order_id, ord_grde, TEST_EMAIL, "sFTP", "ready"),
                )
            logger.info("Seeded order_level_deliverables_info: %s", TEST_ORDER_IDS)

            # 2. active_orders — ROL only
            cur.execute(
                """
                INSERT INTO "active_orders" (order_id, app_code)
                VALUES (%s, %s)
                ON CONFLICT (order_id) DO NOTHING
                """,
                (ROL_ORDER_ID, "ROL"),
            )
            logger.info("Seeded active_orders: %s", ROL_ORDER_ID)

            # 3. sample_sheet_for_delivery — 2 samples × 2 orders = 4 rows
            for order_id in TEST_ORDER_IDS:
                for sample_id in SAMPLE_DIRS:
                    fq1, fq2 = _resolve_remote_fastq_paths(sample_id)
                    unique_key = f"{order_id}_{sample_id}"
                    cur.execute(
                        """
                        INSERT INTO "sample_sheet_for_delivery"
                            (run_dir, source_file, dir_num, sample_id, project, fq1, fq2, unique_key)
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (unique_key) DO NOTHING
                        """,
                        (
                            REMOTE_STAGED_DIR,      # run_dir
                            "ci_test",              # source_file
                            0,                      # dir_num
                            sample_id,              # sample_id
                            order_id,               # project
                            fq1,                    # fq1
                            fq2,                    # fq2
                            unique_key,             # unique_key
                        ),
                    )
            logger.info("Seeded sample_sheet_for_delivery: %d rows", len(SAMPLE_DIRS) * len(TEST_ORDER_IDS))

        conn.commit()
    finally:
        conn.close()
    logger.info("Phase 2 complete: DB seeded")
```

- [ ] **Step 2: Verify syntax**

Run: `python3 -c "import ast; ast.parse(open('scripts/integration_test.py').read()); print('OK')"`
Expected: `OK`

- [ ] **Step 3: Commit**

```bash
git add scripts/integration_test.py
git commit -m "feat(ci): add Phase 2 — seed test rows into production DB"
```

---

### Task 4: Implement Phase 3 — Trigger pollers via Airflow API

**Files:**
- Modify: `scripts/integration_test.py`

Triggers `flex_seq_poller` and `rol_order_poller` DAG runs via POST, then polls until both complete with `success` state.

- [ ] **Step 1: Add Phase 3 function**

Append to `scripts/integration_test.py`:

```python
# ---------------------------------------------------------------------------
# Phase 3: TRIGGER — force-fire pollers via Airflow REST API
# ---------------------------------------------------------------------------
def _trigger_dag(dag_id: str) -> str:
    """Trigger a DAG run and return its dag_run_id."""
    resp = airflow_api("POST", f"dags/{dag_id}/dagRuns", json={
        "logical_date": None,
        "conf": {},
    })
    run_id = resp.json()["dag_run_id"]
    logger.info("Triggered %s → run_id=%s", dag_id, run_id)
    return run_id


def _poll_dag_run(dag_id: str, run_id: str, timeout: int) -> str:
    """Poll a DAG run until it reaches a terminal state. Returns the state."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        resp = airflow_api("GET", f"dags/{dag_id}/dagRuns/{run_id}")
        state = resp.json()["state"]
        if state in ("success", "failed"):
            return state
        time.sleep(5)
    raise TimeoutError(f"{dag_id}/{run_id} did not finish within {timeout}s")


def phase_trigger():
    """Trigger flex_seq_poller and rol_order_poller, wait for success."""
    logger.info("=== Phase 3: TRIGGER ===")
    poller_dags = ["flex_seq_poller", "rol_order_poller"]
    runs = {}
    for dag_id in poller_dags:
        runs[dag_id] = _trigger_dag(dag_id)

    for dag_id, run_id in runs.items():
        state = _poll_dag_run(dag_id, run_id, TIMEOUT_TRIGGER)
        if state != "success":
            raise RuntimeError(f"Poller {dag_id} finished with state={state}")
        logger.info("Poller %s completed successfully", dag_id)

    logger.info("Phase 3 complete: both pollers triggered and succeeded")
```

- [ ] **Step 2: Verify syntax**

Run: `python3 -c "import ast; ast.parse(open('scripts/integration_test.py').read()); print('OK')"`
Expected: `OK`

- [ ] **Step 3: Commit**

```bash
git add scripts/integration_test.py
git commit -m "feat(ci): add Phase 3 — trigger pollers via Airflow API"
```

---

### Task 5: Implement Phase 4 — Monitor delivery DAGs + auto-approve HITL

**Files:**
- Modify: `scripts/integration_test.py`

Waits for `flex_seq_delivery` and `rol_order_delivery` DAG runs to appear (triggered by poller Asset events). For `rol_order_delivery`, watches for the `operator_approval` task to enter `deferred` state and auto-approves it. Polls until both delivery DAGs reach `success`.

Key details:
- `flex_seq_delivery` has NO HITL — it goes straight to FTP delivery
- `rol_order_delivery` HAS HITL — `operator_approval` task (ApprovalOperator, `fail_on_reject=True`)
- Airflow 3 HITL approval endpoint: `POST /api/v2/dags/{dag_id}/dagRuns/{run_id}/taskInstances/{task_id}/approve`

- [ ] **Step 1: Add Phase 4 function**

Append to `scripts/integration_test.py`:

```python
# ---------------------------------------------------------------------------
# Phase 4: MONITOR — watch delivery DAGs, auto-approve HITL
# ---------------------------------------------------------------------------
def _find_delivery_run(dag_id: str, timeout: int) -> str:
    """Poll until a new DAG run appears for the delivery DAG. Returns run_id."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        resp = airflow_api("GET", f"dags/{dag_id}/dagRuns", params={
            "order_by": "-logical_date",
            "limit": 5,
        })
        runs = resp.json().get("dag_runs", [])
        for run in runs:
            state = run["state"]
            if state in ("running", "queued", "success", "failed"):
                run_id = run["dag_run_id"]
                logger.info("Found delivery run: %s/%s (state=%s)", dag_id, run_id, state)
                return run_id
        time.sleep(10)
    raise TimeoutError(f"No DAG run appeared for {dag_id} within {timeout}s")


def _auto_approve_hitl(dag_id: str, run_id: str):
    """Watch for operator_approval task in deferred/reschedule state and approve it."""
    logger.info("Watching for HITL operator_approval in %s/%s", dag_id, run_id)
    deadline = time.time() + TIMEOUT_MONITOR
    while time.time() < deadline:
        try:
            resp = airflow_api("GET", f"dags/{dag_id}/dagRuns/{run_id}/taskInstances/operator_approval")
            state = resp.json().get("state", "")
            if state in ("deferred", "up_for_reschedule"):
                logger.info("operator_approval is %s — sending approval", state)
                airflow_api(
                    "PATCH",
                    f"dags/{dag_id}/dagRuns/{run_id}/taskInstances/operator_approval",
                    json={"state": "success"},
                )
                logger.info("HITL auto-approved for %s/%s", dag_id, run_id)
                return
            if state in ("success", "failed", "skipped"):
                logger.info("operator_approval already in terminal state: %s", state)
                return
        except requests.HTTPError as e:
            if e.response is not None and e.response.status_code == 404:
                pass  # Task instance not yet created
            else:
                raise
        time.sleep(10)
    raise TimeoutError("operator_approval never reached deferred state")


def phase_monitor():
    """Wait for delivery DAGs, auto-approve HITL, poll to success."""
    logger.info("=== Phase 4: MONITOR ===")

    # Delivery DAGs triggered by poller Assets
    delivery_dags = {
        "flex_seq_delivery": False,   # no HITL
        "rol_order_delivery": True,   # has HITL (operator_approval)
    }

    run_ids = {}
    for dag_id in delivery_dags:
        run_ids[dag_id] = _find_delivery_run(dag_id, timeout=300)

    # Auto-approve HITL for rol_order_delivery
    for dag_id, has_hitl in delivery_dags.items():
        if has_hitl:
            _auto_approve_hitl(dag_id, run_ids[dag_id])

    # Poll both to completion
    for dag_id, run_id in run_ids.items():
        state = _poll_dag_run(dag_id, run_id, TIMEOUT_MONITOR)
        if state != "success":
            raise RuntimeError(f"Delivery DAG {dag_id} finished with state={state}")
        logger.info("Delivery DAG %s completed successfully", dag_id)

    logger.info("Phase 4 complete: both delivery DAGs succeeded")
```

- [ ] **Step 2: Verify syntax**

Run: `python3 -c "import ast; ast.parse(open('scripts/integration_test.py').read()); print('OK')"`
Expected: `OK`

- [ ] **Step 3: Commit**

```bash
git add scripts/integration_test.py
git commit -m "feat(ci): add Phase 4 — monitor delivery DAGs + auto-approve HITL"
```

---

### Task 6: Implement Phase 5 — Verify FTP delivery

**Files:**
- Modify: `scripts/integration_test.py`

Connects to FTP, checks that `test@test.com/CI_FLEXSEQ_{id}/` and `test@test.com/CI_ROL_{id}/` directories exist and contain all FASTQ files from the two sample directories.

- [ ] **Step 1: Add Phase 5 function**

Append to `scripts/integration_test.py`:

```python
# ---------------------------------------------------------------------------
# Phase 5: VERIFY — check FTP for delivered files
# ---------------------------------------------------------------------------
def _get_ftp_connection() -> ftplib.FTP:
    """Create an FTP connection using Airflow's ftp_default connection."""
    conn_info = get_airflow_connection("ftp_default")
    host = conn_info["host"]
    login = conn_info.get("login", "")
    password = conn_info.get("password", "")
    port = conn_info.get("port") or 21
    ftp = ftplib.FTP()
    ftp.connect(host, port, timeout=30)
    ftp.login(login, password)
    return ftp


def _expected_fastq_filenames() -> set[str]:
    """Return set of FASTQ filenames from the test data sample dirs."""
    expected = set()
    for sample_id in SAMPLE_DIRS:
        sample_dir = TEST_DATA_DIR / sample_id
        for f in sample_dir.iterdir():
            if f.name.endswith(".fastq.gz"):
                expected.add(f.name)
    return expected


def phase_verify():
    """Verify all expected FASTQ files arrived at FTP destination."""
    logger.info("=== Phase 5: VERIFY ===")
    expected_files = _expected_fastq_filenames()
    logger.info("Expected FASTQ files: %s", expected_files)

    ftp = _get_ftp_connection()
    try:
        for order_id in TEST_ORDER_IDS:
            ftp_dir = f"{TEST_EMAIL}/{order_id}"
            logger.info("Checking FTP directory: %s", ftp_dir)

            # List files in the FTP directory (recursively flatten subdirs)
            delivered_files = set()
            def _walk_ftp(path: str):
                entries = []
                ftp.retrlines(f"LIST {path}", entries.append)
                for entry in entries:
                    parts = entry.split()
                    name = parts[-1]
                    if entry.startswith("d"):
                        _walk_ftp(f"{path}/{name}")
                    elif name.endswith(".fastq.gz"):
                        delivered_files.add(name)

            _walk_ftp(ftp_dir)
            logger.info("Delivered files for %s: %s", order_id, delivered_files)

            missing = expected_files - delivered_files
            if missing:
                raise RuntimeError(
                    f"FTP verification failed for {order_id}: missing files: {missing}"
                )
            logger.info("FTP verification passed for %s (%d files)", order_id, len(delivered_files))
    finally:
        ftp.quit()

    logger.info("Phase 5 complete: all FASTQ files verified on FTP")
```

- [ ] **Step 2: Verify syntax**

Run: `python3 -c "import ast; ast.parse(open('scripts/integration_test.py').read()); print('OK')"`
Expected: `OK`

- [ ] **Step 3: Commit**

```bash
git add scripts/integration_test.py
git commit -m "feat(ci): add Phase 5 — verify FTP delivery"
```

---

### Task 7: Implement cleanup functions

**Files:**
- Modify: `scripts/integration_test.py`

Three cleanup functions, each wrapped in its own `try/except` so one failure does not block the others:
1. `cleanup_db` — DELETE rows from all 3 tables
2. `cleanup_remote` — `rm -rf` staged directory via SSH
3. `cleanup_ftp` — remove FTP directories for both test orders

- [ ] **Step 1: Add cleanup functions**

Append to `scripts/integration_test.py`:

```python
# ---------------------------------------------------------------------------
# Cleanup — each step is independent; one failure does not block others
# ---------------------------------------------------------------------------
def cleanup_db():
    """Delete all test rows from the 3 seeded tables."""
    try:
        logger.info("Cleanup: deleting DB rows for %s", TEST_ORDER_IDS)
        conn = get_db_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    'DELETE FROM "order_level_deliverables_info" WHERE order_id IN %s',
                    (tuple(TEST_ORDER_IDS),),
                )
                cur.execute(
                    'DELETE FROM "active_orders" WHERE order_id IN %s',
                    (tuple(TEST_ORDER_IDS),),
                )
                cur.execute(
                    'DELETE FROM "sample_sheet_for_delivery" WHERE project IN %s',
                    (tuple(TEST_ORDER_IDS),),
                )
            conn.commit()
        finally:
            conn.close()
        logger.info("Cleanup: DB rows deleted")
    except Exception:
        logger.warning("Cleanup: DB cleanup failed", exc_info=True)


def cleanup_remote():
    """Remove the staged test data directory on the remote server."""
    try:
        logger.info("Cleanup: removing remote directory %s", REMOTE_STAGED_DIR)
        conn_info = get_airflow_connection("datatransfer_conn")
        host = conn_info["host"]
        login = conn_info.get("login", "")
        port = conn_info.get("port") or 22
        extra = json.loads(conn_info.get("extra") or "{}")
        key_file = extra.get("key_file", "")

        ssh_opts = ["-o", "StrictHostKeyChecking=no", "-o", "BatchMode=yes", "-p", str(port)]
        if key_file:
            ssh_opts += ["-i", key_file]
        remote_target = f"{login}@{host}" if login else host

        subprocess.run(
            ["ssh"] + ssh_opts + [remote_target, f"rm -rf {REMOTE_STAGED_DIR}"],
            check=True,
            timeout=60,
        )
        logger.info("Cleanup: remote directory removed")
    except Exception:
        logger.warning("Cleanup: remote cleanup failed", exc_info=True)


def cleanup_ftp():
    """Remove FTP directories for both test orders."""
    try:
        logger.info("Cleanup: removing FTP directories")
        ftp = _get_ftp_connection()
        try:
            for order_id in TEST_ORDER_IDS:
                ftp_dir = f"{TEST_EMAIL}/{order_id}"
                try:
                    _ftp_rmtree(ftp, ftp_dir)
                    logger.info("Cleanup: removed FTP dir %s", ftp_dir)
                except Exception:
                    logger.warning("Cleanup: failed to remove FTP dir %s", ftp_dir, exc_info=True)
        finally:
            ftp.quit()
        logger.info("Cleanup: FTP directories removed")
    except Exception:
        logger.warning("Cleanup: FTP cleanup failed", exc_info=True)


def _ftp_rmtree(ftp: ftplib.FTP, path: str):
    """Recursively delete an FTP directory."""
    entries = []
    ftp.retrlines(f"LIST {path}", entries.append)
    for entry in entries:
        parts = entry.split()
        name = parts[-1]
        full = f"{path}/{name}"
        if entry.startswith("d"):
            _ftp_rmtree(ftp, full)
        else:
            ftp.delete(full)
    ftp.rmd(path)
```

- [ ] **Step 2: Verify syntax**

Run: `python3 -c "import ast; ast.parse(open('scripts/integration_test.py').read()); print('OK')"`
Expected: `OK`

- [ ] **Step 3: Commit**

```bash
git add scripts/integration_test.py
git commit -m "feat(ci): add cleanup functions for DB, remote files, and FTP"
```

---

### Task 8: Add main entry point with try/finally

**Files:**
- Modify: `scripts/integration_test.py`

Wires all phases together inside `try/finally`. Cleanup always runs.

- [ ] **Step 1: Add main block**

Append to `scripts/integration_test.py`:

```python
# ---------------------------------------------------------------------------
# Main — run all phases, cleanup unconditionally
# ---------------------------------------------------------------------------
def main():
    exit_code = 0
    logger.info("=" * 60)
    logger.info("LIFT Integration Test — CI_PIPELINE_ID=%s", CI_PIPELINE_ID)
    logger.info("Test orders: %s", TEST_ORDER_IDS)
    logger.info("Remote staged dir: %s", REMOTE_STAGED_DIR)
    logger.info("=" * 60)

    try:
        phase_stage()
        phase_seed()
        phase_trigger()
        phase_monitor()
        phase_verify()
        logger.info("=" * 60)
        logger.info("INTEGRATION TEST PASSED")
        logger.info("=" * 60)
    except Exception as e:
        logger.error("INTEGRATION TEST FAILED: %s", e, exc_info=True)
        exit_code = 1
    finally:
        logger.info("=== CLEANUP ===")
        cleanup_db()
        cleanup_remote()
        cleanup_ftp()
        logger.info("=== CLEANUP COMPLETE ===")

    sys.exit(exit_code)


if __name__ == "__main__":
    main()
```

- [ ] **Step 2: Verify the complete script parses**

Run: `python3 -c "import ast; ast.parse(open('scripts/integration_test.py').read()); print('OK')"`
Expected: `OK`

- [ ] **Step 3: Commit**

```bash
git add scripts/integration_test.py
git commit -m "feat(ci): add main entry point with try/finally cleanup"
```

---

### Task 9: Update .gitlab-ci.yml with integration stage

**Files:**
- Modify: `.gitlab-ci.yml`

Add `integration` stage after `validate`, and an `integration:test` job that runs the test script. The job needs `psycopg2` (already available via the Airflow install) and `paramiko` (from airflow-providers-ssh).

- [ ] **Step 1: Update .gitlab-ci.yml**

Replace the entire file with:

```yaml
# ---------------------------------------------------------------------------
# GitLab CI/CD for LIFT (Airflow 3)
#
# 1. validate: DAG import check (DagBag) — fast, catches syntax errors.
# 2. integration: End-to-end test against live Docker Compose stack.
# Runner: shell executor on gatekeeper.
# ---------------------------------------------------------------------------

stages:
  - validate
  - integration

variables:
  PIP_CACHE_DIR: "$CI_PROJECT_DIR/.pip-cache"
  AIRFLOW__CORE__LOAD_EXAMPLES: "false"
  AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: "sqlite:////tmp/airflow_ci.db"

cache:
  paths:
    - .pip-cache/

validate:dags:
  stage: validate
  before_script:
    - /usr/bin/python3 -m pip install --quiet apache-airflow==3.1.7
        apache-airflow-providers-ssh
        apache-airflow-providers-postgres
        gspread google-auth
    - /usr/bin/python3 -m airflow db migrate
  script:
    - /usr/bin/python3 scripts/validate_dags.py
  rules:
    - if: $CI_PIPELINE_SOURCE == "merge_request_event"
    - if: $CI_COMMIT_BRANCH == "main"

integration:test:
  stage: integration
  needs:
    - validate:dags
  script:
    - /usr/bin/python3 scripts/integration_test.py
  rules:
    - if: $CI_PIPELINE_SOURCE == "merge_request_event"
    - if: $CI_COMMIT_BRANCH == "main"
  timeout: 45m
```

- [ ] **Step 2: Validate YAML syntax**

Run: `python3 -c "import yaml; yaml.safe_load(open('.gitlab-ci.yml')); print('OK')"`
Expected: `OK`

- [ ] **Step 3: Commit**

```bash
git add .gitlab-ci.yml
git commit -m "feat(ci): add integration stage + integration:test job"
```

---

### Task 10: End-to-end dry run and final review

**Files:**
- Review: `scripts/integration_test.py`, `.gitlab-ci.yml`

Verify the complete script by running a syntax check, then review for consistency with the spec.

- [ ] **Step 1: Full syntax validation**

Run: `python3 -c "import ast; ast.parse(open('scripts/integration_test.py').read()); print('OK')"`
Expected: `OK`

- [ ] **Step 2: Verify all spec requirements are covered**

Manually check against `docs/superpowers/specs/2026-05-01-gitlab-ci-integration-test-design.md`:
- [ ] Phase 1: Stages test data via `datatransfer_conn` SSH to `/data/shared/tmp/ci_AN00024818_{id}/`
- [ ] Phase 2: Seeds all 3 tables with correct columns and values
- [ ] Phase 3: Triggers both pollers via Airflow API, polls to success
- [ ] Phase 4: Monitors delivery DAGs, auto-approves HITL for `rol_order_delivery`
- [ ] Phase 5: Verifies FTP delivery of all FASTQ files (excludes `Undetermined_L005` and `OrderInfo.txt`)
- [ ] Cleanup: Deletes DB rows, remote dir, FTP dirs — each in its own try/except
- [ ] CI YAML: `integration` stage, `integration:test` job, correct rules

- [ ] **Step 3: Final commit (if any fixes needed)**

```bash
git add -A
git commit -m "chore(ci): final review fixes for integration test"
```
