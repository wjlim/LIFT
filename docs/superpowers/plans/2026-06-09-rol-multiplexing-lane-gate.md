# ROL Multiplexing-Run Lane-Completeness Gate Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.
>
> **Repo note:** This repo auto-commits edited files via a hook ("auto: update <file>"). The explicit `git add`/`git commit` steps below may become no-ops if the hook already committed; that is fine — verify with `git log --oneline` instead of assuming failure.
>
> **dag-plugin-sync:** Before adding the new plugin `def`s (Tasks 1, 2, 4), invoke the `dag-plugin-sync` skill once to confirm no existing helper already covers lane counting. Manual exploration found only `parse_confirm_lanes` (reused here) — no existing lane-count helper.

**Goal:** Hold `rol_order_poller` from triggering `ILMN_raw_data_only_delivery` until every `Multiplexing Run` library in a ROL order has had all of its lanes pass yield, working around the LIMS `yieldPassCnt` over-count bug.

**Architecture:** A pure decision module (`plugins/lane_completeness.py`, no Airflow imports, unit-tested) holds the table DDL, constants, and the lane-completeness logic. A thin I/O wrapper in `plugins/order_delivery_prepare.py` fetches `getSampleDetails`, parses `confirm.txt` PASS/FAIL via the existing `parse_confirm_lanes`, writes per-lane status into `sample_sheet_for_delivery`, computes required-vs-pass lane counts per sample, persists them to the new `sample_lib_details` table, and gates the trigger. Held orders get `order_level_deliverables_info.status='lane_incomplete'` (still re-checked each poll) and `active_orders.parsing_status='incomplete'` (dashboard clarity + scheduler re-enrollment).

**Tech Stack:** Python 3.14, Apache Airflow 3, PostgreSQL (psycopg2), pytest, paramiko/SSHHook, bash/curl.

---

## File Structure

- **Create** `plugins/lane_completeness.py` — pure module: `SAMPLE_LIB_DETAILS_TABLE`, `SAMPLE_LIB_DETAILS_DDL`, `MULTIPLEXING_RUN_TYPE_NM`, `normalize_lane()`, `evaluate_lib_lane_complete()`, `build_libs_for_evaluation()`, `evaluate_order_lane_completeness()`. No Airflow/DB/SSH imports.
- **Create** `tests/conftest.py` — put `plugins/` on `sys.path` for tests.
- **Create** `tests/test_lane_completeness.py` — unit tests for the pure module.
- **Create** `tests/test_fetch_sample_details.py` — unit test for the API fetch (mocked urllib).
- **Create** `bin/getSampleDetails.sh` — curl helper mirroring `getOrderDetails.sh`.
- **Modify** `plugins/order_scheduler.py` — add `fetch_sample_details_from_api()`.
- **Modify** `plugins/order_delivery_prepare.py` — gate wrapper + `_poll_orders_by_app_code` / `poll_rol_orders` changes.
- **Modify** `plugins/order_delivery_dashboard_plugin.py` — `lane_incomplete` badge style, status filter option, `statusClass` mapping.
- **Modify** `dags/order_info_scheduler_dag.py` — update the `parsing_status` lifecycle comment to document `lane_incomplete`.
- **Modify** `docs/architecture.md` — document the new table (if a DB-tables section exists).

---

## Task 1: Pure lane-completeness module

**Files:**
- Create: `plugins/lane_completeness.py`
- Create: `tests/conftest.py`
- Test: `tests/test_lane_completeness.py`

- [ ] **Step 1: Add test sys.path bootstrap**

Create `tests/conftest.py`:

```python
"""Make the plugins/ directory importable in tests (mirrors Airflow's plugin path)."""
import os
import sys

_PLUGINS = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "plugins")
if _PLUGINS not in sys.path:
    sys.path.insert(0, _PLUGINS)
```

- [ ] **Step 2: Write the failing tests**

Create `tests/test_lane_completeness.py`:

```python
import lane_completeness as lc


def test_normalize_lane_strips_marker_and_zeros():
    assert lc.normalize_lane("L002") == "2"
    assert lc.normalize_lane("R03") == "3"
    assert lc.normalize_lane("1") == "1"
    assert lc.normalize_lane(" 0 ") == "0"
    assert lc.normalize_lane(None) == ""
    assert lc.normalize_lane("") == ""


def test_lib_complete_non_multiplexing_always_true():
    assert lc.evaluate_lib_lane_complete("Single Run", 0, 0) is True
    assert lc.evaluate_lib_lane_complete(None, 5, 0) is True


def test_lib_complete_multiplexing_requires_all_lanes():
    assert lc.evaluate_lib_lane_complete("Multiplexing Run", 2, 1) is False
    assert lc.evaluate_lib_lane_complete("Multiplexing Run", 2, 2) is True
    assert lc.evaluate_lib_lane_complete("Multiplexing Run", 2, 3) is True
    assert lc.evaluate_lib_lane_complete("Multiplexing Run", 0, 0) is False


def test_build_libs_for_evaluation_maps_counts_by_sample_name():
    rows = [
        {"lib_id": "AL1", "ord_smpl_nm": "S_lib1", "run_type_nm": "Multiplexing Run"},
        {"lib_id": "AL2", "ord_smpl_nm": "S_lib2", "run_type_nm": "Single Run"},
    ]
    counts = {"S_lib1": {"required": 2, "pass": 1}}
    libs = lc.build_libs_for_evaluation(rows, counts)
    assert libs[0] == {
        "lib_id": "AL1", "ord_smpl_nm": "S_lib1",
        "run_type_nm": "Multiplexing Run", "required_lane_cnt": 2, "pass_lane_cnt": 1,
    }
    assert libs[1]["required_lane_cnt"] == 0 and libs[1]["pass_lane_cnt"] == 0


def test_order_complete_no_multiplexing_libs_is_true():
    libs = [{"lib_id": "AL2", "ord_smpl_nm": "S2", "run_type_nm": "Single Run",
             "required_lane_cnt": 0, "pass_lane_cnt": 0}]
    assert lc.evaluate_order_lane_completeness(libs)["order_lane_complete"] is True


def test_order_complete_empty_libs_is_true():
    assert lc.evaluate_order_lane_completeness([])["order_lane_complete"] is True


def test_order_held_when_a_multiplexing_lib_incomplete():
    libs = [
        {"lib_id": "AL1", "ord_smpl_nm": "S1", "run_type_nm": "Multiplexing Run",
         "required_lane_cnt": 2, "pass_lane_cnt": 1},
        {"lib_id": "AL2", "ord_smpl_nm": "S2", "run_type_nm": "Single Run",
         "required_lane_cnt": 0, "pass_lane_cnt": 0},
    ]
    out = lc.evaluate_order_lane_completeness(libs)
    assert out["order_lane_complete"] is False
    assert out["multiplexing_lib_count"] == 1


def test_order_triggers_when_all_multiplexing_libs_complete():
    libs = [
        {"lib_id": "AL1", "ord_smpl_nm": "S1", "run_type_nm": "Multiplexing Run",
         "required_lane_cnt": 2, "pass_lane_cnt": 2},
        {"lib_id": "AL3", "ord_smpl_nm": "S3", "run_type_nm": "Multiplexing Run",
         "required_lane_cnt": 1, "pass_lane_cnt": 1},
    ]
    assert lc.evaluate_order_lane_completeness(libs)["order_lane_complete"] is True
```

- [ ] **Step 3: Run tests to verify they fail**

Run: `python3 -m pytest tests/test_lane_completeness.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'lane_completeness'`.

- [ ] **Step 4: Write the module**

Create `plugins/lane_completeness.py`:

```python
"""Pure lane-completeness logic for the ROL delivery gate.

No Airflow / DB / SSH imports — only the standard library. The I/O wrapper
lives in order_delivery_prepare.py; this module holds the constants, the
table DDL, and the pure decision functions so the logic is unit-testable.
"""
from __future__ import annotations

from typing import Any

SAMPLE_LIB_DETAILS_TABLE = "sample_lib_details"
MULTIPLEXING_RUN_TYPE_NM = "Multiplexing Run"

SAMPLE_LIB_DETAILS_DDL = f"""
CREATE TABLE IF NOT EXISTS "{SAMPLE_LIB_DETAILS_TABLE}" (
    order_id          VARCHAR(255) NOT NULL,
    smpl_id           VARCHAR(255),
    lib_id            VARCHAR(255) NOT NULL,
    ord_smpl_nm       VARCHAR(255),
    lib_nm            VARCHAR(255),
    gene_type_nm      VARCHAR(128),
    lib_type_nm       VARCHAR(128),
    lib_kit_nm        VARCHAR(512),
    applion_type_nm   VARCHAR(128),
    phi_pt            VARCHAR(32),
    idx_seq7          VARCHAR(255),
    idx_seq5          VARCHAR(255),
    idx_cycle         VARCHAR(64),
    run_type_nm       VARCHAR(128),
    run_grop_no       VARCHAR(64),
    run_scale_nm      VARCHAR(128),
    run_ct            VARCHAR(64),
    run_dpth          VARCHAR(64),
    same_lib_yn       VARCHAR(8),
    lib_prgr_stat_nm  VARCHAR(128),
    last_lib_wsh_id   VARCHAR(64),
    lib_wsh_crtn_yn   VARCHAR(8),
    lib_bi_stat_nm    VARCHAR(128),
    lib_pren_ord_no   VARCHAR(255),
    required_lane_cnt INTEGER,
    pass_lane_cnt     INTEGER,
    lane_complete     BOOLEAN,
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (order_id, lib_id)
)
"""


def normalize_lane(value: Any) -> str:
    """Normalize a lane token to a comparable key: strip whitespace, a leading
    'L'/'R' marker, and leading zeros. 'L002' -> '2', 'R03' -> '3', '0' -> '0'."""
    s = str(value or "").strip()
    if not s:
        return ""
    s = s.lstrip("LlRr")
    return s.lstrip("0") or "0"


def evaluate_lib_lane_complete(run_type_nm: Any, required_lane_cnt: int, pass_lane_cnt: int) -> bool:
    """A library is lane-complete when it is NOT a Multiplexing Run (single-lane
    semantics, unchanged) OR it is a Multiplexing Run with at least one required
    lane and all required lanes passed."""
    if str(run_type_nm or "").strip() != MULTIPLEXING_RUN_TYPE_NM:
        return True
    return required_lane_cnt >= 1 and pass_lane_cnt >= required_lane_cnt


def build_libs_for_evaluation(
    sample_lib_rows: list[dict[str, Any]],
    lane_counts: dict[str, dict[str, int]],
) -> list[dict[str, Any]]:
    """Map getSampleDetails rows + per-sample lane counts into the input shape
    for evaluate_order_lane_completeness. lane_counts is keyed by the sample
    name (ord_smpl_nm) and holds {'required': int, 'pass': int}."""
    libs: list[dict[str, Any]] = []
    for r in sample_lib_rows:
        name = (r.get("ord_smpl_nm") or "").strip()
        counts = lane_counts.get(name, {})
        libs.append({
            "lib_id": r.get("lib_id"),
            "ord_smpl_nm": name,
            "run_type_nm": r.get("run_type_nm"),
            "required_lane_cnt": int(counts.get("required") or 0),
            "pass_lane_cnt": int(counts.get("pass") or 0),
        })
    return libs


def evaluate_order_lane_completeness(libs: list[dict[str, Any]]) -> dict[str, Any]:
    """Decide whether a ROL order may be triggered. Only Multiplexing Run libs
    gate the order; if there are none (or no libs at all), the order is complete,
    preserving current behavior for non-multiplexing orders."""
    evaluated: list[dict[str, Any]] = []
    for lib in libs:
        rtn = lib.get("run_type_nm")
        req = int(lib.get("required_lane_cnt") or 0)
        passed = int(lib.get("pass_lane_cnt") or 0)
        evaluated.append({
            **lib,
            "required_lane_cnt": req,
            "pass_lane_cnt": passed,
            "lane_complete": evaluate_lib_lane_complete(rtn, req, passed),
        })
    mux = [l for l in evaluated if str(l.get("run_type_nm") or "").strip() == MULTIPLEXING_RUN_TYPE_NM]
    order_complete = all(l["lane_complete"] for l in mux) if mux else True
    return {
        "order_lane_complete": order_complete,
        "libs": evaluated,
        "multiplexing_lib_count": len(mux),
    }
```

- [ ] **Step 5: Run tests to verify they pass**

Run: `python3 -m pytest tests/test_lane_completeness.py -v`
Expected: PASS (8 tests).

- [ ] **Step 6: Commit**

```bash
git add plugins/lane_completeness.py tests/conftest.py tests/test_lane_completeness.py
git commit -m "feat: add pure lane-completeness module for ROL delivery gate"
```

---

## Task 2: getSampleDetails API fetch

**Files:**
- Modify: `plugins/order_scheduler.py` (add after `fetch_order_details_from_api`, ~line 192)
- Test: `tests/test_fetch_sample_details.py`

- [ ] **Step 1: Write the failing test**

Create `tests/test_fetch_sample_details.py`:

```python
import io
import json
from unittest import mock

import order_scheduler


def test_fetch_sample_details_posts_ordno_and_parses_response():
    fake = {"data": [{"libId": "AL1", "runTypeNm": "Multiplexing Run"}], "error": None}
    captured = {}

    class _Resp(io.BytesIO):
        def __enter__(self): return self
        def __exit__(self, *a): return False

    def _fake_urlopen(req, timeout=None, context=None):
        captured["url"] = req.full_url
        captured["body"] = req.data
        captured["api_key"] = req.headers.get("X-api-key") or req.headers.get("x-api-key")
        return _Resp(json.dumps(fake).encode())

    with mock.patch.object(order_scheduler.urllib.request, "urlopen", _fake_urlopen):
        out = order_scheduler.fetch_sample_details_from_api("AN00000003", "REPLACE_WITH_YOUR_LIMS_API_KEY")

    assert out == fake
    assert captured["url"].endswith("/api/private/ngsOrd/getSampleDetails")
    assert json.loads(captured["body"].decode()) == {"ordNo": "AN00000003"}
    assert captured["api_key"] == "REPLACE_WITH_YOUR_LIMS_API_KEY"
```

- [ ] **Step 2: Run test to verify it fails**

Run: `python3 -m pytest tests/test_fetch_sample_details.py -v`
Expected: FAIL with `AttributeError: module 'order_scheduler' has no attribute 'fetch_sample_details_from_api'`.

- [ ] **Step 3: Add the function**

In `plugins/order_scheduler.py`, immediately after `fetch_order_details_from_api` (before the `# DB helpers` section at ~line 194), add:

```python
def fetch_sample_details_from_api(ord_no: str, api_key: str) -> dict | None:
    """Return per-sample/library detail (getSampleDetails) from the Acme NGS order API."""
    url = "https://api.example.com/api/private/ngsOrd/getSampleDetails"
    payload = json.dumps({"ordNo": ord_no}).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=payload,
        headers={
            "accept": "application/json",
            "x-api-key": api_key,
            "Content-Type": "application/json;charset=UTF-8",
        },
        method="POST",
    )
    ctx = ssl.create_default_context()
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    with urllib.request.urlopen(req, timeout=30, context=ctx) as resp:
        return json.loads(resp.read().decode())
```

- [ ] **Step 4: Run test to verify it passes**

Run: `python3 -m pytest tests/test_fetch_sample_details.py -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add plugins/order_scheduler.py tests/test_fetch_sample_details.py
git commit -m "feat: add getSampleDetails API fetch to order_scheduler"
```

---

## Task 3: getSampleDetails bin helper

**Files:**
- Create: `bin/getSampleDetails.sh`

- [ ] **Step 1: Create the script**

Create `bin/getSampleDetails.sh` (mirrors `bin/getOrderDetails.sh`):

```bash
#!/bin/bash
ORDER_ID=${1:-"AN00000003"}
API_KEY=${2:-${LIFT_API_KEY:-REPLACE_WITH_YOUR_LIMS_API_KEY}}

curl -X 'POST' \
  'https://api.example.com/api/private/ngsOrd/getSampleDetails' \
  -H 'accept: application/json' \
  -H "x-api-key: ${API_KEY}" \
  -H 'Content-Type: application/json;charset=UTF-8' \
  -k \
  -d '{
  "ordNo": "'${ORDER_ID}'"
}'|jq
```

- [ ] **Step 2: Make it executable**

Run: `chmod +x bin/getSampleDetails.sh`

- [ ] **Step 3: Verify it parses (syntax only, no network needed)**

Run: `bash -n bin/getSampleDetails.sh && echo OK`
Expected: `OK`

- [ ] **Step 4: Commit**

```bash
git add bin/getSampleDetails.sh
git commit -m "feat: add getSampleDetails.sh curl helper"
```

---

## Task 4: Gate I/O wrapper

**Files:**
- Modify: `plugins/order_delivery_prepare.py` (imports near top ~line 21-28; add wrapper helpers before `_poll_orders_by_app_code` at ~line 218)

This task wires the pure logic to the database, the `getSampleDetails` API, and `parse_confirm_lanes`. It is exercised end-to-end by `scripts/integration_test.py`; the unit-testable pieces already live in `lane_completeness.py` (Task 1).

- [ ] **Step 1: Add imports**

In `plugins/order_delivery_prepare.py`, after the existing `from order_delivery_common import (...)` block (ends ~line 26), add:

```python
from lane_completeness import (
    SAMPLE_LIB_DETAILS_TABLE,
    SAMPLE_LIB_DETAILS_DDL,
    normalize_lane,
    build_libs_for_evaluation,
    evaluate_order_lane_completeness,
)
from order_delivery_common import SAMPLE_SHEET_FOR_DELIVERY_TABLE
```

(If `SAMPLE_SHEET_FOR_DELIVERY_TABLE` is already imported from `order_delivery_common`, fold it into the existing import list instead of adding a second line.)

- [ ] **Step 2: Add the getSampleDetails → sample_lib_details column mapping and upsert helper**

Add, just above `def _poll_orders_by_app_code` (~line 218):

```python
# getSampleDetails JSON key -> sample_lib_details column
_SAMPLE_DETAIL_COLUMNS: list[tuple[str, str]] = [
    ("smplId", "smpl_id"),
    ("libId", "lib_id"),
    ("ordSmplNm", "ord_smpl_nm"),
    ("libNm", "lib_nm"),
    ("geneTypeNm", "gene_type_nm"),
    ("libTypeNm", "lib_type_nm"),
    ("libKitNm", "lib_kit_nm"),
    ("applionTypeNm", "applion_type_nm"),
    ("phiPt", "phi_pt"),
    ("idxSeq7", "idx_seq7"),
    ("idxSeq5", "idx_seq5"),
    ("idxCycle", "idx_cycle"),
    ("runTypeNm", "run_type_nm"),
    ("runGropNo", "run_grop_no"),
    ("runScaleNm", "run_scale_nm"),
    ("runCt", "run_ct"),
    ("runDpth", "run_dpth"),
    ("sameLibYn", "same_lib_yn"),
    ("libPrgrStatNm", "lib_prgr_stat_nm"),
    ("lastLibWshId", "last_lib_wsh_id"),
    ("libWshCrtnYn", "lib_wsh_crtn_yn"),
    ("libBiStatNm", "lib_bi_stat_nm"),
    ("libPrenOrdNo", "lib_pren_ord_no"),
]


def _upsert_sample_lib_details(cur: Any, order_id: str, rows: list[dict]) -> None:
    """Upsert getSampleDetails rows into sample_lib_details (keyed order_id, lib_id)."""
    data_cols = [c for _, c in _SAMPLE_DETAIL_COLUMNS]
    all_cols = ["order_id"] + data_cols + ["updated_at"]
    placeholders = ", ".join(["%s"] * len(all_cols))
    col_str = ", ".join(f'"{c}"' for c in all_cols)
    update_str = ", ".join(f'"{c}" = EXCLUDED."{c}"' for c in data_cols + ["updated_at"])
    sql = (
        f'INSERT INTO "{SAMPLE_LIB_DETAILS_TABLE}" ({col_str}) VALUES ({placeholders}) '
        f'ON CONFLICT (order_id, lib_id) DO UPDATE SET {update_str}'
    )
    for r in rows:
        lib_id = (r.get("libId") or "").strip()
        if not lib_id:
            continue
        values: list[Any] = [order_id]
        for api_key, _col in _SAMPLE_DETAIL_COLUMNS:
            v = r.get(api_key)
            values.append(str(v).strip() if v is not None else None)
        values.append(datetime.now(timezone.utc))
        cur.execute(sql, values)
```

- [ ] **Step 3: Add the per-lane confirm_status writer**

```python
def _write_lane_confirm_status(cur: Any, order_id: str, confirm_samples: dict) -> None:
    """Set sample_sheet_for_delivery.confirm_status per (sample_id, lane) row using
    parse_confirm_lanes output (pass_lanes / fail_lanes are lane numbers per sample)."""
    cur.execute(
        f'SELECT sample_id, lane FROM "{SAMPLE_SHEET_FOR_DELIVERY_TABLE}" WHERE project = %s',
        (order_id,),
    )
    sheet_rows = cur.fetchall()
    for sample_id, lane in sheet_rows:
        sid = (sample_id or "").strip()
        info = confirm_samples.get(sid)
        if not info:
            continue
        ln = normalize_lane(lane)
        pass_set = {normalize_lane(x) for x in info.get("pass_lanes", [])}
        fail_set = {normalize_lane(x) for x in info.get("fail_lanes", [])}
        # FAIL is checked before PASS: parse_confirm_lanes collapses lanes across run
        # directories, so a lane number can be in BOTH sets for a multi-run sample. A lane
        # that failed in any run means the library is not fully delivered, so an ambiguous
        # lane resolves to FAIL and the order holds (see Open Items: multi-run lane key).
        if ln in fail_set:
            status = "FAIL"
        elif ln in pass_set:
            status = "PASS"
        else:
            continue
        cur.execute(
            f'UPDATE "{SAMPLE_SHEET_FOR_DELIVERY_TABLE}" SET confirm_status = %s '
            f'WHERE project = %s AND sample_id = %s AND lane = %s',
            (status, order_id, sample_id, lane),
        )
```

- [ ] **Step 4: Add the per-sample lane-count loader**

```python
def _load_lane_counts(cur: Any, order_id: str) -> dict[str, dict[str, int]]:
    """Return {sample_id: {'required': distinct (run_dir, lane), 'pass': distinct PASS (run_dir, lane)}}."""
    cur.execute(
        f"""SELECT sample_id,
                   COUNT(DISTINCT run_dir || '|' || COALESCE(lane, '')) AS required_cnt,
                   COUNT(DISTINCT run_dir || '|' || COALESCE(lane, ''))
                       FILTER (WHERE confirm_status = 'PASS') AS pass_cnt
            FROM "{SAMPLE_SHEET_FOR_DELIVERY_TABLE}"
            WHERE project = %s
            GROUP BY sample_id""",
        (order_id,),
    )
    out: dict[str, dict[str, int]] = {}
    for sample_id, required_cnt, pass_cnt in cur.fetchall():
        out[(sample_id or "").strip()] = {
            "required": int(required_cnt or 0),
            "pass": int(pass_cnt or 0),
        }
    return out
```

- [ ] **Step 5: Add the orchestrating gate**

```python
def _rol_lane_gate(order_id: str) -> bool:
    """Return True if the ROL order may be triggered (all Multiplexing Run libs lane-complete),
    False if it must be held. Side effects: upserts sample_lib_details, writes per-lane
    confirm_status, persists required/pass/lane_complete back to sample_lib_details."""
    from order_scheduler import fetch_sample_details_from_api
    from sqs_file_validation import parse_confirm_lanes
    from utils.config import get_config_optional

    api_key = get_config_optional("active_orders", "api_key", "").strip() or "REPLACE_WITH_YOUR_LIMS_API_KEY"
    project_root = get_config_optional(
        "ftp_upload", "project_deliverable_root", "/data/shared/Analysis/Project"
    ).strip() or "/data/shared/Analysis/Project"
    ssh_conn_id = get_config_optional("sample_sheet", "conn_id", "").strip() \
        or get_config_optional("sample_sheet", "sge_conn_id", "ssh_remote_server").strip() \
        or "ssh_remote_server"

    # 1. getSampleDetails
    try:
        raw = fetch_sample_details_from_api(order_id, api_key) or {}
    except Exception as e:  # noqa: BLE001
        logger.warning("_rol_lane_gate: getSampleDetails failed for %s: %s — holding", order_id, e)
        return False
    sample_rows = raw.get("data") or []

    # 2. confirm.txt PASS/FAIL per sample
    try:
        confirm = parse_confirm_lanes(order_id, ssh_conn_id, project_root, timeout=120)
        confirm_samples = confirm.get("samples", {})
    except Exception as e:  # noqa: BLE001
        logger.warning("_rol_lane_gate: parse_confirm_lanes failed for %s: %s — holding", order_id, e)
        return False

    hook = PostgresHook(postgres_conn_id=_get_db_conn_id())
    conn = hook.get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(SAMPLE_LIB_DETAILS_DDL)
            conn.commit()
            _upsert_sample_lib_details(cur, order_id, sample_rows)
            _write_lane_confirm_status(cur, order_id, confirm_samples)
            conn.commit()
            lane_counts = _load_lane_counts(cur, order_id)
            sld_rows = [
                {"lib_id": r.get("libId"), "ord_smpl_nm": r.get("ordSmplNm"), "run_type_nm": r.get("runTypeNm")}
                for r in sample_rows
            ]
            libs = build_libs_for_evaluation(sld_rows, lane_counts)
            result = evaluate_order_lane_completeness(libs)
            for lib in result["libs"]:
                cur.execute(
                    f'UPDATE "{SAMPLE_LIB_DETAILS_TABLE}" '
                    f'SET required_lane_cnt = %s, pass_lane_cnt = %s, lane_complete = %s, updated_at = %s '
                    f'WHERE order_id = %s AND lib_id = %s',
                    (lib["required_lane_cnt"], lib["pass_lane_cnt"], lib["lane_complete"],
                     datetime.now(timezone.utc), order_id, lib["lib_id"]),
                )
            conn.commit()
        logger.info(
            "_rol_lane_gate: order_id=%s mux_libs=%s order_lane_complete=%s",
            order_id, result["multiplexing_lib_count"], result["order_lane_complete"],
        )
        return bool(result["order_lane_complete"])
    finally:
        conn.close()
```

- [ ] **Step 6: Smoke-import test (module loads with Airflow available)**

Run: `python3 -c "import sys; sys.path.insert(0, 'plugins'); import order_delivery_prepare as m; assert hasattr(m, '_rol_lane_gate'); print('OK')"`
Expected: `OK` (requires the Airflow venv; if Airflow is unavailable in the shell, run inside the project's Airflow environment).

- [ ] **Step 7: Commit**

```bash
git add plugins/order_delivery_prepare.py
git commit -m "feat: add ROL lane-completeness gate wrapper (sample_lib_details + confirm status)"
```

---

## Task 5: Wire gate into the ROL poller

**Files:**
- Modify: `plugins/order_delivery_prepare.py` — `_poll_orders_by_app_code` (~line 218-265) and `poll_rol_orders` (~line 268-270)

- [ ] **Step 1: Parameterize `_poll_orders_by_app_code` with a `lane_gate` flag**

Replace the body of `_poll_orders_by_app_code` (from its `def` line through its `return items`) with:

```python
def _poll_orders_by_app_code(
    app_code: str, *, anly_info_nm: str | None = None, lane_gate: bool = False
) -> list[dict]:
    """Poll order_level_deliverables_info (joined with active_orders) for orders
    with the given app_code and status='ready'. When lane_gate is True (ROL),
    also re-check 'lane_incomplete' orders, run the multiplexing lane gate, and
    hold orders that are not yet lane-complete instead of triggering them."""
    import pendulum
    from order_scheduler import ACTIVE_ORDERS_TABLE, set_parsing_status

    status_clause = (
        "o.status IN ('ready', 'lane_incomplete')" if lane_gate else "o.status = 'ready'"
    )

    hook = PostgresHook(postgres_conn_id=_get_db_conn_id())
    conn = hook.get_conn()
    try:
        with conn.cursor() as cur:
            query = (
                f"""SELECT o.order_id
                FROM "{ORDER_LEVEL_DELIVERABLES_INFO_TABLE}" o
                JOIN "{ACTIVE_ORDERS_TABLE}" a ON a.order_id = o.order_id
                WHERE a.app_code = %s AND {status_clause}"""
            )
            params: list = [app_code]
            if anly_info_nm is not None:
                query += " AND o.anly_info_nm = %s"
                params.append(anly_info_nm)
            query += " ORDER BY o.ready_at ASC"
            cur.execute(query, params)
            order_ids = [(r[0] or "").strip() for r in cur.fetchall() if r and (r[0] or "").strip()]
    finally:
        conn.close()

    if not order_ids:
        logger.info("poll_%s_orders: no ready orders found", app_code)
        return []

    # Lane gate: partition into trigger-now vs hold (ROL only).
    if lane_gate:
        triggerable: list[str] = []
        held: list[str] = []
        for oid in order_ids:
            try:
                ok = _rol_lane_gate(oid)
            except Exception as e:  # noqa: BLE001
                logger.warning("poll_%s_orders: lane gate error for %s: %s — holding", app_code, oid, e)
                ok = False
            (triggerable if ok else held).append(oid)
    else:
        triggerable = list(order_ids)
        held = []

    hook2 = PostgresHook(postgres_conn_id=_get_db_conn_id())
    conn2 = hook2.get_conn()
    try:
        with conn2.cursor() as cur2:
            for oid in triggerable:
                cur2.execute(
                    f'UPDATE "{ORDER_LEVEL_DELIVERABLES_INFO_TABLE}" SET status = %s, updated_at = now() WHERE order_id = %s',
                    ("triggered", oid),
                )
            for oid in held:
                cur2.execute(
                    f'UPDATE "{ORDER_LEVEL_DELIVERABLES_INFO_TABLE}" SET status = %s, updated_at = now() WHERE order_id = %s',
                    ("lane_incomplete", oid),
                )
        conn2.commit()
        if held:
            set_parsing_status(conn2, held, "incomplete")
            conn2.commit()
    finally:
        conn2.close()

    if held:
        logger.info("poll_%s_orders: held %d lane-incomplete orders: %s", app_code, len(held), held)
    if not triggerable:
        return []

    run_date = pendulum.now("America/New_York").format("YYYY-MM-DD")
    items = [{"trigger_run_id": f"{oid}_{run_date}", "conf": {"order_id": oid}} for oid in triggerable]
    logger.info("poll_%s_orders: prepared %d triggers: %s", app_code, len(triggerable), triggerable)
    return items
```

- [ ] **Step 2: Enable the gate for the ROL poller**

Replace `poll_rol_orders` body:

```python
def poll_rol_orders(**context: Any) -> list[dict]:
    """Poll for ROL orders (app_code='ROL') with the multiplexing lane-completeness gate."""
    return _poll_orders_by_app_code("ROL", lane_gate=True)
```

Leave `poll_wgs_orders` unchanged (it must keep `lane_gate=False`, the default).

- [ ] **Step 3: Verify WGS poller path is unchanged**

Run: `python3 -c "import sys; sys.path.insert(0,'plugins'); import inspect, order_delivery_prepare as m; src=inspect.getsource(m.poll_wgs_orders); assert 'lane_gate' not in src; print('WGS unchanged OK')"`
Expected: `WGS unchanged OK`

- [ ] **Step 4: Verify the module imports cleanly**

Run: `python3 -c "import sys; sys.path.insert(0,'plugins'); import order_delivery_prepare; print('import OK')"`
Expected: `import OK` (Airflow venv required).

- [ ] **Step 5: Commit**

```bash
git add plugins/order_delivery_prepare.py
git commit -m "feat: gate ROL poller on multiplexing lane completeness; hold as lane_incomplete"
```

---

## Task 6: Dashboard `lane_incomplete` visibility

**Files:**
- Modify: `plugins/order_delivery_dashboard_plugin.py` (CSS ~line 273; filter `<select>` ~line 301-307; `statusClass` ~line 367-374)

- [ ] **Step 1: Add a badge style**

After the `.s-ready` CSS rule (line 273), add:

```css
  .s-hold     { background: rgba(234,179,8,.14); color: var(--yellow); }
```

- [ ] **Step 2: Add a status filter option**

In the `#filterStatus` `<select>` (after the `ready` option, line 306), add:

```html
      <option value="lane_incomplete">Lane incomplete</option>
```

- [ ] **Step 3: Map the status to the badge class**

In `statusClass(s)` (line 367-374), add a branch before the final `return 's-ready';`:

```javascript
  if (l === 'lane_incomplete') return 's-hold';
```

- [ ] **Step 4: Verify the file still parses (Python module + no obvious JS break)**

Run: `python3 -c "import ast; ast.parse(open('plugins/order_delivery_dashboard_plugin.py').read()); print('py parse OK')"`
Expected: `py parse OK`

- [ ] **Step 5: Commit**

```bash
git add plugins/order_delivery_dashboard_plugin.py
git commit -m "feat: show lane_incomplete status on order delivery dashboard"
```

---

## Task 7: Docs + lifecycle comment

**Files:**
- Modify: `dags/order_info_scheduler_dag.py` (parsing_status lifecycle comment ~line 77-82)
- Modify: `docs/architecture.md` (DB tables section, if present)

- [ ] **Step 1: Document `lane_incomplete` in the parsing_status lifecycle comment**

In `dags/order_info_scheduler_dag.py`, update the lifecycle comment block (lines 77-82) to add, after the `'triggered'` line:

```python
#   'lane_incomplete' is a parallel hold set by rol_order_poller on
#   order_level_deliverables_info.status (NOT parsing_status) when a
#   Multiplexing Run order has lanes still pending; the poller flips
#   active_orders.parsing_status back to 'incomplete' so the order is
#   re-fetched here and stays visibly held on the dashboard.
```

- [ ] **Step 2: Document the new table (if architecture.md has a tables section)**

Run: `grep -n "order_level_deliverables_info\|sample_sheet_for_delivery\|## .*[Tt]able" docs/architecture.md | head`
If a DB-tables section exists, add a `sample_lib_details` entry: "Per sample-library getSampleDetails snapshot + computed `required_lane_cnt`/`pass_lane_cnt`/`lane_complete`; written by `rol_order_poller`'s lane gate." If no such section exists, skip this step.

- [ ] **Step 3: Refresh the plugins knowledge graph (per CLAUDE.md)**

Run: `graphify plugins/ --update --output graphify-plugins-out/`
Expected: completes without error (updates the `dag-plugin-sync` lookup graph for the new `lane_completeness` module + helpers).

- [ ] **Step 4: Run the full unit-test suite**

Run: `python3 -m pytest tests/ -v`
Expected: PASS (Task 1 + Task 2 tests).

- [ ] **Step 5: Commit**

```bash
git add dags/order_info_scheduler_dag.py docs/architecture.md graphify-plugins-out
git commit -m "docs: document lane_incomplete status and sample_lib_details table"
```

---

## Integration verification (manual / CI)

After all tasks, validate against a live Airflow + DB using the existing harness. The lane gate is fully exercised only end-to-end, so this is the real acceptance test:

- [ ] Stage a multi-lane Multiplexing Run ROL fixture where only one lane has a PASS in `confirm.txt`; confirm `rol_order_poller` sets `order_level_deliverables_info.status='lane_incomplete'`, sets `active_orders.parsing_status='incomplete'`, and does **not** trigger `ILMN_raw_data_only_delivery`.
- [ ] Add the remaining lane's PASS; confirm the next poll flips the order to `triggered` and fires `ILMN_raw_data_only_delivery`.
- [ ] Confirm a single-lane (non-multiplexing) ROL order still triggers immediately (no regression).
- [ ] Confirm the dashboard shows the held order with a `Lane incomplete` badge and the new filter works.
- [ ] Verify `sample_lib_details` rows carry correct `required_lane_cnt` / `pass_lane_cnt` / `lane_complete`.

See `scripts/integration_test.py` for the existing ROL fixture staging pattern (`CI_ROL_*` order IDs).

---

## Open Items to verify during implementation

- **Name join:** that `getSampleDetails.ordSmplNm` equals `sample_sheet_for_delivery.sample_id`. If they differ, adjust `_load_lane_counts` / `build_libs_for_evaluation` to join on `libNm`/`lib_id` instead (the `getWorksheetData`-enriched `lib_id` may be needed).
- **Lane key across runs:** `_load_lane_counts` uses `DISTINCT (run_dir, lane)`. Confirm `confirm.txt` `demulti_path`↔`run_dir` and `region`↔`lane` normalize consistently for multi-run multiplexing; `normalize_lane` handles `L`/`R`/zero-padding but not differing run-dir naming. If confirm `pass_lanes` cannot be matched to sheet rows by lane number alone, extend `_write_lane_confirm_status` to also match on a normalized run/demulti key.
