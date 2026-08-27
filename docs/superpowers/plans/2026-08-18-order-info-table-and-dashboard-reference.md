# Order-info table + delivery-dashboard Reference column — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Ingest the full per-order `OrderInfo.txt` into a dedicated `order_info` table and surface its reference genome (`Ref_ver`) as a "Reference" column on the delivery dashboard.

**Architecture:** A new pure-Python module `plugins/order_info_sync.py` (mirroring `plugins/sample_sheet_sync.py`) parses tab-delimited `OrderInfo.txt` and syncs it to a new `order_info` table over SSH. A new task in `dags/order_info_scheduler_dag.py` runs the sync for new orders each cycle. The dashboard reads distinct `ref_ver` per order via a separate, failure-isolated query.

**Tech Stack:** Python 3, psycopg2, Apache Airflow 3 (PostgresHook/SSHHook), pytest.

**Spec:** `docs/superpowers/specs/2026-08-18-order-info-table-and-dashboard-reference-design.md`

> **Note on the DAG task (Task 4):** it adds a `def` in `dags/`. Per project rules, **invoke the `dag-plugin-sync` skill before writing that function** (it checks the plugins graph so we don't duplicate an existing helper).

> **Refinement vs spec:** the dashboard reads `ref_ver` via a **separate guarded query** (`_query_ref_ver_map`) merged in Python, rather than a correlated subquery inside `_query_orders`. This isolates failure so a missing `order_info` table (on a not-yet-migrated stack) can never blank the whole dashboard.

---

## File Structure

- **Create** `plugins/order_info_sync.py` — constants, `parse_order_info`, `build_order_info_script`, `sync_order_info`. One responsibility: OrderInfo.txt → `order_info` table.
- **Create** `tests/test_order_info_sync.py` — unit tests for the module (no live SSH/DB).
- **Modify** `dags/order_info_scheduler_dag.py` — import the module, add config helpers + `sync_order_info_for_delivery` callable + operator + wiring.
- **Modify** `plugins/order_delivery_dashboard_plugin.py` — add `_query_ref_ver_map`, attach `ref_ver` in `_query_orders`, add the HTML column.
- **Create** `tests/test_dashboard_ref_ver.py` — unit test for `_query_ref_ver_map` merge.

---

## Task 1: `order_info_sync` module — constants + `parse_order_info`

**Files:**
- Create: `plugins/order_info_sync.py`
- Test: `tests/test_order_info_sync.py`

- [ ] **Step 1: Write the failing test**

```python
# tests/test_order_info_sync.py
import os

import order_info_sync as ois

_FIXTURE = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    "resources", "AN00000005", "OrderInfo.txt",
)


def _read_fixture():
    with open(_FIXTURE, encoding="utf-8") as fh:
        return fh.read()


def test_parse_order_info_reads_fixture_ref_ver():
    rows = ois.parse_order_info(_read_fixture())
    assert len(rows) == 120  # 121 lines minus the header
    assert all(r["ref_ver"] == "hg38" for r in rows)
    assert all(r["project"] == "AN00000005" for r in rows)
    assert rows[0]["sample_id"] == "1673_2n_10P_SCM1"
    assert rows[0]["platform"] == "NovaSeqX"
    assert rows[0]["application_type"] == "Run Only"


def test_parse_order_info_maps_by_header_name_not_position():
    text = "Ref_ver\tSampleID\tProject\nhg19\tS1\tAN1\n"
    rows = ois.parse_order_info(text)
    assert rows == [{
        **{c: "" for _h, c, _m in ois.ORDER_INFO_COLUMNS},
        "ref_ver": "hg19", "sample_id": "S1", "project": "AN1",
    }]


def test_parse_order_info_missing_ref_ver_column_is_blank():
    text = "SampleID\tProject\nS1\tAN1\n"
    rows = ois.parse_order_info(text)
    assert len(rows) == 1
    assert rows[0]["ref_ver"] == ""
    assert rows[0]["sample_id"] == "S1"


def test_parse_order_info_skips_blank_and_repeated_header_rows():
    text = "SampleID\tProject\n\nS1\tAN1\nSampleID\tProject\n\n"
    rows = ois.parse_order_info(text)
    assert [r["sample_id"] for r in rows] == ["S1"]


def test_parse_order_info_empty_body_returns_empty():
    assert ois.parse_order_info("") == []
    assert ois.parse_order_info("   \n  \n") == []
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `python3 -m pytest tests/test_order_info_sync.py -v`
Expected: FAIL — `ModuleNotFoundError: No module named 'order_info_sync'`

- [ ] **Step 3: Write the module (constants + parse)**

```python
# plugins/order_info_sync.py
"""order_info_sync — pure-Python helpers for SSH-based OrderInfo.txt fetch and DB sync.

No Airflow imports. Depends only on standard library and psycopg2.
"""
from __future__ import annotations

import logging
import os
from typing import Any

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

FILE_DELIMITER = "<<<FILE>>>"
ORDER_INFO_TABLE = "order_info"
ORDER_LEVEL_DELIVERABLES_INFO_TABLE = "order_level_deliverables_info"

# (header name in OrderInfo.txt, db column, max_len). Mapping is by header NAME,
# so column reordering / an extra trailing column in the file cannot corrupt it.
ORDER_INFO_COLUMNS: list[tuple[str, str, int]] = [
    ("SampleID", "sample_id", 255),
    ("Project", "project", 255),
    ("Institute", "institute", 512),
    ("Customer", "customer", 512),
    ("Librarytype", "library_type", 128),
    ("Description", "description", 512),
    ("Platform", "platform", 128),
    ("Species", "species", 255),
    ("SampleType", "sample_type", 128),
    ("ApplicationType", "application_type", 255),
    ("RunningType", "running_type", 128),
    ("RunScale", "run_scale", 255),
    ("Count", "sample_count", 64),
    ("GasketID", "gasket_id", 128),
    ("Ref_ver", "ref_ver", 128),
    ("SSBaitDesignID", "ss_bait_design_id", 255),
    ("Contract", "contract", 128),
    ("Library Kit", "library_kit", 512),
    ("Library Protocol", "library_protocol", 512),
    ("Service Group", "service_group", 128),
    ("pl Id", "pl_id", 255),
]
ORDER_INFO_HEADER = [h for h, _c, _m in ORDER_INFO_COLUMNS]
_DB_COLUMNS = [c for _h, c, _m in ORDER_INFO_COLUMNS]

ORDER_INFO_DDL = f"""
CREATE TABLE IF NOT EXISTS "{ORDER_INFO_TABLE}" (
    unique_key         VARCHAR(512) NOT NULL PRIMARY KEY,
    sample_id          VARCHAR(255),
    project            VARCHAR(255),
    institute          VARCHAR(512),
    customer           VARCHAR(512),
    library_type       VARCHAR(128),
    description        VARCHAR(512),
    platform           VARCHAR(128),
    species            VARCHAR(255),
    sample_type        VARCHAR(128),
    application_type   VARCHAR(255),
    running_type       VARCHAR(128),
    run_scale          VARCHAR(255),
    sample_count       VARCHAR(64),
    gasket_id          VARCHAR(128),
    ref_ver            VARCHAR(128),
    ss_bait_design_id  VARCHAR(255),
    contract           VARCHAR(128),
    library_kit        VARCHAR(512),
    library_protocol   VARCHAR(512),
    service_group      VARCHAR(128),
    pl_id              VARCHAR(255),
    source_file        VARCHAR(1024),
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT now()
)
"""
ORDER_INFO_INDEX_DDL = (
    f'CREATE INDEX IF NOT EXISTS "idx_order_info_project" '
    f'ON "{ORDER_INFO_TABLE}" (project)'
)

# ---------------------------------------------------------------------------
# Parsing
# ---------------------------------------------------------------------------


def _truncate(val: Any, max_len: int | None) -> Any:
    if max_len is None or val is None:
        return val
    s = val.strip() if isinstance(val, str) else str(val).strip()
    return s[:max_len] if len(s) > max_len else s


def parse_order_info(text: str) -> list[dict[str, Any]]:
    """Parse a tab-delimited OrderInfo.txt body into a list of {db_column: value} dicts.

    Mapping is by header name (position-independent). Headers absent from the file
    yield "". Blank rows and repeated header rows are skipped. Every returned dict
    has exactly the keys in _DB_COLUMNS.
    """
    lines = [ln for ln in text.splitlines() if ln.strip() != ""]
    if not lines:
        return []
    header = [h.strip() for h in lines[0].split("\t")]
    name_to_idx = {name: i for i, name in enumerate(header)}
    rows: list[dict[str, Any]] = []
    for ln in lines[1:]:
        cells = ln.split("\t")
        if cells and cells[0].strip() == "SampleID":
            continue  # repeated header row
        row: dict[str, Any] = {}
        any_val = False
        for hname, col, mlen in ORDER_INFO_COLUMNS:
            idx = name_to_idx.get(hname)
            raw = cells[idx].strip() if (idx is not None and idx < len(cells)) else ""
            if raw:
                any_val = True
            row[col] = _truncate(raw, mlen)
        if any_val:
            rows.append(row)
    return rows
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `python3 -m pytest tests/test_order_info_sync.py -v`
Expected: PASS (5 passed)

- [ ] **Step 5: Commit**

```bash
git add plugins/order_info_sync.py tests/test_order_info_sync.py
git commit -m "feat(order-info): add order_info_sync module with parse_order_info

Co-Authored-By: Claude Opus 4.8 (1M context) <noreply@anthropic.com>"
```

---

## Task 2: `build_order_info_script`

**Files:**
- Modify: `plugins/order_info_sync.py`
- Test: `tests/test_order_info_sync.py`

- [ ] **Step 1: Add the failing test**

```python
# append to tests/test_order_info_sync.py
def test_build_order_info_script_cats_each_order_path():
    s = ois.build_order_info_script("/data/shared/Analysis/Project", ["AN1", "AN2"])
    assert ois.FILE_DELIMITER in s
    assert "root='/data/shared/Analysis/Project'" in s
    assert "'AN1'/OrderInfo.txt" in s
    assert "'AN2'/OrderInfo.txt" in s
    assert 'if [ -f "$f" ]' in s  # missing files are skipped, not fatal


def test_build_order_info_script_is_quote_safe():
    s = ois.build_order_info_script("/p", ["A'B"])
    # single quote inside the order id is escaped, not left dangling
    assert "'A'\"'\"'B'/OrderInfo.txt" in s
```

- [ ] **Step 2: Run to verify it fails**

Run: `python3 -m pytest tests/test_order_info_sync.py -k build_order_info_script -v`
Expected: FAIL — `AttributeError: module 'order_info_sync' has no attribute 'build_order_info_script'`

- [ ] **Step 3: Implement `build_order_info_script`**

```python
# add to plugins/order_info_sync.py (after parse_order_info)

def _sq(value: str) -> str:
    """Single-quote a value for bash, escaping embedded single quotes."""
    return "'" + value.replace("'", "'\"'\"'") + "'"


def build_order_info_script(project_root: str, order_ids: list[str]) -> str:
    """Bash that cats {project_root}/{order_id}/OrderInfo.txt for each id (missing files skipped)."""
    parts = ["set -e", f"root={_sq(project_root)}"]
    for oid in order_ids:
        parts.append(
            f'f="$root"/{_sq(oid)}/OrderInfo.txt\n'
            f"if [ -f \"$f\" ]; then echo '{FILE_DELIMITER}'; echo \"$f\"; cat \"$f\"; fi"
        )
    return "\n".join(parts) + "\n"
```

- [ ] **Step 4: Run to verify it passes**

Run: `python3 -m pytest tests/test_order_info_sync.py -v`
Expected: PASS (7 passed)

- [ ] **Step 5: Commit**

```bash
git add plugins/order_info_sync.py tests/test_order_info_sync.py
git commit -m "feat(order-info): add build_order_info_script

Co-Authored-By: Claude Opus 4.8 (1M context) <noreply@anthropic.com>"
```

---

## Task 3: `sync_order_info` (SSH fetch → per-order replace)

**Files:**
- Modify: `plugins/order_info_sync.py`
- Test: `tests/test_order_info_sync.py`

- [ ] **Step 1: Add the failing test (fakes for SSH + PG)**

```python
# append to tests/test_order_info_sync.py

class _FakeCursor:
    def __init__(self, store):
        self.store = store
    def __enter__(self): return self
    def __exit__(self, *a): return False
    def execute(self, sql, params=None):
        self.store["sql"].append((sql, params))
        s = sql.strip().upper()
        if s.startswith("SELECT ORDER_ID FROM"):
            self._rows = [(oid,) for oid in self.store["deliverables_ids"]]
        elif s.startswith("SELECT DISTINCT PROJECT"):
            self._rows = [(p,) for p in self.store["existing_projects"]]
        else:
            self._rows = []
            if s.startswith("INSERT INTO"):
                self.store["inserts"].append(params)
            if s.startswith('DELETE FROM'):
                self.store["deletes"].append(params)
    def fetchall(self):
        return self._rows


class _FakeConn:
    def __init__(self, store): self.store = store
    def cursor(self): return _FakeCursor(self.store)
    def commit(self): pass
    def close(self): pass


class _FakePGHook:
    def __init__(self, store): self.store = store
    def get_conn(self): return _FakeConn(self.store)


class _FakeChannel:
    def __init__(self, out): self._out = out
    def shutdown_write(self): pass
    def recv_exit_status(self): return 0


class _FakeStd:
    def __init__(self, out=b""):
        self._out = out
        self.channel = _FakeChannel(out)
    def write(self, _s): pass
    def read(self): return self._out


class _FakeSSHClient:
    def __init__(self, out): self._out = out
    def __enter__(self): return self
    def __exit__(self, *a): return False
    def exec_command(self, _cmd, timeout=None):
        return _FakeStd(), _FakeStd(self._out), _FakeStd(b"")


class _FakeSSHHook:
    def __init__(self, out): self._out = out
    def get_conn(self): return _FakeSSHClient(self._out)


def test_sync_order_info_inserts_ref_ver_for_new_order():
    body = "SampleID\tProject\tRef_ver\nS1\tAN9\thg38\nS2\tAN9\thg38\n"
    out = (f"{ois.FILE_DELIMITER}\n/root/AN9/OrderInfo.txt\n{body}").encode()
    store = {
        "sql": [], "inserts": [], "deletes": [],
        "deliverables_ids": ["AN9"], "existing_projects": [],
    }
    result = ois.sync_order_info(_FakeSSHHook(out), _FakePGHook(store), "/root")
    assert result == {"parsed": 2, "inserted": 2, "orders": 1}
    # per-order replace deletes AN9 first
    assert ("AN9",) in [d for d in store["deletes"]]
    # unique_key is "{project}::{sample_id}"; ref_ver present in inserted values
    inserted_flat = [v for params in store["inserts"] for v in params]
    assert "AN9::S1" in inserted_flat
    assert "hg38" in inserted_flat


def test_sync_order_info_skips_when_no_new_orders():
    store = {
        "sql": [], "inserts": [], "deletes": [],
        "deliverables_ids": ["AN9"], "existing_projects": ["AN9"],
    }
    result = ois.sync_order_info(_FakeSSHHook(b""), _FakePGHook(store), "/root")
    assert result == {"parsed": 0, "inserted": 0, "orders": 0}
    assert store["inserts"] == []
```

- [ ] **Step 2: Run to verify it fails**

Run: `python3 -m pytest tests/test_order_info_sync.py -k sync_order_info -v`
Expected: FAIL — `AttributeError: ... has no attribute 'sync_order_info'`

- [ ] **Step 3: Implement `sync_order_info`**

```python
# add to plugins/order_info_sync.py

def sync_order_info(
    ssh_hook: Any,
    pg_hook: Any,
    project_root: str,
    script_timeout: int = 1800,
    force_refresh: bool = False,
) -> dict[str, Any]:
    """Read OrderInfo.txt for new orders over SSH and per-order replace into order_info.

    "New" = order_id in order_level_deliverables_info not yet present in order_info
    (unless force_refresh). Returns {"parsed": int, "inserted": int, "orders": int}.
    """
    conn = pg_hook.get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(ORDER_INFO_DDL)
            cur.execute(ORDER_INFO_INDEX_DDL)
            conn.commit()
            cur.execute(f'SELECT order_id FROM "{ORDER_LEVEL_DELIVERABLES_INFO_TABLE}"')
            all_ids = {r[0].strip() for r in cur.fetchall() if r and r[0]}
            existing: set[str] = set()
            if not force_refresh:
                cur.execute(f'SELECT DISTINCT project FROM "{ORDER_INFO_TABLE}"')
                existing = {r[0].strip() for r in cur.fetchall() if r and r[0]}
        target_ids = sorted(all_ids - existing)
        if not target_ids:
            logger.info("sync_order_info: no new orders to read")
            return {"parsed": 0, "inserted": 0, "orders": 0}

        script = build_order_info_script(project_root, target_ids)
        logger.info("sync_order_info: reading %s orders, script_timeout=%ss", len(target_ids), script_timeout)
        with ssh_hook.get_conn() as client:
            stdin, stdout, stderr = client.exec_command("bash -s", timeout=script_timeout)
            stdin.write(script)
            stdin.channel.shutdown_write()
            raw_out = stdout.read().decode()
            exit_status = stdout.channel.recv_exit_status()
        err_text = stderr.read().decode(errors="replace")
        if exit_status != 0:
            raise RuntimeError(f"Remote order-info script failed (exit {exit_status})\nstderr: {err_text}")

        per_order: dict[str, list[tuple[dict[str, Any], str]]] = {}
        total_parsed = 0
        for block in raw_out.split(FILE_DELIMITER):
            if not block.strip():
                continue
            blines = block.strip("\n").splitlines()
            if not blines:
                continue
            remote_path = blines[0].strip()
            body = "\n".join(blines[1:])
            order_id = os.path.basename(os.path.dirname(remote_path))
            parsed = parse_order_info(body)
            if not parsed:
                continue
            for row in parsed:
                row["project"] = row.get("project") or order_id
            per_order.setdefault(order_id, []).extend((row, remote_path) for row in parsed)
            total_parsed += len(parsed)

        if not per_order:
            logger.warning("sync_order_info: zero rows parsed — skipping DB write")
            return {"parsed": 0, "inserted": 0, "orders": 0}

        insert_cols = ["unique_key"] + _DB_COLUMNS + ["source_file"]
        col_sql = ", ".join(f'"{c}"' for c in insert_cols)
        placeholders = ", ".join(["%s"] * len(insert_cols)) + ", now()"
        update_cols = _DB_COLUMNS + ["source_file"]
        update_sql = ", ".join(f'"{c}" = EXCLUDED."{c}"' for c in update_cols) + ', "updated_at" = now()'
        inserted = 0
        with conn.cursor() as cur:
            for order_id, rows in per_order.items():
                cur.execute(f'DELETE FROM "{ORDER_INFO_TABLE}" WHERE project = %s', (order_id,))
                for row, remote_path in rows:
                    project = row.get("project") or order_id
                    sample_id = row.get("sample_id") or ""
                    values = [f"{project}::{sample_id}"] + [row.get(c) for c in _DB_COLUMNS] + [remote_path]
                    cur.execute(
                        f'INSERT INTO "{ORDER_INFO_TABLE}" ({col_sql}, "updated_at") '
                        f"VALUES ({placeholders}) "
                        f"ON CONFLICT (unique_key) DO UPDATE SET {update_sql}",
                        values,
                    )
                    inserted += 1
            conn.commit()
        logger.info("sync_order_info: orders=%s parsed=%s inserted=%s", len(per_order), total_parsed, inserted)
        return {"parsed": total_parsed, "inserted": inserted, "orders": len(per_order)}
    finally:
        conn.close()
```

- [ ] **Step 4: Run the whole module test file**

Run: `python3 -m pytest tests/test_order_info_sync.py -v`
Expected: PASS (9 passed)

- [ ] **Step 5: Commit**

```bash
git add plugins/order_info_sync.py tests/test_order_info_sync.py
git commit -m "feat(order-info): add sync_order_info SSH fetch + per-order replace

Co-Authored-By: Claude Opus 4.8 (1M context) <noreply@anthropic.com>"
```

---

## Task 4: Wire `sync_order_info_for_delivery` into the scheduler DAG

> **BEFORE THIS TASK: invoke the `dag-plugin-sync` skill** (project rule — adding a `def` in `dags/`).

**Files:**
- Modify: `dags/order_info_scheduler_dag.py`

- [ ] **Step 1: Add the module import**

In the import block (after the `from sample_sheet_sync import (...)` block, ~line 54), add:

```python
from order_info_sync import (
    sync_order_info,
    ORDER_INFO_TABLE,
    ORDER_INFO_DDL,
)
```

- [ ] **Step 2: Add config helpers**

After `_get_ssh_list_timeout()` (~line 113), add:

```python
def _get_project_deliverable_root() -> str:
    v = get_config_optional("deliverables", "project_deliverable_root", "/data/shared/Analysis/Project").strip()
    return v or "/data/shared/Analysis/Project"


def _get_order_info_conn_id() -> str:
    return get_config_optional("order_info", "conn_id", "ssh_remote_server").strip() or "ssh_remote_server"


def _get_order_info_force_refresh() -> bool:
    return get_config_optional("order_info", "force_refresh", "0").strip() in ("1", "true", "True")
```

- [ ] **Step 3: Add the task callable**

After `sync_sample_sheet_for_delivery` (~line 366), add:

```python
def sync_order_info_for_delivery(**context: Any) -> dict[str, Any]:
    """Read OrderInfo.txt for new orders over SSH and sync into the order_info table.

    Reporting-only: this is a leaf task and never gates delivery. A failure here
    must not block trigger_delivery.
    """
    project_root = _get_project_deliverable_root()
    script_timeout = _get_ssh_list_timeout() * 20
    ssh_hook = SSHHook(ssh_conn_id=_get_order_info_conn_id())
    pg_hook = PostgresHook(postgres_conn_id=_get_db_conn_id())
    return sync_order_info(
        ssh_hook, pg_hook, project_root, script_timeout,
        force_refresh=_get_order_info_force_refresh(),
    )
```

- [ ] **Step 4: Add the operator and wiring**

In the `with DAG(...)` block, after `sync_sample_sheet_for_delivery_task` (~line 418), add:

```python
    sync_order_info_for_delivery_task = PythonOperator(
        task_id="sync_order_info_for_delivery",
        python_callable=sync_order_info_for_delivery,
        execution_timeout=timedelta(minutes=30),
    )
```

Then, in the dependency section at the bottom (after line 433), add:

```python
    get_order_details_and_upsert_orders_task >> sync_order_info_for_delivery_task
```

(Leaf task — deliberately NOT upstream of `trigger_delivery`.)

- [ ] **Step 5: Validate the DAG parses**

Run: `python3 -m pytest tests/ -q --ignore=tests/test_lift_nfcore_module.py`
Then verify DAG import (mirrors the CI `validate:dags` job — use the repo's existing DAG-validation command; if none, run):
`python3 -c "import ast, sys; ast.parse(open('dags/order_info_scheduler_dag.py').read()); print('parse OK')"`
Expected: tests pass; "parse OK".

- [ ] **Step 6: Commit**

```bash
git add dags/order_info_scheduler_dag.py
git commit -m "feat(scheduler): sync OrderInfo.txt into order_info table each cycle

Co-Authored-By: Claude Opus 4.8 (1M context) <noreply@anthropic.com>"
```

---

## Task 5: Dashboard — attach `ref_ver` to orders (failure-isolated)

**Files:**
- Modify: `plugins/order_delivery_dashboard_plugin.py`
- Test: `tests/test_dashboard_ref_ver.py`

- [ ] **Step 1: Write the failing test**

```python
# tests/test_dashboard_ref_ver.py
from unittest import mock

import order_delivery_dashboard_plugin as dash


def test_query_ref_ver_map_groups_distinct_by_project():
    fake_hook = mock.MagicMock()
    fake_hook.get_records.return_value = [("AN1", "hg38"), ("AN2", "hg38, mm10")]
    with mock.patch.object(dash, "PostgresHook", create=True, return_value=fake_hook), \
         mock.patch("airflow.providers.postgres.hooks.postgres.PostgresHook", return_value=fake_hook, create=True):
        out = dash._query_ref_ver_map()
    assert out == {"AN1": "hg38", "AN2": "hg38, mm10"}


def test_query_ref_ver_map_returns_empty_on_error():
    # Simulate missing order_info table / any DB error → empty map, dashboard still renders.
    with mock.patch("airflow.providers.postgres.hooks.postgres.PostgresHook", side_effect=Exception("no table"), create=True):
        assert dash._query_ref_ver_map() == {}
```

- [ ] **Step 2: Run to verify it fails**

Run: `python3 -m pytest tests/test_dashboard_ref_ver.py -v`
Expected: FAIL — `AttributeError: module 'order_delivery_dashboard_plugin' has no attribute '_query_ref_ver_map'`

- [ ] **Step 3: Add `_query_ref_ver_map` and merge into `_query_orders`**

Add this function immediately after `_query_orders` (after line 110 in `plugins/order_delivery_dashboard_plugin.py`):

```python
def _query_ref_ver_map() -> dict[str, str]:
    """Return {order_id: distinct ref_ver joined} from order_info. Empty on any error."""
    try:
        from airflow.providers.postgres.hooks.postgres import PostgresHook
        hook = PostgresHook(postgres_conn_id=_PROD_DB_CONN)
        rows = hook.get_records(
            """
            SELECT project,
                   string_agg(DISTINCT ref_ver, ', ' ORDER BY ref_ver) AS ref_ver
            FROM   order_info
            WHERE  COALESCE(ref_ver, '') <> ''
            GROUP  BY project
            """
        )
        return {r[0]: (r[1] or "") for r in rows if r and r[0]}
    except Exception:
        return {}
```

Then in `_query_orders`, add `"ref_ver": ""` to the per-order dict (after the `"analysis_type"` line, ~line 105) and merge the map before returning. Replace the `return [ ... for r in rows ]` block with:

```python
        orders = [
            {
                "order_id":        r[0],
                "cstmr_name":      r[1] or "",
                "smpl_cnt":        r[2] or 0,
                "lib_resl_rsn_nm": r[3] or "",
                "status":          r[4] or "ready",
                "dag_run_id":      r[5] or "",
                "ready_at":        r[6].isoformat() if r[6] else None,
                "updated_at":      r[7].isoformat() if r[7] else None,
                "lib_cnt":         r[8] or 0,
                "ord_grde_nm":     r[9] or "",
                "applion_type_nm": r[10] or "",
                "delivery_info":   r[11] or "",
                "pltfom_nm":       r[12] or "",
                "triggered_dag_id": r[13] or "",
                "cancel_cnt":      r[14] or 0,
                "yield_pass_cnt":  r[15] or 0,
                "analysis_type":   r[16] or "",
                "ref_ver":         "",
            }
            for r in rows
        ]
        refmap = _query_ref_ver_map()
        for o in orders:
            o["ref_ver"] = refmap.get(o["order_id"], "")
        return orders
```

- [ ] **Step 4: Run to verify it passes**

Run: `python3 -m pytest tests/test_dashboard_ref_ver.py -v`
Expected: PASS (2 passed)

- [ ] **Step 5: Commit**

```bash
git add plugins/order_delivery_dashboard_plugin.py tests/test_dashboard_ref_ver.py
git commit -m "feat(dashboard): attach ref_ver from order_info (failure-isolated)

Co-Authored-By: Claude Opus 4.8 (1M context) <noreply@anthropic.com>"
```

---

## Task 6: Dashboard — render the "Reference" column

**Files:**
- Modify: `plugins/order_delivery_dashboard_plugin.py`

- [ ] **Step 1: Add the `<th>` header after "Analysis Type"**

Replace (around line 337):

```html
        <th>Analysis Type</th>
        <th>Pipeline</th>
```

with:

```html
        <th>Analysis Type</th>
        <th>Reference</th>
        <th>Pipeline</th>
```

- [ ] **Step 2: Bump the loading-row colspan**

Replace (line 344):

```html
    <tbody id="tbody"><tr><td colspan="11" class="empty">Loading…</td></tr></tbody>
```

with:

```html
    <tbody id="tbody"><tr><td colspan="12" class="empty">Loading…</td></tr></tbody>
```

- [ ] **Step 3: Add the `<td>` in `renderRow` after "Analysis Type"**

Replace (around line 414):

```javascript
    <td style="font-size:11px;color:var(--muted)">${order.analysis_type || '—'}</td>
    <td><div class="pipeline">${pipelineHtml}</div></td>
```

with:

```javascript
    <td style="font-size:11px;color:var(--muted)">${order.analysis_type || '—'}</td>
    <td style="font-size:11px;color:var(--muted)">${order.ref_ver || '—'}</td>
    <td><div class="pipeline">${pipelineHtml}</div></td>
```

- [ ] **Step 4: Check for any other hard-coded colspan**

Run: `grep -n "colspan" plugins/order_delivery_dashboard_plugin.py`
For every `colspan="11"` in an empty/error row, change it to `colspan="12"`.
Expected: all colspans referencing the full table width are now `12`.

- [ ] **Step 5: Commit**

```bash
git add plugins/order_delivery_dashboard_plugin.py
git commit -m "feat(dashboard): render Reference column after Analysis Type

Co-Authored-By: Claude Opus 4.8 (1M context) <noreply@anthropic.com>"
```

---

## Task 7: Full test run + graphify plugins graph update

**Files:**
- Modify: `graphify-plugins-out/` (generated)

- [ ] **Step 1: Run the full plugin unit suite**

Run: `python3 -m pytest -q tests/ --ignore=tests/test_lift_nfcore_module.py`
Expected: all pass (includes the new `test_order_info_sync.py` and `test_dashboard_ref_ver.py`).

- [ ] **Step 2: Update the plugins knowledge graph**

Run: `graphify plugins/ --update --output graphify-plugins-out/`
Expected: completes; `plugins/order_info_sync.py` now indexed.

- [ ] **Step 3: Commit**

```bash
git add graphify-plugins-out/
git commit -m "chore(graphify): reindex plugins after order_info_sync

Co-Authored-By: Claude Opus 4.8 (1M context) <noreply@anthropic.com>"
```

---

## Task 8: Deploy to dev stack + CI

- [ ] **Step 1: Push the branch and open the MR**

```bash
git push -u origin feat-dashboard-add-reference
```

- [ ] **Step 2: Deploy to the live dev stack (CI runs against it)**

Per `project_ci_runs_against_live_dev_stack`: the branch must be checked out in `/home/airflow/LIFT_dev` and `docker compose up` for `integration:test`. Coordinate with the user before touching the shared dev deployment.

- [ ] **Step 3: Babysit CI**

Use the `babysit-mr-ci` skill to monitor the pipeline and fix failures until green. Confirm `unit:plugins` (runs the new tests) and `validate:dags` pass.

- [ ] **Step 4: Verify on the running dashboard**

Open the dev dashboard (`http://localhost:8091/delivery/`), confirm the **Reference** column appears and shows `hg38` for orders whose OrderInfo.txt has been ingested. (New orders fill in on the next scheduler cycle.)

---

## Self-Review Notes

- **Spec coverage:** module (Task 1-3) ✓, table DDL (Task 1) ✓, new-orders-only refresh (Task 3) ✓, per-order replace (Task 3) ✓, scheduler wiring non-gating (Task 4) ✓, dashboard column (Task 5-6) ✓, tests (Task 1-3,5) ✓, graphify + CI follow-ups (Task 7-8) ✓.
- **Refinement:** dashboard uses `_query_ref_ver_map` (separate guarded query) instead of the spec's correlated subquery — strictly safer (missing table can't blank the dashboard). Documented at the top.
- **Type consistency:** `parse_order_info` returns dicts keyed by `_DB_COLUMNS`; `sync_order_info` reads those same keys; `ORDER_INFO_COLUMNS`/`_DB_COLUMNS`/DDL columns are the same 21 names throughout.
- **`sample_count` kept as text** (`VARCHAR(64)`) — source is `"1.000"`; no numeric coercion (matches spec).
