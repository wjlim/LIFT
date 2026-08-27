# DAG-Failure Google Chat Webhook Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Replace the DAG-failure notifier's email mechanism with a Google Chat webhook post that fires on every DAG failure to the `LIFT_gchat_webhook` connection.

**Architecture:** Reuse LIFT's existing `cardsV2`/`urllib` Google Chat pattern (`plugins/order_notify.py`). The cluster policy and idempotent injector are unchanged; the callback now posts a card via the `LIFT_gchat_webhook` connection instead of emailing, with no `access_control`/role/email logic. CI swaps the MailHog SMTP sink for an HTTP request-capture service.

**Tech Stack:** Apache Airflow 3 (cluster policies, BaseHook connections), Google Chat incoming webhooks (`cardsV2`), `urllib`, pytest, Docker Compose.

**Spec:** `docs/superpowers/specs/2026-06-16-dag-failure-gchat-webhook-design.md`

**Base branch:** `feat/dag-failure-gchat-webhook` (off `main`, which has the merged email version).

**Conventions:**
- Tests in `tests/`; `tests/conftest.py` puts `plugins/` on `sys.path` and mocks `psycopg2`.
- All Airflow imports in `dag_failure_notifier.py` stay **lazy** (inside functions) so the module imports without Airflow and unit tests patch the seams.
- `plugins/order_notify.py` is stdlib-only (json, urllib) — import-safe and directly unit-testable.
- Run unit tests from repo root: `python3 -m pytest tests/<file> -v`.

---

## File Structure

- **Modify** `plugins/order_notify.py` — add `send_dag_failure_alert(...)` (cardsV2 POST).
- **Modify** `plugins/order_delivery_common.py` — generalize `_get_gchat_webhook_url(conn_id=...)`.
- **Create** `plugins/dag_failure_notifier.py` — webhook callback + injector (replaces the email module).
- **Delete** `plugins/dag_failure_role_notifier.py` and `tests/test_dag_failure_role_notifier.py`.
- **Create** `tests/test_dag_failure_notifier.py`, `tests/test_order_notify_dag_failure.py`.
- **Modify** `config/airflow_local_settings.py`, `tests/test_dag_policy.py` — import the new module.
- **Modify** `dags/ci_failure_probe_dag.py` — drop the now-unused `access_control`.
- **Modify** `docker-compose.yaml` — remove MailHog + SMTP env; add `webhook-capture` service.
- **Modify** `scripts/integration_test.py` — Phase 6 becomes a webhook-capture assertion.

---

## Task 1: `send_dag_failure_alert` in order_notify.py

**Files:**
- Modify: `plugins/order_notify.py`
- Test: `tests/test_order_notify_dag_failure.py`

- [ ] **Step 1: Write the failing test**

```python
# tests/test_order_notify_dag_failure.py
import json
from unittest import mock
import order_notify


def test_send_dag_failure_alert_posts_card_with_dag_id():
    captured = {}

    class _Resp:
        status = 200
        def __enter__(self): return self
        def __exit__(self, *a): return False

    def _fake_urlopen(req, timeout=None):
        captured["url"] = req.full_url
        captured["body"] = req.data.decode()
        return _Resp()

    with mock.patch.object(order_notify.urllib.request, "urlopen", _fake_urlopen):
        order_notify.send_dag_failure_alert(
            dag_id="ci_failure_probe", run_id="r1", logical_date="2026-06-16",
            reason="boom", run_url="http://x/dags/ci_failure_probe/runs/r1",
            webhook_url="http://hook.example/post",
        )

    assert captured["url"] == "http://hook.example/post"
    payload = json.loads(captured["body"])
    assert "cardsV2" in payload
    assert "ci_failure_probe" in captured["body"]


def test_send_dag_failure_alert_noop_on_empty_webhook():
    with mock.patch.object(order_notify.urllib.request, "urlopen") as up:
        order_notify.send_dag_failure_alert(
            dag_id="d", run_id="r", logical_date="", reason="", run_url="", webhook_url="",
        )
    up.assert_not_called()
```

- [ ] **Step 2: Run test to verify it fails**

Run: `python3 -m pytest tests/test_order_notify_dag_failure.py -v`
Expected: FAIL — `AttributeError: module 'order_notify' has no attribute 'send_dag_failure_alert'`.

- [ ] **Step 3: Write minimal implementation** (append to `plugins/order_notify.py`)

```python
def send_dag_failure_alert(dag_id: str, run_id: str, logical_date: str,
                           reason: str, run_url: str, webhook_url: str) -> None:
    """Post a Google Chat cardsV2 alert when a DAG run fails. No-op on empty webhook_url.
    Never raises — a notification failure must not crash the scheduler."""
    if not webhook_url:
        logger.error("send_dag_failure_alert: webhook_url is empty; skipping for dag_id=%s", dag_id)
        return
    widgets = [
        {"decoratedText": {"topLabel": "DAG", "text": str(dag_id)}},
        {"decoratedText": {"topLabel": "Run ID", "text": str(run_id)}},
        {"decoratedText": {"topLabel": "Logical date", "text": str(logical_date)}},
        {"decoratedText": {"topLabel": "Reason", "text": str(reason) or "—"}},
    ]
    if run_url:
        widgets.append({"buttonList": {"buttons": [
            {"text": "Open run", "onClick": {"openLink": {"url": run_url}}}
        ]}})
    payload = {
        "cardsV2": [{
            "cardId": "dag-failure",
            "card": {
                "header": {"title": "LIFT · DAG Failed", "subtitle": str(dag_id)},
                "sections": [{"widgets": widgets}],
            },
        }],
    }
    body = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        webhook_url, data=body, headers={"Content-Type": "application/json"}, method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            if resp.status not in (200, 204):
                logger.warning("send_dag_failure_alert: unexpected status %s for dag_id=%s", resp.status, dag_id)
    except Exception as e:  # noqa: BLE001
        logger.warning("send_dag_failure_alert: failed for dag_id=%s: %s", dag_id, e)
    logger.info("send_dag_failure_alert: posted for dag_id=%s", dag_id)
```

Also update the module docstring's "Public API" list to add `send_dag_failure_alert(...)`.

- [ ] **Step 4: Run test to verify it passes**

Run: `python3 -m pytest tests/test_order_notify_dag_failure.py -v`
Expected: PASS (2 passed).

- [ ] **Step 5: Commit**

```bash
git add plugins/order_notify.py tests/test_order_notify_dag_failure.py
git commit -m "feat: Google Chat card alert for DAG failures"
```

---

## Task 2: Generalize `_get_gchat_webhook_url(conn_id=...)`

**Files:**
- Modify: `plugins/order_delivery_common.py` (the `_get_gchat_webhook_url` function, ~line 148)

- [ ] **Step 1: Make the conn id a parameter**

Change the signature and the BaseHook lookup to use the parameter, defaulting to the existing
`GCHAT_WEBHOOK_CONN_ID` so current callers (`order_delivery_transfer`, etc.) are unaffected:

```python
def _get_gchat_webhook_url(conn_id: str = GCHAT_WEBHOOK_CONN_ID) -> str:
    """Return the Google Chat webhook URL from the given Airflow connection (HTTP).
    Returns empty string if the connection does not exist (e.g. dev/CI)."""
    try:
        conn = BaseHook.get_connection(conn_id)
    except Exception:
        return ""
    if conn.host and conn.host.strip().lower().startswith("http"):
        return conn.host.strip()
    scheme = (conn.schema or "https").strip() or "https"
    host = (conn.host or "").strip()
    path = (getattr(conn, "path", None) or "").strip()
    if not host:
        return ""
    base = f"{scheme}://{host}"
    if path:
        base = base.rstrip("/") + "/" + path.lstrip("/")
    return base
```

- [ ] **Step 2: Verify existing callers still call it with no args**

Run: `grep -rn "_get_gchat_webhook_url(" plugins/`
Expected: existing call sites pass no argument (still valid — default preserves behavior). The
new module (Task 3) will call it with `WEBHOOK_CONN_ID`.

- [ ] **Step 3: Commit**

```bash
git add plugins/order_delivery_common.py
git commit -m "refactor: parameterize _get_gchat_webhook_url by conn_id"
```

---

## Task 3: New `dag_failure_notifier.py` (webhook) + tests; remove email module

**Files:**
- Create: `plugins/dag_failure_notifier.py`
- Delete: `plugins/dag_failure_role_notifier.py`, `tests/test_dag_failure_role_notifier.py`
- Test: `tests/test_dag_failure_notifier.py`

- [ ] **Step 1: Write the failing test**

```python
# tests/test_dag_failure_notifier.py
from unittest import mock
import dag_failure_notifier as notifier


class _FakeDag:
    def __init__(self):
        self.dag_id = "ci_failure_probe"


def _ctx():
    return {"dag": _FakeDag(), "run_id": "r1", "logical_date": "2026-06-16", "reason": "boom"}


def test_notify_posts_when_webhook_resolves():
    sent = {}
    with mock.patch.object(notifier, "_get_webhook_url", return_value="http://hook/post"), \
         mock.patch.object(notifier, "_airflow_base_url", return_value="http://af"), \
         mock.patch.object(notifier, "_post_alert", side_effect=lambda **k: sent.update(k)):
        notifier.notify_on_failure(_ctx())
    assert sent["dag_id"] == "ci_failure_probe"
    assert sent["webhook_url"] == "http://hook/post"
    assert sent["run_url"] == "http://af/dags/ci_failure_probe/runs/r1"


def test_notify_skips_when_no_webhook():
    with mock.patch.object(notifier, "_get_webhook_url", return_value=""), \
         mock.patch.object(notifier, "_post_alert") as post:
        notifier.notify_on_failure(_ctx())
    post.assert_not_called()


def test_notify_swallows_errors():
    with mock.patch.object(notifier, "_get_webhook_url", return_value="http://hook/post"), \
         mock.patch.object(notifier, "_airflow_base_url", return_value=""), \
         mock.patch.object(notifier, "_post_alert", side_effect=RuntimeError("net down")):
        notifier.notify_on_failure(_ctx())  # must not raise


class _DagCB:
    def __init__(self, on_failure_callback=None):
        self.on_failure_callback = on_failure_callback


def test_apply_appends_when_none():
    d = _DagCB(None)
    notifier.apply_failure_callback(d)
    assert d.on_failure_callback == [notifier.notify_on_failure]


def test_apply_preserves_and_idempotent():
    def existing(ctx):
        pass
    d = _DagCB([existing])
    notifier.apply_failure_callback(d)
    notifier.apply_failure_callback(d)
    assert d.on_failure_callback == [existing, notifier.notify_on_failure]
```

- [ ] **Step 2: Run test to verify it fails**

Run: `python3 -m pytest tests/test_dag_failure_notifier.py -v`
Expected: FAIL — `ModuleNotFoundError: No module named 'dag_failure_notifier'`.

- [ ] **Step 3: Create `plugins/dag_failure_notifier.py`**

```python
"""DAG-level on_failure_callback: post a Google Chat card to LIFT_gchat_webhook on
ANY DAG-run failure. Wired globally by config/airflow_local_settings.py (dag_policy).
All Airflow/plugin imports are lazy so the module imports without Airflow and unit
tests can patch the seams."""
from __future__ import annotations

import logging
import os
from typing import Any

logger = logging.getLogger(__name__)

WEBHOOK_CONN_ID = os.environ.get("LIFT_DAG_FAILURE_GCHAT_WEBHOOK_CONN_ID", "LIFT_gchat_webhook")


def _get_webhook_url() -> str:
    """Resolve the LIFT_gchat_webhook URL. Lazy import keeps this module import-safe."""
    from order_delivery_common import _get_gchat_webhook_url
    return _get_gchat_webhook_url(WEBHOOK_CONN_ID)


def _airflow_base_url() -> str:
    from order_delivery_common import _get_airflow_base_url
    return _get_airflow_base_url()


def _post_alert(*, dag_id: str, run_id: str, logical_date: str, reason: str,
                run_url: str, webhook_url: str) -> None:
    from order_notify import send_dag_failure_alert
    send_dag_failure_alert(dag_id, run_id, logical_date, reason, run_url, webhook_url)


def notify_on_failure(context: dict[str, Any]) -> None:
    """Post a Google Chat failure card for any failed DAG run. No-ops (logs only) when
    no webhook URL is configured. Never raises — must not crash the scheduler."""
    try:
        dag = context.get("dag")
        dag_id = getattr(dag, "dag_id", "?")
        webhook_url = _get_webhook_url()
        if not webhook_url:
            logger.info("dag_failure_notifier: no webhook url (conn %s); skip for %s", WEBHOOK_CONN_ID, dag_id)
            return
        run_id = context.get("run_id") or getattr(context.get("dag_run"), "run_id", "") or ""
        logical_date = context.get("logical_date") or getattr(context.get("dag_run"), "logical_date", "") or ""
        reason = context.get("reason", "")
        base = _airflow_base_url()
        run_url = f"{base}/dags/{dag_id}/runs/{run_id}" if base and run_id else ""
        _post_alert(dag_id=dag_id, run_id=str(run_id), logical_date=str(logical_date),
                    reason=str(reason), run_url=run_url, webhook_url=webhook_url)
        logger.info("dag_failure_notifier: posted failure alert for %s", dag_id)
    except Exception as e:  # noqa: BLE001
        logger.warning("dag_failure_notifier: notification failed: %s", e)


def apply_failure_callback(dag: Any) -> None:
    """Append notify_on_failure to a DAG's on_failure_callback, preserving any existing
    callback(s). Idempotent. Called by the cluster policy."""
    cbs = dag.on_failure_callback
    if isinstance(cbs, list):
        cbs = list(cbs)
    elif cbs:
        cbs = [cbs]
    else:
        cbs = []
    if notify_on_failure not in cbs:
        cbs.append(notify_on_failure)
    dag.on_failure_callback = cbs
```

- [ ] **Step 4: Run test to verify it passes**

Run: `python3 -m pytest tests/test_dag_failure_notifier.py -v`
Expected: PASS (5 passed).

- [ ] **Step 5: Remove the old email module + its test**

```bash
git rm plugins/dag_failure_role_notifier.py tests/test_dag_failure_role_notifier.py
```

- [ ] **Step 6: Commit**

```bash
git add plugins/dag_failure_notifier.py tests/test_dag_failure_notifier.py
git commit -m "feat: webhook-based dag_failure_notifier (replaces email module)"
```

---

## Task 4: Update cluster policy import + its test

**Files:**
- Modify: `config/airflow_local_settings.py`
- Modify: `tests/test_dag_policy.py`

- [ ] **Step 1: Update the test to import the new module**

In `tests/test_dag_policy.py`, change the import inside the test from `dag_failure_role_notifier`
to `dag_failure_notifier`:

```python
def test_dag_policy_delegates_to_apply_failure_callback():
    ls = _load_local_settings()
    import dag_failure_notifier as notifier
    sentinel = object()
    with mock.patch.object(notifier, "apply_failure_callback") as apply_:
        ls.dag_policy(sentinel)
    apply_.assert_called_once_with(sentinel)
```

- [ ] **Step 2: Run test to verify it fails**

Run: `python3 -m pytest tests/test_dag_policy.py -v`
Expected: FAIL — `dag_policy` still imports `dag_failure_role_notifier` (ImportError) or the
delegation assertion fails.

- [ ] **Step 3: Update `config/airflow_local_settings.py`**

```python
def dag_policy(dag):
    from dag_failure_notifier import apply_failure_callback

    apply_failure_callback(dag)
```

- [ ] **Step 4: Run test to verify it passes**

Run: `python3 -m pytest tests/test_dag_policy.py -v`
Expected: PASS (1 passed).

- [ ] **Step 5: Commit**

```bash
git add config/airflow_local_settings.py tests/test_dag_policy.py
git commit -m "refactor: point cluster policy at dag_failure_notifier"
```

---

## Task 5: Simplify the probe DAG

**Files:**
- Modify: `dags/ci_failure_probe_dag.py`

- [ ] **Step 1: Remove the unused `access_control` block**

Replace the `with DAG(...)` args so the DAG no longer declares `access_control` (alerts now fire
for all DAGs). The file becomes:

```python
"""CI-only probe DAG: a single task that always fails, used to verify the
DAG-failure notifier posts a Google Chat webhook alert. Not scheduled;
triggered manually by the integration test."""
from __future__ import annotations

import pendulum
from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator


def _raise(**_context):
    raise RuntimeError("CI failure probe: intentional failure to trigger notifier")


with DAG(
    dag_id="ci_failure_probe",
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    tags=["ci", "probe"],
) as dag:
    PythonOperator(
        task_id="always_fail",
        python_callable=_raise,
        retries=0,
    )
```

- [ ] **Step 2: Validate syntax**

Run: `python3 -c "import ast; ast.parse(open('dags/ci_failure_probe_dag.py').read()); print('syntax ok')"`
Expected: `syntax ok`. (Full DAG parse runs in CI's validate:dags.)

- [ ] **Step 3: Commit**

```bash
git add dags/ci_failure_probe_dag.py
git commit -m "chore: drop unused access_control from CI probe DAG"
```

---

## Task 6: Swap MailHog for an HTTP webhook-capture in compose

**Files:**
- Modify: `docker-compose.yaml`

- [ ] **Step 1: Remove the SMTP env block**

Delete the 6 SMTP lines added previously under `&airflow-common-env` (the
`# Dev/CI email sink ...` comment, `AIRFLOW__SMTP__SMTP_HOST`, `..._PORT`, `..._STARTTLS`,
`..._SSL`, `..._MAIL_FROM`, and `AIRFLOW_CONN_SMTP_DEFAULT`).

- [ ] **Step 2: Replace the `mailhog` service with `webhook-capture`**

Delete the `mailhog:` service and add (same indentation as other services):

```yaml
  webhook-capture:
    image: mendhak/http-https-echo:31
    restart: always
    environment:
      HTTP_PORT: '8080'
    expose:
      - 8080
```

(`mendhak/http-https-echo` logs each request — including the JSON body — to stdout, so the
integration test asserts via `docker logs`. Network alias `webhook-capture` is reachable from the
airflow containers on the shared compose network.)

- [ ] **Step 3: Validate compose**

Run: `python3 -c "import yaml; yaml.safe_load(open('docker-compose.yaml')); print('yaml ok')"`
Expected: `yaml ok`. (Full `docker compose config` needs `.env`, present in CI.)

- [ ] **Step 4: Commit**

```bash
git add docker-compose.yaml
git commit -m "ci: replace MailHog SMTP sink with HTTP webhook-capture service"
```

---

## Task 7: Integration-test Phase 6 → webhook capture

**Files:**
- Modify: `scripts/integration_test.py` (constants ~line 107; `phase_callback_email` block ~line 1290-1378; the `main()` call ~line 1520)

- [ ] **Step 1: Replace the Phase 6 constants**

Replace the `# DAG-failure notifier test (Phase 6)` constants block with:

```python
# DAG-failure notifier test (Phase 6) — Google Chat webhook capture
PROBE_DAG_ID = "ci_failure_probe"
WEBHOOK_CONN_ID = "LIFT_gchat_webhook"
CAPTURE_CONTAINER = os.environ.get("CI_WEBHOOK_CAPTURE_CONTAINER", "lift_dev-webhook-capture-1")
CAPTURE_URL_FOR_AIRFLOW = os.environ.get("CI_WEBHOOK_CAPTURE_URL", "http://webhook-capture:8080/")
TIMEOUT_PROBE = 300
```

- [ ] **Step 2: Replace the helpers + phase function**

Replace `_seed_probe_role_and_user`, `_mailhog_reset`, `_mailhog_find`, `_phase6_prereqs_ready`,
and `phase_callback_email` with:

```python
def _capture_running() -> bool:
    try:
        out = subprocess.run(
            ["docker", "inspect", "-f", "{{.State.Running}}", CAPTURE_CONTAINER],
            capture_output=True, text=True, timeout=15,
        )
        return out.returncode == 0 and out.stdout.strip() == "true"
    except Exception:
        return False


def _set_webhook_connection():
    """Point the LIFT_gchat_webhook Airflow connection at the capture service. The
    notifier reads conn.host; it must be the full http URL."""
    def _exec(args):
        return subprocess.run(["docker", "exec", AIRFLOW_CONTAINER, "airflow"] + args,
                              capture_output=True, text=True, timeout=30)
    _exec(["connections", "delete", WEBHOOK_CONN_ID])
    add = _exec(["connections", "add", WEBHOOK_CONN_ID,
                 "--conn-json", json.dumps({"conn_type": "http", "host": CAPTURE_URL_FOR_AIRFLOW})])
    if add.returncode != 0:
        logger.warning("_set_webhook_connection: add rc=%d: %s", add.returncode, add.stderr.strip())


def _phase6_prereqs_ready() -> tuple[bool, str]:
    if not _capture_running():
        return False, f"webhook capture container {CAPTURE_CONTAINER} not running"
    try:
        airflow_api("GET", f"dags/{PROBE_DAG_ID}")
    except requests.RequestException as e:
        return False, f"{PROBE_DAG_ID} DAG not registered ({e})"
    return True, ""


def _capture_logs_since(marker_ts: float) -> str:
    out = subprocess.run(
        ["docker", "logs", "--since", str(int(marker_ts)), CAPTURE_CONTAINER],
        capture_output=True, text=True, timeout=30,
    )
    return out.stdout + out.stderr


def phase_callback_webhook():
    """Phase 6: CALLBACK/WEBHOOK — force ci_failure_probe to fail and assert the
    DAG-failure notifier POSTed a Google Chat card (captured by webhook-capture)
    containing the dag id. Skips (non-fatal) when the dev stack isn't prepared."""
    logger.info("=== Phase 6: CALLBACK/WEBHOOK ===")
    ready, reason = _phase6_prereqs_ready()
    if not ready:
        logger.warning("Phase 6 SKIPPED — dev stack not prepared for the notifier: %s. "
                       "Deploy this branch + start the webhook-capture service "
                       "(docker compose up -d) to enable the live assertion.", reason)
        return

    _set_webhook_connection()
    start_ts = time.time()
    _set_dag_paused(PROBE_DAG_ID, False)
    run_id = _trigger_dag(PROBE_DAG_ID)
    state = _poll_dag_run(PROBE_DAG_ID, run_id, TIMEOUT_PROBE)
    if state != "failed":
        raise RuntimeError(f"phase_callback_webhook: expected {PROBE_DAG_ID} to fail, got {state}")
    logger.info("phase_callback_webhook: %s failed as expected (run_id=%s)", PROBE_DAG_ID, run_id)

    deadline = time.time() + TIMEOUT_PROBE
    while time.time() < deadline:
        logs = _capture_logs_since(start_ts)
        if PROBE_DAG_ID in logs and "cardsV2" in logs:
            logger.info("phase_callback_webhook: webhook POST captured for %s", PROBE_DAG_ID)
            logger.info("Phase 6 complete: DAG-failure notifier posted the Google Chat webhook")
            return
        time.sleep(5)
    raise RuntimeError(f"phase_callback_webhook: no captured webhook POST containing "
                       f"{PROBE_DAG_ID} within {TIMEOUT_PROBE}s")
```

- [ ] **Step 3: Update the `main()` call**

Change the Phase 6 call in `main()` from `phase_callback_email()` to:

```python
        phase_callback_webhook()
```

- [ ] **Step 4: Validate syntax**

Run: `python3 -c "import ast; ast.parse(open('scripts/integration_test.py').read()); print('syntax ok')"`
Expected: `syntax ok`.

- [ ] **Step 5: Commit**

```bash
git add scripts/integration_test.py
git commit -m "test: Phase 6 asserts DAG-failure Google Chat webhook POST"
```

---

## Task 8: Knowledge graph refresh (best-effort)

**Files:** none (graph artifacts)

- [ ] **Step 1: Attempt the code-graph rebuild** (CLAUDE.md rule)

Run:
```bash
python3 -c "from graphify.watch import _rebuild_code; from pathlib import Path; _rebuild_code(Path('.'))" || echo "graphify unavailable — skip (non-blocking)"
```
Expected: completes, or prints the skip note (the module is not importable in this worktree — known, non-blocking).

- [ ] **Step 2: Commit any regenerated artifacts (only if produced)**

```bash
git add graphify-out graphify-plugins-out 2>/dev/null && git commit -m "chore: refresh knowledge graph" || echo "no graph changes"
```

---

## Self-Review

**Spec coverage:**
- Webhook post on all DAG failures, no access_control gate → Task 3 (`notify_on_failure` has no role/gate). ✓
- `LIFT_gchat_webhook` connection → Task 3 (`WEBHOOK_CONN_ID`) + Task 2 (parameterized resolver). ✓
- cardsV2 via existing pattern → Task 1 (`send_dag_failure_alert`). ✓
- Remove email/role code → Task 3 (new module, old deleted). ✓
- Rename module → Task 3 (+ Task 4 import). ✓
- Drop probe access_control → Task 5. ✓
- Replace MailHog with HTTP capture → Task 6. ✓
- Phase 6 captures webhook POST, skip-guard → Task 7. ✓
- Unit tests (post payload, skip-no-webhook, never-raises, apply append/idempotent, order_notify payload/empty) → Tasks 1, 3. ✓

**Placeholder scan:** none — every code/command step is concrete.

**Type/name consistency:** `notify_on_failure`, `apply_failure_callback`, `_get_webhook_url`,
`_airflow_base_url`, `_post_alert(**kwargs)`, `send_dag_failure_alert(dag_id, run_id, logical_date,
reason, run_url, webhook_url)`, `_get_gchat_webhook_url(conn_id=...)`, `WEBHOOK_CONN_ID` are
consistent across Tasks 1–4, 7 and the tests.

**Risks (verify in CI):** mendhak/http-https-echo log format must contain the JSON body
(confirm `cardsV2`/dag id appear in `docker logs`); the `LIFT_gchat_webhook` conn-json host form
must be returned verbatim by `_get_gchat_webhook_url` (it starts with `http`, so the early return
applies); DAG-level callback runs in the scheduler, which must reach `webhook-capture` on the
compose network.
