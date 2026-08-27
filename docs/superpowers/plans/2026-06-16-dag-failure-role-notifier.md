# DAG-Failure Role Notifier Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Email all members of a DAG's `access_control` roles when the DAG run fails, wired globally via a cluster policy, and prove it in CI with a deliberate-failure probe DAG + MailHog.

**Architecture:** A plugin module (`plugins/dag_failure_role_notifier.py`) holds the DAG-level `on_failure_callback` and the FAB role→email lookup. A cluster policy (`config/airflow_local_settings.py`, auto-loaded from `$AIRFLOW_HOME/config`) appends that callback to every parsed DAG without editing any DAG file. CI adds a MailHog SMTP sink and a `ci_failure_probe` DAG; a new integration-test phase forces the probe to fail and asserts the captured email's To/From.

**Tech Stack:** Apache Airflow 3 (FAB auth manager, cluster policies), PostgreSQL (FAB `ab_user`/`ab_role`/`ab_user_role`), `airflow.utils.email.send_email_smtp`, MailHog, pytest, Docker Compose.

**Spec:** `docs/superpowers/specs/2026-06-16-dag-failure-role-notifier-design.md`

**Conventions to follow:**
- Tests live in `tests/`; `tests/conftest.py` already puts `plugins/` on `sys.path` and mocks `psycopg2`.
- All airflow imports inside the plugin are **lazy** (inside functions) so the module imports without Airflow installed and unit tests can patch helpers.
- Sender address is `lift-noreply@example.com`, recipient under test is `maintainer@example.com`.
- Run unit tests with: `python3 -m pytest tests/<file> -v` from repo root.

---

## File Structure

- **Create** `plugins/dag_failure_role_notifier.py` — callback + role→email resolution + `apply_failure_callback(dag)`.
- **Create** `config/airflow_local_settings.py` — `dag_policy(dag)` thin wrapper delegating to `apply_failure_callback`.
- **Create** `dags/ci_failure_probe_dag.py` — `ci_failure_probe` DAG with `access_control` and a task that raises.
- **Create** `tests/test_dag_failure_role_notifier.py` — unit tests for the plugin.
- **Create** `tests/test_dag_policy.py` — unit test for the cluster-policy wrapper.
- **Modify** `docker-compose.yaml` — add `mailhog` service + SMTP env on `&airflow-common-env`.
- **Modify** `scripts/integration_test.py` — add `phase_callback_email()`, wire into `main()` + cleanup + `CI_DAGS`.

---

## Task 1: Role→email resolution (`resolve_role_emails`)

**Files:**
- Create: `plugins/dag_failure_role_notifier.py`
- Test: `tests/test_dag_failure_role_notifier.py`

- [ ] **Step 1: Write the failing test**

```python
# tests/test_dag_failure_role_notifier.py
from unittest import mock
import dag_failure_role_notifier as notifier


def test_resolve_role_emails_dedups_and_prefers_email():
    # _query_role_member_emails returns (email, username) rows
    rows = [
        ("maintainer@example.com", "maintainer"),
        ("maintainer@example.com", "maintainer"),  # duplicate across roles
        ("", "ops_bot"),                              # blank email -> fall back to username
    ]
    with mock.patch.object(notifier, "_query_role_member_emails", return_value=rows):
        out = notifier.resolve_role_emails(["ci_alert_role", "other_role"])
    assert out == ["maintainer@example.com", "ops_bot"]


def test_resolve_role_emails_empty_roles_returns_empty():
    assert notifier.resolve_role_emails([]) == []
```

- [ ] **Step 2: Run test to verify it fails**

Run: `python3 -m pytest tests/test_dag_failure_role_notifier.py -v`
Expected: FAIL — `ModuleNotFoundError: No module named 'dag_failure_role_notifier'`.

- [ ] **Step 3: Write minimal implementation**

```python
# plugins/dag_failure_role_notifier.py
"""DAG-level on_failure_callback: email the members of a DAG's access_control roles.

Wired globally by config/airflow_local_settings.py (dag_policy). All Airflow
imports are lazy so this module imports without Airflow and unit tests can patch
the helpers. Sender defaults to lift-noreply@example.com.
"""
from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger(__name__)

DEFAULT_FROM_EMAIL = "lift-noreply@example.com"


def _query_role_member_emails(roles: list[str]) -> list[tuple[str, str]]:
    """Return (email, username) for every user belonging to any of `roles`.
    Read-only FAB lookup. Lazily imports airflow so the module is import-safe."""
    from airflow.settings import Session
    from sqlalchemy import text

    sql = text(
        "SELECT u.email, u.username "
        "FROM ab_user u "
        "JOIN ab_user_role ur ON ur.user_id = u.id "
        "JOIN ab_role r ON r.id = ur.role_id "
        "WHERE r.name = ANY(:roles)"
    )
    with Session() as session:
        return [(row[0] or "", row[1] or "") for row in session.execute(sql, {"roles": roles}).fetchall()]


def resolve_role_emails(roles: list[str]) -> list[str]:
    """Resolve role names to a de-duplicated, order-stable list of recipient
    addresses. Prefer the user's email; fall back to username only when email is
    blank (honoring 'ID == company email')."""
    if not roles:
        return []
    out: list[str] = []
    seen: set[str] = set()
    for email, username in _query_role_member_emails(roles):
        addr = (email or "").strip() or (username or "").strip()
        if addr and addr not in seen:
            seen.add(addr)
            out.append(addr)
    return out
```

- [ ] **Step 4: Run test to verify it passes**

Run: `python3 -m pytest tests/test_dag_failure_role_notifier.py -v`
Expected: PASS (2 passed).

- [ ] **Step 5: Commit**

```bash
git add plugins/dag_failure_role_notifier.py tests/test_dag_failure_role_notifier.py
git commit -m "feat: role->email resolution for DAG failure notifier"
```

---

## Task 2: Email send helper + failure callback (`notify_roles_on_failure`)

**Files:**
- Modify: `plugins/dag_failure_role_notifier.py`
- Test: `tests/test_dag_failure_role_notifier.py`

- [ ] **Step 1: Write the failing test**

```python
# append to tests/test_dag_failure_role_notifier.py
class _FakeDag:
    def __init__(self, access_control):
        self.dag_id = "ci_failure_probe"
        self.access_control = access_control


def _ctx(access_control):
    return {
        "dag": _FakeDag(access_control),
        "run_id": "manual__2026-06-16T00:00:00+00:00",
        "reason": "task failed",
    }


def test_notify_sends_to_resolved_emails_with_correct_sender():
    sent = {}

    def fake_send(to, subject, html, from_email):
        sent.update(to=to, subject=subject, from_email=from_email)

    with mock.patch.object(notifier, "resolve_role_emails", return_value=["maintainer@example.com"]), \
         mock.patch.object(notifier, "_send_email", side_effect=fake_send):
        notifier.notify_roles_on_failure(_ctx({"ci_alert_role": {"DAGs": {"can_read"}}}))

    assert sent["to"] == ["maintainer@example.com"]
    assert sent["from_email"] == "lift-noreply@example.com"
    assert "ci_failure_probe" in sent["subject"]


def test_notify_no_access_control_sends_nothing():
    with mock.patch.object(notifier, "_send_email") as send:
        notifier.notify_roles_on_failure(_ctx({}))
        notifier.notify_roles_on_failure(_ctx(None))
    send.assert_not_called()


def test_notify_no_members_sends_nothing():
    with mock.patch.object(notifier, "resolve_role_emails", return_value=[]), \
         mock.patch.object(notifier, "_send_email") as send:
        notifier.notify_roles_on_failure(_ctx({"empty_role": {"DAGs": {"can_read"}}}))
    send.assert_not_called()


def test_notify_swallows_send_errors():
    with mock.patch.object(notifier, "resolve_role_emails", return_value=["a@b.com"]), \
         mock.patch.object(notifier, "_send_email", side_effect=RuntimeError("smtp down")):
        # must not raise
        notifier.notify_roles_on_failure(_ctx({"ci_alert_role": {"DAGs": {"can_read"}}}))
```

- [ ] **Step 2: Run test to verify it fails**

Run: `python3 -m pytest tests/test_dag_failure_role_notifier.py -k notify -v`
Expected: FAIL — `AttributeError: module 'dag_failure_role_notifier' has no attribute 'notify_roles_on_failure'`.

- [ ] **Step 3: Write minimal implementation**

```python
# append to plugins/dag_failure_role_notifier.py


def _send_email(to: list[str], subject: str, html: str, from_email: str) -> None:
    """Send via Airflow's configured SMTP backend. Lazily imports Airflow."""
    from airflow.utils.email import send_email_smtp

    send_email_smtp(to=to, subject=subject, html_content=html, from_email=from_email)


def notify_roles_on_failure(context: dict[str, Any]) -> None:
    """DAG-level on_failure_callback: email all members of the DAG's
    access_control roles. No-ops (logs only) when there is no access_control or
    no resolvable recipients. Never raises — a notification failure must not
    crash the scheduler/dag-processor."""
    try:
        dag = context.get("dag")
        access_control = getattr(dag, "access_control", None) or {}
        roles = list(access_control)
        dag_id = getattr(dag, "dag_id", "?")
        if not roles:
            logger.info("dag_failure_notifier: %s has no access_control; skip", dag_id)
            return
        to = resolve_role_emails(roles)
        if not to:
            logger.info("dag_failure_notifier: %s roles %s have no members; skip", dag_id, roles)
            return
        run_id = context.get("run_id") or context.get("dag_run") and getattr(context["dag_run"], "run_id", "")
        reason = context.get("reason", "")
        subject = f"[LIFT] DAG failed: {dag_id}"
        html = (
            f"DAG <b>{dag_id}</b> failed.<br>"
            f"Run id: {run_id}<br>"
            f"Reason: {reason}<br>"
            f"Notified roles: {', '.join(roles)}<br>"
            f"Check the Airflow UI for run/task logs."
        )
        _send_email(to, subject, html, DEFAULT_FROM_EMAIL)
        logger.info("dag_failure_notifier: %s sent to %s from %s", dag_id, to, DEFAULT_FROM_EMAIL)
    except Exception as e:  # noqa: BLE001
        logger.warning("dag_failure_notifier: notification failed: %s", e)
```

- [ ] **Step 4: Run test to verify it passes**

Run: `python3 -m pytest tests/test_dag_failure_role_notifier.py -v`
Expected: PASS (all tests).

- [ ] **Step 5: Commit**

```bash
git add plugins/dag_failure_role_notifier.py tests/test_dag_failure_role_notifier.py
git commit -m "feat: DAG-failure callback emails access_control role members"
```

---

## Task 3: Callback injection helper (`apply_failure_callback`)

**Files:**
- Modify: `plugins/dag_failure_role_notifier.py`
- Test: `tests/test_dag_failure_role_notifier.py`

- [ ] **Step 1: Write the failing test**

```python
# append to tests/test_dag_failure_role_notifier.py
class _DagCB:
    def __init__(self, on_failure_callback=None):
        self.on_failure_callback = on_failure_callback


def test_apply_appends_when_none():
    d = _DagCB(None)
    notifier.apply_failure_callback(d)
    assert d.on_failure_callback == [notifier.notify_roles_on_failure]


def test_apply_preserves_existing_single_callback():
    def existing(ctx):
        pass
    d = _DagCB(existing)
    notifier.apply_failure_callback(d)
    assert d.on_failure_callback == [existing, notifier.notify_roles_on_failure]


def test_apply_preserves_existing_list_and_is_idempotent():
    def existing(ctx):
        pass
    d = _DagCB([existing])
    notifier.apply_failure_callback(d)
    notifier.apply_failure_callback(d)  # second call must not duplicate
    assert d.on_failure_callback == [existing, notifier.notify_roles_on_failure]
```

- [ ] **Step 2: Run test to verify it fails**

Run: `python3 -m pytest tests/test_dag_failure_role_notifier.py -k apply -v`
Expected: FAIL — `AttributeError: ... has no attribute 'apply_failure_callback'`.

- [ ] **Step 3: Write minimal implementation**

```python
# append to plugins/dag_failure_role_notifier.py


def apply_failure_callback(dag: Any) -> None:
    """Append notify_roles_on_failure to a DAG's on_failure_callback, preserving
    any existing callback(s). Idempotent. Called by the cluster policy."""
    cbs = dag.on_failure_callback
    if isinstance(cbs, list):
        cbs = list(cbs)
    elif cbs:
        cbs = [cbs]
    else:
        cbs = []
    if notify_roles_on_failure not in cbs:
        cbs.append(notify_roles_on_failure)
    dag.on_failure_callback = cbs
```

- [ ] **Step 4: Run test to verify it passes**

Run: `python3 -m pytest tests/test_dag_failure_role_notifier.py -v`
Expected: PASS (all tests).

- [ ] **Step 5: Commit**

```bash
git add plugins/dag_failure_role_notifier.py tests/test_dag_failure_role_notifier.py
git commit -m "feat: idempotent on_failure_callback injector"
```

---

## Task 4: Cluster policy (`config/airflow_local_settings.py`)

**Files:**
- Create: `config/airflow_local_settings.py`
- Test: `tests/test_dag_policy.py`

- [ ] **Step 1: Write the failing test**

```python
# tests/test_dag_policy.py
import importlib.util
import os
from unittest import mock

_REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_LS_PATH = os.path.join(_REPO, "config", "airflow_local_settings.py")


def _load_local_settings():
    spec = importlib.util.spec_from_file_location("airflow_local_settings", _LS_PATH)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_dag_policy_delegates_to_apply_failure_callback():
    ls = _load_local_settings()
    import dag_failure_role_notifier as notifier
    sentinel = object()
    with mock.patch.object(notifier, "apply_failure_callback") as apply_:
        ls.dag_policy(sentinel)
    apply_.assert_called_once_with(sentinel)
```

- [ ] **Step 2: Run test to verify it fails**

Run: `python3 -m pytest tests/test_dag_policy.py -v`
Expected: FAIL — `FileNotFoundError`/import error for `config/airflow_local_settings.py`.

- [ ] **Step 3: Write minimal implementation**

```python
# config/airflow_local_settings.py
"""Airflow cluster policies (auto-imported from $AIRFLOW_HOME/config).

dag_policy runs at DAG parse time for every DAG and appends the role-failure
email notifier to each DAG's on_failure_callback. The import is deferred to
parse time so the plugins/ directory is already on sys.path.
"""
from __future__ import annotations


def dag_policy(dag):
    from dag_failure_role_notifier import apply_failure_callback

    apply_failure_callback(dag)
```

- [ ] **Step 4: Run test to verify it passes**

Run: `python3 -m pytest tests/test_dag_policy.py -v`
Expected: PASS (1 passed).

- [ ] **Step 5: Commit**

```bash
git add config/airflow_local_settings.py tests/test_dag_policy.py
git commit -m "feat: cluster policy injects DAG-failure notifier into all DAGs"
```

---

## Task 5: CI probe DAG (`dags/ci_failure_probe_dag.py`)

> **Before writing the `def` in `dags/`, invoke the `dag-plugin-sync` skill** (project rule in CLAUDE.md).

**Files:**
- Create: `dags/ci_failure_probe_dag.py`

- [ ] **Step 1: Write the DAG**

```python
# dags/ci_failure_probe_dag.py
"""CI-only probe DAG: a single task that always fails, used to verify the
DAG-failure role-notifier sends email to its access_control role members.
Not scheduled; triggered manually by the integration test."""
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
    access_control={
        "ci_alert_role": {
            "DAGs": {"can_read"},
            "DAG Runs": {"can_read"},
        },
    },
) as dag:
    PythonOperator(
        task_id="always_fail",
        python_callable=_raise,
        retries=0,
    )
```

- [ ] **Step 2: Validate DAG parses**

Run:
```bash
AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=sqlite:////tmp/airflow_ci.db \
AIRFLOW__CORE__LOAD_EXAMPLES=false \
python3 scripts/validate_dags.py
```
Expected: no import/parse errors for `ci_failure_probe`.

- [ ] **Step 3: Commit**

```bash
git add dags/ci_failure_probe_dag.py
git commit -m "feat: CI probe DAG that always fails for notifier test"
```

---

## Task 6: MailHog sink + SMTP wiring (`docker-compose.yaml`)

**Files:**
- Modify: `docker-compose.yaml` (add SMTP env under `&airflow-common-env`, anchor at line 52; add `mailhog` service in the `services:` block)

- [ ] **Step 1: Add SMTP env to the shared Airflow environment**

Under `environment: &airflow-common-env` (after `AIRFLOW_CONN_PROD_DB_CONN`, around line 82), add:

```yaml
    # Dev/CI email sink — route all SMTP to MailHog (prod configures its own SMTP).
    AIRFLOW__SMTP__SMTP_HOST: mailhog
    AIRFLOW__SMTP__SMTP_PORT: '1025'
    AIRFLOW__SMTP__SMTP_STARTTLS: 'false'
    AIRFLOW__SMTP__SMTP_SSL: 'false'
    AIRFLOW__SMTP__SMTP_MAIL_FROM: lift-noreply@example.com
    AIRFLOW_CONN_SMTP_DEFAULT: 'smtp://mailhog:1025'
```

- [ ] **Step 2: Add the MailHog service**

In the `services:` block (e.g. after the `redis:` service), add:

```yaml
  mailhog:
    image: mailhog/mailhog:latest
    restart: always
    expose:
      - 1025
    ports:
      - "127.0.0.1:${MAILHOG_HTTP_PORT:-8025}:8025"
    healthcheck:
      test: ["CMD", "sh", "-c", "wget -q -O /dev/null http://localhost:8025/api/v2/messages || exit 1"]
      interval: 10s
      retries: 5
      start_period: 5s
```

- [ ] **Step 3: Validate compose syntax**

Run: `docker compose -f docker-compose.yaml config >/dev/null && echo OK`
Expected: `OK` (no YAML/compose errors).

- [ ] **Step 4: Bring up MailHog and confirm the API answers**

Run:
```bash
docker compose up -d mailhog
curl -s http://localhost:8025/api/v2/messages | head -c 80; echo
```
Expected: a JSON payload (e.g. `{"total":0,...}`).

- [ ] **Step 5: Commit**

```bash
git add docker-compose.yaml
git commit -m "ci: add MailHog SMTP sink and route Airflow SMTP to it"
```

---

## Task 7: Integration-test phase (`scripts/integration_test.py`)

**Files:**
- Modify: `scripts/integration_test.py` (add constants near line 95; add `phase_callback_email()` after `phase_verify` ~line 1133; wire into `main()` ~line 1265 and the cleanup re-pause list ~line 1287; add `ci_failure_probe` to `CI_DAGS` ~line 609)

- [ ] **Step 1: Add config constants**

After the analysis-path constants (around line 95), add:

```python
# DAG-failure notifier test (Phase 6)
PROBE_DAG_ID = "ci_failure_probe"
PROBE_ROLE = "ci_alert_role"
PROBE_RECIPIENT = "maintainer@example.com"
PROBE_RECIPIENT_USERNAME = "maintainer"
PROBE_SENDER = "lift-noreply@example.com"
MAILHOG_API_URL = os.environ.get("MAILHOG_API_URL", "http://localhost:8025")
TIMEOUT_PROBE = 300
```

- [ ] **Step 2: Add `ci_failure_probe` to `CI_DAGS`**

Modify the `CI_DAGS` list (line ~609) to include the probe so it is re-paused in cleanup:

```python
CI_DAGS = [
    "flex_seq_poller",
    "rol_order_poller",
    "wgs_order_poller",
    "flex_seq_delivery",
    "ILMN_raw_data_only_delivery",
    "ci_failure_probe",
]
```

- [ ] **Step 3: Write the phase function**

Add after `phase_verify()` (around line 1133):

```python
def _seed_probe_role_and_user():
    """Create ci_alert_role and the maintainer user (idempotent) via the Airflow
    CLI inside the api-server container, then ensure the role is assigned."""
    def _exec(args: list[str]):
        return subprocess.run(
            ["docker", "exec", AIRFLOW_CONTAINER, "airflow"] + args,
            capture_output=True, text=True, timeout=30,
        )

    _exec(["roles", "create", PROBE_ROLE])  # no-op if exists
    create = _exec([
        "users", "create",
        "-u", PROBE_RECIPIENT_USERNAME,
        "-e", PROBE_RECIPIENT,
        "-f", "Wonjun", "-l", "Lim",
        "-r", PROBE_ROLE,
        "-p", "ci-probe-not-used",
    ])
    if create.returncode != 0:
        # User likely exists — ensure role + email are correct.
        _exec(["users", "add-role", "-e", PROBE_RECIPIENT, "-r", PROBE_ROLE])
    logger.info("phase_callback_email: seeded role %s + user %s", PROBE_ROLE, PROBE_RECIPIENT)


def _mailhog_reset():
    requests.delete(f"{MAILHOG_API_URL}/api/v1/messages", timeout=10)


def _mailhog_find(timeout: int) -> dict:
    """Poll MailHog until a message addressed to PROBE_RECIPIENT appears; return it."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        resp = requests.get(f"{MAILHOG_API_URL}/api/v2/messages", timeout=10)
        resp.raise_for_status()
        for item in resp.json().get("items", []):
            recipients = [
                f"{m['Mailbox']}@{m['Domain']}"
                for m in item.get("Raw", {}).get("To", [])
            ] or [
                f"{m['Mailbox']}@{m['Domain']}"
                for m in item.get("To", [])
            ]
            if PROBE_RECIPIENT in recipients:
                return item
        time.sleep(5)
    raise TimeoutError(f"No MailHog message to {PROBE_RECIPIENT} within {timeout}s")


def phase_callback_email():
    """Phase 6: CALLBACK/EMAIL — force ci_failure_probe to fail and assert the
    role-failure notifier emailed PROBE_RECIPIENT from PROBE_SENDER."""
    logger.info("=== Phase 6: CALLBACK/EMAIL ===")
    _seed_probe_role_and_user()
    _mailhog_reset()

    _set_dag_paused(PROBE_DAG_ID, False)
    run_id = _trigger_dag(PROBE_DAG_ID)
    state = _poll_dag_run(PROBE_DAG_ID, run_id, TIMEOUT_PROBE)
    if state != "failed":
        raise RuntimeError(f"phase_callback_email: expected {PROBE_DAG_ID} to fail, got {state}")
    logger.info("phase_callback_email: %s failed as expected (run_id=%s)", PROBE_DAG_ID, run_id)

    msg = _mailhog_find(TIMEOUT_PROBE)
    sender = f"{msg['Raw']['From']}" if isinstance(msg.get("Raw", {}).get("From"), str) else \
        f"{msg['From']['Mailbox']}@{msg['From']['Domain']}"
    subject = msg.get("Content", {}).get("Headers", {}).get("Subject", [""])[0]
    if PROBE_SENDER not in sender:
        raise RuntimeError(f"phase_callback_email: sender mismatch: {sender!r} (want {PROBE_SENDER})")
    if PROBE_DAG_ID not in subject:
        raise RuntimeError(f"phase_callback_email: subject missing dag id: {subject!r}")
    logger.info("phase_callback_email: email OK — to=%s from=%s subject=%r",
                PROBE_RECIPIENT, sender, subject)
    logger.info("Phase 6 complete: DAG-failure notifier emailed the access_control role")
```

> Note: MailHog's JSON shape can vary by version. Verify the actual payload during
> bring-up (`curl $MAILHOG_API_URL/api/v2/messages`) and adjust the `Raw`/`From`/`To`
> field access in `_mailhog_find`/`phase_callback_email` to match. This is called out
> in the spec's risks.

- [ ] **Step 4: Wire the phase into `main()`**

In `main()` after `run_ids = phase_monitor(trigger_ts)` (line ~1265) and before the Phase 5 skip log, add:

```python
        phase_callback_email()
```

- [ ] **Step 5: Run the full integration test locally (stack must be up)**

Run:
```bash
docker compose up -d
python3 scripts/integration_test.py
```
Expected: log line `Phase 6 complete: DAG-failure notifier emailed the access_control role` and overall `INTEGRATION TEST PASSED`.

- [ ] **Step 6: Commit**

```bash
git add scripts/integration_test.py
git commit -m "test: CI phase asserts DAG-failure notifier emails role members"
```

---

## Task 8: Refresh code knowledge graph

**Files:** none (graph artifacts)

- [ ] **Step 1: Rebuild the code graph** (CLAUDE.md rule after modifying code)

Run:
```bash
python3 -c "from graphify.watch import _rebuild_code; from pathlib import Path; _rebuild_code(Path('.'))"
```
Expected: completes without error.

- [ ] **Step 2: Update the plugins graph** (a function was added to `plugins/`)

Run: `graphify plugins/ --update --output graphify-plugins-out/`
Expected: completes without error.

- [ ] **Step 3: Commit any regenerated graph artifacts**

```bash
git add graphify-out graphify-plugins-out
git commit -m "chore: refresh knowledge graph for failure notifier"
```

---

## Self-Review

**Spec coverage:**
- Cluster-policy wiring → Task 4 (+ delegation from Task 3). ✓
- DAG-level failure scope → Task 2 (`notify_roles_on_failure`) + Task 5 probe (DAG-level). ✓
- Recipients = role members' emails, none when no access_control → Tasks 1, 2. ✓
- Sender `lift-noreply@example.com` → Task 2 (`DEFAULT_FROM_EMAIL`) + Task 6 (`SMTP_MAIL_FROM`). ✓
- MailHog capture + assert To/From → Tasks 6, 7. ✓
- Dedicated probe DAG + seed role/user → Tasks 5, 7. ✓
- Unit tests (resolve dedup/prefer, send args, empty cases, swallow errors, policy append/idempotent) → Tasks 1–4. ✓

**Placeholder scan:** none — every code/command step is concrete. The MailHog JSON-shape note is an explicit verify-and-adjust instruction, not a deferred TODO.

**Type consistency:** `notify_roles_on_failure`, `resolve_role_emails`, `_query_role_member_emails`, `_send_email(to, subject, html, from_email)`, `apply_failure_callback` names/signatures are consistent across Tasks 1–4, the policy (Task 4), and the tests.

**Risks carried from spec (verify during execution):** `context["dag"].access_control` populated at callback time; `airflow_local_settings` import order; which process runs DAG-level callbacks (MailHog reachability); exact MailHog JSON field names.
