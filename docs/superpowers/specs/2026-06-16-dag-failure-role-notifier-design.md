# DAG-Failure Role Notification — Design

**Date:** 2026-06-16
**Status:** Approved (pending spec review)
**Scope:** A global on-failure email notifier driven by each DAG's `access_control`, plus a CI scenario that proves it fires and delivers.

## Problem

When a DAG run fails, no one is automatically notified. LIFT already has a
task-owner email callback (`owner_email_callback.py`), but there is no mechanism
that emails the people who actually operate/own a DAG — the roles granted in the
DAG's `access_control` block. We want every DAG to notify its access-control
roles on failure, without editing each DAG file (one DAG,
`Illumina_sav_run.sharetable_dag.py`, is protected and must not be edited).

## Goal

On **DAG-run failure**, send one email to **all members of every role** listed in
that DAG's `access_control`. Applies to **all DAGs** via a cluster policy (no
per-DAG edits). DAGs without `access_control` send nothing.

## Non-Goals

- No task-level failure emails (the existing owner callback covers task-owner alerts).
- No edits to existing DAG files (the policy injects the callback globally).
- No change to the task-owner callback (`owner_email_callback.py`) behavior.
- No production SMTP server provisioning — production configures its own SMTP; this
  spec only wires the dev/CI stack to a capture sink.

## Decisions (from brainstorming)

| Decision | Choice |
|----------|--------|
| Wiring | Cluster policy (`dag_policy`) — auto-inject into every DAG, incl. the protected one |
| Failure scope | DAG-level (`DAG.on_failure_callback`) — one email per failed run |
| Recipients | Role members' emails via FAB lookup; **no email** when a DAG has no `access_control` |
| Sender | `lift-noreply@example.com` |
| CI email capture | MailHog SMTP sink + HTTP-API assertion |
| CI failing DAG | Dedicated `ci_failure_probe` DAG |

## Components

### 1. `plugins/dag_failure_role_notifier.py`

Pure-ish callback module (mirrors `owner_email_callback.py` patterns).

- `DEFAULT_FROM_EMAIL = "lift-noreply@example.com"` — overridable via
  `get_config_optional("dag_default_args", "failure_from_email", DEFAULT_FROM_EMAIL)`.
- `resolve_role_emails(roles: list[str]) -> list[str]` — read-only FAB lookup via
  `airflow.settings.Session`:
  ```sql
  SELECT u.email, u.username
  FROM ab_user u
  JOIN ab_user_role ur ON ur.user_id = u.id
  JOIN ab_role r       ON r.id = ur.role_id
  WHERE r.name = ANY(:roles)
  ```
  Prefer `u.email`; fall back to `u.username` only when `email` is blank (honoring
  "ID == company email"). Deduplicate across roles; preserve stable order.
- `notify_roles_on_failure(context: dict) -> None` — DAG-level `on_failure_callback`:
  1. `dag = context.get("dag")`; `roles = list(getattr(dag, "access_control", None) or {})`.
     If no roles → log and return (no email).
  2. `to = resolve_role_emails(roles)`. If empty → log and return.
  3. Build subject `"[LIFT] DAG failed: <dag_id>"` and an HTML body with `dag_id`,
     `run_id`, `logical_date`, failure `reason`, and the Airflow run URL.
  4. Send via `airflow.utils.email.send_email_smtp(to=to, subject=..., html_content=...,
     from_email=<from>)`. Exceptions are caught and logged (a notification failure must
     never crash the scheduler/processor).

### 2. `config/airflow_local_settings.py`

Airflow auto-imports `airflow_local_settings` from `$AIRFLOW_HOME/config`
(`config/` is already bind-mounted to `/opt/airflow/config`), so this needs **no
compose change** beyond a service restart.

```python
def dag_policy(dag):
    """Append the role-failure notifier to every DAG's on_failure_callback."""
    from dag_failure_role_notifier import notify_roles_on_failure  # lazy: plugins on path at parse time
    cbs = dag.on_failure_callback
    cbs = list(cbs) if isinstance(cbs, list) else ([cbs] if cbs else [])
    if notify_roles_on_failure not in cbs:
        cbs.append(notify_roles_on_failure)
    dag.on_failure_callback = cbs
```

- **Appends** (does not clobber): DAGs that already set `on_failure_callback`
  (`order_info_scheduler`, `illumina_sav_run_sharetable`) keep theirs and gain the
  role notifier.
- **Idempotent**: re-parsing won't add duplicates.
- The import is inside the function so `plugins_folder` is on `sys.path` by the time
  `dag_policy` runs (DAG parse time), even though `airflow_local_settings` itself loads
  early during settings init.

### 3. Sender / SMTP configuration

- The callback passes `from_email="lift-noreply@example.com"` explicitly, so the
  sender is deterministic regardless of `[smtp] smtp_mail_from`.
- **Dev/CI only:** point Airflow's SMTP at MailHog. The dev/CI `docker-compose.yaml`
  gains a `mailhog` service and the Airflow services get SMTP env pointing at it
  (`AIRFLOW__SMTP__SMTP_HOST=mailhog`, `AIRFLOW__SMTP__SMTP_PORT=1025`,
  `AIRFLOW__SMTP__SMTP_STARTTLS=False`, `AIRFLOW__SMTP__SMTP_SSL=False`).
  Production SMTP is unchanged.

## CI Test Scenario

Covers the three requested checks:
1. A deliberate error triggers the callback.
2. The email reaches `maintainer@example.com`.
3. The sender is `lift-noreply@example.com`.

### Fixtures

- **`dags/ci_failure_probe_dag.py`** — `dag_id="ci_failure_probe"`, `schedule=None`,
  `access_control={"ci_alert_role": {"DAGs": {"can_read"}, "DAG Runs": {"can_read"}}}`,
  a single `PythonOperator` with `retries=0` that does `raise RuntimeError("CI failure probe")`.
  The cluster policy injects the notifier automatically.
- **MailHog** service in `docker-compose.yaml` (image `mailhog/mailhog`), SMTP `1025`,
  HTTP API `8025`, reachable in-network as `mailhog`.

### New phase in `scripts/integration_test.py` (Phase 6: CALLBACK/EMAIL)

1. **Seed:** create FAB role `ci_alert_role` and user `maintainer@example.com`
   (username derived as today), assign the role — via `airflow roles create` /
   `airflow users create|add-role` (same CLI path as `lift_user_sync.py`). Idempotent.
2. **Reset sink:** `DELETE http://mailhog:8025/api/v1/messages`.
3. **Trigger:** unpause and trigger `ci_failure_probe`.
4. **Wait:** poll the DagRun until state `failed` (bounded timeout).
5. **Assert email:** poll `GET http://mailhog:8025/api/v2/messages` until a message
   appears for this run; assert:
   - recipient list contains `maintainer@example.com`,
   - `From` header == `lift-noreply@example.com`,
   - subject contains `ci_failure_probe`.
6. **Cleanup:** pause `ci_failure_probe`, clear the sink, optionally drop the seeded
   role/user.

This phase adds ~1–2 min; existing CI timeout has headroom.

## Data Flow

```
DAG parse (dag-processor)
  └─ dag_policy(dag): append notify_roles_on_failure to dag.on_failure_callback   [all DAGs]

DAG run fails
  └─ notify_roles_on_failure(context)
       ├─ roles = dag.access_control.keys()         (none -> return)
       ├─ resolve_role_emails(roles)                (FAB: ab_role/ab_user_role/ab_user.email)
       └─ send_email_smtp(to=emails, from=lift-noreply@example.com)

CI:
  ci_failure_probe (raises) -> run failed -> notifier -> MailHog
  integration_test asserts To=maintainer@example.com, From=lift-noreply@example.com
```

## Testing

**Unit (mocked DB session), `tests/test_dag_failure_role_notifier.py`:**
1. `resolve_role_emails` dedups across roles and prefers `email` over `username`;
   blank email falls back to username.
2. `notify_roles_on_failure` calls `send_email_smtp` with the resolved recipients and
   `from_email="lift-noreply@example.com"` (patch `send_email_smtp`, assert args).
3. Empty/absent `access_control` → no send.
4. Roles with no members → no send.
5. `send_email_smtp` raising is swallowed (no exception propagates).

**Unit, `tests/test_dag_policy.py`:**
6. `dag_policy` appends the notifier when none exists; preserves and appends to an
   existing single callback and an existing list; is idempotent (no duplicate).

**Integration (CI):** Phase 6 above — end-to-end deliberate failure → MailHog assertion.

## Risks / Verify at Implementation

1. **`access_control` availability in the callback context.** Confirm
   `context["dag"].access_control` is populated when the DAG-level failure callback runs
   (serialized DAGs can strip fields). Fallback if needed: resolve roles from FAB DAG
   permissions (`DAG:<dag_id>` permission → roles), which mirrors `access_control` after
   sync.
2. **`airflow_local_settings` load order.** The lazy import inside `dag_policy` must
   succeed at parse time; verify the probe DAG actually receives the injected callback
   (e.g., log on inject, or check `dag.on_failure_callback` in a parse-time test).
3. **DAG-callback execution location (Airflow 3).** Confirm which process runs DAG-level
   callbacks so SMTP→MailHog reachability is correct from that container.
4. **MailHog reachability** from the container that runs the callback and from the
   integration test runner (in-network hostname vs mapped port).
