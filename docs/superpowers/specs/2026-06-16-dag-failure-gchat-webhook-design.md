# DAG-Failure Google Chat Webhook — Design

**Date:** 2026-06-16
**Status:** Approved (pending spec review)
**Scope:** Replace the email mechanism of the DAG-failure notifier with a Google Chat webhook post. Follow-up to `2026-06-16-dag-failure-role-notifier-design.md` (the email version, already merged to main).

## Problem

The merged DAG-failure notifier emails the members of a DAG's `access_control` roles, but
LIFT has no SMTP relay configured, so emails can't be delivered. LIFT already posts
operational alerts to Google Chat via webhooks, so failure alerts should go there too.

## Goal

On **every** DAG-run failure, POST a Google Chat `cardsV2` message to the `LIFT_gchat_webhook`
space. No email, no FAB/role/member resolution.

## Decisions (from brainstorming)

| Decision | Choice |
|----------|--------|
| Target | Google Chat webhook (channel), not email |
| Failure scope | **All** DAG failures (no `access_control` gate) |
| Recipients | None — the webhook posts to a channel; no role/member resolution |
| Webhook connection | `LIFT_gchat_webhook` (Airflow connection) |
| Module name | rename `dag_failure_role_notifier.py` → `dag_failure_notifier.py` |
| CI verification | capture the webhook POST (replaces MailHog), skip-guard when unprepared |

## Non-Goals

- No @mentions of individual users in Google Chat.
- No change to the cluster-policy injection mechanism (still injected into every DAG).
- No change to other gchat notifications (delivery cards keep using `gchat_webhook`).

## Components

### 1. `plugins/dag_failure_notifier.py` (renamed from `dag_failure_role_notifier.py`)

- `WEBHOOK_CONN_ID = os.environ.get("LIFT_DAG_FAILURE_GCHAT_WEBHOOK_CONN_ID", "LIFT_gchat_webhook")`
- `notify_on_failure(context: dict) -> None` — DAG-level `on_failure_callback`:
  1. Resolve the webhook URL from `LIFT_gchat_webhook` (lazy import; see §2). If empty
     (e.g. dev/CI without the connection) → log and return (no post).
  2. Pull `dag_id`, `run_id`, `logical_date`, `reason` from `context`, plus the Airflow run
     URL from `order_delivery_common._get_airflow_base_url()`.
  3. Call `order_notify.send_dag_failure_alert(...)` to POST the card.
  4. Wrapped in `try/except` — a notification failure must never crash the scheduler.
- `apply_failure_callback(dag) -> None` — unchanged (idempotent injector; appends
  `notify_on_failure`, preserving existing callbacks).
- **Removed:** `resolve_role_emails`, `_query_role_member_emails`, `_send_email`,
  `_from_email`, `DEFAULT_FROM_EMAIL` (all email/role code).

### 2. Webhook URL resolution

Generalize the existing `order_delivery_common._get_gchat_webhook_url()` to accept an optional
`conn_id` (default `GCHAT_WEBHOOK_CONN_ID` to preserve existing callers):

```python
def _get_gchat_webhook_url(conn_id: str = GCHAT_WEBHOOK_CONN_ID) -> str:
    ...  # existing BaseHook parsing, now keyed by conn_id
```

`notify_on_failure` lazily imports it and calls `_get_gchat_webhook_url(WEBHOOK_CONN_ID)`
(i.e. `LIFT_gchat_webhook`). Lazy import keeps `dag_failure_notifier` import-safe.

### 3. `plugins/order_notify.py` — `send_dag_failure_alert`

Add next to the existing `cardsV2` helpers (`send_custom_request_alert`,
`send_delivery_result_card`), following the same `urllib` POST pattern:

```python
def send_dag_failure_alert(dag_id, run_id, logical_date, reason, run_url, webhook_url) -> None:
    if not webhook_url:
        logger.error("send_dag_failure_alert: webhook_url empty; skipping for dag_id=%s", dag_id)
        return
    payload = {"cardsV2": [{"cardId": "dag-failure", "card": {"header": {...}, "sections": [{"widgets": [
        {"decoratedText": {"topLabel": "DAG", "text": dag_id}},
        {"decoratedText": {"topLabel": "Run ID", "text": run_id}},
        {"decoratedText": {"topLabel": "Logical date", "text": logical_date}},
        {"decoratedText": {"topLabel": "Reason", "text": reason}},
        ... optional button linking to run_url ...
    ]}]}}]}
    # urllib.request POST, timeout=30, log on failure (never raise)
```

### 4. `config/airflow_local_settings.py`

Update the lazy import: `from dag_failure_notifier import apply_failure_callback`.

### 5. `dags/ci_failure_probe_dag.py`

Keep the always-failing probe. Remove the now-unused `access_control` block (alerts fire for
all DAGs regardless), leaving a minimal failing DAG.

### 6. CI — replace MailHog with an HTTP capture

- `docker-compose.yaml`: **remove** the `mailhog` service and the `AIRFLOW__SMTP__*` /
  `AIRFLOW_CONN_SMTP_DEFAULT` env. Add a lightweight HTTP request-capture service (e.g.
  `mendhak/http-https-echo`) on the stack network that logs incoming POST bodies.
- `scripts/integration_test.py` Phase 6 (`phase_callback_email` → `phase_callback_webhook`):
  1. Prereq guard: capture service reachable AND `ci_failure_probe` registered; else **SKIP**
     (non-fatal) — same pattern as today.
  2. Point the `LIFT_gchat_webhook` Airflow connection at the capture
     (`docker exec ... airflow connections add/-set LIFT_gchat_webhook --conn-uri http://<capture>:<port>`).
  3. Unpause + trigger `ci_failure_probe`; wait for the run to reach `failed`.
  4. Assert the capture received a POST whose body contains `ci_failure_probe` (and `cardsV2`).
     Retrieval: read the capture container's request log (the CI runner has docker access).
  5. Cleanup: re-pause the probe (already in `CI_DAGS`).

## Data Flow

```
DAG parse: dag_policy → apply_failure_callback → dag.on_failure_callback += notify_on_failure  [all DAGs]

DAG run fails (scheduler):
  notify_on_failure(context)
    ├─ url = _get_gchat_webhook_url("LIFT_gchat_webhook")   (empty → skip)
    ├─ send_dag_failure_alert(dag_id, run_id, logical_date, reason, run_url, url)
    └─ POST cardsV2 → Google Chat space

CI: ci_failure_probe (raises) → run failed → notify_on_failure → POST → HTTP capture
    integration_test asserts captured body contains the dag id
```

## Error Handling

- Empty/missing `LIFT_gchat_webhook` connection → log + skip (common in dev/CI).
- POST failure (network/non-2xx) → log + skip.
- `notify_on_failure` never raises.

## Testing

**Unit (`tests/test_dag_failure_notifier.py`, replaces the email test file):**
1. `notify_on_failure` posts via `send_dag_failure_alert` with a payload containing the dag_id
   when a webhook URL resolves (patch the resolver + the sender; assert args).
2. No webhook URL → no post (patch resolver to return "").
3. `notify_on_failure` swallows sender exceptions (never raises).
4. `apply_failure_callback` appends/preserves/idempotent (unchanged from the email version).

**Unit (`tests/test_dag_policy.py`):** updated to import `dag_failure_notifier`.

**Unit (`order_notify`):** `send_dag_failure_alert` builds a `cardsV2` payload and no-ops on
empty `webhook_url` (patch `urllib.request.urlopen`, assert URL/payload; assert skip when empty).

**Integration (CI):** Phase 6 above — probe failure → captured webhook POST contains the dag id.

## Risks / Verify at Implementation

1. Whether `context["dag"]`/`run_id`/`reason` are populated at DAG-level callback time
   (already relied on by the email version; unchanged).
2. The capture image's request-logging format (confirm the POST body is greppable in its logs).
3. The `LIFT_gchat_webhook` connection must exist in the real stack for production posts;
   absence is a safe skip.
