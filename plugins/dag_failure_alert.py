"""Pure helper for posting a DAG-failure alert to a Google Chat webhook.

Stdlib-only (import-safe without Airflow) so it can be unit-tested and reused by
the listener plugin (dag_failure_listener.py)."""
from __future__ import annotations

import json
import logging
import urllib.request
from typing import Any

logger = logging.getLogger(__name__)


def build_failure_card(dag_id: str, run_id: str, logical_date: str, reason: str,
                       failed_tasks: list[str] | None = None, run_url: str = "") -> dict[str, Any]:
    """Build a Google Chat cardsV2 payload for a failed DAG run.

    Includes which task(s) stopped (failed_tasks) and a button linking to the
    Airflow run page (run_url) where the run can be cleared / re-run. Both are
    optional: when omitted the card drops the failed-task row / re-run button."""
    failed_tasks = failed_tasks or []
    failed_str = ", ".join(t for t in failed_tasks if t) or "—"
    # Google Chat cardsV2 header.title is rendered in the theme's default color and ignores
    # HTML/color, so a red title is only achievable in a text widget (textParagraph /
    # decoratedText support a limited HTML subset incl. <font color>). We therefore render the
    # title as a red bold textParagraph instead of a header. #D93025 = Google error red.
    title_html = '<font color="#D93025"><b>LIFT · DAG Failed</b></font>'
    widgets: list[dict[str, Any]] = [
        {"textParagraph": {"text": title_html}},
        {"decoratedText": {"topLabel": "DAG", "text": str(dag_id)}},
        {"decoratedText": {"topLabel": "Failed task(s)", "text": failed_str}},
        {"decoratedText": {"topLabel": "Run ID", "text": str(run_id)}},
        {"decoratedText": {"topLabel": "Logical date", "text": str(logical_date)}},
        {"decoratedText": {"topLabel": "Reason", "text": str(reason) or "—"}},
    ]
    if run_url:
        widgets.append({"buttonList": {"buttons": [
            {"text": "Open run · re-run", "onClick": {"openLink": {"url": run_url}}}
        ]}})
    return {
        "cardsV2": [{
            "cardId": "dag-failure",
            "card": {
                "sections": [{"widgets": widgets}],
            },
        }],
    }


def post_failure_alert(webhook_url: str, dag_id: str, run_id: str, logical_date: str,
                       reason: str, failed_tasks: list[str] | None = None, run_url: str = "") -> None:
    """POST a failure card to the Google Chat webhook. No-op on empty webhook_url.
    Never raises — a notification failure must not crash the scheduler."""
    if not webhook_url:
        logger.info("dag_failure_alert: no webhook url; skip for dag_id=%s", dag_id)
        return
    card = build_failure_card(dag_id, run_id, logical_date, reason, failed_tasks, run_url)
    body = json.dumps(card).encode("utf-8")
    req = urllib.request.Request(
        webhook_url, data=body, headers={"Content-Type": "application/json"}, method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            if resp.status not in (200, 204):
                logger.warning("dag_failure_alert: unexpected status %s for dag_id=%s", resp.status, dag_id)
        logger.info("dag_failure_alert: posted failure alert for dag_id=%s (failed=%s)", dag_id, failed_tasks)
    except Exception as e:  # noqa: BLE001
        logger.warning("dag_failure_alert: post failed for dag_id=%s: %s", dag_id, e)
