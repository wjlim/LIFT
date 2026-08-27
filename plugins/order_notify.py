"""order_notify.py — Google Chat notifications for LIFT order delivery.

Public API:
    send_custom_request_alert(order_id, custom_requests, webhook_url) -> None
    handle_custom_order_requests(order_id, custom_requests, webhook_url) -> None
    send_delivery_result_card(order_id, run_id, state, delivery_method,
                              lib_count, yield_pass, ftp_result,
                              airflow_base, webhook_url, max_retries=3,
                              dag_id=..., gsheet_url=None, multiqc_path=None) -> None
    send_dag_failure_alert(dag_id, run_id, logical_date, reason, run_url, webhook_url) -> None
"""
from __future__ import annotations
import json
import logging
import time
import urllib.request
from urllib.error import HTTPError
from typing import Any

logger = logging.getLogger(__name__)


def send_custom_request_alert(order_id: str, custom_requests: list[str], webhook_url: str) -> None:
    """Send a Google Chat alert for custom order requests that require manual handling."""
    if not webhook_url:
        logger.error("send_custom_request_alert: webhook_url is empty; skipping notification for order_id=%s", order_id)
        return
    request_list = "\n".join(f"• {r}" for r in custom_requests)
    payload = {
        "cardsV2": [{
            "cardId": "custom-order-requests",
            "card": {
                "header": {
                    "title": "LIFT · Custom Order Request",
                    "subtitle": f"Manual Action Required: {order_id}",
                },
                "sections": [{
                    "widgets": [
                        {"decoratedText": {"topLabel": "Order ID", "text": order_id}},
                        {"decoratedText": {"topLabel": "Request List", "text": request_list}},
                        {"decoratedText": {"topLabel": "Handling Instructions", "text": "Please handle manually."}},
                    ]
                }],
            },
        }],
    }
    body = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        webhook_url,
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            if resp.status not in (200, 204):
                logger.warning("send_custom_request_alert: unexpected status %s", resp.status)
    except Exception as e:
        logger.warning("send_custom_request_alert: failed for order_id=%s: %s", order_id, e)
    logger.info("send_custom_request_alert: sent for order_id=%s requests=%s", order_id, custom_requests)


def handle_custom_order_requests(order_id: str, custom_requests: list[str], webhook_url: str) -> None:
    """Phase 1: noop — GChat alert disabled pending Phase 2 automation."""
    if not custom_requests:
        return
    # Phase 2: send_custom_request_alert(order_id, custom_requests, webhook_url)


def send_delivery_result_card(
    order_id: str,
    run_id: str,
    state: str,
    delivery_method: str,
    lib_count: Any,
    yield_pass: Any,
    ftp_result: dict[str, Any],
    airflow_base: str | None,
    webhook_url: str,
    max_retries: int = 3,
    dag_id: str = "order_delivery_triggerer",
    gsheet_url: str | None = None,
    multiqc_path: str | None = None,
) -> None:
    """Build and POST a Cards v2 delivery result card to Google Chat."""
    if not webhook_url:
        logger.error("send_delivery_result_card: webhook_url is empty; skipping notification for order_id=%s", order_id)
        return
    deliverables_str = f"{lib_count}/{yield_pass}"

    # Table-style rows using Cards v2 decoratedText
    widgets = [
        {"decoratedText": {"topLabel": "Order", "text": str(order_id)}},
        {"decoratedText": {"topLabel": "Delivery method", "text": str(delivery_method)}},
        {"decoratedText": {"topLabel": "Run ID", "text": str(run_id)}},
        {"decoratedText": {"topLabel": "State", "text": str(state)}},
        {"decoratedText": {"topLabel": "Deliverables verified(lib_cnt/yield_pass_cnt)", "text": deliverables_str}},
    ]

    # FTP section
    if isinstance(ftp_result, dict) and ftp_result.get("type") == "FTP" and ftp_result.get("path"):
        ftp_account = ftp_result.get("email", "—")
        ftp_path = ftp_result.get("path", "—")
        ftp_files = ftp_result.get("files_transferred", 0)
        ftp_password = ftp_result.get("password") or None
        ftp_widgets = [
            {"decoratedText": {"topLabel": "FTP Account", "text": str(ftp_account)}},
            {"decoratedText": {"topLabel": "FTP Path", "text": str(ftp_path)}},
            {"decoratedText": {"topLabel": "Files transferred", "text": str(ftp_files)}},
        ]
        if ftp_password:
            ftp_widgets.insert(1, {"decoratedText": {"topLabel": "FTP Password", "text": str(ftp_password)}})
        widgets.append({"divider": {}})
        widgets.extend(ftp_widgets)

    # MultiQC report path (present only when an nf-core analysis ran for this order)
    if multiqc_path:
        widgets.append({"divider": {}})
        widgets.append({"decoratedText": {"topLabel": "MultiQC report", "text": str(multiqc_path)}})

    # Action buttons: View in Airflow, and (flex-seq) the FLEX orders Google Sheet
    buttons = []
    if airflow_base:
        run_url = f"{airflow_base}/dags/{dag_id}/runs/{run_id}"
        buttons.append({"text": "View in Airflow", "onClick": {"openLink": {"url": run_url}}})
    if gsheet_url:
        buttons.append({"text": "Google Sheet", "onClick": {"openLink": {"url": gsheet_url}}})
    if buttons:
        widgets.append({"buttonList": {"buttons": buttons}})

    payload = {
        "cardsV2": [{
            "cardId": "order-delivery-result",
            "card": {
                "header": {
                    "title": f"LIFT · {dag_id}",
                    "subtitle": "Run result",
                },
                "sections": [{"widgets": widgets}],
            },
        }],
    }
    body = json.dumps(payload).encode("utf-8")
    for attempt in range(max_retries):
        req = urllib.request.Request(
            webhook_url,
            data=body,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                if resp.status not in (200, 204):
                    logger.warning("send_delivery_result_card: unexpected status %s", resp.status)
            logger.info("send_delivery_result_card: sent card for order_id=%s run_id=%s", order_id, run_id)
            return
        except HTTPError as e:
            if e.code == 429 and attempt < max_retries - 1:
                wait_sec = (2 ** (attempt + 1)) * 2
                logger.warning("send_delivery_result_card: 429, retry %s/%s in %ss", attempt + 1, max_retries, wait_sec)
                time.sleep(wait_sec)
                continue
            if e.code == 429:
                logger.warning("send_delivery_result_card: 429 after %s retries; skipping (order_id=%s)", max_retries, order_id)
                return
            logger.exception("send_delivery_result_card failed: %s", e)
            raise
        except Exception as e:
            logger.exception("send_delivery_result_card failed: %s", e)
            raise


def send_dag_failure_alert(dag_id: str, run_id: str, logical_date: str,
                           reason: str, run_url: str, webhook_url: str) -> None:
    """Post a Google Chat cardsV2 alert when a DAG run fails. No-op on empty webhook_url.
    Never raises — a notification failure must not crash the scheduler."""
    if not webhook_url:
        logger.info("send_dag_failure_alert: webhook_url is empty (not configured); skipping for dag_id=%s", dag_id)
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
        logger.info("send_dag_failure_alert: posted for dag_id=%s", dag_id)
    except Exception as e:  # noqa: BLE001
        logger.warning("send_dag_failure_alert: failed for dag_id=%s: %s", dag_id, e)
