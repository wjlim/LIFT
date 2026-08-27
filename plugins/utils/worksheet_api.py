"""
getWorksheetData API client for enriching sample_sheet_for_delivery with smpl_id and lib_id (§3.0.3).
Ref: bin/getWorksheetData.sh, docs/order_delivery_implementation_plan.md.
"""
from __future__ import annotations

import json
import logging
import ssl
import urllib.request
from typing import Any

from utils.config import get_config_optional

logger = logging.getLogger(__name__)

WORKSHEET_API_PATH = "/api/private/ngsOrd/getWorksheetData"


def _get_worksheet_api_base_url() -> str:
    return (
        get_config_optional("worksheet", "api_base_url", "").strip()
        or get_config_optional("active_orders", "api_base_url", "https://api.example.com").strip()
        or "https://api.example.com"
    ).rstrip("/")


def _get_worksheet_api_key() -> str:
    return (
        get_config_optional("worksheet", "api_key", "").strip()
        or get_config_optional("active_orders", "api_key", "REPLACE_WITH_YOUR_LIMS_API_KEY").strip()
        or "REPLACE_WITH_YOUR_LIMS_API_KEY"
    )


def _get_worksheet_timeout_seconds() -> int:
    return int(get_config_optional("worksheet", "timeout_seconds", "30").strip() or "30")


def fetch_worksheet_data(uniq_lib_id: str) -> tuple[str | None, str | None]:
    """
    Call getWorksheetData API for one uniqLibNo. Returns (smpl_id, lib_id); (None, None) on missing/error.
    Uses LIFT_WORKSHEET_* or LIFT_ACTIVE_ORDERS_* from .env; TLS verify disabled to match curl -k.
    """
    uniq_lib_id = (uniq_lib_id or "").strip()
    if not uniq_lib_id:
        return None, None

    url = _get_worksheet_api_base_url() + WORKSHEET_API_PATH
    api_key = _get_worksheet_api_key()
    timeout = _get_worksheet_timeout_seconds()
    payload = json.dumps({"uniqLibId": uniq_lib_id}).encode("utf-8")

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

    try:
        with urllib.request.urlopen(req, timeout=timeout, context=ctx) as resp:
            raw = json.loads(resp.read().decode())
    except Exception as e:
        logger.warning("fetch_worksheet_data: uniq_lib_id=%s request failed: %s", uniq_lib_id, e)
        return None, None

    data = raw.get("data") or {}
    smpl_id: str | None = None
    lib_id: str | None = None

    for row in (data.get("sampleWorksheet") or []):
        if isinstance(row, dict) and (row.get("uniqLibNo") or "").strip() == uniq_lib_id:
            v = (row.get("smplId") or "").strip()
            if v:
                smpl_id = v
            break
    for row in (data.get("libWorksheet") or []):
        if isinstance(row, dict) and (row.get("uniqLibNo") or "").strip() == uniq_lib_id:
            v = (row.get("libId") or "").strip()
            if v:
                lib_id = v
            break

    return smpl_id, lib_id
