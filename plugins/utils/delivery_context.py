"""Shared delivery context: pull common XCom values needed by all delivery methods."""
from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Any

from airflow.providers.postgres.hooks.postgres import PostgresHook

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Deliverable type registry
#
# Key   = deliverable type name (used in ctx.get("fastq"), ctx.all_files(), etc.)
# Value = dict with:
#   task_id  : Airflow task that produces this deliverable
#   xcom_key : XCom key to pull (use "return_value" for default return)
#   kind     : "files" (list[dict] with path/sample_id) or "meta" (dict with metadata)
#
# To add a new deliverable type (bam, vcf, cram, …):
#   1. Add one entry here.
#   2. (Optional) add a property shortcut on DeliveryContext.
# ---------------------------------------------------------------------------
DELIVERABLE_REGISTRY: dict[str, dict[str, str]] = {
    "fastq": {
        "task_id": "collect_fastq_deliverables",
        "xcom_key": "fastq_deliverables",
        "kind": "files",
    },
    "bcl": {
        "task_id": "prepare_bcl_and_sav_deliverables",
        "xcom_key": "return_value",
        "kind": "meta",
    },
    "undetermined": {
        "task_id": "prepare_undetermined_deliverables",
        "xcom_key": "return_value",
        "kind": "meta",
    },
    # --- future types (uncomment when collect tasks exist) ---
    # "bam": {"task_id": "collect_bam_deliverables", "xcom_key": "bam_deliverables", "kind": "files"},
    # "vcf": {"task_id": "collect_vcf_deliverables", "xcom_key": "vcf_deliverables", "kind": "files"},
    # "cram": {"task_id": "collect_cram_deliverables", "xcom_key": "cram_deliverables", "kind": "files"},
}


@dataclass
class DeliveryContext:
    order_id: str
    cstmrId: str
    # email1: customer contact email; used to build the FTP delivery path (see deliver_ftp).
    email1: str = ""
    delivery_info: str = ""
    pre_merged_files: list[dict[str, Any]] = field(default_factory=list)
    confirm_lane_info: dict[str, Any] = field(default_factory=dict)
    prepare_data: dict[str, Any] = field(default_factory=dict)
    # All deliverable results keyed by type name ("fastq", "bcl", …)
    deliverables: dict[str, Any] = field(default_factory=dict)

    def get(self, dtype: str, default: Any = None) -> Any:
        """Get deliverable result by type name."""
        return self.deliverables.get(dtype, default)

    def all_files(self) -> list[dict[str, Any]]:
        """Merge all 'files'-kind deliverables into a single list."""
        result: list[dict[str, Any]] = []
        for dtype, spec in DELIVERABLE_REGISTRY.items():
            if spec["kind"] == "files":
                val = self.deliverables.get(dtype, [])
                if isinstance(val, list):
                    result.extend(val)
        return result

    @property
    def fastq_deliverables(self) -> list[dict[str, Any]]:
        return self.deliverables.get("fastq", [])

    @property
    def bcl_sav_result(self) -> dict[str, Any]:
        return self.deliverables.get("bcl", {})

    @property
    def undetermined_result(self) -> dict[str, Any]:
        return self.deliverables.get("undetermined", {})


def pull_delivery_context(
    ti: Any,
    *,
    db_conn_id: str,
    order_table: str,
    require_cstmrId: bool = True,
    extra_registry: dict[str, dict[str, str]] | None = None,
) -> DeliveryContext:
    """Pull common delivery XCom values and resolve cstmrId/delivery_info from DB if missing.

    Args:
        ti: Airflow TaskInstance (for xcom_pull).
        db_conn_id: Postgres connection ID for cstmrId fallback lookup.
        order_table: Table name for order_level_deliverables_info.
        require_cstmrId: If True, raise ValueError when cstmrId is not found.
        extra_registry: Additional {type_name: {task_id, xcom_key, kind}} entries.
    """
    prepare_data = ti.xcom_pull(task_ids="prepare") or {}
    order_id = (prepare_data.get("order_id") or "").strip()
    if not order_id:
        raise ValueError("delivery_context: no order_id from prepare")

    cstmrId = ti.xcom_pull(task_ids="prepare", key="cstmrId") or ""
    email1 = ti.xcom_pull(task_ids="prepare", key="email1") or ""
    delivery_info = ""

    # DB fallback for cstmrId/email1 + always fetch delivery_info
    hook = PostgresHook(postgres_conn_id=db_conn_id)
    conn = hook.get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                f'SELECT cstmrId, delivery_info, email1 FROM "{order_table}" WHERE order_id = %s',
                (order_id,),
            )
            row = cur.fetchone()
            if row:
                if not cstmrId and row[0]:
                    cstmrId = (row[0] or "").strip()
                delivery_info = (row[1] or "").strip()
                if not email1 and row[2]:
                    email1 = (row[2] or "").strip()
    finally:
        conn.close()

    if require_cstmrId and not cstmrId:
        raise ValueError(f"delivery_context: no cstmrId for order_id={order_id}")

    pre_merged_files = (
        ti.xcom_pull(task_ids="validate_sqs_and_deliverables", key="pre_merged_files") or []
    )
    confirm_lane_info = (
        ti.xcom_pull(task_ids="validate_sqs_and_deliverables", key="confirm_lane_info") or {}
    )

    # Merge base + extra registries
    registry = {**DELIVERABLE_REGISTRY, **(extra_registry or {})}

    deliverables: dict[str, Any] = {}
    for dtype, spec in registry.items():
        task_id = spec["task_id"]
        xcom_key = spec["xcom_key"]
        is_files = spec["kind"] == "files"
        default: Any = [] if is_files else {}

        value = ti.xcom_pull(task_ids=task_id, key=xcom_key) or default
        # Fallback: try return_value dict for file-type deliverables
        if not value and is_files and xcom_key != "return_value":
            ret = ti.xcom_pull(task_ids=task_id) or {}
            if isinstance(ret, dict):
                value = ret.get(xcom_key, default)
        deliverables[dtype] = value

    return DeliveryContext(
        order_id=order_id,
        cstmrId=cstmrId,
        email1=email1,
        delivery_info=delivery_info,
        pre_merged_files=pre_merged_files,
        confirm_lane_info=confirm_lane_info,
        prepare_data=prepare_data,
        deliverables=deliverables,
    )
