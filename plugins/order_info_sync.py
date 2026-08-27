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
        if cells and header and cells[0].strip() == header[0]:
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

    The order directory name is treated as the authoritative order id (== OrderInfo.txt
    Project == order_level_deliverables_info.order_id); each row's project is set to it.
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
                # The order directory name is the authoritative order id. OrderInfo.txt's
                # Project column equals it by construction; forcing it keeps the per-order
                # DELETE (WHERE project=order_id), the unique_key, and the new-order
                # detection (deliverables.order_id vs order_info.project) all consistent.
                row["project"] = order_id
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
