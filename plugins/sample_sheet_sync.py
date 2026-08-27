"""sample_sheet_sync — pure-Python helpers for SSH-based sample sheet fetch and DB sync.

No Airflow imports. Depends only on standard library and psycopg2.
"""
from __future__ import annotations

import csv
import io
import logging
import os
import re
from typing import Any

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

FILE_DELIMITER = "<<<FILE>>>"
SAMPLE_SHEET_FOR_DELIVERY_TABLE = "sample_sheet_for_delivery"
SAMPLE_SHEET_HEADER = [
    "FCID",
    "Lane",
    "SampleID",
    "SampleRef",
    "Index Seq",
    "Description",
    "Control",
    "Recipe",
    "Operator",
    "Project",
    "LibraryType",
    "Species",
    "ApplicationType",
    "OrderGrade",
    "RunScale",
    "UniqueKey",
    "Sex",
]
SAMPLE_SHEET_COLUMN_MAX_LEN = (
    512,
    1024,
    None,
    64,
    32,
    255,
    255,
    255,
    512,
    32,
    128,
    128,
    255,
    128,
    255,
    128,
    128,
    128,
    255,
    32,
)

SAMPLE_SHEET_FOR_DELIVERY_DDL = f"""
CREATE TABLE IF NOT EXISTS "{SAMPLE_SHEET_FOR_DELIVERY_TABLE}" (
    run_dir           VARCHAR(512) NOT NULL,
    source_file       VARCHAR(1024) NOT NULL,
    dir_num           INTEGER NOT NULL,
    fcid              VARCHAR(64),
    lane              VARCHAR(32),
    sample_id         VARCHAR(255),
    sample_ref        VARCHAR(255),
    index_seq         VARCHAR(255),
    description       VARCHAR(512),
    control           VARCHAR(32),
    recipe            VARCHAR(128),
    operator          VARCHAR(128),
    project           VARCHAR(255),
    library_type      VARCHAR(128),
    species           VARCHAR(255),
    application_type  VARCHAR(128),
    order_grade       VARCHAR(128),
    run_scale         VARCHAR(128),
    unique_key        VARCHAR(255) NOT NULL PRIMARY KEY,
    sex               VARCHAR(32),
    smpl_id           VARCHAR(255) NULL,
    lib_id            VARCHAR(255) NULL,
    fq1               VARCHAR(1024) NULL,
    fq2               VARCHAR(1024) NULL,
    library_layout    VARCHAR(32) NULL,
    confirm_status    VARCHAR(32) NULL,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now()
)
"""
ORDER_LEVEL_DELIVERABLES_INFO_TABLE = "order_level_deliverables_info"

# ---------------------------------------------------------------------------
# Functions
# ---------------------------------------------------------------------------


def parse_dir_num_from_filename(filename: str) -> int | None:
    """Extract directory number from filename (e.g. 'Directory_3.csv' -> 3)."""
    m = re.search(r"Directory_(\d+)\.csv$", filename, re.IGNORECASE)
    return int(m.group(1)) if m else None


def truncate_for_column(val: Any, max_len: int | None) -> Any:
    """Truncate value to max_len if provided, else return as-is."""
    if max_len is None or val is None:
        return val
    s = (val if isinstance(val, str) else str(val)).strip()
    return s[:max_len] if len(s) > max_len else s


def build_sync_script(base: str, file_glob: str) -> str:
    """Build bash script to list and cat all sample sheet files under base."""
    base_esc = base.replace("'", "'\"'\"'")
    name_pattern = file_glob.replace("'", "'\"'\"'")
    return f"""set -e
base='{base_esc}'
name='{name_pattern}'
while IFS= read -r -d '' f; do
  [ -n "$f" ] && [ -f "$f" ] || continue
  echo '{FILE_DELIMITER}'
  echo "$f"
  cat "$f"
done < <(find "$base" -mindepth 2 -maxdepth 2 -type f -name "$name" -print0 2>/dev/null)
"""


def sync_sample_sheets(
    ssh_hook: Any,
    pg_hook: Any,
    base: str,
    file_glob: str,
    script_timeout: int = 1200,
) -> dict[str, Any]:
    """Run SSH script, parse CSV blocks, upsert rows for orders in order_level_deliverables_info.

    Returns: {"parsed": int, "inserted": int, "order_ids_count": int}
    """
    script = build_sync_script(base, file_glob)
    logger.info("sync_sample_sheets: base=%s script_timeout=%ss", base, script_timeout)

    with ssh_hook.get_conn() as client:
        stdin, stdout, stderr = client.exec_command("bash -s", timeout=script_timeout)
        stdin.write(script)
        stdin.channel.shutdown_write()
        raw_out = stdout.read().decode()
        exit_status = stdout.channel.recv_exit_status()
    err_text = stderr.read().decode(errors="replace")
    if exit_status != 0:
        raise RuntimeError(
            f"Remote sample sheet script failed (exit {exit_status}): base={base}\nstderr: {err_text}"
        )

    # Parse blocks: FILE_DELIMITER, path, CSV content
    blocks = raw_out.split(FILE_DELIMITER)
    parsed_rows: list[tuple[Any, ...]] = []
    for block in blocks:
        block = block.strip()
        if not block:
            continue
        lines = block.splitlines()
        if not lines:
            continue
        remote_path = lines[0].strip()
        csv_content = "\n".join(lines[1:])
        dirpath = os.path.dirname(remote_path)
        run_dir = os.path.basename(dirpath)
        fname = os.path.basename(remote_path)
        dir_num = parse_dir_num_from_filename(fname)
        if dir_num is None or not run_dir:
            continue
        data_start = 0
        for i, line in enumerate(csv_content.splitlines()):
            if "FCID" in line and "Lane" in line:
                data_start = i
                break
        csv_lines = csv_content.splitlines()[data_start:]
        reader = csv.DictReader(io.StringIO("\n".join(csv_lines)), fieldnames=SAMPLE_SHEET_HEADER)
        for row in reader:
            if row.get("FCID") == "FCID" and row.get("Lane") == "Lane":
                continue
            if not any((row.get(k) or "").strip() for k in SAMPLE_SHEET_HEADER):
                continue
            unique_key_val = (row.get("UniqueKey") or "").strip()
            if not unique_key_val:
                continue
            project = (row.get("Project") or "").strip()
            insert_row = (
                run_dir,
                fname,
                dir_num,
                row.get("FCID"),
                row.get("Lane"),
                row.get("SampleID"),
                row.get("SampleRef"),
                row.get("Index Seq"),
                row.get("Description"),
                row.get("Control"),
                row.get("Recipe"),
                row.get("Operator"),
                project,
                row.get("LibraryType"),
                row.get("Species"),
                row.get("ApplicationType"),
                row.get("OrderGrade"),
                row.get("RunScale"),
                unique_key_val,
                row.get("Sex"),
            )
            truncated = tuple(
                truncate_for_column(v, SAMPLE_SHEET_COLUMN_MAX_LEN[i]) for i, v in enumerate(insert_row)
            )
            parsed_rows.append(truncated)

    # Guard: empty parse means no data to sync — skip DB write
    if not parsed_rows:
        logger.warning("sync_sample_sheets: zero rows parsed from SSH output — skipping DB write")
        return {"parsed": 0, "inserted": 0, "order_ids_count": 0}

    # Order IDs that exist in order_level_deliverables_info
    conn = pg_hook.get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(SAMPLE_SHEET_FOR_DELIVERY_DDL.strip())
            conn.commit()
            cur.execute(f'SELECT order_id FROM "{ORDER_LEVEL_DELIVERABLES_INFO_TABLE}"')
            order_ids_in_deliverables = {r[0].strip() for r in cur.fetchall() if r and r[0]}
        if not order_ids_in_deliverables:
            logger.info("sync_sample_sheets: no order_id in order_level_deliverables_info")
        # project is index 12 in insert_row
        PROJECT_IDX = 12
        filtered = [row for row in parsed_rows if row[PROJECT_IDX] and (row[PROJECT_IDX] or "").strip() in order_ids_in_deliverables]
        with conn.cursor() as cur:
            incoming_keys = {row[18] for row in filtered if row[18]}  # unique_key is index 18
            if incoming_keys:
                cur.execute(
                    f'DELETE FROM "{SAMPLE_SHEET_FOR_DELIVERY_TABLE}" WHERE unique_key != ALL(%s)',
                    (list(incoming_keys),),
                )
            else:
                cur.execute(f'TRUNCATE TABLE "{SAMPLE_SHEET_FOR_DELIVERY_TABLE}"')
            conn.commit()
            cols = "run_dir, source_file, dir_num, fcid, lane, sample_id, sample_ref, index_seq, description, control, recipe, operator, project, library_type, species, application_type, order_grade, run_scale, unique_key, sex"
            for row in filtered:
                cur.execute(
                    f"""INSERT INTO "{SAMPLE_SHEET_FOR_DELIVERY_TABLE}" ({cols})
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (unique_key) DO UPDATE SET
                        run_dir = EXCLUDED.run_dir,
                        source_file = EXCLUDED.source_file,
                        dir_num = EXCLUDED.dir_num,
                        fcid = EXCLUDED.fcid,
                        lane = EXCLUDED.lane,
                        sample_id = EXCLUDED.sample_id,
                        sample_ref = EXCLUDED.sample_ref,
                        index_seq = EXCLUDED.index_seq,
                        description = EXCLUDED.description,
                        control = EXCLUDED.control,
                        recipe = EXCLUDED.recipe,
                        operator = EXCLUDED.operator,
                        project = EXCLUDED.project,
                        library_type = EXCLUDED.library_type,
                        species = EXCLUDED.species,
                        application_type = EXCLUDED.application_type,
                        order_grade = EXCLUDED.order_grade,
                        run_scale = EXCLUDED.run_scale,
                        sex = EXCLUDED.sex
                    """,
                    row,
                )
            conn.commit()
        logger.info(
            "sync_sample_sheets: parsed=%s filtered=%s order_ids=%s",
            len(parsed_rows),
            len(filtered),
            len(order_ids_in_deliverables),
        )
    finally:
        conn.close()
    return {"parsed": len(parsed_rows), "inserted": len(filtered), "order_ids_count": len(order_ids_in_deliverables)}
