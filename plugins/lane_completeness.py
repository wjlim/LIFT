"""Pure lane-completeness logic for the ROL delivery gate.

No Airflow / DB / SSH imports — only the standard library. The I/O wrapper
lives in order_delivery_prepare.py; this module holds the constants, the
table DDL, and the pure decision functions so the logic is unit-testable.
"""
from __future__ import annotations

from typing import Any

SAMPLE_LIB_DETAILS_TABLE = "sample_lib_details"
MULTIPLEXING_RUN_TYPE_NM = "Multiplexing Run"

SAMPLE_LIB_DETAILS_DDL = f"""
CREATE TABLE IF NOT EXISTS "{SAMPLE_LIB_DETAILS_TABLE}" (
    order_id          VARCHAR(255) NOT NULL,
    smpl_id           VARCHAR(255),
    lib_id            VARCHAR(255) NOT NULL,
    ord_smpl_nm       VARCHAR(255),
    lib_nm            VARCHAR(255),
    gene_type_nm      VARCHAR(128),
    lib_type_nm       VARCHAR(128),
    lib_kit_nm        VARCHAR(512),
    applion_type_nm   VARCHAR(128),
    phi_pt            VARCHAR(32),
    idx_seq7          VARCHAR(255),
    idx_seq5          VARCHAR(255),
    idx_cycle         VARCHAR(64),
    run_type_nm       VARCHAR(128),
    run_grop_no       VARCHAR(64),
    run_scale_nm      VARCHAR(128),
    run_ct            VARCHAR(64),
    run_dpth          VARCHAR(64),
    same_lib_yn       VARCHAR(8),
    lib_prgr_stat_nm  VARCHAR(128),
    last_lib_wsh_id   VARCHAR(64),
    lib_wsh_crtn_yn   VARCHAR(8),
    lib_bi_stat_nm    VARCHAR(128),
    lib_pren_ord_no   VARCHAR(255),
    required_lane_cnt INTEGER,
    pass_lane_cnt     INTEGER,
    lane_complete     BOOLEAN,
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (order_id, lib_id)
)
"""


def normalize_lane(value: Any) -> str:
    """Normalize a lane token to a comparable key: strip whitespace, a leading
    'L'/'R' marker, and leading zeros. 'L002' -> '2', 'R03' -> '3', '0' -> '0'."""
    s = str(value or "").strip()
    if not s:
        return ""
    s = s.lstrip("LlRr")
    return s.lstrip("0") or "0"


def evaluate_lib_lane_complete(run_type_nm: Any, required_lane_cnt: int, pass_lane_cnt: int) -> bool:
    """A library is lane-complete when it is NOT a Multiplexing Run (single-lane
    semantics, unchanged) OR it is a Multiplexing Run with at least one required
    lane and all required lanes passed."""
    if str(run_type_nm or "").strip() != MULTIPLEXING_RUN_TYPE_NM:
        return True
    return required_lane_cnt >= 1 and pass_lane_cnt >= required_lane_cnt


def build_libs_for_evaluation(
    sample_lib_rows: list[dict[str, Any]],
    lane_counts: dict[str, dict[str, int]],
) -> list[dict[str, Any]]:
    """Map getSampleDetails rows + per-sample lane counts into the input shape
    for evaluate_order_lane_completeness. lane_counts is keyed by the sample
    name (ord_smpl_nm) and holds {'required': int, 'pass': int}."""
    libs: list[dict[str, Any]] = []
    for r in sample_lib_rows:
        name = (r.get("ord_smpl_nm") or "").strip()
        counts = lane_counts.get(name, {})
        libs.append({
            "lib_id": r.get("lib_id"),
            "ord_smpl_nm": name,
            "run_type_nm": r.get("run_type_nm"),
            "required_lane_cnt": int(counts.get("required") or 0),
            "pass_lane_cnt": int(counts.get("pass") or 0),
        })
    return libs


def evaluate_order_lane_completeness(libs: list[dict[str, Any]]) -> dict[str, Any]:
    """Decide whether a ROL order may be triggered. Only Multiplexing Run libs
    gate the order; if there are none (or no libs at all), the order is complete,
    preserving current behavior for non-multiplexing orders."""
    evaluated: list[dict[str, Any]] = []
    for lib in libs:
        rtn = lib.get("run_type_nm")
        req = int(lib.get("required_lane_cnt") or 0)
        passed = int(lib.get("pass_lane_cnt") or 0)
        evaluated.append({
            **lib,
            "required_lane_cnt": req,
            "pass_lane_cnt": passed,
            "lane_complete": evaluate_lib_lane_complete(rtn, req, passed),
        })
    mux = [l for l in evaluated if str(l.get("run_type_nm") or "").strip() == MULTIPLEXING_RUN_TYPE_NM]
    order_complete = all(l["lane_complete"] for l in mux) if mux else True
    return {
        "order_lane_complete": order_complete,
        "libs": evaluated,
        "multiplexing_lib_count": len(mux),
    }
