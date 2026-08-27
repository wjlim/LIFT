#!/usr/bin/env python3
"""
scan_wgs_kpi.py — Scan orders for Whole Genome Resequencing and produce a monthly yieldPassCnt chart.

Usage:
    python3 bin/scan_wgs_kpi.py [--start 16588] [--end 28000] [--workers 8]
"""

from __future__ import annotations

import argparse
import csv
import json
import logging
import os
import subprocess
import sys
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from pathlib import Path

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

BIN_DIR = Path(__file__).parent
SCRIPT = BIN_DIR / "getOrderDetails.sh"
CSV_PATH = BIN_DIR / "order_level_deliverables_kpi.csv"
PNG_PATH = BIN_DIR / "wgs_yield_pass_kpi.png"
API_KEY = os.environ.get("LIFT_API_KEY", "REPLACE_WITH_YOUR_LIMS_API_KEY")

WGS_TYPE = "Whole Genome Resequencing"

CSV_COLUMNS = [
    "order_id",
    "cnft_dttm",
    "applion_type_nm",
    "yield_pass_cnt",
    "lib_cnt",
    "cancel_cnt",
    "smpl_cnt",
    "cstmr_name",
    "pltfom_nm",
    "lib_resl_rsn_nm",
    "smpl_spe_nm",
    "anly_work_user_nm",
    "ord_grde_nm",
]

API_KEY_MAP = {
    "order_id": None,           # filled from ord_no param
    "cnft_dttm": "cnftDttm",
    "applion_type_nm": "applionTypeNm",
    "yield_pass_cnt": "yieldPassCnt",
    "lib_cnt": "libCnt",
    "cancel_cnt": "cancelCnt",
    "smpl_cnt": "smplCnt",
    "cstmr_name": "cstmrName",
    "pltfom_nm": "pltfomNm",
    "lib_resl_rsn_nm": "libReslRsnNm",
    "smpl_spe_nm": "smplSpeNm",
    "anly_work_user_nm": "anlyWorkUserNm",
    "ord_grde_nm": "ordGrdeNm",
}

assert list(API_KEY_MAP.keys()) == CSV_COLUMNS, "API_KEY_MAP keys must match CSV_COLUMNS exactly"

_CSV_LOCK = threading.Lock()


def extract_row(ord_no: str, response: dict) -> dict | None:
    """Return a CSV row dict if the order is WGS, else None."""
    data = response.get("data")
    if not data:  # handles both missing key (None) and empty list ([])
        return None
    detail = data[0]
    if detail.get("applionTypeNm") != WGS_TYPE:
        return None
    row: dict = {}
    for col, api_key in API_KEY_MAP.items():
        if col == "order_id":
            row[col] = ord_no
        else:
            row[col] = detail.get(api_key)
    return row


def load_existing_ids(csv_path: Path) -> set[str]:
    """Return set of order_ids already in the CSV (for resume support)."""
    if not csv_path.exists():
        return set()
    ids: set[str] = set()
    with csv_path.open(newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            if row.get("order_id"):
                ids.add(row["order_id"])
    return ids


def append_row(csv_path: Path, row: dict) -> None:
    """Append one row to the CSV, writing the header if the file is new/empty."""
    with _CSV_LOCK:
        write_header = not csv_path.exists() or csv_path.stat().st_size == 0
        with csv_path.open("a", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=CSV_COLUMNS)
            if write_header:
                writer.writeheader()
            writer.writerow(row)


def fetch_order(ord_no: str) -> dict:
    """Call getOrderDetails.sh for ord_no; return parsed JSON or {} on error."""
    cmd = [str(SCRIPT), ord_no]
    env = {**os.environ, "LIFT_API_KEY": API_KEY}
    try:
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=30, cwd=BIN_DIR, env=env)
        if result.returncode != 0:
            logger.warning("getOrderDetails.sh failed for %s: %s", ord_no, result.stderr or result.stdout)
            return {}
        return json.loads(result.stdout or "{}")
    except subprocess.TimeoutExpired:
        logger.warning("fetch_order timed out for %s (30s)", ord_no)
        return {}
    except json.JSONDecodeError as exc:
        logger.warning("fetch_order bad JSON for %s: %s", ord_no, exc)
        return {}
    except Exception as exc:
        logger.error("fetch_order unexpected error for %s: %s", ord_no, exc)
        return {}


def aggregate_monthly(rows: list[dict], start_ym: str, end_ym: str, field: str = "yield_pass_cnt") -> dict[str, int]:
    """
    Group rows by YYYY-MM and sum the given field.
    Returns a dict with all months from start_ym to end_ym (0 for empty months).
    Rows with null or unparseable cnft_dttm are silently skipped.
    """
    start = datetime.strptime(start_ym, "%Y-%m")
    end = datetime.strptime(end_ym, "%Y-%m")

    # Build zero-filled month range
    counts: dict[str, int] = {}
    cur = start
    while cur <= end:
        counts[cur.strftime("%Y-%m")] = 0
        if cur.month == 12:
            cur = cur.replace(year=cur.year + 1, month=1)
        else:
            cur = cur.replace(month=cur.month + 1)

    for row in rows:
        raw = row.get("cnft_dttm")
        if not raw:
            continue
        try:
            dt = datetime.fromisoformat(raw[:19])  # trim microseconds/tz
        except ValueError:
            continue
        ym = dt.strftime("%Y-%m")
        if ym in counts:
            try:
                counts[ym] += int(row.get(field) or 0)
            except (ValueError, TypeError):
                logger.warning("aggregate_monthly: non-numeric %s for %s, skipping", field, row.get("order_id"))

    return counts


def generate_chart(monthly: dict[str, int], png_path: Path, metric: str = "yield_pass_cnt") -> None:
    """Render monthly metric as a bar chart and save to png_path."""
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    months = sorted(monthly.keys())
    counts = [monthly[m] for m in months]

    fig, ax = plt.subplots(figsize=(max(12, len(months) * 0.7), 6))
    bars = ax.bar(months, counts, color="#4C72B0", edgecolor="white")

    for bar, val in zip(bars, counts):
        if val > 0:
            ax.text(
                bar.get_x() + bar.get_width() / 2,
                bar.get_height() + 0.1,
                str(val),
                ha="center",
                va="bottom",
                fontsize=9,
            )

    date_range = f"{months[0]} ~ {months[-1]}" if months else ""
    ax.set_xlabel("Month", fontsize=11)
    ax.set_ylabel(f"Total {metric}", fontsize=11)
    ax.set_title(f"Whole Genome Resequencing — Monthly {metric} ({date_range})", fontsize=13)
    plt.xticks(rotation=45, ha="right", fontsize=8)
    plt.tight_layout()
    plt.savefig(png_path, dpi=150)
    plt.close(fig)
    logger.info("Chart saved to %s", png_path)


def _scan_one(ord_no: str, existing_ids: set[str], csv_path: Path) -> str | None:
    """Fetch one order, append to CSV if WGS. Returns ord_no if written, else None."""
    if ord_no in existing_ids:
        return None
    response = fetch_order(ord_no)
    row = extract_row(ord_no, response)
    if row:
        append_row(csv_path, row)
        return ord_no
    return None


def main() -> None:
    parser = argparse.ArgumentParser(description="Scan orders for WGS KPI")
    parser.add_argument("--start", type=int, default=16588, help="Starting order number suffix")
    parser.add_argument("--end", type=int, default=28000, help="Ending order number suffix (inclusive)")
    parser.add_argument("--workers", type=int, default=8, help="Parallel workers")
    parser.add_argument("--chart-only", action="store_true", help="Skip scan, only regenerate chart from existing CSV")
    parser.add_argument("--metric", default="yield_pass_cnt", choices=["yield_pass_cnt", "lib_cnt"], help="Field to aggregate for chart")
    args = parser.parse_args()

    if not args.chart_only:
        existing_ids = load_existing_ids(CSV_PATH)
        logger.info("Resuming: %d orders already in CSV", len(existing_ids))

        order_nos = [f"AN{str(n).zfill(8)}" for n in range(args.start, args.end + 1)]
        total = len(order_nos)
        found = 0
        done = 0

        with ThreadPoolExecutor(max_workers=args.workers) as pool:
            futures = {pool.submit(_scan_one, o, existing_ids, CSV_PATH): o for o in order_nos}
            for future in as_completed(futures):
                done += 1
                result = future.result()
                if result:
                    found += 1
                    logger.info("[%d/%d] WGS found: %s (total so far: %d)", done, total, result, found)
                elif done % 500 == 0:
                    logger.info("[%d/%d] scanned, WGS found: %d", done, total, found)

        logger.info("Scan complete. %d WGS orders written to %s", found, CSV_PATH)

    # --- Chart ---
    if not CSV_PATH.exists():
        if args.chart_only:
            logger.error("CSV not found at %s — run scan first", CSV_PATH)
            sys.exit(1)
        logger.info("No WGS orders collected yet — skipping chart generation")
        return

    with CSV_PATH.open(newline="") as f:
        rows = list(csv.DictReader(f))

    metric = args.metric
    png_path = BIN_DIR / f"wgs_{metric}_kpi.png"
    dates = [r["cnft_dttm"][:7] for r in rows if r.get("cnft_dttm")]
    start_ym = min(dates) if dates else "2023-09"
    end_ym = max(dates) if dates else "2025-03"
    monthly = aggregate_monthly(rows, start_ym, end_ym, field=metric)
    generate_chart(monthly, png_path, metric=metric)
    logger.info("Done. Chart: %s", png_path)


if __name__ == "__main__":
    main()
