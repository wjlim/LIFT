"""Parsing for LIMS-generated OrderInfo.txt.

LIMS writes ``/shared/Analysis/Project/{order_id}/OrderInfo.txt`` for each order. It is a
TAB-separated table with a header row and **one row per sample** — not the ``Key<TAB>Value``
layout that ``sample_report.build_order_info_content`` emits (that one writes "Service Domain",
a different field, and is used for the customer-facing Order.info).

This module is deliberately dependency-free (no Airflow, no SSH, no DB) so the decision logic
can be unit-tested without a cluster. The SSH read lives in
``order_delivery_prepare._wgr_service_group_gate``.

Observed on the cluster across 1462 files:

* 1419 files carry the standard 21-column header,
* 28 add a trailing ``Business Partner`` column,
* 1 has a malformed header where ``Project`` and ``Institute`` are merged into one cell,
  shifting every later column,
* 17 sample rows are column-shifted, leaving a Library Protocol string in the ``Service Group``
  cell (and ``NovaSeqX`` in ``Species``).

Because the column position is not stable, ``Service Group`` is resolved **by header name**.
"""
from __future__ import annotations

SERVICE_GROUP_COLUMN = "Service Group"

#: Species vocabulary. NOTE these are two DIFFERENT vocabularies for the same fact and must not
#: be interchanged: LIMS/the database say "Homo sapiens(human)" while OrderInfo.txt says "Human".
#: A comparison written against the wrong one silently matches nothing.
HUMAN_SPECIES = "Homo sapiens(human)"   # order_level_deliverables_info.smpl_spe_nm / smplSpeNm
ORDER_INFO_HUMAN_SPECIES = "Human"      # the Species column inside OrderInfo.txt

#: The only values that carry meaning. Anything else is a parse failure, not a new group.
SERVICE_GROUP_CLIA = "CLIA"
SERVICE_GROUP_RESEARCH = "RESEARCH"
KNOWN_SERVICE_GROUPS = frozenset({SERVICE_GROUP_CLIA, SERVICE_GROUP_RESEARCH})

#: Verdicts returned by :func:`service_group_verdict`.
DELIVER = "deliver"
EXCLUDE_CLIA = "clia"
UNKNOWN = "unknown"


def service_group_verdict(content: str | None) -> tuple[str, str]:
    """Decide whether an order may be delivered, from OrderInfo.txt contents.

    Returns ``(verdict, reason)`` where verdict is one of :data:`DELIVER`,
    :data:`EXCLUDE_CLIA`, :data:`UNKNOWN`. ``reason`` is always a non-empty human-readable
    string — for a held order it is the only breadcrumb in the poller log.

    The decision is fail-closed by construction: only a file that parses cleanly *and* whose
    every sample row carries a recognised non-CLIA group returns :data:`DELIVER`. A missing
    file, a missing column, no rows, a blank cell or any unrecognised value returns
    :data:`UNKNOWN` so the caller holds the order. "Not literally CLIA" is deliberately **not**
    treated as "safe to deliver" — the 17 column-shifted rows would pass such a check.

    :data:`EXCLUDE_CLIA` takes precedence over :data:`UNKNOWN`: an order with one clinical
    sample is clinical regardless of how the other rows parse, and must not become deliverable
    later just because the unparseable rows were cleaned up.
    """
    if not content or not content.strip():
        return UNKNOWN, "OrderInfo.txt is missing or empty"

    lines = [ln for ln in content.splitlines() if ln.strip()]
    if len(lines) < 2:
        return UNKNOWN, "OrderInfo.txt has a header but no sample rows"

    header = [c.strip() for c in lines[0].split("\t")]
    try:
        idx = header.index(SERVICE_GROUP_COLUMN)
    except ValueError:
        return UNKNOWN, f"OrderInfo.txt header has no {SERVICE_GROUP_COLUMN!r} column: {header}"

    seen: set[str] = set()
    unrecognised: set[str] = set()
    short_rows = 0
    for line in lines[1:]:
        cells = line.split("\t")
        if idx >= len(cells):
            short_rows += 1
            continue
        raw = cells[idx].strip()
        value = raw.upper()
        if value in KNOWN_SERVICE_GROUPS:
            seen.add(value)
        else:
            unrecognised.add(raw)

    # Clinical wins outright, however the rest of the file parses.
    if SERVICE_GROUP_CLIA in seen:
        return EXCLUDE_CLIA, f"{SERVICE_GROUP_COLUMN} is {SERVICE_GROUP_CLIA} — clinical order, not deliverable here"

    if unrecognised or short_rows:
        detail = []
        if unrecognised:
            detail.append("unrecognised value(s): " + ", ".join(sorted(repr(v) for v in unrecognised)))
        if short_rows:
            detail.append(f"{short_rows} row(s) shorter than the header")
        return UNKNOWN, f"cannot classify {SERVICE_GROUP_COLUMN} — " + "; ".join(detail)

    if not seen:
        return UNKNOWN, f"no {SERVICE_GROUP_COLUMN} values found in any sample row"

    return DELIVER, f"{SERVICE_GROUP_COLUMN} is {', '.join(sorted(seen))} — not clinical"
