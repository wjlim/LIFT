"""Poller-level tests for the WGR Service Group + human-species gates.

DB and SSH are mocked; nothing here touches a cluster or a database. Run in the dev stack or CI
where Airflow is installed (order_delivery_prepare imports airflow at module level):

    docker exec lift_dev-airflow-scheduler-1 sh -c 'cd /opt/airflow && python -m pytest -q tests/test_wgr_service_group_poller.py'

What these guard, all of which fail silently if wrong:
  * a CLIA order is never triggered,
  * an order whose OrderInfo.txt is missing is HELD, not delivered, and is re-examined on the
    next poll rather than stalling forever,
  * a non-human order is never triggered,
  * an SSH outage holds every order instead of delivering them all.
"""
from __future__ import annotations

import sys
from pathlib import Path
from unittest import mock

import pytest

_REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(_REPO / "plugins"))

airflow = pytest.importorskip(
    "airflow", reason="order_delivery_prepare imports airflow; run in the dev stack or CI"
)

import order_delivery_prepare as odp  # noqa: E402
import order_info_file as oif  # noqa: E402

HUMAN = odp.HUMAN_SPECIES
HEADER = "SampleID\tProject\tSpecies\tService Group"


def _order_info(service_group: str) -> str:
    return f"{HEADER}\nS1\tAN1\tHuman\t{service_group}"


class _Cur:
    """Cursor stub: returns the seeded SELECT rows, records every UPDATE."""

    def __init__(self, rows, updates):
        self._rows, self._updates = rows, updates

    def execute(self, sql, params=None):
        if sql.strip().upper().startswith("SELECT"):
            self._captured = list(self._rows)
        elif "UPDATE" in sql.upper() and params:
            self._updates.append((params[0], params[1]))

    def fetchall(self):
        return getattr(self, "_captured", [])

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def _run_poll(rows, order_info: dict[str, str], ssh_raises: bool = False):
    """Invoke poll_wgs_orders with the DB and the OrderInfo.txt reads mocked.

    Returns (trigger_items, {order_id: written_status}).
    """
    updates: list[tuple[str, str]] = []

    conn = mock.MagicMock()
    conn.cursor.side_effect = lambda: _Cur(rows, updates)
    hook = mock.MagicMock()
    hook.get_conn.return_value = conn

    def fake_read(order_ids, ssh_conn_id, project_root, timeout=120):
        if ssh_raises:
            raise OSError("ssh down")
        return {oid: order_info[oid] for oid in order_ids if oid in order_info}

    with mock.patch.object(odp, "PostgresHook", return_value=hook), \
         mock.patch.object(odp, "_read_order_info_files", side_effect=fake_read):
        items = odp.poll_wgs_orders()
    return items, {oid: st for st, oid in updates}


def test_clia_order_is_excluded_and_never_triggered():
    rows = [("AN_CLIA", "sFTP", HUMAN)]
    items, status = _run_poll(rows, {"AN_CLIA": _order_info("CLIA")})
    assert items == []
    assert status["AN_CLIA"] == odp.STATUS_CLIA_EXCLUDED


def test_research_human_order_is_triggered():
    rows = [("AN_OK", "sFTP", HUMAN)]
    items, status = _run_poll(rows, {"AN_OK": _order_info("RESEARCH")})
    assert [i["conf"]["order_id"] for i in items] == ["AN_OK"]
    assert status["AN_OK"] == "triggered"


def test_missing_order_info_holds_rather_than_delivers():
    # LIMS may not have written the file yet. Holding is the whole point of fail-closed.
    rows = [("AN_NOFILE", "sFTP", HUMAN)]
    items, status = _run_poll(rows, {})
    assert items == []
    assert status["AN_NOFILE"] == odp.STATUS_SERVICE_GROUP_HOLD


def test_held_orders_are_rechecked_on_the_next_poll():
    # A held order must stay in the poller's working set, otherwise an order polled before LIMS
    # wrote OrderInfo.txt would stall forever instead of recovering when the file appears.
    captured = {}

    class _CaptureCur(_Cur):
        def execute(self, sql, params=None):
            if sql.strip().upper().startswith("SELECT"):
                captured["sql"] = sql
            super().execute(sql, params)

    conn = mock.MagicMock()
    conn.cursor.side_effect = lambda: _CaptureCur([], [])
    hook = mock.MagicMock()
    hook.get_conn.return_value = conn
    with mock.patch.object(odp, "PostgresHook", return_value=hook):
        odp.poll_wgs_orders()
    assert odp.STATUS_SERVICE_GROUP_HOLD in captured["sql"]
    assert "'ready'" in captured["sql"]


def test_unparseable_service_group_holds():
    # The real column-shifted rows put a Library Protocol string in the Service Group cell.
    rows = [("AN_WEIRD", "sFTP", HUMAN)]
    items, status = _run_poll(rows, {"AN_WEIRD": _order_info("NGS_HybridizationTE_15NOV21_Rev3.0")})
    assert items == []
    assert status["AN_WEIRD"] == odp.STATUS_SERVICE_GROUP_HOLD


def test_non_human_order_is_not_triggered_and_not_marked():
    # Left in 'ready', same treatment as a non-FTP delivery method — not held, not excluded.
    rows = [("AN_ANIMAL", "sFTP", "Other")]
    items, status = _run_poll(rows, {"AN_ANIMAL": _order_info("RESEARCH")})
    assert items == []
    assert "AN_ANIMAL" not in status


def test_null_species_is_not_triggered():
    rows = [("AN_NULLSPE", "sFTP", None)]
    items, _ = _run_poll(rows, {"AN_NULLSPE": _order_info("RESEARCH")})
    assert items == []


def test_ssh_outage_holds_every_order():
    # If the gate cannot be evaluated at all, nothing may be delivered.
    rows = [("AN_A", "sFTP", HUMAN), ("AN_B", "sFTP", HUMAN)]
    items, status = _run_poll(rows, {}, ssh_raises=True)
    assert items == []
    assert status == {"AN_A": odp.STATUS_SERVICE_GROUP_HOLD, "AN_B": odp.STATUS_SERVICE_GROUP_HOLD}


def test_mixed_batch_partitions_correctly():
    rows = [
        ("AN_OK", "sFTP", HUMAN),
        ("AN_CLIA", "sFTP", HUMAN),
        ("AN_HOLD", "sFTP", HUMAN),
        ("AN_ANIMAL", "sFTP", "Other"),
        ("AN_GCP", "Google", HUMAN),
    ]
    info = {
        "AN_OK": _order_info("RESEARCH"),
        "AN_CLIA": _order_info("CLIA"),
        "AN_ANIMAL": _order_info("RESEARCH"),
        "AN_GCP": _order_info("RESEARCH"),
    }
    items, status = _run_poll(rows, info)
    assert [i["conf"]["order_id"] for i in items] == ["AN_OK"]
    assert status["AN_OK"] == "triggered"
    assert status["AN_CLIA"] == odp.STATUS_CLIA_EXCLUDED
    assert status["AN_HOLD"] == odp.STATUS_SERVICE_GROUP_HOLD
    # Filtered before the gate ran, so neither is touched.
    assert "AN_ANIMAL" not in status and "AN_GCP" not in status


def test_gate_reports_a_verdict_for_every_order_even_when_unreadable():
    # _wgr_service_group_gate must never omit an order; an omission would read as a pass.
    with mock.patch.object(odp, "_read_order_info_files", return_value={"AN_A": _order_info("RESEARCH")}), \
         mock.patch("utils.config.get_config_optional", return_value=""):
        verdicts = odp._wgr_service_group_gate(["AN_A", "AN_B"])
    assert set(verdicts) == {"AN_A", "AN_B"}
    assert verdicts["AN_A"][0] == oif.DELIVER
    assert verdicts["AN_B"][0] == oif.UNKNOWN
