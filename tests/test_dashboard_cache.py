from unittest import mock

import pytest

# Same import guard as the other dashboard tests.
dash = pytest.importorskip("order_delivery_dashboard_plugin")


@pytest.fixture(autouse=True)
def _clear_cache():
    dash._cache.clear()
    yield
    dash._cache.clear()


def _patch_queries(orders_by_days):
    """Patch the three DB queries; _query_orders echoes the requested window."""
    return (
        mock.patch.object(dash, "_query_orders", side_effect=lambda d: orders_by_days[d]),
        mock.patch.object(dash, "_query_task_states", return_value={}),
        mock.patch.object(dash, "_query_dag_run_info", return_value={}),
    )


def _order(oid):
    return {"order_id": oid, "dag_run_id": "", "triggered_dag_id": ""}


def test_different_windows_do_not_share_a_cache_entry():
    # The period selector (7 / 30 / 90 days) must not serve another window's rows.
    by_days = {7: [_order("WEEK")], 90: [_order("QUARTER")]}
    q_orders, q_states, q_runs = _patch_queries(by_days)
    with q_orders as m, q_states, q_runs:
        assert dash._build_payload(7)["orders"][0]["order_id"] == "WEEK"
        assert dash._build_payload(90)["orders"][0]["order_id"] == "QUARTER"
        # ...and back to 7 still reports the 7-day window, from its own entry.
        assert dash._build_payload(7)["orders"][0]["order_id"] == "WEEK"
        assert m.call_count == 2  # third call was a cache hit, not a re-query


def test_same_window_is_cached_within_the_ttl():
    q_orders, q_states, q_runs = _patch_queries({30: [_order("AN1")]})
    with q_orders as m, q_states, q_runs:
        first = dash._build_payload(30)
        second = dash._build_payload(30)
    assert first is second
    assert m.call_count == 1


def test_expired_windows_are_evicted_on_write():
    by_days = {7: [_order("WEEK")], 30: [_order("MONTH")]}
    q_orders, q_states, q_runs = _patch_queries(by_days)
    with q_orders, q_states, q_runs:
        dash._build_payload(7)
        # Age the 7-day entry past the TTL, then store another window.
        ts, payload = dash._cache[7]
        dash._cache[7] = (ts - dash._CACHE_TTL - 1, payload)
        dash._build_payload(30)
    assert set(dash._cache) == {30}, "stale window should not accumulate"
