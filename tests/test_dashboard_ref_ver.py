from unittest import mock

import pytest

# The dashboard plugin imports starlette + airflow at module top level. Where that
# stack is installed (CI unit:plugins, Docker), these tests run; in a lightweight env
# (missing starlette/airflow) they skip cleanly instead of erroring collection —
# mirroring the airflow-absent guard in test_wgs_lims_completion.py.
dash = pytest.importorskip("order_delivery_dashboard_plugin")


def test_query_ref_ver_map_groups_distinct_by_project():
    fake_hook = mock.MagicMock()
    fake_hook.get_records.return_value = [("AN1", "hg38"), ("AN2", "hg38, mm10")]
    with mock.patch("airflow.providers.postgres.hooks.postgres.PostgresHook", return_value=fake_hook, create=True):
        out = dash._query_ref_ver_map()
    assert out == {"AN1": "hg38", "AN2": "hg38, mm10"}


def test_query_ref_ver_map_returns_empty_on_error():
    # Simulate missing order_info table / any DB error → empty map, dashboard still renders.
    with mock.patch("airflow.providers.postgres.hooks.postgres.PostgresHook", side_effect=Exception("no table"), create=True):
        assert dash._query_ref_ver_map() == {}
