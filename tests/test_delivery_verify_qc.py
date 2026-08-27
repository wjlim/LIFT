import pytest
from delivery_verify import validate_order_qc_lib_count


class FakeCursor:
    def __init__(self, results):
        self._results = list(results)
        self.executed = []

    def execute(self, sql, params=None):
        self.executed.append((sql, params))

    def fetchone(self):
        return self._results.pop(0)

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


class FakeConn:
    def __init__(self, results):
        self._cur = FakeCursor(results)

    def cursor(self):
        return self._cur


def test_match_returns_dict():
    conn = FakeConn([(2,), (2,)])
    result = validate_order_qc_lib_count("ORD1", conn, "sheet_tbl", "deliv_tbl")
    assert result == {"order_id": "ORD1", "qc_lib_id_count": 2, "yield_pass_cnt": 2}


def test_short_count_raises():
    conn = FakeConn([(1,), (2,)])
    with pytest.raises(ValueError):
        validate_order_qc_lib_count("ORD1", conn, "sheet_tbl", "deliv_tbl")


def test_null_yield_pass_cnt_raises():
    conn = FakeConn([(0,), (None,)])
    with pytest.raises(ValueError):
        validate_order_qc_lib_count("ORD1", conn, "sheet_tbl", "deliv_tbl")


def test_zero_match_passes():
    conn = FakeConn([(0,), (0,)])
    result = validate_order_qc_lib_count("ORD1", conn, "sheet_tbl", "deliv_tbl")
    assert result == {"order_id": "ORD1", "qc_lib_id_count": 0, "yield_pass_cnt": 0}
