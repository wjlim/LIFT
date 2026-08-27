import os

import order_info_sync as ois

_FIXTURE = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    "resources", "AN00000005", "OrderInfo.txt",
)


def _read_fixture():
    with open(_FIXTURE, encoding="utf-8") as fh:
        return fh.read()


def test_parse_order_info_reads_fixture_ref_ver():
    rows = ois.parse_order_info(_read_fixture())
    assert len(rows) == 120  # 121 non-empty lines minus the header
    assert all(r["ref_ver"] == "hg38" for r in rows)
    assert all(r["project"] == "AN00000005" for r in rows)
    assert rows[0]["sample_id"] == "1673_2n_10P_SCM1"
    assert rows[0]["platform"] == "NovaSeqX"
    assert rows[0]["application_type"] == "Run Only"


def test_parse_order_info_maps_by_header_name_not_position():
    text = "Ref_ver\tSampleID\tProject\nhg19\tS1\tAN1\n"
    rows = ois.parse_order_info(text)
    assert rows == [{
        **{c: "" for _h, c, _m in ois.ORDER_INFO_COLUMNS},
        "ref_ver": "hg19", "sample_id": "S1", "project": "AN1",
    }]


def test_parse_order_info_missing_ref_ver_column_is_blank():
    text = "SampleID\tProject\nS1\tAN1\n"
    rows = ois.parse_order_info(text)
    assert len(rows) == 1
    assert rows[0]["ref_ver"] == ""
    assert rows[0]["sample_id"] == "S1"


def test_parse_order_info_skips_blank_and_repeated_header_rows():
    text = "SampleID\tProject\n\nS1\tAN1\nSampleID\tProject\n\n"
    rows = ois.parse_order_info(text)
    assert [r["sample_id"] for r in rows] == ["S1"]


def test_parse_order_info_empty_body_returns_empty():
    assert ois.parse_order_info("") == []
    assert ois.parse_order_info("   \n  \n") == []


def test_build_order_info_script_cats_each_order_path():
    s = ois.build_order_info_script("/data/shared/Analysis/Project", ["AN1", "AN2"])
    assert ois.FILE_DELIMITER in s
    assert "root='/data/shared/Analysis/Project'" in s
    assert "'AN1'/OrderInfo.txt" in s
    assert "'AN2'/OrderInfo.txt" in s
    assert 'if [ -f "$f" ]' in s  # missing files are skipped, not fatal


def test_build_order_info_script_is_quote_safe():
    s = ois.build_order_info_script("/p", ["A'B"])
    assert "'A'\"'\"'B'/OrderInfo.txt" in s


class _FakeCursor:
    def __init__(self, store):
        self.store = store
    def __enter__(self): return self
    def __exit__(self, *a): return False
    def execute(self, sql, params=None):
        self.store["sql"].append((sql, params))
        s = sql.strip().upper()
        if s.startswith("SELECT ORDER_ID FROM"):
            self._rows = [(oid,) for oid in self.store["deliverables_ids"]]
        elif s.startswith("SELECT DISTINCT PROJECT"):
            self._rows = [(p,) for p in self.store["existing_projects"]]
        else:
            self._rows = []
            if s.startswith("INSERT INTO"):
                self.store["inserts"].append(params)
            if s.startswith("DELETE FROM"):
                self.store["deletes"].append(params)
    def fetchall(self):
        return self._rows


class _FakeConn:
    def __init__(self, store): self.store = store
    def cursor(self): return _FakeCursor(self.store)
    def commit(self): pass
    def close(self): pass


class _FakePGHook:
    def __init__(self, store): self.store = store
    def get_conn(self): return _FakeConn(self.store)


class _FakeChannel:
    def __init__(self, out): self._out = out
    def shutdown_write(self): pass
    def recv_exit_status(self): return 0


class _FakeStd:
    def __init__(self, out=b""):
        self._out = out
        self.channel = _FakeChannel(out)
    def write(self, _s): pass
    def read(self): return self._out


class _FakeSSHClient:
    def __init__(self, out): self._out = out
    def __enter__(self): return self
    def __exit__(self, *a): return False
    def exec_command(self, _cmd, timeout=None):
        return _FakeStd(), _FakeStd(self._out), _FakeStd(b"")


class _FakeSSHHook:
    def __init__(self, out): self._out = out
    def get_conn(self): return _FakeSSHClient(self._out)


def test_sync_order_info_inserts_ref_ver_for_new_order():
    body = "SampleID\tProject\tRef_ver\nS1\tAN9\thg38\nS2\tAN9\thg38\n"
    out = (f"{ois.FILE_DELIMITER}\n/root/AN9/OrderInfo.txt\n{body}").encode()
    store = {
        "sql": [], "inserts": [], "deletes": [],
        "deliverables_ids": ["AN9"], "existing_projects": [],
    }
    result = ois.sync_order_info(_FakeSSHHook(out), _FakePGHook(store), "/root")
    assert result == {"parsed": 2, "inserted": 2, "orders": 1}
    assert ("AN9",) in list(store["deletes"])
    inserted_flat = [v for params in store["inserts"] for v in params]
    assert "AN9::S1" in inserted_flat
    assert "hg38" in inserted_flat


def test_sync_order_info_skips_when_no_new_orders():
    store = {
        "sql": [], "inserts": [], "deletes": [],
        "deliverables_ids": ["AN9"], "existing_projects": ["AN9"],
    }
    result = ois.sync_order_info(_FakeSSHHook(b""), _FakePGHook(store), "/root")
    assert result == {"parsed": 0, "inserted": 0, "orders": 0}
    assert store["inserts"] == []


def test_sync_order_info_uses_directory_order_id_over_file_project():
    # OrderInfo.txt Project column disagrees with the directory name; the directory
    # (order id) must win, so project/unique_key/delete all key on the directory id.
    body = "SampleID\tProject\tRef_ver\nS1\tWRONGPROJ\thg38\n"
    out = (f"{ois.FILE_DELIMITER}\n/root/AN9/OrderInfo.txt\n{body}").encode()
    store = {
        "sql": [], "inserts": [], "deletes": [],
        "deliverables_ids": ["AN9"], "existing_projects": [],
    }
    result = ois.sync_order_info(_FakeSSHHook(out), _FakePGHook(store), "/root")
    assert result == {"parsed": 1, "inserted": 1, "orders": 1}
    assert ("AN9",) in list(store["deletes"])          # delete keys on directory id
    inserted_flat = [v for params in store["inserts"] for v in params]
    assert "AN9::S1" in inserted_flat                   # unique_key keys on directory id
    assert "WRONGPROJ" not in inserted_flat             # file Project value discarded
