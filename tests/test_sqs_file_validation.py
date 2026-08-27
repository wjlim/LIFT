"""Unit tests for sqs_file_validation.

validate_order_sqs_and_deliverables validates the FRESHLY-generated SQS: for each
delivered sample (from cat_merge_fastq's prepared_fastq_files) it reads the .sqs that
sqs_submit wrote next to the merged fastq and compares its total_bases prediction against
the sum of that sample's delivered fastq sizes. No filesystem-wide find, no file-count cap.
"""
import sys
import types
from unittest import mock

import sqs_file_validation as sv


# ── pure helpers ───────────────────────────────────────────────────────────────

def test_parse_sqs_total_bases_reads_first_data_line():
    content = "S1\t1000\t10\t0.1\nSampleName : S1\nTotal A : 250\n"
    assert sv.parse_sqs_total_bases(content) == 1000


def test_parse_sqs_total_bases_none_on_empty():
    assert sv.parse_sqs_total_bases("") is None
    assert sv.parse_sqs_total_bases("SampleName : S1\n") is None


def test_predict_compressed_size_is_bases_times_two_over_ratio():
    assert sv.predict_compressed_size_from_sqs(1000, 4.0) == 500


def test_validate_sqs_vs_file_size_range():
    ok, _ = sv.validate_sqs_vs_file_size(500, 480, 0.5, 2.0)
    assert ok is True
    bad, msg = sv.validate_sqs_vs_file_size(500, 80, 0.5, 2.0)
    assert bad is False and "out of range" in msg


# ── validate_order_sqs_and_deliverables (SSH mocked) ───────────────────────────

class _Std:
    def __init__(self, data=b""):
        self._d = data
        self.channel = types.SimpleNamespace(recv_exit_status=lambda: 0)
    def read(self):
        return self._d


def _make_fake_ssh(path_to_content, recorded_cmds):
    class _Client:
        def __enter__(self): return self
        def __exit__(self, *a): return False
        def exec_command(self, cmd, timeout=None):
            recorded_cmds.append(cmd)
            data = b""
            if cmd.strip().startswith("cat '") and "2>/dev/null" in cmd:
                path = cmd.split("'", 2)[1]
                data = path_to_content.get(path, "").encode()
            return _Std(), _Std(data), _Std(b"")

    class _Hook:
        def __init__(self, *a, **k): pass
        def get_conn(self): return _Client()

    mod = types.ModuleType("airflow.providers.ssh.hooks.ssh")
    mod.SSHHook = _Hook
    parents = {
        "airflow": types.ModuleType("airflow"),
        "airflow.providers": types.ModuleType("airflow.providers"),
        "airflow.providers.ssh": types.ModuleType("airflow.providers.ssh"),
        "airflow.providers.ssh.hooks": types.ModuleType("airflow.providers.ssh.hooks"),
        "airflow.providers.ssh.hooks.ssh": mod,
    }
    return parents


def _prepared(sid, dir_, s1, s2):
    return [
        {"sample_id": sid, "read": "1", "path": f"{dir_}/{sid}_1.fastq.gz", "size": s1},
        {"sample_id": sid, "read": "2", "path": f"{dir_}/{sid}_2.fastq.gz", "size": s2},
    ]


def _run(prepared, path_to_content, recorded=None):
    recorded = recorded if recorded is not None else []
    fake = _make_fake_ssh(path_to_content, recorded)
    with mock.patch.dict(sys.modules, fake):
        return sv.validate_order_sqs_and_deliverables(
            "AN", "ssh_remote_server", "/p", prepared,
            compression_ratio=4.0, tolerance_low=0.5, tolerance_high=2.0, timeout=30,
        )


def test_validate_passes_for_fresh_sqs_matching_merged_size():
    # total_bases=1000 → predicted=500; actual=480 within [250,1000] → pass
    d = "/p/AN/LIFT_merge/S1"
    res = _run(_prepared("S1", d, 240, 240), {f"{d}/S1.sqs": "S1\t1000\t10\n"})
    assert res["passed"] is True
    assert len(res["sqs_checks"]) == 1
    chk = res["sqs_checks"][0]
    assert chk["path"] == f"{d}/S1.sqs"
    assert chk["predicted_bytes"] == 500 and chk["actual_bytes"] == 480 and chk["passed"] is True


def test_validate_fails_when_merged_fastq_truncated():
    # actual=80 < 0.5*500=250 → out of range → fail (real truncation still caught)
    d = "/p/AN/LIFT_merge/S1"
    res = _run(_prepared("S1", d, 40, 40), {f"{d}/S1.sqs": "S1\t1000\t10\n"})
    assert res["passed"] is False
    assert "out of range" in res["sqs_checks"][0]["message"]


def test_validate_fails_when_fresh_sqs_missing_or_empty():
    d = "/p/AN/LIFT_merge/S1"
    res = _run(_prepared("S1", d, 240, 240), {})  # no content for the .sqs
    assert res["passed"] is False
    assert "missing or unparseable" in res["sqs_checks"][0]["message"]


def test_validate_only_reads_the_fresh_per_sample_sqs_no_global_find():
    d = "/p/AN/LIFT_merge/S1"
    recorded = []
    _run(_prepared("S1", d, 240, 240), {f"{d}/S1.sqs": "S1\t1000\t10\n"}, recorded)
    # exactly one cat of the fresh .sqs; never a `find ... -name '*.sqs'`
    cats = [c for c in recorded if c.strip().startswith("cat '") and "2>/dev/null" in c]
    assert any(f"{d}/S1.sqs" in c for c in cats)
    assert not any("find" in c and ".sqs" in c for c in recorded)


def test_validate_empty_prepared_files_fails():
    res = _run([], {})
    assert res["passed"] is False
    assert res["deliverables_ok"] is False


def test_validate_groups_multiple_samples_independently():
    d1, d2 = "/p/AN/LIFT_merge/S1", "/p/AN/LIFT_merge/S2"
    prepared = _prepared("S1", d1, 240, 240) + _prepared("S2", d2, 40, 40)
    res = _run(prepared, {f"{d1}/S1.sqs": "S1\t1000\t10\n", f"{d2}/S2.sqs": "S2\t1000\t10\n"})
    by_path = {c["path"]: c for c in res["sqs_checks"]}
    assert by_path[f"{d1}/S1.sqs"]["passed"] is True   # 480 in range
    assert by_path[f"{d2}/S2.sqs"]["passed"] is False  # 80 out of range
    assert res["passed"] is False


# ── WGS-QC gate on cat_merge (merge only PASS+PASS samples) ──────────────────────

def test_gate_confirm_lane_info_none_is_unfiltered():
    # Non-WGS orders pass allowed=None -> confirm_lane_info returned unchanged.
    cli = {"S1": {"pass_lanes": [1]}, "S2": {"pass_lanes": [2]}}
    assert sv.gate_confirm_lane_info(cli, None) == cli


def test_gate_confirm_lane_info_keeps_only_allowed():
    # WGS: keep only samples that are PASS on BOTH confirms (allowed set).
    cli = {"S1": {"pass_lanes": [1]}, "S2": {"pass_lanes": [2]}, "S3": {"pass_lanes": [3]}}
    out = sv.gate_confirm_lane_info(cli, {"S1", "S3"})
    assert set(out) == {"S1", "S3"}
    assert out["S1"] is cli["S1"]  # values preserved


def test_gate_confirm_lane_info_empty_allowed_drops_all():
    cli = {"S1": {"pass_lanes": [1]}}
    assert sv.gate_confirm_lane_info(cli, set()) == {}
