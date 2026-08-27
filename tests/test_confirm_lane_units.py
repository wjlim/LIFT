import sqs_file_validation as sv
import wgs_qc


def _e(sid, dp, region, result):
    return {"project": "AN", "sample_id": sid, "demulti_path": dp, "region": region, "result": result}


def test_build_confirm_samples_resolves_units_per_demulti_path():
    entries = [
        _e("S1", "FCA_1", "R01", "FAIL"),
        _e("S1", "FCB_2", "R01", "PASS"),
        _e("S1", "FCB_2", "R02", "PASS"),
    ]
    out = sv.build_confirm_samples(entries)["S1"]
    assert out["confirm_status"] == "PARTIAL"
    assert ["FCB_2", "01"] in out["pass_units"]
    assert ["FCB_2", "02"] in out["pass_units"]
    assert ["FCA_1", "01"] in out["fail_units"]
    assert ["FCA_1", "01"] not in out["pass_units"]


def test_build_confirm_samples_unit_is_fail_closed_on_mixed_rows():
    entries = [_e("S1", "FCA_1", "R03", "PASS"), _e("S1", "FCA_1", "R03", "FAIL")]
    out = sv.build_confirm_samples(entries)["S1"]
    assert out["pass_units"] == []
    assert ["FCA_1", "03"] in out["fail_units"]
    assert out["confirm_status"] == "FAIL"


def test_build_confirm_samples_all_pass_and_all_fail_status():
    assert sv.build_confirm_samples([_e("S1", "FCA_1", "R01", "PASS")])["S1"]["confirm_status"] == "PASS"
    assert sv.build_confirm_samples([_e("S1", "FCA_1", "R01", "FAIL")])["S1"]["confirm_status"] == "FAIL"


def test_build_confirm_samples_backward_compat_bare_lane_lists():
    entries = [_e("S1", "FCA_1", "R01", "FAIL"), _e("S1", "FCB_2", "R01", "PASS")]
    out = sv.build_confirm_samples(entries)["S1"]
    assert out["pass_lanes"] == ["01"]
    assert out["fail_lanes"] == ["01"]


def test_unit_lane_fastq_path_uses_each_units_own_demulti_prefix():
    p = sv.unit_lane_fastq_path("/root/AN", "20260608_23TG3KLT4_4", "S1", "07", "1")
    assert p == "/root/AN/20260608_23TG3KLT4_4/S1/LaneFastq/20260608_23TG3KLT4_S1_L007_1.fastq.gz"


def test_merge_file_list_excludes_failed_unit_and_spans_flowcells():
    info = sv.build_confirm_samples([
        {"sample_id": "S1", "demulti_path": "FCA_1", "region": "R01", "result": "FAIL"},
        {"sample_id": "S1", "demulti_path": "FCB_2", "region": "R01", "result": "PASS"},
        {"sample_id": "S1", "demulti_path": "FCB_2", "region": "R02", "result": "PASS"},
    ])["S1"]
    files = [
        sv.unit_lane_fastq_path("/root/AN", dp, "S1", lane, "1")
        for dp, lane in sorted(info["pass_units"])
    ]
    assert files == [
        "/root/AN/FCB_2/S1/LaneFastq/FCB_S1_L001_1.fastq.gz",
        "/root/AN/FCB_2/S1/LaneFastq/FCB_S1_L002_1.fastq.gz",
    ]
    assert not any("FCA_1" in f for f in files)


def test_ftp_uses_shared_unit_path_helper():
    # deliver_ftp_fast_lanes must build LaneFastq paths via the shared unit_lane_fastq_path,
    # so a failed unit is excluded. This pins the shared helper the FTP path uses.
    root = "/data/shared/Analysis/Project/AN"
    p = sv.unit_lane_fastq_path(root, "20260611_23TL3MLT4_5", "S1", "08", "2")
    assert p.endswith("/20260611_23TL3MLT4_5/S1/LaneFastq/20260611_23TL3MLT4_S1_L008_2.fastq.gz")


def _we(sid, ap, lane, result):
    return {"project": "AN", "sample_id": sid, "analysis_path": ap, "lane": lane, "index_seq": "ACGT", "result": result}


def test_wgs_build_qc_samples_resolves_units():
    entries = [_we("S1", "APA", "L01", "PASS"), _we("S1", "APB", "L01", "PASS"), _we("S1", "APA", "L02", "PASS")]
    out = wgs_qc.build_qc_samples(entries)["S1"]
    assert out["qc_confirm_status"] == "PASS"
    assert ["APA", "01"] in out["pass_units"] and ["APB", "01"] in out["pass_units"]


def test_wgs_build_qc_samples_partial_and_fail_closed():
    entries = [_we("S1", "APA", "L01", "FAIL"), _we("S1", "APB", "L01", "PASS")]
    out = wgs_qc.build_qc_samples(entries)["S1"]
    assert out["qc_confirm_status"] == "PARTIAL"
    assert ["APA", "01"] in out["fail_units"]
    assert ["APA", "01"] not in out["pass_units"]


import pytest


def test_per_lane_lane_files_distinct_units_ok():
    files = sv.per_lane_lane_files("/root/AN", "S1", [["FCA_1", "07"], ["FCB_1", "08"]])
    # 2 units x 2 reads = 4 entries, all distinct basenames
    assert len(files) == 4
    basenames = [b for *_rest, b in files]
    assert len(set(basenames)) == 4


def test_per_lane_lane_files_raises_on_same_flowcell_rerun_collision():
    # Two reruns of the SAME flowcell, same bare lane -> same stripped-prefix basename -> collision.
    units = [["20260608_23TG3KLT4_1", "07"], ["20260608_23TG3KLT4_4", "07"]]
    with pytest.raises(ValueError, match="name collision"):
        sv.per_lane_lane_files("/root/AN", "S1", units)


def test_per_lane_lane_files_entry_shape():
    files = sv.per_lane_lane_files("/root/AN", "S1", [["FCA_1", "07"]])
    dp, lane, read, path, basename = files[0]
    assert dp == "FCA_1" and lane == "07" and read == "1"
    assert path == "/root/AN/FCA_1/S1/LaneFastq/FCA_S1_L007_1.fastq.gz"
    assert basename == "FCA_S1_L007_1.fastq.gz"
