"""
Covers the cat_merge_fastq -> collect_fastq_deliverables link used by WGS_raw_data_delivery:
the merged LIFT_merge files (not the raw per-lane fq1/fq2) become fastq_deliverables, and the
WGS PASS+PASS gate is applied before the merge so no delivery method can see a QC-failed sample.
"""
from unittest import mock

import pytest

from fastq_deliverables import build_fastq_deliverables_from_merged


MERGED = [
    {"sample_id": "S1", "read": "1", "path": "/p/ORD1/LIFT_merge/S1/S1_1.fastq.gz", "size": 100},
    {"sample_id": "S1", "read": "2", "path": "/p/ORD1/LIFT_merge/S1/S1_2.fastq.gz", "size": 200},
    {"sample_id": "S2", "read": "1", "path": "/p/ORD1/LIFT_merge/S2/S2_1.fastq.gz", "size": 300},
]


# --- build_fastq_deliverables_from_merged -----------------------------------


def test_builds_deliverable_shape_from_merged_entries():
    result = build_fastq_deliverables_from_merged("ORD1", MERGED)

    assert result["fastq_deliverables"] == [
        {"path": "/p/ORD1/LIFT_merge/S1/S1_1.fastq.gz", "size": 100, "name": "S1_1.fastq.gz", "sample_id": "S1"},
        {"path": "/p/ORD1/LIFT_merge/S1/S1_2.fastq.gz", "size": 200, "name": "S1_2.fastq.gz", "sample_id": "S1"},
        {"path": "/p/ORD1/LIFT_merge/S2/S2_1.fastq.gz", "size": 300, "name": "S2_1.fastq.gz", "sample_id": "S2"},
    ]
    assert result["aggregate"]["size"] == 600
    assert result["aggregate"]["number_of_files"] == 3


def test_expected_sample_ids_satisfied_passes():
    result = build_fastq_deliverables_from_merged("ORD1", MERGED, expected_sample_ids={"S1", "S2"})
    assert result["aggregate"]["number_of_files"] == 3


def test_sample_missing_from_merge_raises():
    """cat_merge_fastq skips a sample whose cat/mkdir failed but still returns success."""
    with pytest.raises(ValueError, match="S3"):
        build_fastq_deliverables_from_merged("ORD1", MERGED, expected_sample_ids={"S1", "S2", "S3"})


def test_blank_paths_are_dropped():
    result = build_fastq_deliverables_from_merged("ORD1", [{"sample_id": "S1", "path": "  "}] + MERGED)
    assert result["aggregate"]["number_of_files"] == 3


def test_per_lane_entries_keep_their_own_basenames():
    per_lane = [
        {"sample_id": "S1", "read": "1", "lane": "L001", "path": "/p/ORD1/fc/S1_L001_R1.fastq.gz", "size": 10},
        {"sample_id": "S1", "read": "1", "lane": "L002", "path": "/p/ORD1/fc/S1_L002_R1.fastq.gz", "size": 20},
    ]
    names = [f["name"] for f in build_fastq_deliverables_from_merged("ORD1", per_lane)["fastq_deliverables"]]
    assert names == ["S1_L001_R1.fastq.gz", "S1_L002_R1.fastq.gz"]


# --- collect_fastq_deliverables(use_merged_fastq=...) -----------------------


class FakeTI:
    def __init__(self, xcoms):
        self._xcoms = xcoms
        self.pushed = {}

    def xcom_pull(self, task_ids=None, key="return_value"):
        return self._xcoms.get((task_ids, key))

    def xcom_push(self, key, value):
        self.pushed[key] = value


@pytest.fixture
def fastq_mod():
    import order_delivery_fastq as mod
    return mod


def test_use_merged_publishes_merged_files_not_lane_files(fastq_mod):
    ti = FakeTI({
        ("prepare", "return_value"): {"order_id": "ORD1", "is_wgs": True},
        ("resolve_fastq_paths", "return_value"): {
            "sample_sheet_rows": [{"sample_id": "S1", "fq1": "/raw/S1_L001_R1.fastq.gz"}]
        },
        ("cat_merge_fastq", "prepared_fastq_files"): MERGED,
    })
    with mock.patch.object(fastq_mod, "_wgs_qc_passed_sample_ids", return_value={"S1", "S2"}):
        result = fastq_mod.collect_fastq_deliverables(use_merged_fastq=True, ti=ti)

    paths = [f["path"] for f in result["fastq_deliverables"]]
    assert all("LIFT_merge" in p for p in paths)
    assert "/raw/S1_L001_R1.fastq.gz" not in paths
    assert ti.pushed["fastq_deliverables"] == result["fastq_deliverables"]


def test_use_merged_falls_back_to_return_value_dict(fastq_mod):
    ti = FakeTI({
        ("prepare", "return_value"): {"order_id": "ORD1", "is_wgs": False},
        ("cat_merge_fastq", "return_value"): {"prepared_fastq_files": MERGED},
    })
    result = fastq_mod.collect_fastq_deliverables(use_merged_fastq=True, ti=ti)
    assert result["aggregate"]["number_of_files"] == 3


def test_use_merged_never_falls_back_to_raw_lane_paths(fastq_mod):
    """An empty merge must hold the order, not silently deliver the ungated sample sheet."""
    ti = FakeTI({
        ("prepare", "return_value"): {"order_id": "ORD1", "is_wgs": True},
        ("resolve_fastq_paths", "return_value"): {
            "sample_sheet_rows": [{"sample_id": "S1", "fq1": "/raw/S1_L001_R1.fastq.gz"}]
        },
        ("cat_merge_fastq", "prepared_fastq_files"): [],
    })
    with mock.patch.object(fastq_mod, "_wgs_qc_passed_sample_ids", return_value={"S1"}):
        with pytest.raises(ValueError, match="prepared_fastq_files"):
            fastq_mod.collect_fastq_deliverables(use_merged_fastq=True, ti=ti)


def test_default_path_still_uses_sample_sheet_rows(fastq_mod):
    """ILMN / triggerer / flex_seq keep the pre-existing behaviour."""
    ti = FakeTI({
        ("prepare", "return_value"): {"order_id": "ORD1", "is_wgs": False},
        ("resolve_fastq_paths", "return_value"): {
            "sample_sheet_rows": [{"sample_id": "S1", "fq1": "/raw/S1_L001_R1.fastq.gz"}]
        },
        ("cat_merge_fastq", "prepared_fastq_files"): MERGED,
    })
    with mock.patch.object(fastq_mod, "_get_sample_sheet_conn_id", return_value="c"), \
         mock.patch.object(fastq_mod, "SSHHook"), \
         mock.patch.object(fastq_mod, "prepare_fastq_deliverables_for_order") as prep:
        prep.return_value = {"fastq_deliverables": [], "aggregate": {}}
        fastq_mod.collect_fastq_deliverables(ti=ti)

    assert prep.call_args.kwargs["sample_sheet_rows"] == [
        {"sample_id": "S1", "fq1": "/raw/S1_L001_R1.fastq.gz"}
    ]


# cat_merge_fastq's own WGS-QC gate and its fail-closed guards are covered by
# tests/test_cat_merge_fail_closed.py — not duplicated here.
