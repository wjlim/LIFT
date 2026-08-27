"""
Fail-closed guards around cat_merge_fastq.

cat_merge_fastq_for_order logs and `continue`s past a sample whose mkdir/cat failed but still
returns success, and an all-FAIL WGS-QC gate empties the merge input. Both used to leave the task
green while delivery shipped a short (or fallback) file list.
"""
from unittest import mock

import pytest

from sqs_file_validation import missing_merged_samples


CONFIRM = {
    "S1": {"pass_units": [("dp", 1)]},
    "S2": {"pass_units": [("dp", 1)]},
}


# --- missing_merged_samples -------------------------------------------------


def test_no_missing_when_every_sample_produced_a_file():
    prepared = [
        {"sample_id": "S1", "path": "/m/S1_1.fastq.gz"},
        {"sample_id": "S2", "path": "/m/S2_1.fastq.gz"},
    ]
    assert missing_merged_samples(CONFIRM, prepared) == []


def test_partially_failed_merge_is_reported():
    prepared = [{"sample_id": "S1", "path": "/m/S1_1.fastq.gz"}]
    assert missing_merged_samples(CONFIRM, prepared) == ["S2"]


def test_totally_failed_merge_reports_every_sample():
    assert missing_merged_samples(CONFIRM, []) == ["S1", "S2"]


def test_sample_without_pass_units_is_not_expected():
    """No passing lane to merge is a deliberate skip, not a failure."""
    confirm = {"S1": {"pass_units": [("dp", 1)]}, "S2": {"pass_units": []}}
    prepared = [{"sample_id": "S1", "path": "/m/S1_1.fastq.gz"}]
    assert missing_merged_samples(confirm, prepared) == []


def test_single_end_sample_with_only_read1_counts_as_produced():
    confirm = {"S1": {"pass_units": [("dp", 1)]}}
    prepared = [{"sample_id": "S1", "read": "1", "path": "/m/S1_1.fastq.gz"}]
    assert missing_merged_samples(confirm, prepared) == []


def test_blank_sample_ids_in_prepared_do_not_count():
    prepared = [{"sample_id": "  ", "path": "/m/x.fastq.gz"}, {"sample_id": "S1", "path": "/m/S1_1.fastq.gz"}]
    assert missing_merged_samples(CONFIRM, prepared) == ["S2"]


def test_empty_inputs_are_safe():
    assert missing_merged_samples({}, []) == []
    assert missing_merged_samples(None, None) == []


# --- cat_merge_fastq task wiring -------------------------------------------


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


def _ti(is_wgs=True):
    return FakeTI({
        ("prepare", "return_value"): {"order_id": "ORD1", "is_wgs": is_wgs, "ord_unt_rpt_nm": ""},
        ("parse_confirm_lanes", "confirm_lane_info"): CONFIRM,
    })


def test_partial_merge_raises_and_publishes_nothing(fastq_mod):
    ti = _ti()
    with mock.patch.object(fastq_mod, "_wgs_qc_passed_sample_ids", return_value={"S1", "S2"}), \
         mock.patch.object(fastq_mod, "_get_sample_sheet_conn_id", return_value="c"), \
         mock.patch.object(fastq_mod, "cat_merge_fastq_for_order") as merge:
        merge.return_value = {"prepared_fastq_files": [{"sample_id": "S1", "path": "/m/S1_1.fastq.gz"}]}
        with pytest.raises(RuntimeError, match="S2"):
            fastq_mod.cat_merge_fastq(ti=ti)

    # The short list must never reach deliver_ftp/globus.
    assert "prepared_fastq_files" not in ti.pushed


def test_complete_merge_publishes_the_list(fastq_mod):
    ti = _ti()
    prepared = [
        {"sample_id": "S1", "path": "/m/S1_1.fastq.gz"},
        {"sample_id": "S2", "path": "/m/S2_1.fastq.gz"},
    ]
    with mock.patch.object(fastq_mod, "_wgs_qc_passed_sample_ids", return_value={"S1", "S2"}), \
         mock.patch.object(fastq_mod, "_get_sample_sheet_conn_id", return_value="c"), \
         mock.patch.object(fastq_mod, "cat_merge_fastq_for_order") as merge:
        merge.return_value = {"prepared_fastq_files": prepared}
        fastq_mod.cat_merge_fastq(ti=ti)

    assert ti.pushed["prepared_fastq_files"] == prepared


def test_gate_only_expects_the_samples_it_kept(fastq_mod):
    """S2 is gated out by WGS-QC, so its absence from the merge is not a partial failure."""
    ti = _ti()
    with mock.patch.object(fastq_mod, "_wgs_qc_passed_sample_ids", return_value={"S1"}), \
         mock.patch.object(fastq_mod, "_get_sample_sheet_conn_id", return_value="c"), \
         mock.patch.object(fastq_mod, "cat_merge_fastq_for_order") as merge:
        merge.return_value = {"prepared_fastq_files": [{"sample_id": "S1", "path": "/m/S1_1.fastq.gz"}]}
        fastq_mod.cat_merge_fastq(ti=ti)

    assert set(merge.call_args.kwargs["confirm_lane_info"]) == {"S1"}
    assert ti.pushed["prepared_fastq_files"]


def test_zero_pass_pass_raises_before_merging(fastq_mod):
    ti = _ti()
    with mock.patch.object(fastq_mod, "_wgs_qc_passed_sample_ids", return_value=set()), \
         mock.patch.object(fastq_mod, "cat_merge_fastq_for_order") as merge:
        with pytest.raises(ValueError, match="ZERO PASS\\+PASS"):
            fastq_mod.cat_merge_fastq(ti=ti)
    merge.assert_not_called()


def test_empty_confirm_keeps_pre_existing_behaviour(fastq_mod):
    """Nothing from parse_confirm_lanes is the pre-existing empty case, not a gate wipeout."""
    ti = FakeTI({
        ("prepare", "return_value"): {"order_id": "ORD1", "is_wgs": True, "ord_unt_rpt_nm": ""},
        ("parse_confirm_lanes", "confirm_lane_info"): {},
    })
    with mock.patch.object(fastq_mod, "_wgs_qc_passed_sample_ids", return_value=set()), \
         mock.patch.object(fastq_mod, "_get_sample_sheet_conn_id", return_value="c"), \
         mock.patch.object(fastq_mod, "cat_merge_fastq_for_order") as merge:
        merge.return_value = {"prepared_fastq_files": []}
        fastq_mod.cat_merge_fastq(ti=ti)

    assert ti.pushed["prepared_fastq_files"] == []


def test_non_wgs_order_is_not_gated_but_is_still_coverage_checked(fastq_mod):
    ti = _ti(is_wgs=False)
    with mock.patch.object(fastq_mod, "_wgs_qc_passed_sample_ids") as gate, \
         mock.patch.object(fastq_mod, "_get_sample_sheet_conn_id", return_value="c"), \
         mock.patch.object(fastq_mod, "cat_merge_fastq_for_order") as merge:
        merge.return_value = {"prepared_fastq_files": [{"sample_id": "S1", "path": "/m/S1_1.fastq.gz"}]}
        with pytest.raises(RuntimeError, match="S2"):
            fastq_mod.cat_merge_fastq(ti=ti)

    gate.assert_not_called()
