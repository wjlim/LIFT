import lane_completeness as lc


def test_normalize_lane_strips_marker_and_zeros():
    assert lc.normalize_lane("L002") == "2"
    assert lc.normalize_lane("R03") == "3"
    assert lc.normalize_lane("1") == "1"
    assert lc.normalize_lane(" 0 ") == "0"
    assert lc.normalize_lane(None) == ""
    assert lc.normalize_lane("") == ""


def test_lib_complete_non_multiplexing_always_true():
    assert lc.evaluate_lib_lane_complete("Single Run", 0, 0) is True
    assert lc.evaluate_lib_lane_complete(None, 5, 0) is True


def test_lib_complete_multiplexing_requires_all_lanes():
    assert lc.evaluate_lib_lane_complete("Multiplexing Run", 2, 1) is False
    assert lc.evaluate_lib_lane_complete("Multiplexing Run", 2, 2) is True
    assert lc.evaluate_lib_lane_complete("Multiplexing Run", 2, 3) is True
    assert lc.evaluate_lib_lane_complete("Multiplexing Run", 0, 0) is False


def test_build_libs_for_evaluation_maps_counts_by_sample_name():
    rows = [
        {"lib_id": "AL1", "ord_smpl_nm": "S_lib1", "run_type_nm": "Multiplexing Run"},
        {"lib_id": "AL2", "ord_smpl_nm": "S_lib2", "run_type_nm": "Single Run"},
    ]
    counts = {"S_lib1": {"required": 2, "pass": 1}}
    libs = lc.build_libs_for_evaluation(rows, counts)
    assert libs[0] == {
        "lib_id": "AL1", "ord_smpl_nm": "S_lib1",
        "run_type_nm": "Multiplexing Run", "required_lane_cnt": 2, "pass_lane_cnt": 1,
    }
    assert libs[1]["required_lane_cnt"] == 0 and libs[1]["pass_lane_cnt"] == 0


def test_order_complete_no_multiplexing_libs_is_true():
    libs = [{"lib_id": "AL2", "ord_smpl_nm": "S2", "run_type_nm": "Single Run",
             "required_lane_cnt": 0, "pass_lane_cnt": 0}]
    assert lc.evaluate_order_lane_completeness(libs)["order_lane_complete"] is True


def test_order_complete_empty_libs_is_true():
    assert lc.evaluate_order_lane_completeness([])["order_lane_complete"] is True


def test_order_held_when_a_multiplexing_lib_incomplete():
    libs = [
        {"lib_id": "AL1", "ord_smpl_nm": "S1", "run_type_nm": "Multiplexing Run",
         "required_lane_cnt": 2, "pass_lane_cnt": 1},
        {"lib_id": "AL2", "ord_smpl_nm": "S2", "run_type_nm": "Single Run",
         "required_lane_cnt": 0, "pass_lane_cnt": 0},
    ]
    out = lc.evaluate_order_lane_completeness(libs)
    assert out["order_lane_complete"] is False
    assert out["multiplexing_lib_count"] == 1


def test_order_triggers_when_all_multiplexing_libs_complete():
    libs = [
        {"lib_id": "AL1", "ord_smpl_nm": "S1", "run_type_nm": "Multiplexing Run",
         "required_lane_cnt": 2, "pass_lane_cnt": 2},
        {"lib_id": "AL3", "ord_smpl_nm": "S3", "run_type_nm": "Multiplexing Run",
         "required_lane_cnt": 1, "pass_lane_cnt": 1},
    ]
    assert lc.evaluate_order_lane_completeness(libs)["order_lane_complete"] is True
