import pytest

# Same import guard as test_dashboard_ref_ver.py: the plugin imports starlette +
# airflow at module top level, so skip cleanly in a lightweight env.
dash = pytest.importorskip("order_delivery_dashboard_plugin")


def test_progress_is_relative_to_the_runs_own_tasks():
    # Two DAGs with different task counts AND different task names both report a
    # real percentage — the reason the fixed stage strip was replaced.
    triggerer = {f"t{i}": "success" for i in range(8)}
    triggerer["notify_google_chat"] = "running"
    flex_seq = {"prepare": "success", "nfcore_run": "running", "deliver": None or "none"}

    assert dash._compute_progress(triggerer)["pct"] == 88
    assert dash._compute_progress(flex_seq)["pct"] == 33


def test_skipped_branch_arms_count_as_done():
    # branch_transfer_method skips 3 of 4 transfer arms; the run is still 100 %.
    states = {"branch": "success", "ftp": "success", "aws": "skipped",
              "gcp": "skipped", "globus": "skipped"}
    out = dash._compute_progress(states)
    assert out["pct"] == 100
    assert out["state"] == "success"


def test_never_rounds_up_to_100_while_work_is_outstanding():
    states = {f"t{i}": "success" for i in range(149)}
    states["t149"] = "running"
    out = dash._compute_progress(states)
    assert out["pct"] == 99
    assert out["state"] == "running"


def test_failed_run_reports_how_far_it_got():
    states = {"a": "success", "b": "success", "c": "failed", "d": "upstream_failed"}
    out = dash._compute_progress(states)
    assert out["pct"] == 50
    assert out["state"] == "failed"
    assert "failed: c, d" in out["detail"]


def test_run_with_no_task_instances_is_not_a_zero_division():
    out = dash._compute_progress({})
    assert out == {"total": 0, "done": 0, "pct": 0, "state": "none", "detail": "no tasks yet"}


def test_mapped_task_collapses_onto_its_worst_state():
    # 30 mapped instances of one task_id: one failure must not be hidden by 29 successes.
    assert dash._worse_state("success", "failed") == "failed"
    assert dash._worse_state("success", "running") == "running"
    assert dash._worse_state("success", "skipped") == "success"
    assert dash._worse_state("running", "failed") == "failed"
