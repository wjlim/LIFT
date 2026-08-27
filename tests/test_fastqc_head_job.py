import fastqc_head_job as fq


def test_sanitize_job_token():
    assert fq.sanitize_job_token("LIB_SAM 24/x") == "LIB_SAM_24_x"
    assert fq.sanitize_job_token("  ok-1_2  ") == "ok-1_2"
    assert fq.sanitize_job_token("") == "sample"


def test_child_script_runs_each_fastq_in_parallel_and_aggregates_exit():
    s = fq.build_fastqc_child_script("/tools/fastqc", ["/d/S1_1.fastq.gz", "/d/S1_2.fastq.gz"])
    assert s.startswith("#!/bin/bash\nset -e\n")
    assert s.count("/tools/fastqc --extract") == 2
    # each fastq: extract into its own dirname, backgrounded, pid captured
    assert "--extract -o \"$(dirname '/d/S1_1.fastq.gz')\" '/d/S1_1.fastq.gz' & pids=\"$pids $!\"" in s
    assert "--extract -o \"$(dirname '/d/S1_2.fastq.gz')\" '/d/S1_2.fastq.gz' & pids=\"$pids $!\"" in s
    # per-pid exit aggregation, NOT a bare `wait` (which would swallow FastQC failures)
    assert 'for p in $pids; do wait "$p" || rc=1; done' in s
    assert s.rstrip().endswith("exit $rc")
    assert not s.rstrip().endswith("\nwait")


def test_child_script_single_quote_safe():
    s = fq.build_fastqc_child_script("/fq", ["/d/O'Brien_1.fastq.gz"])
    assert "'/d/O'\"'\"'Brien_1.fastq.gz'" in s


def _head(**kw):
    per_sample = {"S1": ["/d/S1_1.fastq.gz", "/d/S1_2.fastq.gz"], "S2": ["/d/S2_1.fastq.gz"]}
    return fq.build_fastqc_head_script(
        "/tools/fastqc", "AN1", per_sample, "/ws", "all.q",
        child_slots=kw.get("child_slots", 2),
        max_retries=kw.get("max_retries", 2),
        retry_backoff=kw.get("retry_backoff", 60),
    )


def test_head_writes_one_child_per_sample():
    s = _head()
    assert s.count("<<'LIFT_FQC_EOF'") == 2
    assert 'cat > "$WS/fastqc_child_S1.sh"' in s
    assert 'cat > "$WS/fastqc_child_S2.sh"' in s
    assert 'chmod a+rx "$WS/fastqc_child_S1.sh"' in s


def test_head_fans_out_one_retrying_run_child_per_sample():
    s = _head()
    assert s.count("run_child '") == 2
    assert "run_child 'S1' \"$WS/fastqc_child_S1.sh\" 'fastqc_AN1_S1' & pids=\"$pids $!\"" in s
    assert "run_child 'S2' \"$WS/fastqc_child_S2.sh\" 'fastqc_AN1_S2' & pids=\"$pids $!\"" in s
    assert 'for p in $pids; do wait "$p" || fail=1; done' in s
    assert s.rstrip().endswith("exit $fail")


def test_head_embeds_config_and_qsub_flags():
    s = _head(child_slots=4, max_retries=2, retry_backoff=30)
    assert "MAX_ATTEMPTS=3" in s
    assert "BACKOFF=30" in s
    assert "QNAME='all.q'" in s
    assert "-pe peXMAS 4" in s
    assert 'qsub -sync y -N "$jobname" -l qname="$QNAME"' in s
    assert 'sleep "$BACKOFF"' in s
    assert 'attempt${attempt}.out' in s and 'attempt${attempt}.err' in s


def test_head_max_retries_zero_is_single_attempt():
    assert "MAX_ATTEMPTS=1" in _head(max_retries=0)


def test_head_child_qsub_omits_h_rt_by_default():
    # No wall-clock cap requested -> child qsub carries no h_rt (back-compat).
    s = _head()
    assert "h_rt=" not in s


def test_head_child_qsub_adds_h_rt_when_configured():
    # A positive per-attempt wall-clock cap is passed to SGE so a hung FastQC child is
    # SIGKILLed by the execd (leaves the queue) instead of blocking the head forever.
    s = fq.build_fastqc_head_script(
        "/tools/fastqc", "AN1",
        {"S1": ["/d/S1_1.fastq.gz"]}, "/ws", "all.q",
        child_slots=2, max_retries=2, retry_backoff=60, child_h_rt_seconds=28800,
    )
    assert "-l h_rt=28800" in s
    # h_rt rides on the same qsub as qname/-pe, before the child slots
    assert 'qsub -sync y -N "$jobname" -l qname="$QNAME" -l h_rt=28800 -pe peXMAS 2' in s


def test_head_child_qsub_h_rt_zero_disables():
    s = fq.build_fastqc_head_script(
        "/tools/fastqc", "AN1", {"S1": ["/d/S1_1.fastq.gz"]}, "/ws", "all.q",
        child_h_rt_seconds=0,
    )
    assert "h_rt=" not in s


def test_head_raises_on_sample_token_collision():
    import pytest as _pytest
    # "S1/A" and "S1_A" both sanitize to "S1_A" -> child scripts would overwrite.
    per_sample = {"S1/A": ["/d/a_1.fastq.gz"], "S1_A": ["/d/b_1.fastq.gz"]}
    with _pytest.raises(ValueError, match="token collision"):
        fq.build_fastqc_head_script("/fq", "AN1", per_sample, "/ws", "all.q")


import sys
import types
import pytest

try:
    import order_delivery_qc as qc
except Exception:
    qc = None

_needs_qc = pytest.mark.skipif(qc is None, reason="requires airflow / order_delivery_qc")


def _qs():
    """The real ``utils.queue_submission`` MODULE object.

    ``utils/__init__.py`` re-exports with ``from utils.queue_submission import queue_submission``,
    which rebinds the package attribute ``utils.queue_submission`` to the FUNCTION and shadows the
    submodule. monkeypatch's string form ``"utils.queue_submission.queue_submission"`` therefore
    walks into the function and dies with
    ``'function' object at utils.queue_submission has no attribute 'queue_submission'``.
    sys.modules is the only reliable handle on the module itself (test_watch_sge_job.py does the
    same). fastqc_submit imports the name at call time, so patching the module attribute takes
    effect.
    """
    import utils.queue_submission  # noqa: F401 - registers the submodule in sys.modules
    return sys.modules["utils.queue_submission"]


class _TI:
    def xcom_pull(self, task_ids=None, key=None):
        if task_ids == "prepare":
            return {"order_id": "AN1"}
        if task_ids == "cat_merge_fastq":
            return [
                {"sample_id": "S1", "read": "1", "path": "/d/S1_1.fastq.gz"},
                {"sample_id": "S1", "read": "2", "path": "/d/S1_2.fastq.gz"},
                {"sample_id": "S2", "read": "1", "path": "/d/S2_1.fastq.gz"},
            ]
        return []


@_needs_qc
def test_fastqc_submit_groups_by_sample_and_submits_head(monkeypatch):
    captured = {}

    def fake_queue_submission(bash_path, num_slots=1, workspace=None, **ctx):
        with open(bash_path) as fh:
            captured["script"] = fh.read()
        captured["num_slots"] = num_slots
        captured["workspace"] = workspace
        return "12345"

    qs = _qs()
    monkeypatch.setattr(qs, "queue_submission", fake_queue_submission)
    monkeypatch.setattr(qs, "get_workspace_path", lambda *a, **k: "/ws")

    dag = types.SimpleNamespace(dag_id="WGS_raw_data_delivery")
    dag_run = types.SimpleNamespace(run_id="AN1_2026-08-18")
    job_id = qc.fastqc_submit(ti=_TI(), dag=dag, dag_run=dag_run)

    assert job_id == "12345"
    assert captured["num_slots"] == 1
    assert captured["workspace"] == "/ws"
    s = captured["script"]
    assert 'fastqc_child_S1.sh' in s and 'fastqc_child_S2.sh' in s
    assert "run_child 'S1'" in s and "run_child 'S2'" in s
    assert s.count("/d/S1_1.fastq.gz") >= 1 and s.count("/d/S1_2.fastq.gz") >= 1


@_needs_qc
def test_fastqc_submit_skips_when_no_prepared(monkeypatch):
    from airflow.exceptions import AirflowSkipException

    class _Empty:
        def xcom_pull(self, task_ids=None, key=None):
            return {"order_id": "AN1"} if task_ids == "prepare" else []

    with pytest.raises(AirflowSkipException):
        qc.fastqc_submit(ti=_Empty(), dag=types.SimpleNamespace(dag_id="d"),
                         dag_run=types.SimpleNamespace(run_id="r"))
