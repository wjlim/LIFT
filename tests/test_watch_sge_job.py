"""Unit tests for watch_sge_job's wall-clock backstop (the fix for a FastQC head job that
hangs in SGE state 'r' forever, leaving fastqc_watch polling for a day).

queue_submission imports airflow at module load; airflow is absent in the lightweight local
env, so stub the three import targets before importing the module (CI has real airflow, where
these stubs are simply shadowed by the real modules already in sys.modules)."""
import sys
import types
from unittest import mock


def _ensure_airflow_stubs():
    if "airflow" in sys.modules:
        return
    def _mod(name):
        m = types.ModuleType(name)
        sys.modules[name] = m
        return m
    _mod("airflow")
    sdk = _mod("airflow.sdk")
    sdk.Variable = types.SimpleNamespace(get=lambda *a, **k: k.get("default", ""))
    _mod("airflow.providers")
    _mod("airflow.providers.ssh")
    _mod("airflow.providers.ssh.hooks")
    sshmod = _mod("airflow.providers.ssh.hooks.ssh")
    sshmod.SSHHook = object
    _mod("airflow.providers.standard")
    _mod("airflow.providers.standard.operators")
    py = _mod("airflow.providers.standard.operators.python")
    py.PythonOperator = object


_ensure_airflow_stubs()

import utils.queue_submission  # noqa: E402
QS = sys.modules["utils.queue_submission"]


def test_watch_deadline_exceeded_helper():
    # 0 / None / negative => cap disabled (preserves unlimited legacy behaviour)
    assert QS._watch_deadline_exceeded(10_000, 0) is False
    assert QS._watch_deadline_exceeded(10_000, None) is False
    assert QS._watch_deadline_exceeded(10_000, -5) is False
    # positive budget => trips only once elapsed reaches it
    assert QS._watch_deadline_exceeded(99, 100) is False
    assert QS._watch_deadline_exceeded(100, 100) is True
    assert QS._watch_deadline_exceeded(101, 100) is True


def _drive_watch(max_watch_seconds, monotonic_values, state=("present", "r")):
    """Run watch_sge_job with a job that never leaves the queue; feed a scripted clock."""
    clock = iter(monotonic_values)
    qdels = []
    with mock.patch.object(QS, "make_ssh_hook", return_value=object()), \
         mock.patch.object(QS, "sge_job_state", return_value=state), \
         mock.patch.object(QS, "time") as tmock, \
         mock.patch.object(QS, "run_remote", side_effect=lambda h, c, **k: qdels.append(c) or ("", 0)):
        tmock.sleep = lambda *_a, **_k: None
        tmock.monotonic = lambda: next(clock)
        QS.watch_sge_job("8103191", poll_interval=30, max_watch_seconds=max_watch_seconds)
    return qdels


def test_watch_times_out_and_reaps_hung_running_job():
    # Job sits in 'r' forever; once the clock passes the cap, watch must raise (reaping first).
    import pytest
    with pytest.raises(RuntimeError, match="max watch"):
        _drive_watch(100, monotonic_values=[0, 0, 60, 120])


def test_watch_reaps_with_qdel_force_on_timeout():
    import pytest
    qdels = []
    clock = iter([0, 0, 200])
    with mock.patch.object(QS, "make_ssh_hook", return_value=object()), \
         mock.patch.object(QS, "sge_job_state", return_value=("present", "r")), \
         mock.patch.object(QS, "time") as tmock, \
         mock.patch.object(QS, "run_remote", side_effect=lambda h, c, **k: qdels.append(c) or ("", 0)):
        tmock.sleep = lambda *_a, **_k: None
        tmock.monotonic = lambda: next(clock)
        with pytest.raises(RuntimeError, match="max watch"):
            QS.watch_sge_job("8103191", poll_interval=30, max_watch_seconds=100)
    assert any("qdel -f 8103191" in c for c in qdels)


def test_watch_disabled_cap_does_not_time_out():
    # cap=0 => never trips on elapsed; job going 'gone' is the only exit. Prove no RuntimeError.
    calls = {"n": 0}
    def state(*a, **k):
        calls["n"] += 1
        return ("present", "r") if calls["n"] < 3 else ("gone", "")
    with mock.patch.object(QS, "make_ssh_hook", return_value=object()), \
         mock.patch.object(QS, "sge_job_state", side_effect=state), \
         mock.patch.object(QS, "time") as tmock, \
         mock.patch.object(QS, "run_remote", return_value=("0", 0)), \
         mock.patch.object(QS, "get_remote_tmp_base", return_value="/tmp"):
        tmock.sleep = lambda *_a, **_k: None
        tmock.monotonic = lambda: 10 ** 9  # huge elapsed, but cap disabled
        # returns job_id after reading rc file "0"
        assert QS.watch_sge_job("8103191", poll_interval=1, max_watch_seconds=0) == "8103191"
