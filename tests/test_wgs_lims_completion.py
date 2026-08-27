"""Unit tests for the WGS LIMS submission task — SSH and LIMS API fully mocked, no cluster.

Guards three things that fail silently if wrong:
  - the completion freeze actually suppresses createAnalysisWork (but not the copy),
  - the zip goes to atchFilePath, not urlFilePath (a zip is an attachment, not a viewer URL),
  - the analysis-list pre-check queries all app codes (a fixed filter that misses the order's
    real code silently returns "absent" and skips the upload on every run).

Run:  python3 -m pytest -q tests/test_wgs_lims_completion.py
"""
from __future__ import annotations

import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock

import pytest

_REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(_REPO / "plugins"))

# Airflow may be absent in lightweight test environments (e.g. local dev without the
# full stack installed).  Guard the stubs so they only run when airflow is genuinely
# missing — mirroring conftest.py's psycopg2 guard.  Where Airflow IS installed (CI,
# Docker stack), this block is skipped entirely and the real package is used, so the
# stubs can never shadow the real modules and break co-collected tests.
try:
    import airflow  # noqa: F401
except ImportError:
    import types as _types

    # One canonical AirflowSkipException shared across every stubbed module so that
    # `pytest.raises(AirflowSkipException)` catches exceptions raised by plugin code
    # regardless of which sub-module the exception was imported from.
    class _AirflowSkipException(Exception):
        pass

    def _mock_module(name: str) -> _types.ModuleType:
        mod = _types.ModuleType(name)
        mod.__path__ = []      # marks it as a package for sub-module imports
        mod.__package__ = name
        sys.modules[name] = mod
        return mod

    for _pkg in [
        "airflow",
        "airflow.sdk",
        "airflow.sdk.bases",
        "airflow.sdk.bases.hook",
        "airflow.exceptions",
        "airflow.listeners",
        "airflow.plugins_manager",
        "airflow.providers",
        "airflow.providers.postgres",
        "airflow.providers.postgres.hooks",
        "airflow.providers.postgres.hooks.postgres",
        "airflow.providers.ssh",
        "airflow.providers.ssh.hooks",
        "airflow.providers.ssh.hooks.ssh",
        "airflow.providers.standard",
        "airflow.providers.standard.operators",
        "airflow.providers.standard.operators.python",
        "airflow.timetables",
        "airflow.timetables.base",
        "airflow.timetables.simple",
        "airflow.utils",
        "airflow.utils.types",
    ]:
        _m = _mock_module(_pkg)
        # Give each module the named attributes plugins import with `from x import Y`.
        # Use setdefault so a parent's attribute set earlier is not overwritten.
        _m.__dict__.setdefault("AirflowSkipException", _AirflowSkipException)
        _m.__dict__.setdefault("PostgresHook", mock.MagicMock())
        _m.__dict__.setdefault("SSHHook", mock.MagicMock())
        _m.__dict__.setdefault("BaseHook", mock.MagicMock())
        _m.__dict__.setdefault("Asset", mock.MagicMock())
        _m.__dict__.setdefault("Variable", mock.MagicMock())
        _m.__dict__.setdefault("AirflowPlugin", mock.MagicMock())
        _m.__dict__.setdefault("hookimpl", mock.MagicMock())
        _m.__dict__.setdefault("DataInterval", mock.MagicMock())
        _m.__dict__.setdefault("NullTimetable", mock.MagicMock())
        _m.__dict__.setdefault("DagRunType", mock.MagicMock())
        _m.__dict__.setdefault("PythonOperator", mock.MagicMock())

import order_delivery_qc as qc  # noqa: E402
import order_delivery_common as common  # noqa: E402


@pytest.fixture(autouse=True)
def _clear_freeze_env(monkeypatch):
    """Remove any environment override so each test starts from the module defaults."""
    monkeypatch.delenv("LIFT_LIMS_COMPLETION_FREEZE_START", raising=False)
    monkeypatch.delenv("LIFT_LIMS_COMPLETION_FREEZE_END", raising=False)


def _utc(y, m, d, hh=0, mm=0, ss=0):
    return datetime(y, m, d, hh, mm, ss, tzinfo=timezone.utc)


def test_freeze_window_bounds_are_inclusive_dates():
    # Window is 2026-08-18 00:00:00 .. 2026-08-28 23:59:59 UTC, both dates inclusive
    # (extended through 08-28 for the ROL sFTP test period).
    assert qc._lims_completion_frozen(_utc(2026, 8, 17, 23, 59, 59)) is False
    assert qc._lims_completion_frozen(_utc(2026, 8, 18, 0, 0, 0)) is True
    assert qc._lims_completion_frozen(_utc(2026, 8, 28, 23, 59, 59)) is True
    assert qc._lims_completion_frozen(_utc(2026, 8, 29, 0, 0, 0)) is False


def test_delivery_frozen_inside_window():
    assert common.delivery_frozen("HN00012345", now=_utc(2026, 8, 25)) is True


def test_delivery_frozen_outside_window():
    assert common.delivery_frozen("HN00012345", now=_utc(2026, 9, 1)) is False


def test_delivery_frozen_exempts_ci_orders():
    # integration:test:rol must keep delivering during the window.
    assert common.delivery_frozen("CI_12345_ROL", now=_utc(2026, 8, 25)) is False


def test_delivery_frozen_empty_order_id_is_frozen():
    # Fail-closed: an order we cannot identify as CI is treated as a real order.
    assert common.delivery_frozen("", now=_utc(2026, 8, 25)) is True


def test_freeze_window_is_overridable(monkeypatch):
    monkeypatch.setenv("LIFT_LIMS_COMPLETION_FREEZE_START", "2026-09-01")
    monkeypatch.setenv("LIFT_LIMS_COMPLETION_FREEZE_END", "2026-09-02")
    assert qc._lims_completion_frozen(_utc(2026, 8, 19)) is False
    assert qc._lims_completion_frozen(_utc(2026, 9, 2, 12)) is True


def test_freeze_disabled_by_empty_bound(monkeypatch):
    monkeypatch.setenv("LIFT_LIMS_COMPLETION_FREEZE_START", "")
    monkeypatch.setenv("LIFT_LIMS_COMPLETION_FREEZE_END", "")
    assert qc._lims_completion_frozen(_utc(2026, 8, 19)) is False


def test_unparseable_freeze_bound_raises(monkeypatch):
    # A freeze that silently lapses would complete real orders during the test period, so a
    # malformed bound must fail loudly rather than default to "not frozen".
    monkeypatch.setenv("LIFT_LIMS_COMPLETION_FREEZE_START", "08/18/2026")
    with pytest.raises(ValueError, match="freeze window"):
        qc._lims_completion_frozen(_utc(2026, 8, 19))


def test_inverted_window_raises(monkeypatch):
    # A transposition typo (start/end swapped) would silently disable the freeze.
    # Raise so the misconfiguration is visible before any order is completed.
    monkeypatch.setenv("LIFT_LIMS_COMPLETION_FREEZE_START", "2026-09-01")
    monkeypatch.setenv("LIFT_LIMS_COMPLETION_FREEZE_END", "2026-08-01")
    with pytest.raises(ValueError, match="freeze window"):
        qc._lims_completion_frozen(_utc(2026, 8, 19))


def test_start_set_end_empty_raises(monkeypatch):
    # Half-configured window (start present, end absent) is a partial edit, not an
    # intentional disable.  Both-or-neither; exactly one empty must raise.
    monkeypatch.setenv("LIFT_LIMS_COMPLETION_FREEZE_START", "2026-08-18")
    monkeypatch.setenv("LIFT_LIMS_COMPLETION_FREEZE_END", "")
    with pytest.raises(ValueError, match="freeze window"):
        qc._lims_completion_frozen(_utc(2026, 8, 19))


def test_start_empty_end_set_raises(monkeypatch):
    # Mirror of the above — end present, start absent.
    monkeypatch.setenv("LIFT_LIMS_COMPLETION_FREEZE_START", "")
    monkeypatch.setenv("LIFT_LIMS_COMPLETION_FREEZE_END", "2026-08-21")
    with pytest.raises(ValueError, match="freeze window"):
        qc._lims_completion_frozen(_utc(2026, 8, 19))


ZIP = "/data/shared/Analysis/Project/AN1/20260810_23TL5KLT4_1/202608_AN1_Report.zip"
PDF = "/data/shared/Analysis/Project/AN1/20260810_23TL5KLT4_1/AN1.pdf"


def _ti(order_id="AN1", try_number=1, report_path=PDF):
    ti = mock.Mock()
    ti.try_number = try_number

    def xcom_pull(task_ids=None, key=None):
        if task_ids == "prepare":
            return {"order_id": order_id}
        if task_ids == "report_submit" and key == "report_path":
            return report_path
        return None

    ti.xcom_pull.side_effect = xcom_pull
    return ti


def _run(ti, in_list_ord="AN1", captured=None, now_frozen=False, cmds=None):
    """Invoke the task with SSH, the LIMS API and the freeze clock all mocked.

    cmds, when given, collects every remote command issued. The mock itself is only returned on
    a successful call, so a test that expects the task to RAISE needs this to assert on what
    traffic was (and was not) generated before the raise.
    """
    def fake_run_remote(_hook, cmd, timeout=60):
        if cmds is not None:
            cmds.append(cmd)
        if "getAnalysisListOrd" in cmd:
            return (json.dumps({"data": [{"appCode": "WGR", "ordNo": in_list_ord}],
                                "error": None}), 0)
        return (ZIP + "\n", 0)  # find

    def fake_upload(**kw):
        if captured is not None:
            captured.update(kw)
        # Mirror the real upload_report_to_lims return shape: dry_run=True returns
        # {"uploaded": False, "dry_run": True, ...}; a normal upload returns {"uploaded": True}.
        if kw.get("dry_run"):
            return {"uploaded": False, "dry_run": True, "message": "OK (dry run)"}
        return {"uploaded": True, "message": "OK"}

    # plugins/utils/__init__.py re-exports `queue_submission` (the function) and shadows the
    # submodule attribute, so `import utils.queue_submission as QS` binds to the function, not
    # the module. Use sys.modules to get the actual submodule (same pattern as
    # test_lift_nfcore_module.py).
    import utils.queue_submission  # noqa: F401 — registers submodule in sys.modules
    QS = sys.modules["utils.queue_submission"]
    with mock.patch.object(qc, "run_remote", side_effect=fake_run_remote) as rr, \
         mock.patch.object(qc, "upload_report_to_lims", fake_upload), \
         mock.patch.object(qc, "_lims_completion_frozen", return_value=now_frozen), \
         mock.patch.object(QS, "make_ssh_hook", return_value=mock.Mock(name="find_hook")), \
         mock.patch.object(qc, "SSHHook"):
        result = qc.submit_wgs_report_to_lims_task_fn(ti=ti)
    return result, rr


def test_zip_is_sent_as_attachment_not_viewer_url():
    # A zip is an ATTACHMENT. urlFilePath is the HTML report viewer URL and would register a
    # broken link in LIMS, so the zip must go under atchFilePath.
    captured = {}
    result, rr = _run(_ti(), captured=captured)

    assert result["uploaded"] is True
    assert captured["file_path_field"] == "atchFilePath"
    assert captured["lims_api_url"].endswith("/createAnalysisWork")
    assert captured["url_api"] is True
    assert captured["report_path"] == ZIP
    # The original basename is preserved — it already carries {YYYYMM}_{order_id}.
    assert captured["dest_filename"] == "202608_AN1_Report.zip"
    # LIMS API quirk: copied to /data/Reports, but the API references the backend's mount.
    assert captured["lims_report_dir"] == "/data/Reports"
    assert captured["lims_api_file_dir"] == "/data/lims3_data_real/bi/Reports"


def test_zip_is_discovered_next_to_the_pdf_not_reconstructed():
    # The {YYYYMM} prefix is fixed at report-submit time and its width varies between callers
    # (202608 / 20260807 / 260803), so the name must be found, never rebuilt from "now".
    _, rr = _run(_ti())
    find_cmd = rr.call_args_list[0].args[1]
    assert find_cmd.startswith("find /data/shared/Analysis/Project/AN1/20260810_23TL5KLT4_1 ")
    assert "-name '*_AN1_Report.zip'" in find_cmd
    assert "sort -rn" in find_cmd  # newest wins


def test_precheck_queries_all_app_codes_not_a_fixed_filter():
    # Membership on the Analysis List is app-code-agnostic and matched by ordNo, so the pre-check
    # must NOT filter server-side. A fixed filter that misses the order's real app code returns
    # "absent" and silently skips the upload on every run -- exactly the bug commit 8d99e5c fixed,
    # where a hardcoded "ROL" dropped every nf-core order.
    _, rr = _run(_ti())
    precheck = next(c.args[1] for c in rr.call_args_list if "getAnalysisListOrd" in c.args[1])
    assert '{"appCode": null}' in precheck
    assert "WGR" not in precheck
    assert "ROL" not in precheck


def test_freeze_copies_zip_but_skips_completion():
    from airflow.exceptions import AirflowSkipException
    captured, cmds = {}, []
    with pytest.raises(AirflowSkipException, match="freeze"):
        _run(_ti(), captured=captured, now_frozen=True, cmds=cmds)
    # The copy still ran (dry_run=True), so the real path, host routing, permissions and
    # filename are still exercised against production...
    assert captured["dry_run"] is True
    assert captured["report_path"] == ZIP
    # ...but the freeze short-circuits BEFORE the idempotency pre-check, so the LIMS API sees
    # no traffic whatsoever and no order is completed.
    assert not any("getAnalysisListOrd" in c for c in cmds)
    assert not any("createAnalysisWork" in c for c in cmds)


def test_ci_orders_never_reach_lims():
    from airflow.exceptions import AirflowSkipException
    with pytest.raises(AirflowSkipException, match="CI order"):
        qc.submit_wgs_report_to_lims_task_fn(ti=_ti(order_id="CI_TEST1"))


def test_missing_zip_fails_loudly():
    # A missing zip must not skip: skipping would leave the order silently uncompleted.
    def fake_run_remote(_hook, cmd, timeout=60):
        return ("", 0)  # find returns nothing

    import utils.queue_submission  # noqa: F401 — registers submodule in sys.modules
    QS = sys.modules["utils.queue_submission"]
    with mock.patch.object(qc, "run_remote", side_effect=fake_run_remote), \
         mock.patch.object(qc, "_lims_completion_frozen", return_value=False), \
         mock.patch.object(QS, "make_ssh_hook", return_value=mock.Mock()), \
         mock.patch.object(qc, "SSHHook"):
        with pytest.raises(ValueError, match="Report.zip"):
            qc.submit_wgs_report_to_lims_task_fn(ti=_ti())


def test_freeze_cp_failure_raises_not_skips():
    # A failed cp during the freeze must raise ValueError, not AirflowSkipException.
    # A green skip would hide a broken copy path for the whole test period — the freeze's
    # entire justification is that the copy exercises the real path against production.
    def fake_upload_cp_fail(**kw):
        # upload_report_to_lims returns this shape when the cp fails (exit 3 / "cp failed: ...").
        # Crucially: no "dry_run" key, no "api_command" key.
        return {"uploaded": False, "message": "cp failed: No such file or directory"}

    import utils.queue_submission  # noqa: F401
    QS = sys.modules["utils.queue_submission"]

    def fake_run_remote(_hook, cmd, timeout=60):
        return (ZIP + "\n", 0)  # find succeeds; upload is mocked separately

    with mock.patch.object(qc, "run_remote", side_effect=fake_run_remote), \
         mock.patch.object(qc, "upload_report_to_lims", fake_upload_cp_fail), \
         mock.patch.object(qc, "_lims_completion_frozen", return_value=True), \
         mock.patch.object(QS, "make_ssh_hook", return_value=mock.Mock()), \
         mock.patch.object(qc, "SSHHook"):
        with pytest.raises(ValueError, match="dry-run cp failed"):
            qc.submit_wgs_report_to_lims_task_fn(ti=_ti())


def test_api_command_pushed_to_xcom_on_success_and_failure():
    # The masked curl command must be pushed to XCom BEFORE the uploaded check so an operator
    # can re-run it by hand to verify whether a rejected LIMS call actually completed the order.
    MASKED_CMD = "curl -sk ... -H 'x-api-key: ***' ..."

    def fake_upload_success(**kw):
        return {"uploaded": True, "message": "OK", "api_command": MASKED_CMD}

    def fake_upload_fail(**kw):
        return {"uploaded": False, "message": "LIMS rejected", "api_command": MASKED_CMD}

    # Success path: XCom push happens
    ti_ok = _ti()
    result, _ = _run(ti_ok)
    # _run uses fake_upload that returns {"uploaded": True, "message": "OK"} with no api_command,
    # so xcom_push should NOT be called (no api_command in the stub return).
    ti_ok.xcom_push.assert_not_called()

    # Now test with an api_command present — use a dedicated mock that includes it.
    import utils.queue_submission  # noqa: F401
    QS = sys.modules["utils.queue_submission"]

    def fake_run_remote(_hook, cmd, timeout=60):
        if "getAnalysisListOrd" in cmd:
            return (json.dumps({"data": [{"appCode": "WGR", "ordNo": "AN1"}], "error": None}), 0)
        return (ZIP + "\n", 0)

    ti_with_cmd = _ti()
    with mock.patch.object(qc, "run_remote", side_effect=fake_run_remote), \
         mock.patch.object(qc, "upload_report_to_lims", fake_upload_success), \
         mock.patch.object(qc, "_lims_completion_frozen", return_value=False), \
         mock.patch.object(QS, "make_ssh_hook", return_value=mock.Mock()), \
         mock.patch.object(qc, "SSHHook"):
        qc.submit_wgs_report_to_lims_task_fn(ti=ti_with_cmd)
    ti_with_cmd.xcom_push.assert_called_once_with(key="lims_api_command", value=MASKED_CMD)

    # Failure path: XCom push still happens BEFORE the ValueError is raised.
    ti_fail = _ti()
    with mock.patch.object(qc, "run_remote", side_effect=fake_run_remote), \
         mock.patch.object(qc, "upload_report_to_lims", fake_upload_fail), \
         mock.patch.object(qc, "_lims_completion_frozen", return_value=False), \
         mock.patch.object(QS, "make_ssh_hook", return_value=mock.Mock()), \
         mock.patch.object(qc, "SSHHook"):
        with pytest.raises(ValueError, match="LIMS rejected"):
            qc.submit_wgs_report_to_lims_task_fn(ti=ti_fail)
    ti_fail.xcom_push.assert_called_once_with(key="lims_api_command", value=MASKED_CMD)


def test_absent_order_skips_first_attempt_but_fails_on_retry():
    from airflow.exceptions import AirflowSkipException
    # First attempt: benign (already completed elsewhere, or not yet ready) -> skip.
    with pytest.raises(AirflowSkipException, match="analysis wait list"):
        _run(_ti(try_number=1), in_list_ord="SOMEONE_ELSE")
    # Retry: still absent means it was never submitted -> fail loudly, don't skip silently.
    with pytest.raises(RuntimeError, match="not in the LIMS analysis wait list"):
        _run(_ti(try_number=5), in_list_ord="SOMEONE_ELSE")
