"""Fast unit tests for sample_report.upload_report_to_lims — SSH mocked, no cluster.

Guards the LIMS API quirk: the report file is copied to one path (/data/Reports) but the
API `filePath` must reference a DIFFERENT mount (/data/lims3_data_real/bi/Reports) that the
LIMS backend resolves for the same file.

Run:  python3 -m pytest -q tests/test_sample_report_upload.py
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

_REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(_REPO / "plugins"))

import sample_report  # noqa: E402


def test_upload_uses_separate_copy_and_api_paths():
    calls = []

    def fake_run_remote(_hook, cmd, timeout=120):
        calls.append(cmd)
        if cmd.strip().startswith("curl"):
            return (json.dumps({"data": {"result": "ok"}, "error": None}), 0)
        return ("", 0)  # cp

    result = sample_report.upload_report_to_lims(
        order_id="AN1",
        report_path="/shared/r/AN1/multiqc/multiqc_report.html",
        ssh_hook=object(),
        run_remote_fn=fake_run_remote,
        dest_filename="AN1.flex_seq_delivery.lift.multiqc.html",
        lims_report_dir="/data/Reports",
        lims_api_file_dir="/data/lims3_data_real/bi/Reports",
        url_api=True,
    )

    assert result["uploaded"] is True
    cp_cmd = next(c for c in calls if "cp '" in c)
    curl_cmd = next(c for c in calls if c.strip().startswith("curl"))
    # cp lands the file under the physical /data/Reports mount...
    assert "/data/Reports/AN1.flex_seq_delivery.lift.multiqc.html" in cp_cmd
    assert "/data/lims3_data_real" not in cp_cmd
    # ...and we do NOT mkdir the report dir: /data is root-owned, so `mkdir -p /data/Reports`
    # fails with EACCES. /data/Reports already exists (world-writable) on lims02, so a bare cp.
    assert "mkdir" not in cp_cmd
    # ...but the API filePath references the LIMS backend mount.
    assert "/data/lims3_data_real/bi/Reports/AN1.flex_seq_delivery.lift.multiqc.html" in curl_cmd


def test_create_analysis_work_uses_url_file_path_field():
    # createAnalysisWork registers the HTML MultiQC report as the viewer URL under "urlFilePath"
    # (not the legacy "filePath"); userId is forwarded as the analysis assignee when given.
    calls = []

    def fake_run_remote(_hook, cmd, timeout=120):
        calls.append(cmd)
        if cmd.strip().startswith("curl"):
            return (json.dumps({"data": {"result": "success"}, "error": None}), 0)
        return ("", 0)  # cp

    result = sample_report.upload_report_to_lims(
        order_id="AN3",
        report_path="/shared/r/AN3/multiqc/multiqc_report.html",
        ssh_hook=object(),
        run_remote_fn=fake_run_remote,
        dest_filename="AN3.flex_seq_delivery.lift.multiqc.html",
        lims_report_dir="/data/Reports",
        lims_api_file_dir="/data/lims3_data_real/bi/Reports",
        lims_api_url="https://api.example.com/api/private/ngsOrd/createAnalysisWork",
        url_api=True,
        file_path_field="urlFilePath",
        user_id="haesoo.lee",
    )

    assert result["uploaded"] is True
    curl_cmd = next(c for c in calls if c.strip().startswith("curl"))
    # The report path is sent under urlFilePath, with the LIMS backend mount view.
    payload = json.loads(curl_cmd.split("-d '", 1)[1].rsplit("'", 1)[0])
    assert payload["urlFilePath"] == "/data/lims3_data_real/bi/Reports/AN3.flex_seq_delivery.lift.multiqc.html"
    assert "filePath" not in payload
    assert payload["ordNo"] == "AN3"
    assert payload["userId"] == "haesoo.lee"


def test_api_file_dir_defaults_to_copy_dir():
    calls = []

    def fake_run_remote(_hook, cmd, timeout=120):
        calls.append(cmd)
        if cmd.strip().startswith("curl"):
            return (json.dumps({"Result": "Success"}), 0)
        return ("", 0)

    sample_report.upload_report_to_lims(
        order_id="AN2",
        report_path="/tmp/AN2.pdf",
        ssh_hook=object(),
        run_remote_fn=fake_run_remote,
        lims_report_dir="/data/Reports",
    )
    curl_cmd = next(c for c in calls if c.strip().startswith("curl"))
    # No lims_api_file_dir given -> filePath falls back to the copy dir.
    assert "/data/Reports/AN2.pdf" in curl_cmd


def test_upload_fails_when_report_dir_missing():
    # We never mkdir the report dir (/data is root-owned). Instead the cp step guards `test -d`
    # and exits 3 when the dir is missing; upload_report_to_lims must surface a clear error and
    # must NOT call the LIMS API.
    calls = []

    def fake_run_remote(_hook, cmd, timeout=120):
        calls.append(cmd)
        if cmd.strip().startswith("curl"):
            return (json.dumps({"data": {"result": "success"}, "error": None}), 0)
        return ("", 3)  # cp guard: report dir does not exist -> exit 3

    result = sample_report.upload_report_to_lims(
        order_id="AN1",
        report_path="/shared/r/AN1/multiqc/multiqc_report.html",
        ssh_hook=object(),
        run_remote_fn=fake_run_remote,
        dest_filename="AN1.flex_seq_delivery.lift.multiqc.html",
        lims_report_dir="/data/Reports",
        url_api=True,
        file_path_field="urlFilePath",
    )

    assert result["uploaded"] is False
    assert "report dir does not exist" in result["message"]
    assert "/data/Reports" in result["message"]
    # The cp command guards the dir first, and we never reach the LIMS API curl.
    assert any("test -d '/data/Reports'" in c or "[ ! -d '/data/Reports' ]" in c for c in calls)
    assert not any(c.strip().startswith("curl") for c in calls)


def test_order_in_analysis_list_membership():
    # getAnalysisListOrd returns every order on the Analysis List; membership is tested by ordNo.
    # By default we query ALL app codes ({"appCode": null}) — membership is app-code-agnostic — so
    # an nf-core order carrying a non-ROL app code (e.g. TRR for rnaseq) is still found. Present ->
    # True (POST needed), absent -> False (already done / not ready).
    def make_run_remote(rows):
        def _run(_hook, cmd, timeout=120):
            assert "getAnalysisListOrd" in cmd
            assert '"appCode": null' in cmd  # all app codes, not a fixed filter
            return (json.dumps({"data": rows, "error": None}), 0)
        return _run

    # Regression: a TRR (Transcriptome Resequencing) order used to be dropped by the old ["ROL"]
    # filter and skipped; with appCode=null it is correctly found.
    present = sample_report.order_in_analysis_list(
        "AN00000034", object(), make_run_remote([{"appCode": "TRR", "ordNo": "AN00000034"}]),
    )
    absent = sample_report.order_in_analysis_list(
        "AN00000034", object(), make_run_remote([{"appCode": "TRR", "ordNo": "OTHER"}]),
    )
    assert present is True
    assert absent is False


def test_order_in_analysis_list_explicit_app_code_still_filters():
    # Passing an explicit app_code preserves server-side filtering for callers that truly want it.
    def _run(_hook, cmd, timeout=120):
        assert '"appCode": ["ROL"]' in cmd
        return (json.dumps({"data": [{"appCode": "ROL", "ordNo": "AN1"}], "error": None}), 0)

    assert sample_report.order_in_analysis_list("AN1", object(), _run, app_code="ROL") is True


def test_order_in_analysis_list_inconclusive_returns_none():
    # Any failure to determine membership (curl error, unparseable body, API error field) -> None,
    # so the caller fails OPEN and lets the authoritative createAnalysisWork POST decide.
    def curl_failed(_hook, cmd, timeout=120):
        return ("gateway timeout", 1)

    def bad_json(_hook, cmd, timeout=120):
        return ("<html>502</html>", 0)

    def api_error(_hook, cmd, timeout=120):
        return (json.dumps({"data": None, "error": "boom"}), 0)

    assert sample_report.order_in_analysis_list("AN1", object(), curl_failed) is None
    assert sample_report.order_in_analysis_list("AN1", object(), bad_json) is None
    assert sample_report.order_in_analysis_list("AN1", object(), api_error) is None


def test_dry_run_copies_report_but_suppresses_api_call():
    # createAnalysisWork registers the report AND completes the order in one transaction, so the
    # completion freeze cannot suppress completion alone — it suppresses the whole call. The cp
    # must still run so paths/permissions/filenames are exercised against production for real.
    calls = []

    def fake_run_remote(_hook, cmd, timeout=120):
        calls.append(cmd)
        return ("", 0)

    result = sample_report.upload_report_to_lims(
        order_id="AN1",
        report_path="/shared/Analysis/Project/AN1/FINAL/202608_AN1_Report.zip",
        ssh_hook=object(),
        run_remote_fn=fake_run_remote,
        dest_filename="202608_AN1_Report.zip",
        lims_report_dir="/data/Reports",
        lims_api_file_dir="/data/lims3_data_real/bi/Reports",
        lims_api_url="https://api.example.com/api/private/ngsOrd/createAnalysisWork",
        lims_api_key="SECRETKEY",
        url_api=True,
        file_path_field="atchFilePath",
        dry_run=True,
    )

    assert result["uploaded"] is False
    assert result["dry_run"] is True
    # The copy DID happen...
    assert any("cp '" in c for c in calls)
    assert "/data/Reports/202608_AN1_Report.zip" in next(c for c in calls if "cp '" in c)
    # ...but no curl was ever issued, so no order was completed.
    assert not any(c.strip().startswith("curl") for c in calls)
    # The suppressed command is surfaced for auditing, with the api key masked.
    assert "createAnalysisWork" in result["api_command"]
    assert "atchFilePath" in result["api_command"]
    assert "/data/lims3_data_real/bi/Reports/202608_AN1_Report.zip" in result["api_command"]
    assert "SECRETKEY" not in result["api_command"]
    assert "***" in result["api_command"]
