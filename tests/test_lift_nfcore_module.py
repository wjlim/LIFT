"""Fast unit tests for the nf-core LIFT module — SGE/SSH/DB mocked, no cluster.

Run:  python3 -m pytest -q tests/test_lift_nfcore_module.py
Guards the submit/monitor contract + the flex_seq branch wiring (applion_type -> pipeline,
samplesheet formats, low.q head, LIMS MultiQC filename, kaiju disabled).
"""
from __future__ import annotations

import json
import sys
from pathlib import Path
from unittest import mock

_REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(_REPO / "plugins"))

import lift_nfcore_common as nfc  # noqa: E402
import utils.queue_submission  # noqa: E402  (register submodule in sys.modules)

# plugins/utils/__init__.py rebinds `utils.queue_submission` to the FUNCTION (shadows the
# submodule), so patch.object on the real module object grabbed from sys.modules.
QS = sys.modules["utils.queue_submission"]

CFG = {
    "pipeline": "rnaseq", "revision": "3.14.0", "profile": "singularity",
    "nextflow_opts": ["-resume"], "params": {"pseudo_aligner": "salmon"},
}


def test_resolve_pipeline_list():
    # resolve_pipeline_list is the mapping source for the single dynamically-mapped chain:
    # one {pipeline} dict for a supported applion_type, or [] (→ whole chain skipped).
    cases = {
        "Transcriptome Resequencing": [{"pipeline": "rnaseq"}],
        "Metagenome Shotgun Sequencing": [{"pipeline": "taxprofiler"}],
        "Whole Genome Sequencing": [],
        "": [],
    }
    for applion_type, expected in cases.items():
        with mock.patch.object(nfc, "get_applion_type", return_value=applion_type):
            assert nfc.resolve_pipeline_list(ti=mock.Mock()) == expected


def test_head_script_offline_foreground():
    s = nfc.build_head_script("rnaseq", "AN1", CFG)
    assert "nextflow run" in s
    assert "submit-head.sh" not in s and "qsub" not in s   # foreground head, not a launcher
    assert "NXF_OFFLINE='true'" in s
    assert "conda activate nf_lift" in s
    assert "/data/shared/Tools/nfcore_offline/pipelines/rnaseq-3.14.0" in s
    assert "conf/hpc_sge.config" in s
    assert "process.scratch = false" in s and "-c lift_override.config" in s
    # cleanup=true removes the huge NXF_WORK dir on successful completion (no 100s-of-GB leftovers)
    assert "cleanup = true" in s
    assert "-profile singularity" in s
    assert "--outdir" in s and "/AN1/lift_results" in s


def test_rnaseq_uses_genome_params_file():
    cfg = nfc.load_pipeline_config("rnaseq")
    assert cfg["params_file"].endswith("grch38_local.params.yaml")
    # params_file mode: curated genome params-file as base + per-order --input CLI override,
    # and NO rendered local params.yaml heredoc.
    s = nfc.build_head_script("rnaseq", "AN1", cfg, input_path="/d/sheet.csv")
    assert '-params-file "/data/shared/Tools/nfcore_offline/genomes/GRCh38/grch38_local.params.yaml"' in s
    assert '--input "/d/sheet.csv"' in s
    assert "cat > params.yaml" not in s and "<<'PARAMS'" not in s
    # images/genomes come from the image store, not /trinity
    assert "/data/shared/Tools/nfcore_offline/singularity" in s
    # --skip_biotype_qc must reach the CLI (subread featureCounts can't find gene_biotype in the
    # local GTF). It rides in nextflow_opts because params_file mode ignores top-level cfg keys.
    assert "--skip_biotype_qc" in s
    # --save_reference false overrides the params-file so the huge reference genome + index is NOT
    # copied into lift_results/genome/ (useless bloat in the deliverable).
    assert "--save_reference false" in s


def test_samplesheet_formats():
    rows = [
        {"sample_id": "S1", "fq1": "/a/1.fq.gz", "fq2": "/a/2.fq.gz"},
        {"sample_id": "S2", "fq1": "/b/1.fq.gz", "fq2": ""},          # single-end
        {"sample_id": "", "fq1": "/c/1.fq.gz", "fq2": ""},            # dropped (no sample)
    ]
    assert nfc._samplesheet_rows("rnaseq", rows) == [
        ["S1", "/a/1.fq.gz", "/a/2.fq.gz", "auto"],
        ["S2", "/b/1.fq.gz", "", "auto"],
    ]
    assert nfc._samplesheet_rows("taxprofiler", rows) == [
        ["S1", "S1", "ILLUMINA", "/a/1.fq.gz", "/a/2.fq.gz", ""],
        ["S2", "S2", "ILLUMINA", "/b/1.fq.gz", "", ""],
    ]


def test_submit_head_low_q_and_input_injection():
    captured = {}

    def fake_qs(*, bash_path, qname, num_slots, job_name, **ctx):
        captured.update(qname=qname, slots=num_slots, job=job_name)
        with open(bash_path) as f:
            captured["script"] = f.read()
        return "999"

    ti = mock.Mock()
    ti.try_number = 3
    ti.xcom_pull.side_effect = lambda task_ids=None, key=None: (
        {"order_id": "AN1"} if task_ids == "prepare" else None
    )
    with mock.patch.object(nfc, "load_pipeline_config", return_value=CFG), \
         mock.patch.object(nfc, "_qdel_stale_heads"), \
         mock.patch.object(QS, "queue_submission", fake_qs):
        nfc.submit_head("rnaseq", ti=ti)

    assert captured["qname"] == "low.q" and captured["slots"] == 1
    # SGE job name stays stable across attempts (so _qdel_stale_heads can find orphans)...
    assert captured["job"] == "nfc_rnaseq_AN1"
    # ...but the Nextflow run -name is per-attempt (try_number) so a retry doesn't collide with the
    # workspace's .nextflow/history ("Run name ... has been already used").
    assert '-name "nfc_rnaseq_AN1_t3"' in captured["script"]
    # samplesheet path is reconstructed deterministically (not XCom-pulled) and injected as --input
    assert nfc._samplesheet_remote_path("AN1", "rnaseq") in captured["script"]
    assert captured["script"].count("/AN1/lift_rnaseq_samplesheet.csv") >= 1


def test_qdel_stale_heads_kills_orphan():
    """A live prior head for this order is found by exact name, qdel'd, then drained."""
    calls = []

    def fake_run_remote(hook, command, timeout=60, client=None):
        calls.append(command)
        if command.startswith("qstat -r"):
            return ("7563071\n", 0)        # one matching head id
        if command.startswith("qdel"):
            return ("", 0)
        return ("", 1)                     # qstat -j drain check -> gone

    hook = mock.MagicMock()
    with mock.patch.object(QS, "make_ssh_hook", return_value=hook), \
         mock.patch.object(QS, "run_remote", side_effect=fake_run_remote):
        nfc._qdel_stale_heads("rnaseq", "AN1")

    assert any(c.startswith("qstat -r") and "nfc_rnaseq_AN1" in c for c in calls)
    assert any(c.startswith("qdel 7563071") for c in calls)


def test_qdel_stale_heads_noop_when_none():
    """No matching head in the queue -> no qdel issued."""
    def fake_run_remote(hook, command, timeout=60, client=None):
        return ("", 0)                     # qstat -r find returns nothing

    hook = mock.MagicMock()
    with mock.patch.object(QS, "make_ssh_hook", return_value=hook), \
         mock.patch.object(QS, "run_remote", side_effect=fake_run_remote) as rr:
        nfc._qdel_stale_heads("rnaseq", "AN1")

    assert not any(call.args[1].startswith("qdel") for call in rr.call_args_list)


def test_zip_command():
    ti = mock.Mock()
    ti.xcom_pull.return_value = {"order_id": "AN1"}
    with mock.patch.object(QS, "run_remote", return_value=("", 0)) as rr, \
         mock.patch("airflow.providers.ssh.hooks.ssh.SSHHook"):
        path = nfc.zip_results("rnaseq", ti=ti)
    assert "zip -r lift_results_AN1.zip lift_results" in rr.call_args.args[1]
    assert path.endswith("/AN1/lift_results_AN1.zip")


def test_multiqc_lims_filename():
    ti = mock.Mock()
    ti.xcom_pull.return_value = {"order_id": "AN1"}
    dag = mock.Mock()
    dag.dag_id = "flex_seq_delivery"
    captured = {}

    def fake_upload(**kw):
        captured.update(kw)
        return {"uploaded": True, "message": "OK"}

    html = "/r/AN1/lift_results/multiqc/star_salmon/multiqc_report.html"

    # find -> the html; getAnalysisListOrd pre-check -> AN1 present in the analysis wait list.
    def fake_run_remote(_hook, cmd, timeout=60):
        if "getAnalysisListOrd" in cmd:
            return (json.dumps({"data": [{"appCode": "ROL", "ordNo": "AN1"}], "error": None}), 0)
        return (html, 0)  # find

    # Two distinct hooks: the report is LOCATED on ssh_remote_server (make_ssh_hook), but only the
    # cp/upload runs on report_transfer_server (SSHHook(report_transfer_server)).
    find_hook = mock.Mock(name="find_hook")  # ssh_remote_server
    with mock.patch.object(QS, "run_remote", side_effect=fake_run_remote) as rr, \
         mock.patch.object(QS, "make_ssh_hook", return_value=find_hook), \
         mock.patch("airflow.providers.ssh.hooks.ssh.SSHHook") as SSHHook, \
         mock.patch("sample_report.upload_report_to_lims", fake_upload):
        nfc.submit_multiqc_to_lims("rnaseq", ti=ti, dag=dag)

    # createAnalysisWork is not idempotent, so the order is pre-checked against getAnalysisListOrd
    # before the POST; AN1 is in the list here, so the upload proceeds.
    assert any("getAnalysisListOrd" in c.args[1] for c in rr.call_args_list)

    # The report lookup must recurse under multiqc/ (rnaseq nests it under star_salmon/,
    # taxprofiler puts it directly under multiqc/) and match either nf-core filename.
    find_cmd = rr.call_args_list[0].args[1]
    assert find_cmd.startswith("find ") and "/multiqc -type f" in find_cmd
    assert "-name 'multiqc_report.html'" in find_cmd and "-name 'multiqc.html'" in find_cmd
    assert "star_salmon" not in find_cmd  # no hardcoded aligner subdir — recursion handles it

    # Only the report-file copy needs lims02: the find runs on ssh_remote_server (find_hook),
    # while cp/upload gets the report_transfer_server hook (SSHHook return value).
    report_hook = SSHHook.return_value
    assert rr.call_args_list[0].args[0] is find_hook  # locate -> ssh_remote_server
    assert captured["ssh_hook"] is report_hook  # cp/upload -> report_transfer_server

    assert captured["dest_filename"] == "AN1.flex_seq_delivery.lift.multiqc.html"
    assert captured["report_path"] == html
    # LIMS API quirk: file is copied to /data/Reports but the API path uses the
    # /data/lims3_data_real/bi/Reports mount (the LIMS backend's view of the same file).
    assert captured["lims_report_dir"] == "/data/Reports"
    assert captured["lims_api_file_dir"] == "/data/lims3_data_real/bi/Reports"
    # createAnalysisWork registers the HTML report as the viewer URL under urlFilePath (the new
    # endpoint that merged uploadAnalysisWorkReport{,Url}), not the legacy "filePath" key.
    assert captured["file_path_field"] == "urlFilePath"
    assert captured["lims_api_url"].endswith("/createAnalysisWork")


def test_multiqc_lims_skips_when_order_absent_on_first_attempt():
    # createAnalysisWork is NOT idempotent: once it succeeds the order leaves the analysis wait
    # list. On the FIRST attempt (try_number == 1), an absent order is benign (already
    # registered/completed elsewhere, or not yet ready) -> SKIP (not re-POST).
    from airflow.exceptions import AirflowSkipException

    ti = mock.Mock()
    ti.xcom_pull.return_value = {"order_id": "AN9"}
    ti.try_number = 1
    dag = mock.Mock()
    dag.dag_id = "flex_seq_delivery"

    called = {"upload": False}

    def fake_upload(**kw):
        called["upload"] = True
        return {"uploaded": True, "message": "OK"}

    html = "/r/AN9/lift_results/multiqc/multiqc_report.html"

    def fake_run_remote(_hook, cmd, timeout=60):
        if "getAnalysisListOrd" in cmd:
            # AN9 absent from the wait list.
            return (json.dumps({"data": [{"appCode": "ROL", "ordNo": "OTHER"}], "error": None}), 0)
        return (html, 0)  # find

    with mock.patch.object(QS, "run_remote", side_effect=fake_run_remote), \
         mock.patch.object(QS, "make_ssh_hook", return_value=mock.Mock()), \
         mock.patch("airflow.providers.ssh.hooks.ssh.SSHHook"), \
         mock.patch("sample_report.upload_report_to_lims", fake_upload):
        try:
            nfc.submit_multiqc_to_lims("rnaseq", ti=ti, dag=dag)
            assert False, "expected AirflowSkipException when order absent on first attempt"
        except AirflowSkipException:
            pass

    assert called["upload"] is False  # pre-check short-circuited before the POST


def test_multiqc_lims_fails_when_order_absent_on_retry():
    # On a RETRY (try_number > 1), an order still absent from the analysis wait list means the
    # report was never submitted and the order isn't submittable — FAIL loudly instead of silently
    # skipping (regression guard for AN00000032, which skipped on attempt 5).
    ti = mock.Mock()
    ti.xcom_pull.return_value = {"order_id": "AN9"}
    ti.try_number = 5
    dag = mock.Mock()
    dag.dag_id = "flex_seq_delivery"

    called = {"upload": False}

    def fake_upload(**kw):
        called["upload"] = True
        return {"uploaded": True, "message": "OK"}

    html = "/r/AN9/lift_results/multiqc/multiqc_report.html"

    def fake_run_remote(_hook, cmd, timeout=60):
        if "getAnalysisListOrd" in cmd:
            return (json.dumps({"data": [{"appCode": "ROL", "ordNo": "OTHER"}], "error": None}), 0)
        return (html, 0)  # find

    with mock.patch.object(QS, "run_remote", side_effect=fake_run_remote), \
         mock.patch.object(QS, "make_ssh_hook", return_value=mock.Mock()), \
         mock.patch("airflow.providers.ssh.hooks.ssh.SSHHook"), \
         mock.patch("sample_report.upload_report_to_lims", fake_upload):
        try:
            nfc.submit_multiqc_to_lims("rnaseq", ti=ti, dag=dag)
            assert False, "expected RuntimeError when order absent on a retry"
        except RuntimeError as e:
            assert "not in the LIMS analysis wait list" in str(e)

    assert called["upload"] is False  # never re-POSTs


def test_multiqc_lims_precheck_failure_fails_open_on_first_attempt():
    # A broken getAnalysisListOrd on the FIRST attempt (try_number == 1) must NOT block a
    # legitimate first submission: there is no prior POST to double up, so it fails OPEN and the
    # authoritative createAnalysisWork POST still runs.
    ti = mock.Mock()
    ti.xcom_pull.return_value = {"order_id": "AN7"}
    ti.try_number = 1
    dag = mock.Mock()
    dag.dag_id = "flex_seq_delivery"

    called = {"upload": False}

    def fake_upload(**kw):
        called["upload"] = True
        return {"uploaded": True, "message": "OK"}

    html = "/r/AN7/lift_results/multiqc/multiqc_report.html"

    def fake_run_remote(_hook, cmd, timeout=60):
        if "getAnalysisListOrd" in cmd:
            return ("gateway timeout", 1)  # curl failed -> pre-check returns None
        return (html, 0)  # find

    with mock.patch.object(QS, "run_remote", side_effect=fake_run_remote), \
         mock.patch.object(QS, "make_ssh_hook", return_value=mock.Mock()), \
         mock.patch("airflow.providers.ssh.hooks.ssh.SSHHook"), \
         mock.patch("sample_report.upload_report_to_lims", fake_upload):
        nfc.submit_multiqc_to_lims("rnaseq", ti=ti, dag=dag)

    assert called["upload"] is True  # first-attempt pre-check failure does not block the POST


def test_multiqc_lims_precheck_failure_fails_task_on_retry():
    # A broken getAnalysisListOrd on a RETRY (try_number > 1) means we cannot verify whether a
    # prior createAnalysisWork already succeeded — fail the task (which fails the DAG once retries
    # are exhausted) rather than blindly re-POST the non-idempotent call and risk a double submit.
    ti = mock.Mock()
    ti.xcom_pull.return_value = {"order_id": "AN7"}
    ti.try_number = 2
    dag = mock.Mock()
    dag.dag_id = "flex_seq_delivery"

    called = {"upload": False}

    def fake_upload(**kw):
        called["upload"] = True
        return {"uploaded": True, "message": "OK"}

    html = "/r/AN7/lift_results/multiqc/multiqc_report.html"

    def fake_run_remote(_hook, cmd, timeout=60):
        if "getAnalysisListOrd" in cmd:
            return ("gateway timeout", 1)  # curl failed -> pre-check returns None
        return (html, 0)  # find

    with mock.patch.object(QS, "run_remote", side_effect=fake_run_remote), \
         mock.patch.object(QS, "make_ssh_hook", return_value=mock.Mock()), \
         mock.patch("airflow.providers.ssh.hooks.ssh.SSHHook"), \
         mock.patch("sample_report.upload_report_to_lims", fake_upload):
        try:
            nfc.submit_multiqc_to_lims("rnaseq", ti=ti, dag=dag)
            assert False, "expected RuntimeError when getAnalysisListOrd fails on a retry"
        except RuntimeError as e:
            assert "getAnalysisListOrd pre-check failed" in str(e)

    assert called["upload"] is False  # never re-POSTs when the pre-check can't verify state


def test_multiqc_lims_skips_ci_order():
    # CI orders must never reach the real LIMS upload API (mirrors the QC path guard), so the
    # flex_seq integration test never POSTs a fake order to LIMS.
    from airflow.exceptions import AirflowSkipException

    ti = mock.Mock()
    ti.xcom_pull.return_value = {"order_id": "CI_FLEXSEQ_414"}
    dag = mock.Mock()
    dag.dag_id = "flex_seq_delivery"

    called = {"upload": False}

    def fake_upload(**kw):
        called["upload"] = True
        return {"uploaded": True, "message": "OK"}

    with mock.patch.object(QS, "run_remote", return_value=("x", 0)), \
         mock.patch("airflow.providers.ssh.hooks.ssh.SSHHook"), \
         mock.patch("sample_report.upload_report_to_lims", fake_upload):
        try:
            nfc.submit_multiqc_to_lims("rnaseq", ti=ti, dag=dag)
            assert False, "expected AirflowSkipException for CI order"
        except AirflowSkipException:
            pass
    assert called["upload"] is False  # never touched LIMS


def test_multiqc_report_path_aligner_subdir():
    # rnaseq nests the MultiQC report under the aligner subdir (star_salmon); taxprofiler and the
    # bare/unknown case write it directly under multiqc/.
    assert nfc.multiqc_report_path("AN1", "rnaseq").endswith(
        "/AN1/lift_results/multiqc/star_salmon/multiqc_report.html"
    )
    assert nfc.multiqc_report_path("AN1", "taxprofiler").endswith(
        "/AN1/lift_results/multiqc/multiqc_report.html"
    )
    assert nfc.multiqc_report_path("AN1").endswith("/AN1/lift_results/multiqc/multiqc_report.html")


def test_real_configs_load_and_kaiju_disabled():
    for p in ("rnaseq", "taxprofiler"):
        cfg = nfc.load_pipeline_config(p)
        assert cfg["revision"] and cfg["revision"].lower() not in {"main", "master", "dev"}
    assert nfc.load_pipeline_config("taxprofiler")["params"]["run_kaiju"] is False


def _run_head_ctx():
    ti = mock.Mock()
    ti.try_number = 1
    ti.xcom_pull.return_value = {"order_id": "AN1"}
    dag = mock.Mock(); dag.dag_id = "flex_seq_delivery"
    dag_run = mock.Mock(); dag_run.run_id = "r1"
    return dict(ti=ti, dag=dag, dag_run=dag_run, params={"order_id": "AN1"})


def test_run_head_success():
    # run_head reuses ONE keepalive'd client across the poll loop (client= kwarg).
    def fake_run_remote(hook, cmd, timeout=60, client=None):
        if "qstat -u" in cmd:
            return ("__GONE__", 0)  # sge_job_state poke: head gone from queue
        if cmd.startswith("cat "):
            return ("... Pipeline completed successfully", 0)
        return ("", 0)

    with mock.patch.object(nfc, "submit_head", return_value="999"), \
         mock.patch.object(QS, "get_workspace_path", return_value="/ws"), \
         mock.patch.object(QS, "make_ssh_hook", return_value=mock.Mock()), \
         mock.patch.object(QS, "run_remote", side_effect=fake_run_remote), \
         mock.patch.object(QS, "watch_sge_job", return_value="999"):
        assert nfc.run_head("rnaseq", **_run_head_ctx()) == "999"


def test_run_head_raises_when_nextflow_not_successful():
    import pytest

    def fake_run_remote(hook, cmd, timeout=60, client=None):
        if "qstat -u" in cmd:
            return ("__GONE__", 0)
        if cmd.startswith("cat "):
            return ("ERROR ~ Pipeline completed with errors", 0)  # no success line -> retry
        return ("", 0)

    with mock.patch.object(nfc, "submit_head", return_value="999"), \
         mock.patch.object(QS, "get_workspace_path", return_value="/ws"), \
         mock.patch.object(QS, "make_ssh_hook", return_value=mock.Mock()), \
         mock.patch.object(QS, "run_remote", side_effect=fake_run_remote), \
         mock.patch.object(QS, "watch_sge_job", return_value="999"):
        with pytest.raises(RuntimeError, match="did not report success"):
            nfc.run_head("rnaseq", **_run_head_ctx())


def test_branch_revision_rejected(tmp_path):
    import pytest
    cfg_dir = tmp_path / "nf-core_configs"
    cfg_dir.mkdir()
    (cfg_dir / "rnaseq.yaml").write_text("pipeline: rnaseq\nrevision: main\n")
    with mock.patch.object(nfc, "CONFIG_DIR", str(cfg_dir)):
        with pytest.raises(ValueError, match="branch"):
            nfc.load_pipeline_config("rnaseq")


# --- watch_sge_job: qstat + self-reported rc-file (replaces the slow qacct DB read) ---
# The SGE head/monitor contract: after `qstat -j` shows the job gone, the job's exit code
# is read from the wrapper's <tmp_base>/.sge_rc/<job_id>.rc, NOT qacct. qacct is only a
# fallback when the rc file is missing. Guards against silently regressing to qacct.
def _watch(rc_out, rc_exit, qacct=("", 1)):
    """Run watch_sge_job with run_remote mocked; return (raised, used_qacct_fallback)."""
    saw = {"qacct": False}

    def fake_run_remote(hook, cmd, timeout=60, client=None):
        if "qstat -u" in cmd:
            return ("__GONE__", 0)  # sge_job_state poke: job already left the queue
        if cmd.startswith("cat ") and ".rc" in cmd:
            return (rc_out, rc_exit)
        if "qacct -j" in cmd:
            saw["qacct"] = True
            return qacct
        return ("", 0)  # rm -f etc.

    raised = False
    with mock.patch.object(QS, "run_remote", side_effect=fake_run_remote), \
         mock.patch.object(QS, "make_ssh_hook", return_value=mock.Mock()), \
         mock.patch.object(QS, "get_remote_tmp_base", return_value="/tmp/base"), \
         mock.patch.object(QS.time, "sleep"):
        try:
            QS.watch_sge_job(job_id="123", poll_interval=1, ti=mock.Mock())
        except RuntimeError:
            raised = True
    return raised, saw["qacct"]


def test_watch_sge_job_rc_file_success_no_qacct():
    raised, used_qacct = _watch("0", 0)
    assert raised is False          # rc=0 → clean
    assert used_qacct is False      # rc file present → qacct never consulted


def test_watch_sge_job_rc_file_nonzero_raises_without_qacct():
    raised, used_qacct = _watch("1", 0)
    assert raised is True           # rc=1 → failure surfaced
    assert used_qacct is False      # decided from the rc file alone


def test_watch_sge_job_falls_back_to_qacct_when_rc_missing():
    # rc file absent (SGE-killed before wrapper trailer) → qacct fallback; exit_status 2 → raise
    raised, used_qacct = _watch("", 1, qacct=("exit_status 2\nfailed 0\n", 0))
    assert used_qacct is True
    assert raised is True


def test_queue_submission_qsubs_rc_wrapper(tmp_path):
    # queue_submission must qsub a thin wrapper (…​.wrap.sh) that records $JOB_ID.rc,
    # not the user script directly — that's what makes the rc-file monitor path work.
    script = tmp_path / "job.sh"
    script.write_text("#!/bin/bash\necho hi\n")
    seen = []

    def fake_run_remote(hook, cmd, timeout=60, client=None):
        seen.append(cmd)
        if cmd.startswith("qsub "):
            return ("Your job 555 (\"j\") has been submitted", 0)
        return ("", 0)

    ti = mock.Mock(); ti.task_id = "nfcore_run"
    dag = mock.Mock(); dag.dag_id = "flex_seq_delivery"
    dag_run = mock.Mock(); dag_run.run_id = "r1"
    with mock.patch.object(QS, "run_remote", side_effect=fake_run_remote), \
         mock.patch.object(QS, "make_ssh_hook", return_value=mock.Mock()), \
         mock.patch.object(QS, "get_remote_tmp_base", return_value="/tmp/base"), \
         mock.patch.object(QS, "get_workspace_path", return_value="/ws"):
        job_id = QS.queue_submission(bash_path=str(script), ti=ti, dag=dag, dag_run=dag_run)

    assert job_id == "555"
    qsub = next(c for c in seen if c.startswith("qsub "))
    assert qsub.rstrip().endswith("nfcore_run.wrap.sh")          # qsub targets the wrapper, not job.sh
    setup = next(c for c in seen if "wrap.sh" in c and "base64 -d" in c)
    assert "nfcore_run.wrap.sh" in setup                          # wrapper written during the setup round-trip


# --- SGE zombie / stuck-state detection ('au' unreachable, 'Eqw' error) ----------------------
# When a head's compute node goes unreachable the SGE job lingers in the queue as 'au'
# (alarm+unreachable) or 'Eqw' — qstat keeps listing it though the process is dead. The monitor
# MUST detect the state and fail fast (reap + let Airflow retry) instead of polling forever.
import pytest  # noqa: E402


@pytest.mark.parametrize("states,stuck", [
    ("r", False), ("t", False), ("qw", False), ("hqw", False), ("s", False), ("S", False),
    ("dr", False), ("dRr", False), ("", False),
    ("au", True), ("Eqw", True), ("au,au", True), ("Eqw,qw", True),
    ("au,r", False),  # one slot still running -> progressing, not a zombie
])
def test_sge_state_is_stuck(states, stuck):
    assert QS.sge_state_is_stuck(states) is stuck


def test_sge_job_state_classifies_present_gone_error():
    def rr(token):
        return lambda hook, cmd, timeout=60, client=None: (token, 0)
    with mock.patch.object(QS, "run_remote", side_effect=rr("au")):
        assert QS.sge_job_state(mock.Mock(), "555") == ("present", "au")
    with mock.patch.object(QS, "run_remote", side_effect=rr("__GONE__")):
        assert QS.sge_job_state(mock.Mock(), "555") == ("gone", "")
    with mock.patch.object(QS, "run_remote", side_effect=rr("__QSTAT_ERR__")):
        assert QS.sge_job_state(mock.Mock(), "555") == ("error", "")


def test_run_head_reaps_zombie_and_raises():
    # A head stuck in 'au' past the grace window is qdel -f'd and fails (so Airflow retries with
    # -resume) rather than being monitored forever. With grace==poll(120), one stuck poll trips it.
    seen = []

    def fake_run_remote(hook, cmd, timeout=60, client=None):
        seen.append(cmd)
        if "qstat -u" in cmd:
            return ("au", 0)          # sge_job_state poke -> present/au (zombie)
        return ("", 0)                # qdel -f, tail, etc.

    with mock.patch.object(nfc, "submit_head", return_value="999"), \
         mock.patch.object(nfc, "RUN_ZOMBIE_GRACE_S", 120), \
         mock.patch.object(QS, "get_workspace_path", return_value="/ws"), \
         mock.patch.object(QS, "make_ssh_hook", return_value=mock.Mock()), \
         mock.patch.object(QS, "run_remote", side_effect=fake_run_remote), \
         mock.patch("time.sleep"):
        with pytest.raises(RuntimeError, match="stuck in SGE state"):
            nfc.run_head("rnaseq", **_run_head_ctx())

    assert any(c.startswith("qdel -f 999") for c in seen)  # zombie was force-reaped


def test_watch_sge_job_reaps_zombie_and_raises():
    seen = []

    def fake_run_remote(hook, cmd, timeout=60, client=None):
        seen.append(cmd)
        if "qstat -u" in cmd:
            return ("au", 0)          # present/au forever
        return ("", 0)

    with mock.patch.object(QS, "SGE_STUCK_GRACE_SECONDS", 1), \
         mock.patch.object(QS, "run_remote", side_effect=fake_run_remote), \
         mock.patch.object(QS, "make_ssh_hook", return_value=mock.Mock()), \
         mock.patch.object(QS.time, "sleep"):
        with pytest.raises(RuntimeError, match="stuck in state"):
            QS.watch_sge_job(job_id="123", poll_interval=1, ti=mock.Mock())

    assert any(c.startswith("qdel -f 123") for c in seen)
