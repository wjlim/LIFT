"""Run offline-staged nf-core pipelines (rnaseq, taxprofiler) as LIFT/Airflow tasks.

Built per the `adding-nfcore-pipeline-module` skill. The Nextflow HEAD process is submitted as
ONE SGE job on low.q via utils.queue_submission; that head job's lifecycle == the run's
lifecycle. Nextflow fans child task jobs out to bi.q (via the staged conf/hpc_sge.config).

Wired into dags/flex_seq_delivery_dag.py: after collect_fastq_deliverables, branch on the order's
applion_type_nm and run the matching pipeline, then submit the MultiQC report to LIMS and deliver
the zipped results to the customer over FTP.

Offline staging lives at LIFT_NFCORE_PIPELINE_STORE (default /trinity/home/bi2/projects/nf-core):
  <store>/conf/hpc_sge.config, <store>/singularity/, <store>/pipelines/<pipe>-<rev>/.
LIFT only RUNS offline; staging/download is the nf_core_offline repo's job.
"""
from __future__ import annotations

import base64
import csv
import io
import logging
import os
import tempfile
from datetime import timedelta
from typing import Any

import yaml

from utils.config import get_config_optional

logger = logging.getLogger(__name__)

# --- cluster paths (env-overridable via LIFT_NFCORE_*; never hardcode secrets) ---
# Two roots (both reachable only via ssh_remote_server):
#   PIPELINE_STORE  — the pipeline checkouts + conf/hpc_sge.config (cloned at /trinity).
#   IMAGE_STORE     — the Singularity images, genome refs, and Nextflow plugin home.
PIPELINE_STORE = get_config_optional(
    "nfcore", "pipeline_store", "/data/shared/Tools/nfcore_offline"
).strip()
STAGED_REPO_ROOT = get_config_optional(
    "nfcore", "staged_repo_root",
    "/data/shared/BI_Analysis/bi2/nf-core/resources/nf_core_offline",
).strip()
IMAGE_STORE = get_config_optional(
    "nfcore", "image_store", "/data/shared/Tools/nfcore_offline"
).strip()
CONDA_INIT = get_config_optional(
    "nfcore", "conda_init",
    "/data/shared/BI_Analysis/bi2/anaconda3/etc/profile.d/conda.sh",
).strip()
CONDA_ENV = get_config_optional("nfcore", "conda_env", "nf_lift").strip()
# Nextflow version (staged in <store>/.nextflow_home/framework). 25.10.6 satisfies both
# rnaseq-3.26.0 (>=25.04.0) and taxprofiler-2.0.1 (nf-schema 2.7.2 -> >=25.10.0); nf_lift's own
# nextflow is 25.04.7, so we select the staged 25.10.6 framework offline via NXF_VER.
NXF_VER = get_config_optional("nfcore", "nxf_ver", "25.10.6").strip()
RESULTS_BASE = get_config_optional(
    "nfcore", "results_base", "/data/shared/Analysis/Project"
).strip()
HEAD_QUEUE = get_config_optional("nfcore", "head_queue", "low.q").strip()
# The single `*_run` task blocks while monitoring the head; on error Airflow retries it (re-submit
# + -resume). Bound concurrency with a dedicated pool (create it in Airflow, then set
# LIFT_NFCORE_POOL) so multi-hour runs can't starve workers; defaults to the always-present pool.
RUN_RETRIES = int(get_config_optional("nfcore", "run_retries", "2").strip() or "2")
RUN_RETRY_DELAY_MIN = int(get_config_optional("nfcore", "run_retry_delay_min", "5").strip() or "5")
RUN_POOL = get_config_optional("nfcore", "pool", "default_pool").strip() or "default_pool"
# How long a head may sit in an error/unreachable SGE state ('Eqw', 'au', ...) before the monitor
# declares it a dead zombie, reaps it (qdel -f), and fails so Airflow retries with -resume.
RUN_ZOMBIE_GRACE_S = int(get_config_optional("nfcore", "run_zombie_grace_s", "600").strip() or "600")
# Hard per-attempt wall-clock ceiling on nfcore_run (Airflow execution_timeout). A backstop: even if
# an unforeseen SGE state slips past the zombie detector, the task can't monitor forever. Must exceed
# the longest expected pipeline runtime; override via LIFT_NFCORE_RUN_TIMEOUT_H.
RUN_TIMEOUT_H = int(get_config_optional("nfcore", "run_timeout_h", "48").strip() or "48")

CONFIG_DIR = os.path.join(os.path.dirname(__file__), "nf-core_configs")

# applion_type_nm (order_level_deliverables_info) -> pipeline
APPLION_TYPE_PIPELINE = {
    "Transcriptome Resequencing": "rnaseq",
    "Metagenome Shotgun Sequencing": "taxprofiler",
}
PIPELINES = tuple(dict.fromkeys(APPLION_TYPE_PIPELINE.values()))  # ("rnaseq", "taxprofiler")

# nf-core input samplesheet columns, per pipeline
SAMPLESHEET_HEADERS = {
    "rnaseq": ["sample", "fastq_1", "fastq_2", "strandedness"],
    "taxprofiler": ["sample", "run_accession", "instrument_platform", "fastq_1", "fastq_2", "fasta"],
}

_BRANCH_LIKE = {"main", "master", "dev", "develop", "latest", "head"}


# ---------------------------------------------------------------------------
# Order context / config
# ---------------------------------------------------------------------------
def _order_id(context: dict) -> str:
    """Order id from the upstream `prepare` task (flex_seq DAG), or DAG conf params (standalone)."""
    ti = context["ti"]
    data = ti.xcom_pull(task_ids="prepare") or {}
    oid = (data.get("order_id") or "").strip()
    if not oid:
        oid = ((context.get("params") or {}).get("order_id") or "").strip()
    if not oid:
        raise ValueError("nfcore: no order_id (prepare XCom or DAG params)")
    return oid


def load_pipeline_config(pipeline: str) -> dict:
    path = os.path.join(CONFIG_DIR, f"{pipeline}.yaml")
    with open(path) as f:
        cfg = yaml.safe_load(f) or {}
    rev = str(cfg.get("revision") or "").strip()
    if not rev:
        raise ValueError(f"{path}: 'revision' is required and must be pinned (offline cache key)")
    if rev.lower() in _BRANCH_LIKE:
        raise ValueError(
            f"{path}: revision must be a pinned release/tag/commit, not a moving branch ({rev!r})."
        )
    return cfg


def results_dir(order_id: str) -> str:
    return f"{RESULTS_BASE}/{order_id}/lift_results"


# nf-core/rnaseq nests the MultiQC report under the aligner subdir (multiqc/star_salmon/); other
# pipelines (taxprofiler) write it directly under multiqc/. Keep this in sync with the aligner.
_MULTIQC_ALIGNER_SUBDIR = {"rnaseq": "star_salmon"}


def multiqc_report_path(order_id: str, pipeline: str = "") -> str:
    """Deterministic cluster path of the order's MultiQC HTML. rnaseq writes it under the aligner
    subdir (multiqc/star_salmon/), taxprofiler directly under multiqc/ — so pass `pipeline` to get
    the right one. Runtime-robust callers should prefer a `find` (see submit_multiqc_to_lims)."""
    sub = _MULTIQC_ALIGNER_SUBDIR.get(pipeline)
    mid = f"multiqc/{sub}" if sub else "multiqc"
    return f"{results_dir(order_id)}/{mid}/multiqc_report.html"


def get_applion_type(context: dict) -> str:
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    from order_delivery_common import ORDER_LEVEL_DELIVERABLES_INFO_TABLE, _get_db_conn_id

    order_id = _order_id(context)
    hook = PostgresHook(postgres_conn_id=_get_db_conn_id())
    conn = hook.get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                f'SELECT applion_type_nm FROM "{ORDER_LEVEL_DELIVERABLES_INFO_TABLE}" WHERE order_id = %s',
                (order_id,),
            )
            row = cur.fetchone()
    finally:
        conn.close()
    return ((row[0] if row else "") or "").strip()


# ---------------------------------------------------------------------------
# Resolve: applion_type_nm -> which pipeline (or skip), as a mapping source
# ---------------------------------------------------------------------------
def resolve_pipeline_list(**context: Any) -> list[dict]:
    """Mapping source for the single nf-core chain: return ``[{"pipeline": <name>}]`` for the
    order's applion_type, or ``[]`` to skip. Each chain task ``.expand()``s over this list, so one
    element runs exactly one pipeline and an empty list marks the whole chain skipped — the DAG
    graph shows ONE chain no matter how many pipelines APPLION_TYPE_PIPELINE supports."""
    applion_type = get_applion_type(context)
    pipeline = APPLION_TYPE_PIPELINE.get(applion_type)
    if not pipeline:
        logger.info("nfcore_resolve: applion_type_nm=%r -> no nf-core pipeline; skip", applion_type)
        return []
    logger.info("nfcore_resolve: applion_type_nm=%r -> %s", applion_type, pipeline)
    return [{"pipeline": pipeline}]


def _samplesheet_remote_path(order_id: str, pipeline: str) -> str:
    """Deterministic cluster path of the per-order input samplesheet (written by build_samplesheet).
    Reconstructed (not XCom-pulled) so tasks in the mapped chain need no cross-task-index lookup."""
    return f"{RESULTS_BASE}/{order_id}/lift_{pipeline}_samplesheet.csv"


# ---------------------------------------------------------------------------
# Per-order input samplesheet (built from the order's resolved fastq rows)
# ---------------------------------------------------------------------------
def _samplesheet_rows(pipeline: str, rows: list[dict]) -> list[list[str]]:
    out: list[list[str]] = []
    for r in rows:
        sample = (r.get("sample_id") or "").strip()
        fq1 = (r.get("fq1") or "").strip()
        fq2 = (r.get("fq2") or "").strip()
        if not sample or not fq1:
            continue
        if pipeline == "rnaseq":
            out.append([sample, fq1, fq2, "auto"])
        elif pipeline == "taxprofiler":
            out.append([sample, sample, "ILLUMINA", fq1, fq2, ""])
    return out


def build_samplesheet(pipeline: str, **context: Any) -> str:
    """Build the nf-core input samplesheet from resolve_fastq_paths rows; write it to the order
    dir on shared storage (so SGE nodes can read it) and push the path to XCom."""
    from airflow.exceptions import AirflowSkipException
    from airflow.providers.ssh.hooks.ssh import SSHHook
    from utils.queue_submission import SGE_CONN_ID, run_remote

    ti = context["ti"]
    order_id = _order_id(context)
    rows = (ti.xcom_pull(task_ids="resolve_fastq_paths") or {}).get("sample_sheet_rows") or []
    data_rows = _samplesheet_rows(pipeline, rows)
    if not data_rows:
        raise AirflowSkipException(f"build_samplesheet: no usable fastq rows for {order_id}")

    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(SAMPLESHEET_HEADERS[pipeline])
    writer.writerows(data_rows)
    content = buf.getvalue()

    order_dir = f"{RESULTS_BASE}/{order_id}"
    remote_path = _samplesheet_remote_path(order_id, pipeline)
    payload = base64.b64encode(content.encode()).decode()
    hook = SSHHook(ssh_conn_id=SGE_CONN_ID)
    run_remote(hook, f"mkdir -p {order_dir}", timeout=60)
    run_remote(hook, f"echo {payload} | base64 -d > {remote_path}", timeout=60)
    logger.info("build_samplesheet: %s wrote %d samples -> %s", pipeline, len(data_rows), remote_path)
    ti.xcom_push(key="samplesheet", value=remote_path)
    return remote_path


# ---------------------------------------------------------------------------
# Head submit / monitor / verify
# ---------------------------------------------------------------------------
def build_head_script(
    pipeline: str, order_id: str, cfg: dict, *, input_path: str | None = None,
    params: dict | None = None, profile_override: str | None = None,
    run_name: str | None = None,
) -> str:
    """Bash for the Nextflow HEAD. This script IS the head (foreground `nextflow run`).

    Never delegate to a self-qsubbing launcher (e.g. submit-head.sh) — queue_submission must
    submit *this* script so the job it returns is the long-lived head we watch.

    Two ways to supply nf-core params (cfg):
      * `params_file:` — a curated cluster-side params file (e.g. the staged
        grch38_local.params.yaml genome set) used as the base `-params-file`; the per-order
        `input` samplesheet is then a CLI `--input` override (CLI > params-file in Nextflow).
      * `params:` — an inline dict rendered to a local params.yaml (with `input` merged in).
    """
    rev = cfg["revision"]
    profile = profile_override or cfg.get("profile", "singularity")  # cluster bits via -c hpc_sge.config
    nextflow_opts = " ".join(cfg.get("nextflow_opts", []))
    pipeline_dir = f"{PIPELINE_STORE}/pipelines/{pipeline}-{rev}"
    # Real production cluster config; we override only scratch=false below (Singularity 3.8 can't
    # bind the SGE node-local /tmp scratch — "destination doesn't exist in container").
    hpc_conf = f"{STAGED_REPO_ROOT}/conf/hpc_sge.config"
    outdir = results_dir(order_id)
    # Nextflow refuses to reuse a run -name recorded in the workspace's .nextflow/history, so on a
    # RETRY (same workspace) a fixed name fails with "Run name ... has been already used". Callers
    # pass a per-attempt name; default keeps the stable name for standalone/one-shot use.
    run_name = run_name or f"nfc_{pipeline}_{order_id}"
    params_file = (cfg.get("params_file") or "").strip()

    if params_file:
        params_block = ""
        params_arg = f'-params-file "{params_file}"'
        input_arg = f'--input "{input_path}"' if input_path else ""
    else:
        eff = dict(params if params is not None else (cfg.get("params") or {}))
        if input_path:
            eff["input"] = input_path
        params_yaml = yaml.safe_dump(eff, default_flow_style=False)
        params_block = f"cat > params.yaml <<'PARAMS'\n{params_yaml}PARAMS\n"
        params_arg = "-params-file params.yaml"
        input_arg = ""

    return f"""#!/usr/bin/env bash
set -euo pipefail
source {CONDA_INIT}
conda activate {CONDA_ENV}

# TLS: system CA bundle is missing on this cluster; point tools at conda's certifi.
SSL="$(python -c 'import certifi; print(certifi.where())' 2>/dev/null \
  || echo /data/shared/BI_Analysis/bi2/anaconda3/ssl/cacert.pem)"
export SSL_CERT_FILE="$SSL" CURL_CA_BUNDLE="$SSL" REQUESTS_CA_BUNDLE="$SSL" GIT_SSL_CAINFO="$SSL"

# OFFLINE — never touch the network at run time. Images/genomes/plugins live in IMAGE_STORE.
export NXF_OFFLINE='true'
export NXF_VER='{NXF_VER}'   # use the staged framework version (>= what the pipeline requires)
export NXF_SINGULARITY_CACHEDIR="{IMAGE_STORE}/singularity"
export NXF_HOME="{IMAGE_STORE}/.nextflow_home"
export NXF_WORK="{IMAGE_STORE}/work/{order_id}"

mkdir -p "{outdir}"
# lift_override.config — LIFT-policy Nextflow overrides layered on top of hpc_sge.config:
#  - process.scratch=false: Singularity 3.8 can't bind the SGE node-local /tmp scratch
#    ("destination doesn't exist in container"); run tasks in the shared work dir.
#  - cleanup=true: on SUCCESSFUL completion, delete the (huge, reproducible) Nextflow work dir
#    under NXF_WORK so orders don't leave hundreds of GB behind. Fires only on success, so a
#    failed run keeps its work dir for -resume/debugging (matches nfcore_clean_up skipping on
#    failure). nfcore_clean_up only removes the SGE head workspace, never NXF_WORK.
cat > lift_override.config <<'CFG'
process.scratch = false
cleanup = true
CFG
{params_block}
nextflow run "{pipeline_dir}" \
    -c "{hpc_conf}" \
    -c lift_override.config \
    -profile {profile} \
    -name "{run_name}" \
    {params_arg} \
    --outdir "{outdir}" \
    {input_arg} \
    {nextflow_opts}
echo "NEXTFLOW_EXIT=$?"
"""


def _qdel_stale_heads(pipeline: str, order_id: str, timeout: int = 120) -> None:
    """Kill any still-running Nextflow head from a PRIOR attempt of this order before submitting a
    fresh one, and wait for it to leave the queue.

    Why: when an attempt's Airflow task dies (lost SSH contact, worker restart, zombie reap) the SGE
    head keeps running and holds the Nextflow session lock in the shared workspace. A retry submits a
    new head in the SAME workspace (same run_id), whose `nextflow run -resume` then can't acquire the
    lock and exits 1 (watch_sge_job -> exit_status=1). Matching the exact head name
    `nfc_<pipeline>_<order_id>` scopes the kill to THIS order (never a sibling pipeline/order)."""
    import time
    from utils.queue_submission import make_ssh_hook, run_remote

    name = f"nfc_{pipeline}_{order_id}"
    hook = make_ssh_hook()
    with hook.get_conn() as client:  # one keepalive'd conn across the qdel + drain polls
        # qstat -r prints the full (untruncated) name on a "Full jobname:" line under each id line.
        find = (
            "qstat -r 2>/dev/null | awk '"
            "/^[0-9]+[ \\t]/{jid=$1} "
            f'/Full jobname:/{{if ($NF=="{name}") print jid}}\''
        )
        out, _ = run_remote(hook, find, timeout=60, client=client)
        ids = [j for j in out.split() if j.isdigit()]
        if not ids:
            return
        logger.warning("submit_head: found stale head(s) for %s: %s — qdel before resubmit", name, ids)
        run_remote(hook, f"qdel {' '.join(ids)} 2>/dev/null || true", timeout=60, client=client)
        # Wait for them to actually clear so the Nextflow session lock is released before we resume.
        for _ in range(max(1, timeout // 5)):
            still = [j for j in ids if run_remote(hook, f"qstat -j {j} >/dev/null 2>&1", timeout=30, client=client)[1] == 0]
            if not still:
                logger.info("submit_head: stale head(s) cleared for %s", name)
                return
            time.sleep(5)
    logger.warning("submit_head: stale head(s) %s still present after %ss; proceeding anyway", ids, timeout)


def submit_head(pipeline: str, **context: Any) -> str:
    """Submit the Nextflow head as an SGE job on low.q. Returns the head job id (XCom)."""
    from utils.queue_submission import queue_submission

    order_id = _order_id(context)
    cfg = load_pipeline_config(pipeline)
    # Self-heal: clear an orphaned head from a prior attempt before submitting, else its held
    # Nextflow session lock makes this head's `-resume` exit 1. No-op on first attempt / clean fail.
    _qdel_stale_heads(pipeline, order_id)
    # Reconstruct the samplesheet path (written by the mapped nfcore_samplesheet task) instead of
    # XCom-pulling it, so we never depend on mapped-task-index alignment.
    samplesheet = _samplesheet_remote_path(order_id, pipeline)
    # Per-attempt Nextflow run name: retries reuse the workspace, and Nextflow rejects a run -name
    # already in that workspace's .nextflow/history ("Run name ... has been already used"). The SGE
    # job name below stays stable (nfc_<pipeline>_<order>) so _qdel_stale_heads can still find orphans.
    try_number = getattr(context["ti"], "try_number", 1) or 1
    run_name = f"nfc_{pipeline}_{order_id}_t{try_number}"
    script = build_head_script(pipeline, order_id, cfg, input_path=samplesheet, run_name=run_name)
    logger.info("submit_head: %s order_id=%s head script:\n%s", pipeline, order_id, script)
    fd, path = tempfile.mkstemp(prefix=f"nfc_{pipeline}_{order_id}_", suffix=".sh")
    with os.fdopen(fd, "w") as f:
        f.write(script)
    try:
        # Head -> low.q, 1 slot (light, long-lived). Task jobs go to bi.q via hpc_sge.config.
        job_id = queue_submission(
            bash_path=path, qname=HEAD_QUEUE, num_slots=1,
            job_name=f"nfc_{pipeline}_{order_id}", **context,
        )
    finally:
        os.unlink(path)
    logger.info("submit_head: pipeline=%s order_id=%s head_job=%s", pipeline, order_id, job_id)
    return job_id


def run_head(pipeline: str, **context: Any) -> str:
    """Submit the Nextflow head (low.q), MONITOR it to completion, and VERIFY success — all in one
    Airflow task so the operator's `retries` re-submit on error (with `-resume`, reusing cached
    work). The task only fails once the head has LEFT THE QUEUE and the run did NOT complete
    successfully; transient SSH/qstat glitches are tolerated (keep polling) so a retry never
    duplicates a still-running head.

    Success = SGE `qacct` exit_status/failed clean (the head's `set -e` propagates a non-zero
    `nextflow run`) AND Nextflow's `Pipeline completed successfully` in the head log."""
    import time

    from utils.queue_submission import (
        get_workspace_path,
        make_ssh_hook,
        run_remote,
        sge_job_state,
        sge_state_is_stuck,
        watch_sge_job,
    )

    ti = context["ti"]
    order_id = _order_id(context)
    job_id = submit_head(pipeline, **context)  # qsub head + push workspace XCom; returns job id
    workspace = get_workspace_path(context["dag"].dag_id, context["dag_run"].run_id)
    # ONE keepalive'd SSH client for the whole (multi-hour) monitor loop. Reconnecting
    # per poll paid a full TCP+banner+auth handshake to the loaded lims02 login host
    # each time; reuse it and only reconnect if the connection actually drops.
    hook = make_ssh_hook()
    client = hook.get_conn()

    poll, consec_err, consec_stuck = 120, 0, 0
    zombie_limit = max(1, RUN_ZOMBIE_GRACE_S // poll)
    try:
        while True:
            if client is None:  # (re)establish the persistent connection dropped by a prior poll
                try:
                    client = hook.get_conn()
                except Exception as reconn_exc:  # login host unreachable right now — retry next poll
                    logger.warning("run_head: %s reconnect failed for job %s: %s", pipeline, job_id, reconn_exc)
                    time.sleep(poll)
                    continue
            try:
                status, state = sge_job_state(
                    hook, job_id, timeout=max(60, poll + 30), client=client,
                )
                consec_err = 0
            except Exception as exc:  # transient SSH glitch — keep polling (head may still be alive)
                consec_err += 1
                logger.warning("run_head: %s qstat poke failed (%d/5) for job %s: %s", pipeline, consec_err, job_id, exc)
                if consec_err >= 5:
                    raise RuntimeError(f"run_head: lost SGE contact for job {job_id} after 5 polls") from exc
                # The reused connection may itself be dead — drop it so the next poll reconnects.
                try:
                    client.close()
                except Exception:
                    pass
                client = None
                time.sleep(poll)
                continue
            if status == "error":
                # qstat ran but the qmaster was unreachable this poll — a transient glitch, NOT an
                # authoritative "job gone". Count it like an SSH glitch and keep polling; breaking
                # here would wrongly declare a still-running head finished.
                consec_err += 1
                logger.warning("run_head: %s qstat unavailable (qmaster?) (%d/5) for job %s", pipeline, consec_err, job_id)
                if consec_err >= 5:
                    raise RuntimeError(f"run_head: SGE qstat unavailable for job {job_id} after 5 polls")
                time.sleep(poll)
                continue
            if status == "gone":
                break  # head left the queue
            # status == "present": inspect the state. A head stuck in an error/unreachable state
            # ('Eqw', 'au', ...) is a ZOMBIE — qstat lists it forever though its process is dead.
            # Tolerate a brief blip (nodes flap), but once it persists past the grace window, reap
            # the job and fail so Airflow retries (submit_head -> _qdel_stale_heads -> resubmit -resume).
            if sge_state_is_stuck(state):
                consec_stuck += 1
                logger.warning(
                    "run_head: %s job %s in abnormal SGE state %r (%d/%d polls) — likely a dead/unreachable head",
                    pipeline, job_id, state, consec_stuck, zombie_limit,
                )
                if consec_stuck >= zombie_limit:
                    try:  # force-reap the zombie so the queue clears and the workspace lock releases
                        run_remote(hook, f"qdel -f {job_id} 2>/dev/null || true", timeout=60, client=client)
                    except Exception as qexc:
                        logger.warning("run_head: %s qdel -f %s failed: %s", pipeline, job_id, qexc)
                    raise RuntimeError(
                        f"run_head: head {job_id} stuck in SGE state {state!r} for ~{RUN_ZOMBIE_GRACE_S}s "
                        f"(errored/unreachable node); reaped and failing so a retry resubmits with -resume"
                    )
                time.sleep(poll)
                continue
            consec_stuck = 0  # a healthy poll resets the zombie counter
            try:  # progress tail is best-effort logging; never let it fail the monitor
                tail, _ = run_remote(hook, f"tail -n 3 {workspace}/stdout.log 2>/dev/null || true", timeout=60, client=client)
            except Exception:
                tail = "(tail unavailable this poll)"
            logger.info("run_head: %s job=%s running (try %s)\n%s", pipeline, job_id, ti.try_number, tail)
            time.sleep(poll)
    finally:
        try:
            if client is not None:
                client.close()
        except Exception:
            pass

    # Head finished — verify it ended NORMALLY. Raising makes Airflow retry the whole task
    # (re-submit + -resume); a failed head has already left the queue, so no duplicate head.
    watch_sge_job(job_id=str(job_id), poll_interval=10, **context)  # raises on non-zero qacct exit_status/failed
    head_log, _ = run_remote(hook, f"cat {workspace}/stdout.log 2>/dev/null || true", timeout=60)
    logger.info("run_head: %s order_id=%s head log tail:\n%s", pipeline, order_id, head_log[-3000:])
    if "Pipeline completed successfully" not in head_log:
        raise RuntimeError(
            f"run_head: head {job_id} finished but Nextflow did not report success — "
            f"will retry with -resume if attempts remain. See {workspace}/stdout.log"
        )
    logger.info("run_head: %s order_id=%s completed successfully (job %s)", pipeline, order_id, job_id)
    return job_id


# ---------------------------------------------------------------------------
# MultiQC report -> LIMS, zip, deliver, clean up
# ---------------------------------------------------------------------------
def submit_multiqc_to_lims(pipeline: str | None = None, **context: Any) -> dict[str, Any]:
    """Find the order's MultiQC HTML, copy it to the LIMS Reports dir as
    {order_id}.{dag_id}.lift.multiqc.html, and register it in LIMS as a viewable report URL via
    the createAnalysisWork API (see docs/API_spec.md). The HTML report path is sent as the API's
    urlFilePath; createAnalysisWork creates the BI analysis work, attaches the report, and
    completes the work in a single call (it merges the old uploadAnalysisWorkReport{,Url}).
    Because that call is NOT idempotent, we first pre-check getAnalysisListOrd. If the order is
    absent from the analysis wait list, we skip on the first attempt (already registered/completed
    or not ready) but FAIL on a retry (try_number > 1) — an order still absent after earlier
    failures means the report was never submitted, so we surface it rather than skip silently. If
    getAnalysisListOrd itself fails, the idempotency state is unknown: on a retry we fail the task
    rather than risk a double submit; on the first attempt we fail open and let the POST run.

    Order-level (pipeline-agnostic): both pipelines write under <order>/lift_results/multiqc, but
    the layout differs — rnaseq nests the report under multiqc/<aligner>/ (e.g. star_salmon/),
    while taxprofiler puts it directly under multiqc/. We recurse under multiqc/ to cover both.
    Runs once after delivery. Skips when no analysis ran (no multiqc — chain was skipped)."""
    from airflow.exceptions import AirflowSkipException
    from airflow.providers.ssh.hooks.ssh import SSHHook
    from utils.queue_submission import make_ssh_hook, run_remote
    from order_delivery_common import _get_report_transfer_conn_id
    from sample_report import upload_report_to_lims, order_in_analysis_list

    order_id = _order_id(context)
    dag_id = context["dag"].dag_id

    # CI orders must never hit the real LIMS upload API (matches the QC path's
    # upload_report_to_lims_task_fn guard) — the integration test seeds fake orders.
    if order_id.startswith("CI_"):
        raise AirflowSkipException(f"submit_multiqc_to_lims: skipping LIMS upload for CI order {order_id}")

    outdir = results_dir(order_id)
    # Two hooks, two hosts — only the report-file COPY needs lims02:
    #   - LOCATE the multiqc html under results_dir (/shared): normal cluster work, so it runs on
    #     ssh_remote_server (lims01) — the SGE host where the nf-core analysis actually ran and
    #     where results_dir lives natively.
    #   - COPY into /data/Reports + call the LIMS API: /data/Reports exists only on lims02, so
    #     these use report_transfer_server (still lims02). lims02 keeps the /shared mounts,
    #     so the found path resolves there too for the cp. Overridable via LIFT_REPORT_TRANSFER_CONN_ID.
    find_hook = make_ssh_hook()  # ssh_remote_server (lims01)
    report_conn_id = _get_report_transfer_conn_id()
    logger.info("submit_multiqc_to_lims: locating report on ssh_remote_server, cp + LIMS API on %s", report_conn_id)
    report_hook = SSHHook(ssh_conn_id=report_conn_id)
    # Recurse under multiqc/ so both layouts resolve: rnaseq -> multiqc/star_salmon/multiqc_report.html,
    # taxprofiler -> multiqc/multiqc_report.html. Match either nf-core filename to be safe.
    find_cmd = (
        f"find {outdir}/multiqc -type f "
        r"\( -name 'multiqc_report.html' -o -name 'multiqc.html' \) "
        "2>/dev/null | head -1"
    )
    html, _ = run_remote(find_hook, find_cmd, timeout=60)
    html = (html or "").strip()
    if not html:
        raise AirflowSkipException(
            f"submit_multiqc_to_lims: no multiqc report html under {outdir}/multiqc "
            f"(no nf-core analysis ran for this order)"
        )
    logger.info("submit_multiqc_to_lims: found multiqc report %s", html)

    dest_filename = f"{order_id}.{dag_id}.lift.multiqc.html"
    # cp target (lims02) and API filePath are DIFFERENT paths for the same file:
    # copy to /data/Reports, but call the API with /data/lims3_data_real/bi/Reports (LIMS backend view).
    lims_report_dir = get_config_optional("report", "base_path", "/data/Reports/").strip().rstrip("/")
    lims_api_file_dir = get_config_optional(
        "lims", "report_dir", "/data/lims3_data_real/bi/Reports"
    ).strip().rstrip("/")
    lims_api_url = get_config_optional(
        "lims", "report_url_api_url",
        "https://api.example.com/api/private/ngsOrd/createAnalysisWork",
    ).strip()
    lims_api_key = get_config_optional("lims", "report_api_key", "REPLACE_WITH_YOUR_LIMS_API_KEY").strip()

    # createAnalysisWork is NOT idempotent: a successful call removes the order from the analysis
    # wait list, so a retry after a timed-out-but-succeeded POST would hard-fail with "not in the
    # analysis list". Pre-check the wait list (getAnalysisListOrd) on the same report_transfer
    # connection and branch on the result:
    #   - order present (True)  -> the POST is still needed; proceed.
    #   - order absent  (False) -> skip on the FIRST attempt (already registered/completed or not
    #     ready); FAIL on a RETRY (try_number > 1) — still-absent after earlier failures means the
    #     report was never submitted, so don't silently skip.
    #   - check failed  (None)  -> getAnalysisListOrd itself errored, so we can't verify the
    #     idempotency state. On a RETRY a prior POST may already have succeeded, so re-POSTing
    #     blindly could double-submit — fail the task (the DAG-level retries give it another go,
    #     and the DAG fails if getAnalysisListOrd stays down). On the FIRST attempt there is no
    #     prior POST to worry about, so fail open and let the authoritative POST run.
    analysis_list_api_url = get_config_optional(
        "lims", "analysis_list_api_url",
        "https://api.example.com/api/private/ngsOrd/getAnalysisListOrd",
    ).strip()
    # Membership is app-code-agnostic: query ALL app codes (appCode=null) and match by ordNo, like
    # the scheduler's fetch_active_orders_from_api. nf-core orders carry their pipeline's app code
    # (TRR for rnaseq, MSS/TGS for taxprofiler, ...), NOT "ROL"; filtering by a fixed app code here
    # silently dropped every such order from the list and skipped its report. Leave app_code empty
    # for all codes; override "lims.analysis_list_app_code" only to intentionally scope one code.
    analysis_list_app_code = get_config_optional("lims", "analysis_list_app_code", "").strip()
    in_list = order_in_analysis_list(
        order_id, report_hook, run_remote,
        app_code=analysis_list_app_code or None,
        lims_api_url=analysis_list_api_url, lims_api_key=lims_api_key,
    )
    if in_list is False:
        # Order not in the analysis wait list. On the FIRST attempt this is benign (already
        # registered/completed elsewhere, or not yet ready) -> skip. On a RETRY (try_number > 1)
        # the report still could not be submitted after earlier failures and the order is not
        # submittable, so surface it as a hard failure instead of silently skipping.
        try_number = int(getattr(context["ti"], "try_number", 1) or 1)
        if try_number > 1:
            raise RuntimeError(
                f"submit_multiqc_to_lims: order {order_id} is not in the LIMS analysis wait list "
                f"(getAnalysisListOrd) on retry (try {try_number}); the MultiQC report was not "
                f"submitted and the order is not submittable — failing instead of skipping. Check "
                f"whether the order is already completed in LIMS or has not yet reached the "
                f"Analysis List."
            )
        raise AirflowSkipException(
            f"submit_multiqc_to_lims: order {order_id} is not in the LIMS analysis wait list "
            f"(getAnalysisListOrd) on the first attempt — already registered/completed or not yet "
            f"ready; skipping the POST."
        )
    if in_list is None:
        try_number = int(getattr(context["ti"], "try_number", 1) or 1)
        if try_number > 1:
            raise RuntimeError(
                f"submit_multiqc_to_lims: getAnalysisListOrd pre-check failed for {order_id} on "
                f"retry (try {try_number}); cannot verify whether a prior createAnalysisWork "
                f"already succeeded — failing rather than risk a double submit."
            )
        logger.warning(
            "submit_multiqc_to_lims: getAnalysisListOrd pre-check failed for %s on the first "
            "attempt; proceeding to createAnalysisWork (fail-open). A retry will re-check.",
            order_id,
        )

    result = upload_report_to_lims(
        order_id=order_id, report_path=html, ssh_hook=report_hook, run_remote_fn=run_remote,
        dest_filename=dest_filename, lims_report_dir=lims_report_dir,
        lims_api_file_dir=lims_api_file_dir,
        lims_api_url=lims_api_url, lims_api_key=lims_api_key, url_api=True,
        # createAnalysisWork registers the HTML MultiQC report as the viewer URL under urlFilePath
        # (not the legacy "filePath"); it also creates + completes the BI analysis work in one call.
        file_path_field="urlFilePath",
    )
    # Persist the createAnalysisWork API call command (x-api-key masked by
    # upload_report_to_lims) to this task's XCom BEFORE the success/raise branch, so it is
    # captured even when the upload fails (e.g. the LIMS "Upload is allowed only for
    # In-Progress(I) work" rejection). Lets an operator re-run the call by hand from the XCom
    # value (re-inserting the key) to check the order's upload status. Pushed only when the API
    # was actually called (absent on an earlier cp failure).
    api_command = result.get("api_command")
    if api_command:
        context["ti"].xcom_push(key="lims_api_command", value=api_command)
    if not result.get("uploaded"):
        raise RuntimeError(f"submit_multiqc_to_lims failed: {result.get('message')}")
    logger.info("submit_multiqc_to_lims: %s -> %s/%s result=%s", html, lims_report_dir, dest_filename, result)
    return result


def zip_results(pipeline: str, **context: Any) -> str:
    """Zip lift_results/ on the cluster and push the zip path to XCom for delivery."""
    from airflow.providers.ssh.hooks.ssh import SSHHook
    from utils.queue_submission import SGE_CONN_ID, run_remote

    order_id = _order_id(context)
    base = f"{RESULTS_BASE}/{order_id}"
    zip_name = f"lift_results_{order_id}.zip"
    hook = SSHHook(ssh_conn_id=SGE_CONN_ID)
    out, rc = run_remote(hook, f"cd {base} && zip -r {zip_name} lift_results", timeout=1800)
    if rc != 0:
        raise RuntimeError(f"zip_results: zip failed rc={rc}: {out}")
    zip_path = f"{base}/{zip_name}"
    logger.info("zip_results: %s", zip_path)
    context["ti"].xcom_push(key="deliverable_zip", value=zip_path)
    return zip_path


def clean_up_workspace(pipeline: str | None = None, **context: Any) -> None:
    """Remove the head's SGE workspace (runs after zip, which reads the head log).

    The workspace path is deterministic from (dag_id, run_id), so we reconstruct it
    rather than XCom-pull `key='workspace'` across the mapped nfcore_run task
    (a mapped-task pull would return a list, not the single path). `pipeline` is accepted only
    because the mapped op_kwargs carry it; cleanup itself is pipeline-agnostic."""
    from airflow.providers.ssh.hooks.ssh import SSHHook
    from utils.queue_submission import SGE_CONN_ID, get_workspace_path, run_remote

    workspace = get_workspace_path(
        context["dag"].dag_id, context["dag_run"].run_id
    )
    hook = SSHHook(ssh_conn_id=SGE_CONN_ID)
    run_remote(hook, f"rm -rf {workspace}", timeout=30)
    logger.info("clean_up_workspace: removed %s", workspace)


# ---------------------------------------------------------------------------
# Task wiring
# ---------------------------------------------------------------------------
def build_standalone_chain(dag, pipeline: str) -> dict:
    """Fixed single-pipeline chain for a standalone per-pipeline DAG (no applion_type resolution):
    nfcore_samplesheet -> nfcore_run -> nfcore_zip -> nfcore_clean_up. Shares the same task_ids as
    the mapped flex_seq chain so clean_up_workspace's workspace reconstruction (task_id='nfcore_run')
    stays valid. Returns the task dict ('samplesheet' is the entry, 'zip' is the delivery hand-off)."""
    from airflow.providers.standard.operators.python import PythonOperator

    ok = {"pipeline": pipeline}
    samplesheet = PythonOperator(
        task_id="nfcore_samplesheet", python_callable=build_samplesheet, op_kwargs=ok, dag=dag,
    )
    run = PythonOperator(
        task_id="nfcore_run", python_callable=run_head, op_kwargs=ok,
        retries=RUN_RETRIES, retry_delay=timedelta(minutes=RUN_RETRY_DELAY_MIN),
        execution_timeout=timedelta(hours=RUN_TIMEOUT_H),  # backstop: never monitor forever
        pool=RUN_POOL, dag=dag,
    )
    zip_task = PythonOperator(
        task_id="nfcore_zip", python_callable=zip_results, op_kwargs=ok, dag=dag,
    )
    clean = PythonOperator(
        task_id="nfcore_clean_up", python_callable=clean_up_workspace, op_kwargs=ok, dag=dag,
    )
    samplesheet >> run >> zip_task >> clean
    return {"samplesheet": samplesheet, "run": run, "zip": zip_task, "clean": clean}


def build_nfcore_branch(dag, upstream_task, ftp_task, verify_task):
    """Wire the nf-core analysis into `dag` as a SINGLE dynamically-mapped chain between fastq
    collection and FTP delivery, so the graph shows ONE chain regardless of how many pipelines
    are supported (rnaseq, taxprofiler, sarek, ...):

        upstream_task (collect_fastq_deliverables) -> nfcore_resolve
        nfcore_resolve -> nfcore_samplesheet -> nfcore_run -> nfcore_zip -> nfcore_clean_up   (mapped)
        nfcore_zip -> ftp_task                            # analysis zip is part of the deliverables
        verify_task (verify_file_sizes) -> multiqc_lims   # one order-level LIMS submit after delivery

    `nfcore_resolve` returns ``[{"pipeline": <name>}]`` for the order's applion_type, or ``[]`` to
    skip; every chain task ``.expand()``s over it, so one element runs exactly one pipeline and an
    empty list marks the whole chain skipped (no analysis for this order). Adding a pipeline is a
    one-line APPLION_TYPE_PIPELINE entry — the graph never grows.

    `nfcore_run` submits the head, monitors it to completion, and verifies success in ONE task, so
    its `retries` re-submit (with -resume) when the Nextflow run ends in error. The zip lands in the
    order's project dir; the DAG's `ftp_task` then delivers it. `ftp_task` must use
    trigger_rule="none_failed_min_one_success" (the mapped chain is skipped when no pipeline matches).
    Returns the resolve task."""
    from airflow.providers.standard.operators.python import PythonOperator

    resolve = PythonOperator(
        task_id="nfcore_resolve", python_callable=resolve_pipeline_list, dag=dag,
    )
    samplesheet = PythonOperator.partial(
        task_id="nfcore_samplesheet", python_callable=build_samplesheet, dag=dag,
    ).expand(op_kwargs=resolve.output)
    run = PythonOperator.partial(
        task_id="nfcore_run", python_callable=run_head,
        retries=RUN_RETRIES, retry_delay=timedelta(minutes=RUN_RETRY_DELAY_MIN),
        execution_timeout=timedelta(hours=RUN_TIMEOUT_H),  # backstop: never monitor forever
        pool=RUN_POOL, dag=dag,
    ).expand(op_kwargs=resolve.output)
    zip_task = PythonOperator.partial(
        task_id="nfcore_zip", python_callable=zip_results, dag=dag,
    ).expand(op_kwargs=resolve.output)
    # Default trigger rule (all_success): on failure, skip cleanup so the head workspace
    # (stdout.log etc.) is preserved for debugging — matches the QC SGE pattern.
    clean = PythonOperator.partial(
        task_id="nfcore_clean_up", python_callable=clean_up_workspace, dag=dag,
    ).expand(op_kwargs=resolve.output)

    upstream_task >> resolve >> samplesheet >> run >> zip_task >> clean
    zip_task >> ftp_task  # deliver the analysis zip via the single ftp delivery

    # One order-level MultiQC -> LIMS submit, after the delivery is verified. Skips if no analysis ran.
    multiqc_lims = PythonOperator(
        task_id="multiqc_lims", python_callable=submit_multiqc_to_lims, dag=dag,
    )
    verify_task >> multiqc_lims
    return resolve
