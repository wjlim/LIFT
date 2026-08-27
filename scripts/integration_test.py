#!/usr/bin/env python3
"""
LIFT GitLab CI Integration Test.

Stages FASTQ test data, triggers pollers, monitors delivery DAGs,
auto-approves HITL, verifies FTP delivery, and cleans up.

Time tracking Estimated: 15m

Usage: python3 scripts/integration_test.py
Env vars: AIRFLOW_API_URL, AIRFLOW_API_USER, AIRFLOW_API_PASSWORD,
          PRODUCTION_DB_HOST, PRODUCTION_DB_PORT, PRODUCTION_DB_USER,
          PRODUCTION_DB_PASSWORD, PRODUCTION_DB_NAME
"""
from __future__ import annotations

import ftplib
import json
import logging
import os
import subprocess
import sys
import time
from pathlib import Path

import psycopg2
import requests

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("integration_test")

# ---------------------------------------------------------------------------
# Config from environment
# ---------------------------------------------------------------------------
AIRFLOW_API_URL = os.environ["AIRFLOW_API_URL"]  # e.g. http://localhost:8091
AIRFLOW_API_USER = os.environ["AIRFLOW_API_USER"]
AIRFLOW_API_PASSWORD = os.environ["AIRFLOW_API_PASSWORD"]
DB_HOST = os.environ["PRODUCTION_DB_HOST"]
DB_PORT = int(os.environ["PRODUCTION_DB_PORT"])  # 5443
DB_USER = os.environ["PRODUCTION_DB_USER"]
DB_PASSWORD = os.environ["PRODUCTION_DB_PASSWORD"]
DB_NAME = os.environ["PRODUCTION_DB_NAME"]

CI_PIPELINE_ID = os.environ.get("CI_PIPELINE_ID", "local")
CI_MR_IID = os.environ.get("CI_MERGE_REQUEST_IID", "local")
CI_COMMIT_REF = os.environ.get("CI_COMMIT_REF_NAME", "")
CI_COMMIT_SHA = os.environ.get("CI_COMMIT_SHA", "")

# Which delivery scenarios this run exercises. The CI splits these into separate jobs:
#   integration:test:flexseq   (flex_seq_poller → flex_seq_delivery; light, every-MR)
#   integration:test:rol / :wgs (ILMN_raw_data_only_delivery; heavy SGE QC, manual)
# so each job seeds/triggers/monitors ONE order and finishes well within TIMEOUT_MONITOR.
# Selection precedence: CI_ORDERS (csv of flexseq/rol/wgs) > CI_FLEX_SEQ_ONLY=1 (== flexseq)
# > default all three (local full end-to-end). On PROD the flex-seq-only mode avoids ever
# firing the ROL/WGS pollers against real ready orders.
_VALID_ORDERS = ("flexseq", "rol", "wgs")
_orders_env = os.environ.get("CI_ORDERS", "").strip().lower()
if _orders_env:
    CI_ORDERS = [o for o in (x.strip() for x in _orders_env.split(",")) if o in _VALID_ORDERS]
    if not CI_ORDERS:
        raise SystemExit(f"CI_ORDERS={_orders_env!r}: no valid order (want a subset of {_VALID_ORDERS})")
elif os.environ.get("CI_FLEX_SEQ_ONLY", "").strip().lower() in ("1", "true", "yes"):
    CI_ORDERS = ["flexseq"]
else:
    CI_ORDERS = list(_VALID_ORDERS)
RUN_FLEXSEQ = "flexseq" in CI_ORDERS
RUN_ROL = "rol" in CI_ORDERS
RUN_WGS = "wgs" in CI_ORDERS
# Retained for the many call sites that gate ILMN (ROL/WGS) behavior: True == no ILMN order.
FLEX_SEQ_ONLY = not (RUN_ROL or RUN_WGS)

# nf-core pipeline trigger (heavy, HPC — manual jobs only). Set CI_NFCORE_PIPELINE=rnaseq or
# taxprofiler to seed the FLEXSEQ order with the matching applion_type_nm so flex_seq_delivery's
# nf-core branch (nfcore_resolve → samplesheet → run → zip) actually runs that pipeline instead
# of being skipped. Empty = no nf-core (default; keeps the every-MR run fast).
CI_NFCORE_PIPELINE = os.environ.get("CI_NFCORE_PIPELINE", "").strip().lower()
# Reverse of plugins/lift_nfcore_common.APPLION_TYPE_PIPELINE (pipeline → applion_type_nm).
NFCORE_APPLION_TYPE = {
    "rnaseq": "Transcriptome Resequencing",
    "taxprofiler": "Metagenome Shotgun Sequencing",
}
NFCORE_APPLION_TYPE_NM = NFCORE_APPLION_TYPE.get(CI_NFCORE_PIPELINE)
if CI_NFCORE_PIPELINE and NFCORE_APPLION_TYPE_NM is None:
    raise SystemExit(
        f"CI_NFCORE_PIPELINE={CI_NFCORE_PIPELINE!r} is not one of {sorted(NFCORE_APPLION_TYPE)}"
    )

# Test order IDs (unique per CI run)
FLEXSEQ_ORDER_ID = f"CI_FLEXSEQ_{CI_PIPELINE_ID}"
ROL_ORDER_ID = f"CI_ROL_{CI_PIPELINE_ID}"
WGS_ORDER_ID = f"CI_WGS_{CI_PIPELINE_ID}"
TEST_ORDER_IDS = (
    ([FLEXSEQ_ORDER_ID] if RUN_FLEXSEQ else [])
    + ([ROL_ORDER_ID] if RUN_ROL else [])
    + ([WGS_ORDER_ID] if RUN_WGS else [])
)

# Each test order maps to the delivery DAG it should be routed to.
# Used by _find_delivery_run and phase_monitor. One entry per selected order.
DELIVERY_RUNS: list[tuple[str, str]] = (
    ([("flex_seq_delivery", FLEXSEQ_ORDER_ID)] if RUN_FLEXSEQ else [])
    + ([("ILMN_raw_data_only_delivery", ROL_ORDER_ID)] if RUN_ROL else [])
    + ([("WGS_raw_data_delivery", WGS_ORDER_ID)] if RUN_WGS else [])
)

# Test data
REPO_ROOT = Path(__file__).resolve().parent.parent
TEST_DATA_DIR = REPO_ROOT / "resources" / "AN00000005"
CI_SUMMARY_DIR = REPO_ROOT / "CI_summary"
SAMPLE_DIRS = ["1028_2n_10P_SCM1", "1363_2n_10P_SCM2"]

# ROL multiplexing scenario: each ROL sample is sequenced across these lanes.
# Lane "N" maps to confirm.txt region "R{N}" and lane FASTQ "L00{N}".
CI_ROL_LANES = ["1", "2"]

# sample_lib_details DDL (kept in sync with plugins/lane_completeness.py); the ROL
# lane gate evaluates run_type_nm from this table, so CI must seed it.
sys.path.insert(0, str(REPO_ROOT / "plugins"))
from lane_completeness import SAMPLE_LIB_DETAILS_DDL  # noqa: E402
from order_scheduler import (  # noqa: E402
    ORDER_LEVEL_DELIVERABLES_INFO_DDL,
    ORDER_LEVEL_DELIVERABLES_INFO_MIGRATION_SQL,
)
REMOTE_STAGED_DIR = f"/data/shared/tmp/ci_AN00024818_{CI_PIPELINE_ID}"
TEST_EMAIL = "test@test.com"

# Pipeline FASTQ directory structure expected by resolve_fastq_paths / build_fq_patterns.
# Pattern: {fastq_base}/{fastq_subdir}/{parts[0]}*{parts[1]}*/Directory_{dir_num}/...
# With fastq_base=/data/shared/Pipeline, fastq_subdir=*, run_basename split by "_" gives
# parts[0]="ci", parts[1]="AN00000005" → glob matches ci_{id}/ci_AN00024818_{id}.
CI_RUN_BASENAME = f"ci_AN00024818_{CI_PIPELINE_ID}"
CI_PIPELINE_FASTQ_ROOT = f"/data/shared/Pipeline/ci_{CI_PIPELINE_ID}"
CI_PIPELINE_FASTQ_DIR = f"{CI_PIPELINE_FASTQ_ROOT}/{CI_RUN_BASENAME}/Directory_1"

# Analysis/Project directory structure for ROL QC pipeline (cat_merge_fastq / parse_confirm_lanes).
# project_root = LIFT_FTP_UPLOAD_PROJECT_DELIVERABLE_ROOT = /data/shared/Analysis/Project
# demulti_path used in confirm.txt; fname_prefix = demulti_path.rsplit("_", 1)[0].
CI_ANALYSIS_PROJECT_ROOT = "/data/shared/Analysis/Project"
CI_FLEXSEQ_ANALYSIS_DIR = f"{CI_ANALYSIS_PROJECT_ROOT}/{FLEXSEQ_ORDER_ID}"
CI_ROL_ANALYSIS_DIR = f"{CI_ANALYSIS_PROJECT_ROOT}/{ROL_ORDER_ID}"
CI_WGS_ANALYSIS_DIR = f"{CI_ANALYSIS_PROJECT_ROOT}/{WGS_ORDER_ID}"
# WGS-QC gate (WGS_raw_data_delivery) reads a 6-col confirm.txt under
# {wgs_qc_base}/{order_id}/{sample_id}/*/confirm.txt (plugin wgs_qc.dest_path default).
CI_WGS_QC_BASE = "/data/shared/Analysis/BI/WholeGenomeReSeq"
CI_WGS_QC_DIR = f"{CI_WGS_QC_BASE}/{WGS_ORDER_ID}"
# wgs_order_poller gates delivery on species AND Service Group. Both must be satisfied or the
# order is never triggered and Phase 4 times out waiting for a delivery run.
#   - species comes from the DB (order_level_deliverables_info.smpl_spe_nm) and must match
#     order_delivery_prepare.HUMAN_SPECIES exactly;
#   - Service Group comes from OrderInfo.txt on the cluster and must not be CLIA.
# These are duplicated as literals rather than imported because scripts/ does not put plugins/
# on sys.path. If HUMAN_SPECIES ever changes, this test fails loudly in Phase 4 — which is the
# intended outcome, not a silent pass.
CI_DB_SPECIES = "Homo sapiens(human)"       # == plugins/order_delivery_prepare.HUMAN_SPECIES
CI_ORDER_INFO_SPECIES = "Human"             # OrderInfo.txt uses a different vocabulary
CI_ORDER_INFO_SERVICE_GROUP = "RESEARCH"    # non-CLIA -> deliverable
CI_DEMULTI_PATH = f"ci_AN00024818_{CI_PIPELINE_ID}"
CI_DEMULTI_FNAME_PREFIX = "ci_AN00024818"  # = CI_DEMULTI_PATH.rsplit("_", 1)[0]

# DAG-failure notifier test (Phase 6) — Google Chat webhook capture
PROBE_DAG_ID = "ci_failure_probe"
WEBHOOK_CONN_ID = "LIFT_gchat_webhook"
CAPTURE_CONTAINER = os.environ.get("CI_WEBHOOK_CAPTURE_CONTAINER", "lift_dev-webhook-capture-1")
CAPTURE_URL_FOR_AIRFLOW = os.environ.get("CI_WEBHOOK_CAPTURE_URL", "http://webhook-capture:8080/")
TIMEOUT_PROBE = 300

# Phase timeouts (seconds)
TIMEOUT_STAGE = 120
TIMEOUT_SEED = 30
# Poller run wait. Prod has far more real orders than dev, so the poller run takes
# longer; override via CI_TIMEOUT_TRIGGER (prod launcher sets a higher value).
# The ROL poller's confirm.txt SSH read to lims02 is the long pole: under load it
# has been observed at ~197s for a single order (get_deliverable_file_list timeout=120
# + retries). 360s gives headroom over that so slow-but-healthy poller runs don't fail.
TIMEOUT_TRIGGER = int(os.environ.get("CI_TIMEOUT_TRIGGER", "360"))
# nf-core jobs run a real offline Nextflow pipeline on a loaded HPC (rnaseq/taxprofiler),
# which routinely exceeds the old 70m window — the monitor gave up before the run finished.
# 130m (7800s) fits inside the 150m GitLab job timeout with headroom for stage/trigger/verify,
# so a genuinely-stuck run still ends as a clean TimeoutError rather than a hard job kill.
# Non-nfcore delivery paths are quick, so they keep the 30m default. Override via CI_TIMEOUT_MONITOR.
TIMEOUT_MONITOR = int(os.environ.get("CI_TIMEOUT_MONITOR", "7800" if CI_NFCORE_PIPELINE else "1800"))
# Time to wait for the delivery run to appear (prepare sets dag_run_id in the DB). The
# delivery DAG's own tasks (prepare included) retry up to DAG_DEFAULT_ARGS.retries with
# Airflow's default 5-min retry_delay, and the scheduler can lag under dev-stack load, so
# a run whose prepare needed a retry only sets dag_run_id ~5 min in. 300s missed that
# window; 600s spans one full retry cycle plus margin. Override via CI_TIMEOUT_FIND_RUN.
TIMEOUT_FIND_RUN = int(os.environ.get("CI_TIMEOUT_FIND_RUN", "600"))
TIMEOUT_VERIFY = 120


# ---------------------------------------------------------------------------
# Airflow API helpers (FAB auth manager uses JWT tokens)
# ---------------------------------------------------------------------------
_jwt_token: str | None = None
_jwt_expiry: float = 0


def _get_jwt_token() -> str:
    """Obtain or refresh a JWT token from the Airflow FAB auth manager."""
    global _jwt_token, _jwt_expiry
    if _jwt_token and time.time() < _jwt_expiry:
        return _jwt_token
    resp = requests.post(
        f"{AIRFLOW_API_URL}/auth/token",
        json={"username": AIRFLOW_API_USER, "password": AIRFLOW_API_PASSWORD},
        timeout=10,
    )
    resp.raise_for_status()
    _jwt_token = resp.json()["access_token"]
    _jwt_expiry = time.time() + 3600  # refresh after 1 hour
    return _jwt_token


def airflow_api(method: str, endpoint: str, **kwargs) -> requests.Response:
    """Call Airflow REST API with JWT auth. Raises on non-2xx."""
    url = f"{AIRFLOW_API_URL}/api/v2/{endpoint.lstrip('/')}"
    headers = kwargs.pop("headers", {})
    headers["Authorization"] = f"Bearer {_get_jwt_token()}"
    resp = requests.request(method, url, headers=headers, timeout=30, **kwargs)
    resp.raise_for_status()
    return resp


def get_airflow_connection(conn_id: str) -> dict:
    """Fetch connection details from Airflow REST API."""
    resp = airflow_api("GET", f"connections/{conn_id}")
    return resp.json()


# ---------------------------------------------------------------------------
# DB helper
# ---------------------------------------------------------------------------
def get_db_conn():
    """Return a psycopg2 connection to the production DB."""
    return psycopg2.connect(
        host=DB_HOST,
        port=DB_PORT,
        user=DB_USER,
        password=DB_PASSWORD,
        dbname=DB_NAME,
        connect_timeout=TIMEOUT_SEED,
    )


# ---------------------------------------------------------------------------
# SSH helper — fetches credentials from Airflow connection via docker exec
# ---------------------------------------------------------------------------
# Container name for the dev Airflow stack (shell executor runs on same host)
AIRFLOW_CONTAINER = os.environ.get("CI_AIRFLOW_CONTAINER", "lift_dev-airflow-apiserver-1")
SSH_CONN_ID = "ssh_remote_server"


def _get_airflow_conn_via_cli(conn_id: str) -> dict:
    """Get unmasked Airflow connection via `docker exec airflow connections get`."""
    result = subprocess.run(
        ["docker", "exec", AIRFLOW_CONTAINER,
         "airflow", "connections", "get", conn_id, "-o", "json"],
        check=True, capture_output=True, text=True, timeout=15,
    )
    return json.loads(result.stdout)[0]


# Resolve SSH credentials once at import time
_ssh_conn = _get_airflow_conn_via_cli(SSH_CONN_ID)
SSH_HOST = _ssh_conn["host"]
SSH_USER = _ssh_conn.get("login") or ""
SSH_PASSWORD = _ssh_conn.get("password") or ""
logger.info("SSH connection resolved: %s@%s", SSH_USER, SSH_HOST)


# lims02/Lustre can be intermittently slow under load; a single slow mkdir/scp
# should not fail the whole run. Timeouts raised from 60/120s to 240s and SSH ops
# retried on transient failures (timeout, or ssh exit 255 = connection/transport
# error). This mirrors the LIFT_QUEUE_SUBMISSION_*_TIMEOUT hardening in the plugin.
SSH_RETRIES = 3
SSH_RETRY_BACKOFF = 5  # seconds, multiplied by attempt number

# SSH connection multiplexing: a run makes many _ssh_exec/_scp calls to the same loaded
# login host, each otherwise paying a fresh TCP + banner + password handshake. ControlMaster
# opens ONE master connection and routes the rest over it (no re-auth), so the handshake cost
# is paid once. ControlMaster=auto falls back to a new connection if the master ever dies.
_SSH_CONTROL_PATH = f"/tmp/lift_ci_ssh_mux_{os.getpid()}_%h_%p_%r"
_SSH_MUX_OPTS = [
    "-o", "ControlMaster=auto",
    "-o", f"ControlPath={_SSH_CONTROL_PATH}",
    "-o", "ControlPersist=600",
]


def _run_with_ssh_retry(argv: list, timeout: int, what: str, capture: bool):
    """Run an sshpass subprocess, retrying transient SSH failures with backoff."""
    last_exc = None
    for attempt in range(1, SSH_RETRIES + 1):
        try:
            return subprocess.run(
                argv, check=True, capture_output=capture, text=True, timeout=timeout
            )
        except subprocess.TimeoutExpired as e:
            last_exc = e
            logger.warning("%s: attempt %d/%d timed out after %ds",
                           what, attempt, SSH_RETRIES, timeout)
        except subprocess.CalledProcessError as e:
            # 255 = ssh connection/transport error (transient). Other exit codes
            # are real command failures — surface them immediately, do not retry.
            if e.returncode != 255:
                raise
            last_exc = e
            logger.warning("%s: attempt %d/%d ssh connection error (255)",
                           what, attempt, SSH_RETRIES)
        if attempt < SSH_RETRIES:
            time.sleep(SSH_RETRY_BACKOFF * attempt)
    raise last_exc


def _ssh_exec(command: str, timeout: int = 240) -> str:
    """Run a command on the remote server via sshpass+ssh. Returns stdout."""
    target = f"{SSH_USER}@{SSH_HOST}" if SSH_USER else SSH_HOST
    result = _run_with_ssh_retry(
        ["sshpass", "-p", SSH_PASSWORD,
         "ssh", "-o", "StrictHostKeyChecking=no", *_SSH_MUX_OPTS, target, command],
        timeout=timeout, what=f"_ssh_exec({command!r})", capture=True,
    )
    return result.stdout


def _scp(sources: list[str], remote_dest: str, timeout: int = 240):
    """SCP files to the remote server."""
    target = f"{SSH_USER}@{SSH_HOST}" if SSH_USER else SSH_HOST
    _run_with_ssh_retry(
        ["sshpass", "-p", SSH_PASSWORD,
         "scp", "-o", "StrictHostKeyChecking=no", *_SSH_MUX_OPTS, "-r"]
        + sources + [f"{target}:{remote_dest}"],
        timeout=timeout, what=f"_scp(->{remote_dest})", capture=False,
    )


# ---------------------------------------------------------------------------
# Pre-phase: restart Airflow services to pick up plugin changes
# ---------------------------------------------------------------------------
# Container names to restart in the pre-phase. Defaults to the dev stack; override
# via CI_AIRFLOW_RESTART_SERVICES (comma-separated) to target another stack (e.g. prod).
AIRFLOW_SERVICES_TO_RESTART = [
    s.strip() for s in os.environ.get(
        "CI_AIRFLOW_RESTART_SERVICES",
        "lift_dev-airflow-dag-processor-1,"
        "lift_dev-airflow-scheduler-1,"
        "lift_dev-airflow-worker-1",
    ).split(",") if s.strip()
]


def _restart_airflow_services():
    """Restart Airflow services so the dag-processor / scheduler / worker
    reload plugin modules from disk (volume-mounted plugins/ directory)."""
    logger.info("=== Pre-phase: Restarting Airflow services to reload plugins ===")
    for svc in AIRFLOW_SERVICES_TO_RESTART:
        try:
            subprocess.run(["docker", "restart", svc], check=True, capture_output=True, timeout=30)
            logger.info("Restarted %s", svc)
        except Exception as e:
            logger.warning("Failed to restart %s: %s", svc, e)
    logger.info("Waiting 30s for services to stabilise")
    time.sleep(30)
    logger.info("Pre-phase complete: Airflow services restarted")


# ---------------------------------------------------------------------------
# Phase 1: STAGE — copy test data to remote via datatransfer_conn SSH
# ---------------------------------------------------------------------------
def phase_stage():
    """Copy resources/AN00000005/ to REMOTE_STAGED_DIR and create pipeline FASTQ symlinks.

    Also creates the directory structure under CI_PIPELINE_FASTQ_DIR that
    resolve_fastq_paths expects (build_fq_patterns pattern), with symlinks named
    in standard Illumina format pointing back to the staged files.
    """
    logger.info("=== Phase 1: STAGE ===")

    # Create remote directory and SCP test data
    logger.info("Creating remote directory: %s", REMOTE_STAGED_DIR)
    _ssh_exec(f"mkdir -p {REMOTE_STAGED_DIR}", timeout=TIMEOUT_STAGE)
    items = [str(p) for p in TEST_DATA_DIR.iterdir()]
    logger.info("Copying %d items to %s:%s", len(items), SSH_HOST, REMOTE_STAGED_DIR)
    _scp(items, f"{REMOTE_STAGED_DIR}/", timeout=TIMEOUT_STAGE)

    # Resolve actual staged FASTQ paths, then build the expected directory structure
    # so that resolve_fastq_paths (which uses build_fq_patterns + SSH ls) can find them.
    fastq_paths: dict[str, tuple[str, str]] = {}
    for sample_id in SAMPLE_DIRS:
        fastq_paths[sample_id] = _resolve_remote_fastq_paths(sample_id)

    # Build the ENTIRE remote directory/symlink/file structure in a SINGLE SSH
    # invocation. Previously this issued ~50 sequential SSH commands, each paying
    # full connect+auth overhead to lims02 (staging alone took 15-20 min under
    # Lustre load). One batched script cuts that to a single round-trip. Every
    # command is idempotent (mkdir -p / ln -sf / printf > file, never >> append),
    # so _ssh_exec's transient-failure retry can safely re-run the whole batch.
    logger.info("Staging pipeline FASTQ + analysis structure (batched) under %s", CI_PIPELINE_FASTQ_DIR)
    cmds: list[str] = ["set -e", f"mkdir -p {CI_PIPELINE_FASTQ_ROOT}"]

    # Pipeline FASTQ dirs + Illumina-named symlinks (glob: {sample}_S*_L001_R{1|2}_001.fastq.gz)
    for order_id in TEST_ORDER_IDS:
        for sample_id in SAMPLE_DIRS:
            fq1, fq2 = fastq_paths[sample_id]
            dest_dir = f"{CI_PIPELINE_FASTQ_DIR}/{order_id}/{order_id}_{sample_id}"
            cmds.append(f"mkdir -p {dest_dir}")
            cmds.append(f"ln -sf {fq1} {dest_dir}/{sample_id}_S1_L001_R1_001.fastq.gz")
            cmds.append(f"ln -sf {fq2} {dest_dir}/{sample_id}_S1_L001_R2_001.fastq.gz")

    # FLEXSEQ analysis dir: an empty dir is enough (verify_file_sizes just needs the
    # find target to exist → 0 source files → verified=True).
    if RUN_FLEXSEQ:
        cmds.append(f"mkdir -p {CI_FLEXSEQ_ANALYSIS_DIR}")

    # ROL + WGS analysis structure (only the selected ILMN orders). parse_confirm_lanes
    # reads confirm.txt under {project_root}/{order_id}/; cat_merge_fastq_for_order reads
    # lane FASTQs under {order_id}/{demulti_path}/{sid}/LaneFastq/. confirm.txt/stat.txt are
    # each written with ONE truncating printf (header + all rows) so re-running stays
    # idempotent. ROL is the multiplexing case (2 lanes → 2 confirm rows + 2 lane-FASTQ
    # pairs per sample); WGS is single-lane.
    for order_id, analysis_dir, lanes in (
        ([(ROL_ORDER_ID, CI_ROL_ANALYSIS_DIR, CI_ROL_LANES)] if RUN_ROL else [])
        + ([(WGS_ORDER_ID, CI_WGS_ANALYSIS_DIR, ["1"])] if RUN_WGS else [])
    ):
        cmds.append(f"mkdir -p {analysis_dir}")
        # confirm.txt: header + one PASS row per (sample, lane) → gate sees pass==required.
        confirm = "Project\\tSampleID\\tDemulti Path\\tregion\\tResult\\n"
        for sample_id in SAMPLE_DIRS:
            for lane in lanes:
                confirm += f"{order_id}\\t{sample_id}\\t{CI_DEMULTI_PATH}\\tR{lane}\\tPASS\\n"
        cmds.append(f"printf '{confirm}' > {analysis_dir}/confirm.txt")
        # stat.txt: one row per sample (no header) — makeReportJson.py reads it for the
        # sample list. Columns: sample_id, total_bases, total_reads, err, gc%, q20%, q30%.
        stat = "".join(
            f"{sample_id}\\t1000000\\t10000\\t0.005\\t50.0\\t98.0\\t93.0\\n"
            for sample_id in SAMPLE_DIRS
        )
        cmds.append(f"printf '{stat}' > {analysis_dir}/stat.txt")
        # Lane FASTQ symlinks: one pair per lane so cat_merge_fastq merges all PASS lanes.
        for sample_id in SAMPLE_DIRS:
            fq1, fq2 = fastq_paths[sample_id]
            lane_fastq_dir = f"{analysis_dir}/{CI_DEMULTI_PATH}/{sample_id}/LaneFastq"
            cmds.append(f"mkdir -p {lane_fastq_dir}")
            for lane in lanes:
                lane_str = f"L{int(lane):03d}"
                cmds.append(f"ln -sf {fq1} {lane_fastq_dir}/{CI_DEMULTI_FNAME_PREFIX}_{sample_id}_{lane_str}_1.fastq.gz")
                cmds.append(f"ln -sf {fq2} {lane_fastq_dir}/{CI_DEMULTI_FNAME_PREFIX}_{sample_id}_{lane_str}_2.fastq.gz")

    # WGS-QC confirm.txt: the WGS_raw_data_delivery gate (wgs_qc_check) reads a 6-column
    # confirm.txt under {CI_WGS_QC_DIR}/{sample_id}/*/confirm.txt. Stage one PASS row per
    # sample so qc_confirm_status='PASS' and the PASS+PASS collect filter keeps the sample.
    if RUN_WGS:
        for sample_id in SAMPLE_DIRS:
            qc_dir = f"{CI_WGS_QC_DIR}/{sample_id}/{CI_DEMULTI_PATH}"
            cmds.append(f"mkdir -p {qc_dir}")
            qc_confirm = "Project\\tSampleID\\tAnalysisPath\\tLane\\tIndex Seq\\tPASS/FAIL\\n"
            qc_confirm += f"{WGS_ORDER_ID}\\t{sample_id}\\t{CI_DEMULTI_PATH}\\tL001\\tAGTTGGCT-GGCACTCC\\tPASS\\n"
            cmds.append(f"printf '{qc_confirm}' > {qc_dir}/confirm.txt")

        # OrderInfo.txt: written by LIMS per order and read by wgs_order_poller's Service Group
        # gate (plugins/order_info_file.py). WITHOUT IT THE GATE HOLDS THE ORDER — fail-closed by
        # design — and no WGS_raw_data_delivery run is ever triggered.
        #
        # Deliberately faithful to the real cluster layout: a TSV whose columns are resolved BY
        # HEADER NAME (position is not stable in production), one row per sample. A minimal
        # two-column stub would pass the gate without exercising the parser the way production
        # does. Service Group=RESEARCH so the CI order is deliverable; the CLIA-exclusion and
        # unparseable-file branches are covered by tests/test_order_info_file.py rather than
        # here, since this test is the end-to-end delivery path.
        oi = (
            "SampleID\\tProject\\tInstitute\\tCustomer\\tLibrarytype\\tDescription\\tPlatform\\t"
            "Species\\tSampleType\\tApplicationType\\tRunningType\\tRunScale\\tCount\\tGasketID\\t"
            "Ref_ver\\tSSBaitDesignID\\tContract\\tLibrary Kit\\tLibrary Protocol\\t"
            "Service Group\\tpl Id\\n"
        )
        for sample_id in SAMPLE_DIRS:
            oi += (
                f"{sample_id}\\t{WGS_ORDER_ID}\\tCI Institute\\tCI Test\\t"
                f"TruSeq DNA PCR Free (350)\\tBWA-GATK4\\tNovaSeqX\\t{CI_ORDER_INFO_SPECIES}\\tgDNA\\t"
                f"Whole Genome Resequencing\\tThroughput Run\\t151 X 2bp (paired ends)\\t1.000\\t\\t"
                f"hg38\\tnull\\tF\\t\\t\\t{CI_ORDER_INFO_SERVICE_GROUP}\\tRAW001\\n"
            )
        cmds.append(f"printf '{oi}' > {CI_WGS_ANALYSIS_DIR}/OrderInfo.txt")

    _ssh_exec("\n".join(cmds), timeout=TIMEOUT_STAGE)

    # SQS files are produced for real by the DAG's sqs_submit/sqs_watch tasks
    # via SGE on the cluster.  sqs_submit's bash script now activates the bi2
    # conda env (which has pandas) so sqs_merge.py can run on the SGE node —
    # see plugins/order_delivery_qc.py:sqs_submit.

    logger.info("Phase 1 complete: files staged, pipeline symlinks, and ROL/WGS analysis structure created")


# ---------------------------------------------------------------------------
# Phase 1b: QSUB — submit a real SGE job via qsub and walk the qstat→rc-file
# flow that watch_sge_job uses.  This catches infrastructure regressions in
# the SGE polling path (qstat hangs, the job's self-reported exit code missing)
# that DAG-level integration alone may not surface.
# ---------------------------------------------------------------------------
QSUB_QUEUE = os.environ.get("CI_QSUB_QUEUE", "all.q")
QSUB_REMOTE_BASE = os.environ.get("CI_QSUB_REMOTE_BASE", "/data/shared/Analysis/BI/tmp")
QSUB_TIMEOUT = int(os.environ.get("CI_QSUB_TIMEOUT", "180"))
QSUB_POLL_INTERVAL = int(os.environ.get("CI_QSUB_POLL_INTERVAL", "10"))
# Deterministic per-pipeline SGE smoke workspace — shared by phase_qsub and cleanup_remote
# (so a run that fails before phase_qsub's inline cleanup still removes it).
CI_QSUB_WORKSPACE = f"{QSUB_REMOTE_BASE}/ci_qsub_{CI_PIPELINE_ID}"


def phase_qsub():
    """SGE submission smoke: SUBMIT a tiny job, confirm SGE accepted it into the queue,
    then ABORT it (qdel) — do NOT wait for it to schedule + run + finish.

    The signal we want is "LIFT can submit to SGE": qsub returns a job id and qstat sees
    it queued. Actually running a trivial echo on a compute node adds minutes of queue-wait
    wall-clock for no extra CI value and stalls badly when the cluster is busy (the old
    qstat-until-gone poll + rc-file + sentinel reads). So submit → verify acceptance → qdel.
    Best-effort on qstat/qdel latency: a job that submitted fine must not fail the smoke on
    cluster slowness (the parsed job id is itself proof the queue accepted it).
    """
    import re as _re

    logger.info("=== Phase 1b: QSUB smoke (submit → verify acceptance → abort) ===")

    workspace = CI_QSUB_WORKSPACE
    script = f"{workspace}/ci_qsub.sh"
    stdout_log = f"{workspace}/stdout.log"
    stderr_log = f"{workspace}/stderr.log"

    # One SSH call: workspace mkdir + trivial payload write. The job body is irrelevant
    # (we abort before it runs); it only needs to be a valid script that qsub accepts.
    _ssh_exec(
        f"set -e\nmkdir -p {workspace}\n"
        f"cat > {script} <<'LIFT_QSUB_EOF'\n"
        f"#!/bin/bash\n"
        f"echo LIFT_CI_QSUB_OK\n"
        f"LIFT_QSUB_EOF\n"
        f"chmod a+rx {script}",
        timeout=TIMEOUT_STAGE,
    )

    qsub_cmd = (
        f"qsub -N ci_qsub_{CI_PIPELINE_ID} -l qname={QSUB_QUEUE} -pe peXMAS 1 "
        f"-wd {workspace} -o {stdout_log} -e {stderr_log} -S /bin/bash {script}"
    )
    out = _ssh_exec(qsub_cmd, timeout=TIMEOUT_STAGE).strip()
    match = _re.search(r"job[-\s]+(\d+)", out, _re.I)
    if not match:
        raise RuntimeError(f"phase_qsub: could not parse job id from qsub output: {out!r}")
    job_id = match.group(1)
    logger.info("phase_qsub: submitted job_id=%s (queue accepted the submission)", job_id)

    # Confirm SGE knows the job (accepted + queued/running). qstat -j exit 0 = known;
    # exit != 0 = it already left the queue (ran fast) — both prove submission worked.
    try:
        subprocess.run(
            ["sshpass", "-p", SSH_PASSWORD, "ssh", "-o", "StrictHostKeyChecking=no",
             f"{SSH_USER}@{SSH_HOST}" if SSH_USER else SSH_HOST,
             f"qstat -j {job_id} >/dev/null 2>&1"],
            check=True, capture_output=True, timeout=QSUB_POLL_INTERVAL + 30,
        )
        logger.info("phase_qsub: job %s confirmed in the SGE queue", job_id)
    except subprocess.CalledProcessError:
        logger.info("phase_qsub: job %s already left the queue — submission verified", job_id)
    except subprocess.TimeoutExpired:
        logger.warning("phase_qsub: qstat -j %s timed out; job id parsed at submit = acceptance proof", job_id)

    # Abort the job (do NOT wait for it to run) and remove the workspace. Best-effort.
    try:
        _ssh_exec(f"qdel {job_id} >/dev/null 2>&1 || true; rm -rf {workspace}", timeout=120)
    except Exception as e:
        logger.warning("phase_qsub: qdel/cleanup failed (non-fatal): %s", e)
    logger.info("Phase 1b complete: qsub submission verified; job aborted (not run to completion)")


# ---------------------------------------------------------------------------
# Phase 2: SEED — insert test rows into production DB
# ---------------------------------------------------------------------------
def _resolve_remote_fastq_paths(sample_id: str) -> tuple[str, str]:
    """List the remote staged dir for a sample and return (fq1, fq2) paths sorted."""
    stdout = _ssh_exec(f"ls {REMOTE_STAGED_DIR}/{sample_id}/*.fastq.gz")
    fastq_files = sorted(stdout.strip().split("\n"))
    if len(fastq_files) < 2:
        raise RuntimeError(f"Expected 2 FASTQ files for {sample_id}, found {len(fastq_files)}")
    return fastq_files[0], fastq_files[1]


def phase_seed():
    """Insert test rows into order_level_deliverables_info, active_orders, sample_sheet_for_delivery."""
    logger.info("=== Phase 2: SEED ===")

    conn = get_db_conn()
    try:
        with conn.cursor() as cur:
            # Ensure the lane-gate table exists before seeding/cleaning it.
            cur.execute(SAMPLE_LIB_DETAILS_DDL)
            # Ensure order_level_deliverables_info schema is current before seeding.
            # In production the order_info_scheduler DAG runs this migrate-then-insert;
            # phase_seed inserts directly, so mirror that ordering here or a newly added
            # column (e.g. email1) won't exist on the pre-existing dev DB table.
            cur.execute(ORDER_LEVEL_DELIVERABLES_INFO_DDL)
            cur.execute(ORDER_LEVEL_DELIVERABLES_INFO_MIGRATION_SQL)
            conn.commit()
            # Clean orphaned CI rows from previous pipelines that were cancelled
            # without cleanup.  Without this, stale asset events whose order_id
            # still exists in the DB will be treated as valid by the prepare task,
            # stealing the delivery run slot from the current pipeline's order.
            cur.execute(
                'DELETE FROM "order_level_deliverables_info"'
                " WHERE order_id LIKE 'CI_ROL_%%' OR order_id LIKE 'CI_FLEXSEQ_%%' OR order_id LIKE 'CI_WGS_%%'",
            )
            cur.execute(
                'DELETE FROM "active_orders"'
                " WHERE order_id LIKE 'CI_ROL_%%' OR order_id LIKE 'CI_FLEXSEQ_%%' OR order_id LIKE 'CI_WGS_%%'",
            )
            cur.execute(
                'DELETE FROM "sample_sheet_for_delivery"'
                " WHERE project LIKE 'CI_ROL_%%' OR project LIKE 'CI_FLEXSEQ_%%' OR project LIKE 'CI_WGS_%%'",
            )
            cur.execute(
                'DELETE FROM "sample_lib_details"'
                " WHERE order_id LIKE 'CI_ROL_%%' OR order_id LIKE 'CI_FLEXSEQ_%%' OR order_id LIKE 'CI_WGS_%%'",
            )
            conn.commit()

            # 1. order_level_deliverables_info — two rows
            # yield_pass_cnt=0: CI has no real getWorksheetData API so lib_id stays NULL → lib_id_count=0
            # DO UPDATE to overwrite stale rows from crashed previous runs
            # applion_type_nm drives nfcore_resolve: set it on the FLEXSEQ order only when a
            # CI_NFCORE_PIPELINE is requested, so flex_seq_delivery runs that pipeline.
            # smpl_spe_nm: wgs_order_poller only triggers human orders, so the WGS row must carry
            # the exact species string. Leaving it NULL (as this seed used to) makes the poller
            # skip the order silently and Phase 4 times out with "No DAG run found".
            _order_rows = (
                ([(FLEXSEQ_ORDER_ID, "Fast-seq", None, None, NFCORE_APPLION_TYPE_NM, None)] if RUN_FLEXSEQ else [])
                + ([(ROL_ORDER_ID, None, None, None, None, None)] if RUN_ROL else [])
                + ([(WGS_ORDER_ID, None, "[Raw data only] Raw data", "NovaSeqX", None, CI_DB_SPECIES)] if RUN_WGS else [])
            )
            for order_id, ord_grde, anly_info, pltfom, applion_type, smpl_spe in _order_rows:
                cur.execute(
                    """
                    INSERT INTO "order_level_deliverables_info"
                        (order_id, ord_grde_nm, cstmrId, email1, lib_resl_rsn_nm, status,
                         yield_pass_cnt, cstmr_name, anly_info_nm, pltfom_nm, applion_type_nm,
                         smpl_spe_nm)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (order_id) DO UPDATE SET
                        ord_grde_nm = EXCLUDED.ord_grde_nm,
                        cstmrId = EXCLUDED.cstmrId,
                        email1 = EXCLUDED.email1,
                        lib_resl_rsn_nm = EXCLUDED.lib_resl_rsn_nm,
                        status = EXCLUDED.status,
                        yield_pass_cnt = EXCLUDED.yield_pass_cnt,
                        cstmr_name = EXCLUDED.cstmr_name,
                        anly_info_nm = EXCLUDED.anly_info_nm,
                        pltfom_nm = EXCLUDED.pltfom_nm,
                        applion_type_nm = EXCLUDED.applion_type_nm,
                        smpl_spe_nm = EXCLUDED.smpl_spe_nm
                    """,
                    (order_id, ord_grde, TEST_EMAIL, TEST_EMAIL, "sFTP", "ready", 0, "CI Test",
                     anly_info, pltfom, applion_type, smpl_spe),
                )
            logger.info(
                "Seeded order_level_deliverables_info: %s%s", TEST_ORDER_IDS,
                f" (FLEXSEQ applion_type_nm={NFCORE_APPLION_TYPE_NM!r} → nf-core {CI_NFCORE_PIPELINE})"
                if CI_NFCORE_PIPELINE else "",
            )

            # 2. active_orders — selected ILMN orders (ROL/WGS)
            _active = (
                ([(ROL_ORDER_ID, "ROL")] if RUN_ROL else [])
                + ([(WGS_ORDER_ID, "WGR")] if RUN_WGS else [])
            )
            for oid, app in _active:
                cur.execute(
                    """
                    INSERT INTO "active_orders" (order_id, app_code)
                    VALUES (%s, %s)
                    ON CONFLICT (order_id) DO UPDATE SET
                        app_code = EXCLUDED.app_code
                    """,
                    (oid, app),
                )
            if _active:
                logger.info("Seeded active_orders: %s", ", ".join(o for o, _ in _active))

            # 3. sample_sheet_for_delivery — 2 samples x 2 orders = 4 rows
            # fq1/fq2 are intentionally NULL: resolve_fastq_paths will find them via
            # CI_PIPELINE_FASTQ_DIR symlinks (build_fq_patterns glob).
            # run_dir must be the basename (not full path) so build_fq_patterns can split
            # it correctly: parts[0]="ci", parts[1]="AN00000005".
            # DO UPDATE to overwrite stale rows (e.g. library_layout=NULL from older seed)
            # ROL is the multiplexing scenario → one row per (sample, lane) so the gate
            # sees required_lane_cnt == len(CI_ROL_LANES). Other orders stay single-lane.
            ss_rows = 0
            for order_id in TEST_ORDER_IDS:
                lanes = CI_ROL_LANES if order_id == ROL_ORDER_ID else ["1"]
                for sample_id in SAMPLE_DIRS:
                    for lane in lanes:
                        unique_key = f"{order_id}_{sample_id}_L{lane}"
                        cur.execute(
                            """
                            INSERT INTO "sample_sheet_for_delivery"
                                (run_dir, source_file, dir_num, sample_id, project, lane,
                                 run_scale, library_layout, unique_key)
                            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                            ON CONFLICT (unique_key) DO UPDATE SET
                                run_dir = EXCLUDED.run_dir,
                                source_file = EXCLUDED.source_file,
                                dir_num = EXCLUDED.dir_num,
                                sample_id = EXCLUDED.sample_id,
                                project = EXCLUDED.project,
                                lane = EXCLUDED.lane,
                                run_scale = EXCLUDED.run_scale,
                                library_layout = EXCLUDED.library_layout
                            """,
                            (CI_RUN_BASENAME, "ci_test", 1, sample_id, order_id, lane,
                             "150x2", "PE", unique_key),
                        )
                        ss_rows += 1

            # sample_lib_details: seed the ROL order's libraries as Multiplexing Run so
            # the lane gate evaluates them (it reads run_type_nm from this table). The
            # gate computes required/pass/lane_complete itself when the poller runs.
            # ROL-specific — only seed when the ROL scenario runs.
            if RUN_ROL:
                for sample_id in SAMPLE_DIRS:
                    cur.execute(
                        """
                        INSERT INTO "sample_lib_details"
                            (order_id, smpl_id, lib_id, ord_smpl_nm, lib_nm, run_type_nm)
                        VALUES (%s, %s, %s, %s, %s, %s)
                        ON CONFLICT (order_id, lib_id) DO UPDATE SET
                            smpl_id = EXCLUDED.smpl_id,
                            ord_smpl_nm = EXCLUDED.ord_smpl_nm,
                            lib_nm = EXCLUDED.lib_nm,
                            run_type_nm = EXCLUDED.run_type_nm
                        """,
                        (ROL_ORDER_ID, f"{sample_id}_S", f"{sample_id}_LIB", sample_id,
                         sample_id, "Multiplexing Run"),
                    )
            logger.info(
                "Seeded sample_sheet_for_delivery: %d rows; sample_lib_details: %d ROL libs",
                ss_rows, len(SAMPLE_DIRS) if RUN_ROL else 0,
            )

        conn.commit()
    finally:
        conn.close()
    logger.info("Phase 2 complete: DB seeded")


# ---------------------------------------------------------------------------
# Phase 3: TRIGGER — force-fire pollers via Airflow REST API
# ---------------------------------------------------------------------------
def _trigger_dag(dag_id: str) -> str:
    """Trigger a DAG run and return its dag_run_id."""
    resp = airflow_api("POST", f"dags/{dag_id}/dagRuns", json={
        "logical_date": None,
        "conf": {},
    })
    run_id = resp.json()["dag_run_id"]
    logger.info("Triggered %s -> run_id=%s", dag_id, run_id)
    return run_id


def _poll_dag_run(dag_id: str, run_id: str, timeout: int) -> str:
    """Poll a DAG run until it reaches a terminal state. Returns the state."""
    deadline = time.time() + timeout
    consecutive_errors = 0
    while time.time() < deadline:
        try:
            resp = airflow_api("GET", f"dags/{dag_id}/dagRuns/{run_id}")
            state = resp.json()["state"]
            consecutive_errors = 0
            if state in ("success", "failed"):
                return state
        except requests.RequestException as e:
            consecutive_errors += 1
            logger.warning("Transient API error polling %s/%s (%d/5): %s", dag_id, run_id, consecutive_errors, e)
            if consecutive_errors >= 5:
                raise
        time.sleep(5)
    raise TimeoutError(f"{dag_id}/{run_id} did not finish within {timeout}s")


# All DAGs that must be unpaused for the integration test
CI_DAGS = (
    (["flex_seq_poller", "flex_seq_delivery"] if RUN_FLEXSEQ else [])
    + ["ci_failure_probe"]
    + (["rol_order_poller"] if RUN_ROL else [])
    + (["wgs_order_poller"] if RUN_WGS else [])
    + (["ILMN_raw_data_only_delivery"] if RUN_ROL else [])
    + (["WGS_raw_data_delivery"] if RUN_WGS else [])
)


def _set_dag_paused(dag_id: str, paused: bool):
    """Pause or unpause a DAG via the Airflow API."""
    airflow_api("PATCH", f"dags/{dag_id}", json={"is_paused": paused})
    logger.info("DAG %s %s", dag_id, "paused" if paused else "unpaused")


# Original is_paused state of every DAG the test toggles, captured once at startup so
# cleanup can RESTORE it instead of force-pausing. On prod flex_seq_poller is a live
# DAG; force-pausing it would silently disable real polling after every run.
_ORIGINAL_PAUSE: dict[str, bool] = {}


def _capture_original_pause_states():
    """Record each CI_DAGS DAG's current is_paused so cleanup can restore it."""
    for dag_id in CI_DAGS:
        try:
            resp = airflow_api("GET", f"dags/{dag_id}")
            _ORIGINAL_PAUSE[dag_id] = bool(resp.json().get("is_paused", True))
        except Exception:
            logger.warning("Startup: failed to read pause state of %s", dag_id, exc_info=True)
            _ORIGINAL_PAUSE[dag_id] = True


def _run_id_belongs_to_test_orders(run_id: str) -> bool:
    """True if a delivery run_id was generated for one of THIS pipeline's orders.

    The poller triggers deliveries with run_id '{order_id}_{date}', and every CI
    order_id is unique per pipeline (it embeds CI_PIPELINE_ID). Matching on this
    is what makes the delivery-run sweeps pipeline-scoped: they never match a
    concurrently-running pipeline's delivery run (different order_id, different
    run_id), so they cannot cross-delete a peer pipeline's in-flight run.
    """
    return any(run_id == oid or run_id.startswith(f"{oid}_") for oid in TEST_ORDER_IDS)


def _delete_test_delivery_runs(reason: str) -> None:
    """Delete THIS pipeline's delivery DAG runs in ANY state (success included).

    The poller uses TriggerDagRunOperator(skip_when_already_exists=True) with the
    date-based run_id '{order_id}_{date}'. If an earlier attempt of the SAME
    pipeline (same CI_PIPELINE_ID -> same order_id -> same run_id) already created
    that run and left it in a terminal 'success' state, the poller silently skips
    re-triggering it — so prepare never runs, dag_run_id is never set, and
    phase_monitor times out. cleanup/clear must therefore delete our own orders'
    runs regardless of state, not just failed/queued/running.

    Two independent SAFETY nets protect real customer deliveries, which live on
    these same DAGs in prod: the run_id must both start with 'CI_' AND belong to
    TEST_ORDER_IDS.
    """
    for dag_id in ["flex_seq_delivery", "ILMN_raw_data_only_delivery"]:
        try:
            resp = airflow_api("GET", f"dags/{dag_id}/dagRuns", params={
                "order_by": "-logical_date",
                "limit": 100,
            })
            for run in resp.json().get("dag_runs", []):
                run_id = run["dag_run_id"]
                if not run_id.startswith("CI_"):
                    continue  # never touch real prod deliveries
                if not _run_id_belongs_to_test_orders(run_id):
                    continue  # pipeline-scoped: skip other pipelines' CI runs
                try:
                    if run["state"] in ("running", "queued"):
                        airflow_api("PATCH", f"dags/{dag_id}/dagRuns/{run_id}",
                                    json={"state": "failed"})
                    airflow_api("DELETE", f"dags/{dag_id}/dagRuns/{run_id}")
                    logger.info("Deleted %s delivery run: %s (was %s) [%s]",
                                dag_id, run_id, run["state"], reason)
                except Exception as e:
                    logger.warning("Failed to delete %s/%s: %s", dag_id, run_id, e)
        except Exception as e:
            logger.warning("Failed to list runs for %s: %s", dag_id, e)


def _clear_stale_delivery_runs():
    """Before triggering, delete any delivery runs left over from a PRIOR attempt
    of this pipeline so the poller's skip_when_already_exists trigger fires fresh.
    See _delete_test_delivery_runs for the full rationale."""
    _delete_test_delivery_runs(reason="pre-trigger")


POLLER_DAGS = (
    (["flex_seq_poller"] if RUN_FLEXSEQ else [])
    + (["rol_order_poller"] if RUN_ROL else [])
    + (["wgs_order_poller"] if RUN_WGS else [])
)


def phase_trigger() -> str:
    """Trigger the three per-app pollers (flex-seq / ROL / WGS), wait for each
    to succeed.

    Returns an ISO timestamp captured before triggering, used by phase_monitor
    to filter for delivery runs created after this point.
    """
    logger.info("=== Phase 3: TRIGGER ===")

    # Clear stale delivery runs from previous CI to avoid picking up old events
    _clear_stale_delivery_runs()

    delivery_dags = (
        (["flex_seq_delivery"] if RUN_FLEXSEQ else [])
        + (["ILMN_raw_data_only_delivery"] if RUN_ROL else [])
        + (["WGS_raw_data_delivery"] if RUN_WGS else [])
    )
    for dag_id in delivery_dags:
        _set_dag_paused(dag_id, False)

    # Wait for the scheduler to create runs from any stale pending asset events,
    # then clear them so they don't consume the slot that our new poller events need.
    time.sleep(10)
    _clear_stale_delivery_runs()

    for poller in POLLER_DAGS:
        _set_dag_paused(poller, False)

    poller_runs: dict[str, str] = {}
    for poller in POLLER_DAGS:
        poller_runs[poller] = _trigger_dag(poller)

    try:
        for poller, run_id in poller_runs.items():
            state = _poll_dag_run(poller, run_id, TIMEOUT_TRIGGER)
            if state != "success":
                raise RuntimeError(f"{poller} finished with state={state}")
            logger.info("%s completed successfully", poller)
    finally:
        # Re-pause pollers IMMEDIATELY to prevent scheduled fires from emitting
        # empty trigger events.
        for poller in POLLER_DAGS:
            try:
                _set_dag_paused(poller, True)
            except Exception:
                logger.warning("Failed to re-pause %s", poller, exc_info=True)

    from datetime import datetime, timezone
    trigger_ts = datetime.now(timezone.utc).isoformat()
    logger.info("Trigger timestamp: %s", trigger_ts)

    logger.info("Phase 3 complete: per-app pollers triggered and succeeded")
    return trigger_ts


# The gate persists its result asynchronously relative to the poller run finishing
# (the poll DAG returns once triggers are prepared; the DB writes commit around the
# same time). Poll for the expected end-state instead of reading once, so a small
# timing skew does not fail the run.
GATE_CHECK_TIMEOUT = 180
GATE_CHECK_POLL_INTERVAL = 5


def _gate_state(cur, expected_lanes: int) -> tuple[bool, str]:
    """Evaluate the ROL gate assertions against a fresh cursor.

    Returns (ok, reason). reason describes the first unmet condition (for logging
    while polling and for the final error message).
    """
    cur.execute(
        'SELECT lib_id, required_lane_cnt, pass_lane_cnt, lane_complete'
        ' FROM "sample_lib_details" WHERE order_id = %s ORDER BY lib_id',
        (ROL_ORDER_ID,),
    )
    rows = cur.fetchall()
    if not rows:
        return False, f"no sample_lib_details rows for {ROL_ORDER_ID}"
    for lib_id, req, passed, complete in rows:
        if req != expected_lanes or passed != expected_lanes or not complete:
            return False, (
                f"lib {lib_id} got required={req} pass={passed} lane_complete={complete} "
                f"(want required={expected_lanes} pass={expected_lanes} lane_complete=True)"
            )

    cur.execute(
        'SELECT status FROM "order_level_deliverables_info" WHERE order_id = %s',
        (ROL_ORDER_ID,),
    )
    row = cur.fetchone()
    status = row[0] if row else None
    if status not in ("triggered", "delivery_triggered"):
        return False, (
            f"order_level_deliverables_info.status={status!r} "
            "(want 'triggered'/'delivery_triggered')"
        )

    cur.execute(
        'SELECT parsing_status FROM "active_orders" WHERE order_id = %s',
        (ROL_ORDER_ID,),
    )
    row = cur.fetchone()
    parsing_status = row[0] if row else None
    if parsing_status == "incomplete":
        return False, "active_orders.parsing_status='incomplete' (gate held a complete order)"

    return True, f"{len(rows)} libs lane-complete, status={status}, parsing_status={parsing_status}"


def phase_check_gate():
    """Phase 3b: GATE CHECK — verify the ROL multiplexing lane gate evaluated the
    seeded 2-lane order as complete and triggered it (did not hold). This is the
    'check parsing_status in the db' step of the multiplexing scenario.

    Polls up to GATE_CHECK_TIMEOUT for the gate to persist (async vs poller finish):
      - sample_lib_details ROL libs: required_lane_cnt == pass_lane_cnt == len(CI_ROL_LANES)
        and lane_complete is TRUE (the gate computed multi-lane completeness)
      - order_level_deliverables_info.status in ('triggered','delivery_triggered')
      - active_orders.parsing_status != 'incomplete' (the gate did not hold)
    """
    logger.info("=== Phase 3b: GATE CHECK ===")
    expected_lanes = len(CI_ROL_LANES)
    deadline = time.time() + GATE_CHECK_TIMEOUT
    reason = "not evaluated"
    while True:
        conn = get_db_conn()  # fresh connection each poll → sees committed gate writes
        try:
            with conn.cursor() as cur:
                ok, reason = _gate_state(cur, expected_lanes)
        finally:
            conn.close()
        if ok:
            logger.info("Gate: %s", reason)
            logger.info("Phase 3b complete: ROL lane gate triggered the complete 2-lane order")
            return
        if time.time() >= deadline:
            raise RuntimeError(
                f"phase_check_gate: {reason} — gate did not run or did not persist "
                f"within {GATE_CHECK_TIMEOUT}s"
            )
        logger.info("phase_check_gate: not ready (%s); retry in %ds", reason, GATE_CHECK_POLL_INTERVAL)
        time.sleep(GATE_CHECK_POLL_INTERVAL)


# ---------------------------------------------------------------------------
# Phase 4: MONITOR — watch delivery DAGs, auto-approve HITL
# ---------------------------------------------------------------------------
def _find_delivery_run(dag_id: str, order_id: str, timeout: int) -> str:
    """Find the delivery DAG run that prepare assigned to the given order_id.

    The prepare task sets order_level_deliverables_info.dag_run_id once it
    resolves order_id from conf or triggering_asset_events extras. We poll the
    DB rather than listing runs via the Airflow API so we don't accidentally
    pick up spurious asset-triggered runs (e.g. from a scheduled poller fire
    that emitted an empty asset event with no order_id). Empty-event runs fail
    in prepare without ever updating dag_run_id, so the DB naturally points to
    the correct run.
    """
    deadline = time.time() + timeout
    consecutive_errors = 0
    while time.time() < deadline:
        try:
            conn = get_db_conn()
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        'SELECT dag_run_id, triggered_dag_id'
                        ' FROM "order_level_deliverables_info" WHERE order_id = %s',
                        (order_id,),
                    )
                    row = cur.fetchone()
                    if row and row[0] and row[1] == dag_id:
                        logger.info(
                            "Found delivery run via DB: %s/%s (order=%s)",
                            dag_id, row[0], order_id,
                        )
                        return row[0]
            finally:
                conn.close()
            consecutive_errors = 0
        except psycopg2.OperationalError as e:
            consecutive_errors += 1
            logger.warning(
                "Transient DB error finding delivery run for %s (%d/5): %s",
                dag_id, consecutive_errors, e,
            )
            if consecutive_errors >= 5:
                raise
        time.sleep(5)
    raise TimeoutError(
        f"No DAG run found for {dag_id} (order_id={order_id}) within {timeout}s"
    )


def _approve_hitl_task(dag_id: str, run_id: str, task_id: str = "lims_upload_approval") -> None:
    """Mark an ApprovalOperator task as success to bypass HITL in CI."""
    airflow_api(
        "PATCH",
        f"dags/{dag_id}/dagRuns/{run_id}/taskInstances/{task_id}",
        json={"new_state": "success"},
    )
    logger.info("CI: auto-approved HITL task %s/%s/%s", dag_id, run_id, task_id)


def _check_task_failures(dag_id: str, run_id: str) -> list[str]:
    """Return list of task_ids that have permanently failed (all retries exhausted).

    Only reports 'failed' and 'upstream_failed', NOT 'up_for_retry' — transient
    errors (SSH timeouts, qacct delays) recover on retry and should not trigger
    fast-fail.
    """
    try:
        resp = airflow_api(
            "GET",
            f"dags/{dag_id}/dagRuns/{run_id}/taskInstances",
            params={"limit": 100},
        )
        failing = []
        for ti in resp.json().get("task_instances", []):
            state = ti.get("state")
            if state in ("failed", "upstream_failed"):
                failing.append(f"{ti['task_id']} ({state})")
        return failing
    except requests.RequestException:
        return []


# Both delivery DAGs gate their LIMS submission behind a lims_upload_approval HITL task;
# the monitor must force-approve it or integration runs hang until TIMEOUT_MONITOR.
HITL_DAGS = {"ILMN_raw_data_only_delivery", "WGS_raw_data_delivery"}


def phase_monitor(trigger_ts: str) -> dict[tuple[str, str], str]:
    """Wait for all delivery runs to succeed.

    ILMN_raw_data_only_delivery: auto-approve lims_upload_approval (HITL)
    when deferred, then must also reach 'success'.  All polled concurrently.

    CI fast-fail: if any task enters failed state, the DAG run is
    cancelled immediately instead of waiting for Airflow retries to exhaust.

    Returns the (dag_id, order_id) -> run_id mapping so phase_summary can
    inspect the runs after the test passes.
    """
    logger.info("=== Phase 4: MONITOR ===")

    # Each entry: (dag_id, order_id) → run_id
    run_keys: list[tuple[str, str]] = []
    run_ids: dict[tuple[str, str], str] = {}
    for dag_id, order_id in DELIVERY_RUNS:
        key = (dag_id, order_id)
        run_ids[key] = _find_delivery_run(dag_id, order_id, timeout=TIMEOUT_FIND_RUN)
        run_keys.append(key)

    logger.info("Polling %d delivery runs (auto-approving HITL gates)", len(run_keys))
    deadline = time.time() + TIMEOUT_MONITOR
    done = {k: False for k in run_keys}
    hitl_approved = {k: False for k in run_keys}
    consecutive_errors = 0

    while time.time() < deadline:
        try:
            for key in run_keys:
                if done[key]:
                    continue
                dag_id, order_id = key
                rid = run_ids[key]
                resp = airflow_api(
                    "GET",
                    f"dags/{dag_id}/dagRuns/{rid}",
                )
                state = resp.json()["state"]
                if state == "success":
                    done[key] = True
                    logger.info("%s/%s completed successfully", dag_id, order_id)
                elif state == "failed":
                    raise RuntimeError(f"{dag_id}/{order_id} finished with state=failed")
                else:
                    if dag_id in HITL_DAGS:
                        # CI: the lims_upload_approval HITL gate must ALWAYS pass. Force it to
                        # success as soon as the task is executing/waiting (its upstreams are
                        # done), and re-attempt every tick until it sticks — no one-shot latch,
                        # no dependence on catching the exact 'deferred' moment.
                        try:
                            ti_resp = airflow_api(
                                "GET",
                                f"dags/{dag_id}/dagRuns/{rid}"
                                f"/taskInstances/lims_upload_approval",
                            )
                            appr_state = ti_resp.json().get("state")
                            if appr_state in ("deferred", "up_for_reschedule", "running", "restarting", "failed"):
                                _approve_hitl_task(dag_id, rid)
                                hitl_approved[key] = True
                        except requests.RequestException:
                            pass
                    # lims_upload_approval is force-approved above, so never fast-fail on it.
                    failing = [
                        f for f in _check_task_failures(dag_id, rid)
                        if not f.startswith("lims_upload_approval ")
                    ]
                    if failing:
                        logger.error("CI fast-fail: %s/%s task failure detected: %s", dag_id, order_id, failing)
                        raise RuntimeError(f"{dag_id}/{order_id} task(s) failing: {', '.join(failing)}")

            consecutive_errors = 0
        except (RuntimeError, TimeoutError):
            raise
        except requests.RequestException as e:
            consecutive_errors += 1
            logger.warning(
                "Transient API error in monitor loop (%d/5): %s", consecutive_errors, e
            )
            if consecutive_errors >= 5:
                raise

        if all(done.values()):
            break
        time.sleep(5)

    for key in run_keys:
        dag_id, order_id = key
        if not done[key]:
            extra = ""
            if dag_id in HITL_DAGS:
                extra = f" (hitl_approved={hitl_approved[key]})"
            raise TimeoutError(f"{dag_id}/{order_id} did not finish within {TIMEOUT_MONITOR}s{extra}")

    for key in run_keys:
        dag_id, order_id = key
        _verify_all_tasks_passed(dag_id, run_ids[key])
        # When a nf-core pipeline was requested, the flex_seq nf-core job must PROVE the chain
        # actually ran — not silently skip. A skipped chain still reaches success, so without
        # this assert integration:flexseq:nfcore:* would pass green even if nf-core never fired.
        if CI_NFCORE_PIPELINE and dag_id == "flex_seq_delivery" and order_id == FLEXSEQ_ORDER_ID:
            _verify_nfcore_ran(dag_id, run_ids[key], CI_NFCORE_PIPELINE)

    logger.info("Phase 4 complete: all %d delivery runs succeeded (all tasks verified)", len(run_keys))
    return run_ids


def _verify_all_tasks_passed(dag_id: str, run_id: str) -> None:
    """Check all task instances in a DAG run; raise if any failed."""
    resp = airflow_api(
        "GET",
        f"dags/{dag_id}/dagRuns/{run_id}/taskInstances",
        params={"limit": 100},
    )
    failed_tasks = []
    for ti in resp.json().get("task_instances", []):
        state = ti.get("state")
        task_id = ti.get("task_id")
        if state in ("failed", "upstream_failed"):
            failed_tasks.append(f"{task_id} ({state})")
    if failed_tasks:
        raise RuntimeError(
            f"{dag_id}/{run_id}: {len(failed_tasks)} task(s) failed: "
            + ", ".join(failed_tasks)
        )
    logger.info(
        "Task verification passed for %s/%s — all tasks OK", dag_id, run_id
    )


def _verify_nfcore_ran(dag_id: str, run_id: str, pipeline: str) -> None:
    """Assert the mapped nf-core chain actually EXECUTED for this run (not skipped).

    flex_seq_delivery's nf-core branch is dynamically mapped over nfcore_resolve's
    output: a matched applion_type_nm expands to one pipeline (nfcore_run/zip run),
    an unmatched one expands to zero (those tasks are 'skipped') — the DAG reaches
    'success' either way. When CI_NFCORE_PIPELINE requested a pipeline, a skip is a
    real failure, so require nfcore_run AND nfcore_zip to have a 'success' instance.
    (Mapped tasks report one instance per map_index plus a map_index=-1 summary;
    a live expansion yields a map_index=0 'success', a zero-expansion only a
    'skipped' summary.)
    """
    resp = airflow_api(
        "GET",
        f"dags/{dag_id}/dagRuns/{run_id}/taskInstances",
        params={"limit": 100},
    )
    states: dict[str, set] = {}
    for ti in resp.json().get("task_instances", []):
        states.setdefault(ti.get("task_id"), set()).add(ti.get("state"))
    required = ("nfcore_run", "nfcore_zip")
    missing = [t for t in required if "success" not in states.get(t, set())]
    if missing:
        detail = ", ".join(
            f"{t}={sorted(states[t]) if states.get(t) else ['<absent>']}" for t in required
        )
        raise RuntimeError(
            f"{dag_id}/{run_id}: nf-core pipeline {pipeline!r} was requested but the chain did "
            f"not run to success (nfcore_resolve likely mapped to no pipeline and skipped it). "
            f"Task states: {detail}"
        )
    logger.info(
        "nf-core verification passed for %s/%s: pipeline=%s (nfcore_run + nfcore_zip succeeded)",
        dag_id, run_id, pipeline,
    )


# ---------------------------------------------------------------------------
# Summary — log delivered files and generated reports to CI_summary/
# ---------------------------------------------------------------------------
def _list_ftp_files(order_id: str) -> list[str]:
    """Best-effort recursive FTP listing for an order. Returns relative paths.

    Returns [] on any error so summary writing never blocks on FTP issues
    (the FTP server is not reachable from the CI runner in the current setup).
    """
    try:
        ftp = _get_ftp_connection()
    except Exception as e:
        logger.warning("Summary: FTP connect failed for %s: %s", order_id, e)
        return []
    delivered: list[str] = []
    try:
        ftp_dir = f"{TEST_EMAIL}/{order_id}"

        def _walk(path: str, rel: str):
            entries: list[str] = []
            try:
                ftp.retrlines(f"LIST {path}", entries.append)
            except Exception:
                return
            for entry in entries:
                parts = entry.split()
                if not parts:
                    continue
                name = parts[-1]
                if entry.startswith("d"):
                    _walk(f"{path}/{name}", f"{rel}/{name}" if rel else name)
                else:
                    delivered.append(f"{rel}/{name}" if rel else name)

        _walk(ftp_dir, "")
    finally:
        try:
            ftp.quit()
        except Exception:
            pass
    return sorted(delivered)


def _list_remote_files(remote_dir: str, patterns: list[str]) -> list[str]:
    """Best-effort SSH listing of files in remote_dir matching any pattern."""
    if not patterns:
        return []
    expr = " -o ".join([f"-name '{p}'" for p in patterns])
    cmd = f"find {remote_dir} -type f \\( {expr} \\) 2>/dev/null | sort"
    try:
        out = _ssh_exec(cmd, timeout=60)
    except Exception as e:
        logger.warning("Summary: remote find failed for %s: %s", remote_dir, e)
        return []
    return [line for line in out.splitlines() if line.strip()]


def _get_run_duration(dag_id: str, run_id: str) -> str:
    """Return human-readable duration string for a DAG run, or '?' on error."""
    try:
        resp = airflow_api("GET", f"dags/{dag_id}/dagRuns/{run_id}")
        data = resp.json()
        start = data.get("start_date")
        end = data.get("end_date")
        if start and end:
            from datetime import datetime
            s = datetime.fromisoformat(start.replace("Z", "+00:00"))
            e = datetime.fromisoformat(end.replace("Z", "+00:00"))
            return f"{(e - s).total_seconds():.1f}s"
    except Exception:
        pass
    return "?"


# Per-order: (analysis_dir, [report file glob patterns])
_REPORT_PATTERNS = ["*.pdf", "*.json", "*.html", "stat.txt", "confirm.txt"]


def phase_summary(run_ids: dict[tuple[str, str], str], trigger_ts: str) -> None:
    """Write a per-run summary file to CI_summary/ listing delivered files
    and generated reports.  Best-effort: any per-order error is logged but
    does not abort the test (this runs after MONITOR has already passed).
    """
    logger.info("=== Phase: SUMMARY ===")
    from datetime import datetime, timezone

    now = datetime.now(timezone.utc)
    date_stamp = now.strftime("%Y-%m-%d_%H%M%S")
    summary_filename = f"{date_stamp}_MR{CI_MR_IID}_pipeline{CI_PIPELINE_ID}.log"

    try:
        CI_SUMMARY_DIR.mkdir(parents=True, exist_ok=True)
    except Exception as e:
        logger.warning("Summary: failed to create %s: %s", CI_SUMMARY_DIR, e)
        return

    summary_path = CI_SUMMARY_DIR / summary_filename
    lines: list[str] = []
    lines.append("=" * 72)
    lines.append("LIFT Integration Test — Summary")
    lines.append("=" * 72)
    lines.append(f"Generated      : {now.isoformat()}")
    lines.append(f"MR             : {CI_MR_IID}")
    lines.append(f"Pipeline ID    : {CI_PIPELINE_ID}")
    lines.append(f"Branch / Commit: {CI_COMMIT_REF} / {CI_COMMIT_SHA}")
    lines.append(f"Trigger TS     : {trigger_ts}")
    lines.append(f"Test orders    : {', '.join(TEST_ORDER_IDS)}")
    lines.append("")

    analysis_dirs = {
        FLEXSEQ_ORDER_ID: CI_FLEXSEQ_ANALYSIS_DIR,
        ROL_ORDER_ID: CI_ROL_ANALYSIS_DIR,
        WGS_ORDER_ID: CI_WGS_ANALYSIS_DIR,
    }

    for (dag_id, order_id), run_id in run_ids.items():
        lines.append("-" * 72)
        lines.append(f"Order: {order_id}")
        lines.append(f"  DAG          : {dag_id}")
        lines.append(f"  Run ID       : {run_id}")
        lines.append(f"  Duration     : {_get_run_duration(dag_id, run_id)}")

        delivered = _list_ftp_files(order_id)
        if delivered:
            lines.append(f"  Files sent ({len(delivered)}):")
            for f in delivered:
                lines.append(f"    {f}")
        else:
            lines.append("  Files sent   : (FTP not reachable from CI runner; skipped)")

        reports = _list_remote_files(analysis_dirs.get(order_id, ""), _REPORT_PATTERNS)
        if reports:
            lines.append(f"  Reports generated ({len(reports)}):")
            for r in reports:
                lines.append(f"    {r}")
        else:
            lines.append("  Reports      : (none found)")
        lines.append("")

    lines.append("=" * 72)
    body = "\n".join(lines) + "\n"

    try:
        summary_path.write_text(body)
        logger.info("Summary written to %s", summary_path)
    except Exception as e:
        logger.warning("Summary: failed to write %s: %s", summary_path, e)

    for ln in body.splitlines():
        logger.info(ln)


# ---------------------------------------------------------------------------
# Phase 5: VERIFY — check FTP for delivered files
# ---------------------------------------------------------------------------
def _get_ftp_connection() -> ftplib.FTP:
    """Create an FTP connection using Airflow's ftp_default connection."""
    conn_info = get_airflow_connection("ftp_default")
    host = conn_info["host"]
    login = conn_info.get("login", "")
    password = conn_info.get("password", "")
    port = conn_info.get("port") or 21
    ftp = ftplib.FTP()
    ftp.connect(host, port, timeout=30)
    ftp.login(login, password)
    return ftp


def _expected_fastq_filenames() -> set[str]:
    """Return set of FASTQ filenames from the test data sample dirs."""
    expected = set()
    for sample_id in SAMPLE_DIRS:
        sample_dir = TEST_DATA_DIR / sample_id
        for f in sample_dir.iterdir():
            if f.name.endswith(".fastq.gz"):
                expected.add(f.name)
    return expected


def phase_verify():
    """Verify all expected FASTQ files arrived at FTP destination."""
    logger.info("=== Phase 5: VERIFY ===")
    expected_files = _expected_fastq_filenames()
    logger.info("Expected FASTQ files: %s", expected_files)

    ftp = _get_ftp_connection()
    try:
        for order_id in TEST_ORDER_IDS:
            ftp_dir = f"{TEST_EMAIL}/{order_id}"
            logger.info("Checking FTP directory: %s", ftp_dir)

            # List files in the FTP directory (recursively flatten subdirs)
            delivered_files = set()

            def _walk_ftp(path: str):
                entries = []
                ftp.retrlines(f"LIST {path}", entries.append)
                for entry in entries:
                    parts = entry.split()
                    name = parts[-1]
                    if entry.startswith("d"):
                        _walk_ftp(f"{path}/{name}")
                    elif name.endswith(".fastq.gz"):
                        delivered_files.add(name)

            _walk_ftp(ftp_dir)
            logger.info("Delivered files for %s: %s", order_id, delivered_files)

            missing = expected_files - delivered_files
            if missing:
                raise RuntimeError(
                    f"FTP verification failed for {order_id}: missing files: {missing}"
                )
            logger.info("FTP verification passed for %s (%d files)", order_id, len(delivered_files))
    finally:
        ftp.quit()

    logger.info("Phase 5 complete: all FASTQ files verified on FTP")


def _capture_running() -> bool:
    try:
        out = subprocess.run(
            ["docker", "inspect", "-f", "{{.State.Running}}", CAPTURE_CONTAINER],
            capture_output=True, text=True, timeout=15,
        )
        return out.returncode == 0 and out.stdout.strip() == "true"
    except Exception:
        return False


def _set_webhook_connection():
    """Point the LIFT_gchat_webhook Airflow connection at the capture service. The
    notifier reads conn.host; it must be the full http URL (starts with http)."""
    def _exec(args):
        return subprocess.run(["docker", "exec", AIRFLOW_CONTAINER, "airflow"] + args,
                              capture_output=True, text=True, timeout=30)
    _exec(["connections", "delete", WEBHOOK_CONN_ID])
    add = _exec(["connections", "add", WEBHOOK_CONN_ID,
                 "--conn-json", json.dumps({"conn_type": "http", "host": CAPTURE_URL_FOR_AIRFLOW})])
    if add.returncode != 0:
        logger.warning("_set_webhook_connection: add rc=%d: %s", add.returncode, add.stderr.strip())


def _phase6_prereqs_ready() -> tuple[bool, str]:
    if not _capture_running():
        return False, f"webhook capture container {CAPTURE_CONTAINER} not running"
    try:
        airflow_api("GET", f"dags/{PROBE_DAG_ID}")
    except requests.RequestException as e:
        return False, f"{PROBE_DAG_ID} DAG not registered ({e})"
    return True, ""


def _capture_logs_since(marker_ts: float) -> str:
    out = subprocess.run(
        ["docker", "logs", "--since", str(int(marker_ts)), CAPTURE_CONTAINER],
        capture_output=True, text=True, timeout=30,
    )
    return out.stdout + out.stderr


def phase_callback_webhook():
    """Phase 6: CALLBACK/WEBHOOK — force ci_failure_probe to fail and assert the
    DAG-failure notifier POSTed a Google Chat card (captured by webhook-capture)
    containing the dag id. Skips (non-fatal) when the dev stack isn't prepared."""
    logger.info("=== Phase 6: CALLBACK/WEBHOOK ===")
    ready, reason = _phase6_prereqs_ready()
    if not ready:
        logger.warning("Phase 6 SKIPPED — dev stack not prepared for the notifier: %s. "
                       "Deploy this branch + start the webhook-capture service "
                       "(docker compose up -d) to enable the live assertion.", reason)
        return

    _set_webhook_connection()
    start_ts = time.time()
    _set_dag_paused(PROBE_DAG_ID, False)
    run_id = _trigger_dag(PROBE_DAG_ID)
    state = _poll_dag_run(PROBE_DAG_ID, run_id, TIMEOUT_PROBE)
    if state != "failed":
        raise RuntimeError(f"phase_callback_webhook: expected {PROBE_DAG_ID} to fail, got {state}")
    logger.info("phase_callback_webhook: %s failed as expected (run_id=%s)", PROBE_DAG_ID, run_id)

    deadline = time.time() + TIMEOUT_PROBE
    while time.time() < deadline:
        logs = _capture_logs_since(start_ts)
        if PROBE_DAG_ID in logs and "cardsV2" in logs:
            logger.info("phase_callback_webhook: webhook POST captured for %s", PROBE_DAG_ID)
            logger.info("Phase 6 complete: DAG-failure notifier posted the Google Chat webhook")
            return
        time.sleep(5)
    raise RuntimeError(f"phase_callback_webhook: no captured webhook POST containing "
                       f"{PROBE_DAG_ID} within {TIMEOUT_PROBE}s")


# ---------------------------------------------------------------------------
# Cleanup — each step is independent; one failure does not block others
# ---------------------------------------------------------------------------
def cleanup_db():
    """Delete all test rows from the 3 seeded tables."""
    try:
        logger.info("Cleanup: deleting DB rows for %s", TEST_ORDER_IDS)
        conn = get_db_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    'DELETE FROM "order_level_deliverables_info" WHERE order_id IN %s',
                    (tuple(TEST_ORDER_IDS),),
                )
                cur.execute(
                    'DELETE FROM "active_orders" WHERE order_id IN %s',
                    (tuple(TEST_ORDER_IDS),),
                )
                cur.execute(
                    'DELETE FROM "sample_sheet_for_delivery" WHERE project IN %s',
                    (tuple(TEST_ORDER_IDS),),
                )
                cur.execute(
                    'DELETE FROM "sample_lib_details" WHERE order_id IN %s',
                    (tuple(TEST_ORDER_IDS),),
                )
            conn.commit()
        finally:
            conn.close()
        logger.info("Cleanup: DB rows deleted")
    except Exception:
        logger.warning("Cleanup: DB cleanup failed", exc_info=True)


def _parallel_rm(paths: list[str]) -> str:
    """Shell to `rm -rf` every path CONCURRENTLY (backgrounded) then wait for all.

    Collapses N deletes into ONE ssh round trip (the login host is slow to authenticate and the
    multiplex master can lapse during the SSH-free MONITOR phase, so per-command handshakes hurt)
    AND runs the recursive lustre deletes in parallel — wall time ~max(one) instead of ~sum. Paths
    are left unquoted so trailing-`*` globs still expand on the remote shell; they are trusted
    internal CI constants (deterministic `_<pipeline_id>` suffixes), never user input."""
    return " ".join(f"rm -rf {p} &" for p in paths) + " wait"


def cleanup_remote():
    """Remove staged test data and pipeline FASTQ symlink tree on the remote server.

    The paths are independent, so they're deleted in a single parallel ssh call (see _parallel_rm)
    instead of six sequential `rm -rf`s that each pay the slow login-host round trip."""
    paths = [
        REMOTE_STAGED_DIR,
        CI_PIPELINE_FASTQ_ROOT,
        CI_FLEXSEQ_ANALYSIS_DIR,
        CI_ROL_ANALYSIS_DIR,
        CI_WGS_ANALYSIS_DIR,
        CI_WGS_QC_DIR,
        # SGE smoke workspace: phase_qsub removes it inline, but a run that fails before that
        # point would otherwise leak it — remove it here too (idempotent backstop).
        CI_QSUB_WORKSPACE,
    ]
    try:
        logger.info("Cleanup: removing %d remote directories in parallel: %s", len(paths), ", ".join(paths))
        _ssh_exec(_parallel_rm(paths))
        logger.info("Cleanup: remote directories removed")
    except Exception:
        logger.warning("Cleanup: remote cleanup failed", exc_info=True)
    finally:
        # Tear down the multiplexed SSH master socket so nothing lingers past the run.
        target = f"{SSH_USER}@{SSH_HOST}" if SSH_USER else SSH_HOST
        try:
            subprocess.run(
                ["ssh", "-o", f"ControlPath={_SSH_CONTROL_PATH}", "-O", "exit", target],
                capture_output=True, timeout=15,
            )
        except Exception:
            pass


def _ftp_rmtree(ftp: ftplib.FTP, path: str):
    """Recursively delete an FTP directory."""
    entries = []
    ftp.retrlines(f"LIST {path}", entries.append)
    for entry in entries:
        parts = entry.split()
        name = parts[-1]
        full = f"{path}/{name}"
        if entry.startswith("d"):
            _ftp_rmtree(ftp, full)
        else:
            ftp.delete(full)
    ftp.rmd(path)


def cleanup_ftp():
    """Remove FTP directories for both test orders."""
    try:
        logger.info("Cleanup: removing FTP directories")
        ftp = _get_ftp_connection()
        try:
            for order_id in TEST_ORDER_IDS:
                ftp_dir = f"{TEST_EMAIL}/{order_id}"
                try:
                    _ftp_rmtree(ftp, ftp_dir)
                    logger.info("Cleanup: removed FTP dir %s", ftp_dir)
                except Exception:
                    logger.warning("Cleanup: failed to remove FTP dir %s", ftp_dir, exc_info=True)
        finally:
            ftp.quit()
        logger.info("Cleanup: FTP directories removed")
    except Exception:
        logger.warning("Cleanup: FTP cleanup failed", exc_info=True)


def cleanup_stale_ci_artifacts():
    """On a PASSING run, sweep leftover remote artifacts from PREVIOUS CI pipelines that failed
    or were cancelled before their own cleanup could finish (e.g. an SSH timeout in STAGE, or a
    superseded pipeline that never ran cleanup). Every CI path is deterministic and ends in
    `_<pipeline_id>`, so we replace the id with a `*` glob and `rm -rf` across all pipelines.

    Only called on success (exit_code == 0) so a failing/aborted run can never wipe a peer
    pipeline's in-flight data. `rm -rf <glob>` is a no-op when nothing matches (an unexpanded
    glob is passed literally and `-f` ignores the missing path). DB rows need no sweep here —
    phase_seed already deletes every `CI_%` row on each run, so they don't accumulate."""
    def _ci_glob(path_with_id: str) -> str:
        suffix = f"_{CI_PIPELINE_ID}"
        base = path_with_id[: -len(suffix)] if path_with_id.endswith(suffix) else path_with_id
        return f"{base}_*"

    globs = [
        _ci_glob(REMOTE_STAGED_DIR),          # /data/shared/tmp/ci_AN00024818_*
        _ci_glob(CI_PIPELINE_FASTQ_ROOT),     # /data/shared/Pipeline/ci_*
        _ci_glob(CI_FLEXSEQ_ANALYSIS_DIR),    # /data/shared/Analysis/Project/CI_FLEXSEQ_*
        _ci_glob(CI_ROL_ANALYSIS_DIR),        # /data/shared/Analysis/Project/CI_ROL_*
        _ci_glob(CI_WGS_ANALYSIS_DIR),        # /data/shared/Analysis/Project/CI_WGS_*
        f"{QSUB_REMOTE_BASE}/ci_qsub_*",      # leftover qsub-smoke workspaces
    ]
    try:
        logger.info("Cleanup: sweeping %d stale CI artifact globs from previous pipelines in parallel", len(globs))
        _ssh_exec(_parallel_rm(globs))
        logger.info("Cleanup: stale CI artifact sweep complete")
    except Exception:
        logger.warning("Cleanup: stale CI artifact sweep failed", exc_info=True)


# ---------------------------------------------------------------------------
# Main — run all phases, cleanup unconditionally
# ---------------------------------------------------------------------------
def main():
    exit_code = 0
    logger.info("=" * 60)
    logger.info("LIFT Integration Test — CI_PIPELINE_ID=%s", CI_PIPELINE_ID)
    logger.info("Test orders: %s", TEST_ORDER_IDS)
    logger.info("Remote staged dir: %s", REMOTE_STAGED_DIR)
    logger.info("=" * 60)

    try:
        _restart_airflow_services()
        # Capture original pause states BEFORE we touch anything, so cleanup restores
        # them (rather than force-pausing live prod DAGs like flex_seq_poller).
        _capture_original_pause_states()
        # Determinism: pause the pollers for the whole seed->trigger window so a
        # scheduled 5-min poll cannot process a seeded order out-of-band (only the
        # manual fire in phase_trigger should run them). phase_trigger unpauses ->
        # triggers -> re-pauses; the finally block restores original state on exit.
        for poller in POLLER_DAGS:
            try:
                _set_dag_paused(poller, True)
            except Exception:
                logger.warning("Startup: failed to pause %s", poller, exc_info=True)
        # SGE submission smoke: submit + confirm the queue accepted it + abort. Fast now
        # (no wait for the job to schedule/run), so it runs inline here.
        phase_qsub()
        phase_stage()
        phase_seed()
        trigger_ts = phase_trigger()
        if RUN_ROL:
            # ROL multiplexing lane gate — only relevant when the ROL poller runs.
            phase_check_gate()
        run_ids = phase_monitor(trigger_ts)
        phase_callback_webhook()
        # Phase 5 (FTP verification) is skipped: the FTP destination on data271
        # is not accessible from the CI runner on gatekeeper (no SSH key, no FTP service,
        # /local/ not NFS-mounted). FTP delivery is verified indirectly by the
        # delivery DAG succeeding (it verifies file sizes post-transfer).
        logger.info("=== Phase 5: VERIFY (skipped — FTP server not accessible from CI runner) ===")
        try:
            phase_summary(run_ids, trigger_ts)
        except Exception:
            logger.warning("Summary phase failed (non-fatal)", exc_info=True)
        logger.info("=" * 60)
        logger.info("INTEGRATION TEST PASSED")
        logger.info("=" * 60)
    except Exception as e:
        logger.error("INTEGRATION TEST FAILED: %s", e, exc_info=True)
        exit_code = 1
    finally:
        logger.info("=== CLEANUP ===")
        # Intentionally keep this pipeline's delivery DAG runs — preserve the Airflow run records
        # for post-run inspection in the UI. A same-pipeline retry stays clean because the
        # pre-trigger _clear_stale_delivery_runs() deletes any lingering run before re-triggering.
        cleanup_db()
        cleanup_remote()
        # On a passing run, also sweep leftover remote artifacts from earlier CI pipelines that
        # failed/were cancelled before their own cleanup ran. Gated on success so a failing run
        # can't delete a peer pipeline's in-flight data.
        if exit_code == 0:
            cleanup_stale_ci_artifacts()
        # Restore each DAG's ORIGINAL pause state instead of force-pausing: on prod
        # flex_seq_poller is a live DAG and must stay enabled after the test.
        for dag_id in CI_DAGS:
            try:
                _set_dag_paused(dag_id, _ORIGINAL_PAUSE.get(dag_id, True))
            except Exception:
                logger.warning("Cleanup: failed to restore pause state of %s", dag_id, exc_info=True)
        logger.info("=== CLEANUP COMPLETE ===")

    sys.exit(exit_code)


if __name__ == "__main__":
    main()
