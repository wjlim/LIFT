"""
Ultima DeepVariant analysis pipeline task callables.

All config helpers, AWS/SSH helpers, analysis task callables, and delivery task
callables for the ultima_dv_analysis_delivery DAG.

Used by:
  - dags/ultima_dv_analysis_delivery_dag.py
"""
from __future__ import annotations

import json
import logging
import os
import re
import time
import urllib.request
from typing import Any
from urllib.error import HTTPError

import boto3
from airflow.exceptions import AirflowSkipException
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.ssh.hooks.ssh import SSHHook
from airflow.sdk.bases.hook import BaseHook

from utils import DAG_DEFAULT_ARGS, DATATRANSFER_CONN_ID, run_remote
from utils.config import get_config_optional
from order_delivery_common import ORDER_LEVEL_DELIVERABLES_INFO_TABLE, _get_db_conn_id

try:
    from gchat_task_failure_notify import send_task_failure_to_gchat
except ImportError:
    send_task_failure_to_gchat = None

log = logging.getLogger(__name__)

_PLUGINS_DIR = os.path.dirname(os.path.abspath(__file__))
_ROOT_DIR = os.path.dirname(_PLUGINS_DIR)

# Delivery method mapping: lib_resl_rsn_nm.lower() → branch task_id
_LIB_RESL_RSN_NM_TO_TASK: dict[str, str] = {
    "sftp": "ftp",
    "google": "gcp",
    "aws": "aws",
    "globus": "globus",
}

# ── Configuration helpers ─────────────────────────────────────────────────────


def _project_base() -> str:
    return get_config_optional("ultima_dv", "project_base", "/shared/Analysis/Project")


def _workflow_id() -> str:
    return os.environ.get(
        "LIFT_AWS_HEALTHOMICS_ULTIMA_DV_WORKFLOW_ID",
        get_config_optional("ultima_dv", "workflow_id", "1617262"),
    )


def _workflow_type() -> str:
    return os.environ.get(
        "LIFT_AWS_HEALTHOMICS_ULTIMA_DV_WORKFLOW_TYPE",
        get_config_optional("ultima_dv", "workflow_type", "READY2RUN"),
    )


def _output_uri_base() -> str:
    return os.environ.get(
        "LIFT_AWS_HEALTHOMICS_ULTIMA_DV_OUTPUT_URI",
        get_config_optional("ultima_dv", "output_uri", "s3://acme-analysis-bucket/projects"),
    ).rstrip("/")


def _aws_conn_id() -> str:
    return os.environ.get(
        "LIFT_AWS_HEALTHOMICS_ULTIMA_DV_CONN",
        get_config_optional("ultima_dv", "aws_conn_id", "aws_healthomics_conn"),
    )


def _aws_region() -> str:
    return os.environ.get(
        "LIFT_AWS_HEALTHOMICS_ULTIMA_DV_REGION",
        get_config_optional("ultima_dv", "aws_region", "us-east-1"),
    )


def _role_arn() -> str:
    return os.environ.get(
        "LIFT_AWS_HEALTHOMICS_ULTIMA_DV_ROLE_ARN",
        get_config_optional("ultima_dv", "role_arn", ""),
    )


def _retention_mode() -> str:
    return os.environ.get(
        "LIFT_AWS_HEALTHOMICS_ULTIMA_DV_RETENTION_MODE",
        get_config_optional("ultima_dv", "retention_mode", "REMOVE"),
    )


def _max_cram_gb() -> float:
    return float(get_config_optional("ultima_dv", "max_cram_gb", "91"))


def _subsample_target_gb() -> float:
    """Target CRAM size in GB after subsampling (default 90 GB)."""
    return float(get_config_optional("ultima_dv", "subsample_target_gb", "90"))


def _cap_window() -> int:
    """Window size in bp for per-region read capping (default 1000)."""
    return int(get_config_optional("ultima_dv", "cap_window", "1000"))


def _cap_max_reads() -> int:
    """Max reads per window for per-region capping (default 1000)."""
    return int(get_config_optional("ultima_dv", "cap_max_reads", "1000"))


def _cap_script_remote_path() -> str:
    """Remote path where the cap-per-region script is deployed."""
    return get_config_optional(
        "ultima_dv",
        "cap_script_remote_path",
        "~/lift_tools/subsample_cap_per_region.py",
    )


def _reference_fasta() -> str:
    return os.environ.get(
        "LIFT_ULTIMA_DV_REFERENCE_GENOME",
        get_config_optional(
            "ultima_dv",
            "reference_fasta",
            "/data/shared/BI_Analysis/bi2/UltimaHealthOmics/Efficient_DV/Homo_sapiens_assembly38.fasta",
        ),
    )


def _samtools_threads() -> int:
    v = os.environ.get(
        "LIFT_ULTIMA_DV_SAMTOOLS_THREADS",
        get_config_optional("ultima_dv", "samtools_threads", "8"),
    )
    return int(v)


def _conda_env_bin() -> str:
    """Path to the conda env's bin directory for remote PATH."""
    conda_sh = get_config_optional(
        "ultima_dv", "conda_sh", "~/apps/miniconda3/etc/profile.d/conda.sh",
    ).strip()
    conda_env = get_config_optional("ultima_dv", "conda_env", "dv_healthomics_preprocess").strip()
    if not conda_env:
        return ""
    suffix = "/etc/profile.d/conda.sh"
    if conda_sh.endswith(suffix):
        base = conda_sh[: -len(suffix)].rstrip("/")
    else:
        base = conda_sh.replace("/etc/profile.d/conda.sh", "").rstrip("/")
    if not base:
        return ""
    return f"{base}/envs/{conda_env}/bin"


def _samtools_ld_library_path() -> str:
    return get_config_optional("ultima_dv", "samtools_ld_library_path", "").strip()


def _remote_path_prefix() -> str:
    return get_config_optional("ultima_dv", "remote_path", "").strip()


def _ssh_timeout() -> int:
    return int(get_config_optional("ultima_dv", "ssh_timeout", "120"))


def _ssh_timeout_long() -> int:
    """Timeout for long-running remote operations (merge, subsample, download)."""
    return int(get_config_optional("ultima_dv", "ssh_timeout_long", "43200"))  # 12h


def _gchat_webhook_conn_id() -> str:
    return get_config_optional("ultima_dv", "gchat_webhook_conn_id", "gchat_webhook")


def _airflow_base_url() -> str:
    return get_config_optional("webserver", "base_url", "").rstrip("/")


# ── AWS helpers ───────────────────────────────────────────────────────────────


def _remote_cmd_s3_transfer(cmd: str, multiline: bool = False) -> str:
    """Wrap cmd so it runs in bash with conda env bin on PATH."""
    ld_prefix = _samtools_ld_library_path()
    if ld_prefix:
        escaped = ld_prefix.replace('"', '\\"')
        ld_export = f'export LD_LIBRARY_PATH="{escaped}:$LD_LIBRARY_PATH" && '
    else:
        ld_export = ""
    path_prefix = _remote_path_prefix()
    conda_bin = _conda_env_bin()
    path_parts = []
    if conda_bin:
        path_parts.append(conda_bin)
    if path_prefix:
        path_parts.append(path_prefix)
    if path_parts:
        path_value = ":".join(path_parts).replace('"', '\\"')
        path_export = f'export PATH="{path_value}:$PATH" && '
    else:
        path_export = ""
    prefix = ld_export + path_export
    inner = prefix + cmd if prefix else cmd
    inner_escaped = inner.replace("\\", "\\\\").replace('"', '\\"')
    return f'bash -c "{inner_escaped}"'


def _omics_client():
    """Return a boto3 omics client using credentials from the Airflow AWS connection."""
    conn_id = _aws_conn_id()
    region = _aws_region()
    try:
        conn = BaseHook.get_connection(conn_id)
        extra = json.loads(conn.extra or "{}")
        key = extra.get("aws_access_key_id") or conn.login or None
        secret = extra.get("aws_secret_access_key") or conn.password or None
        session_token = extra.get("aws_session_token") or None
        return boto3.client(
            "omics",
            region_name=region,
            aws_access_key_id=key,
            aws_secret_access_key=secret,
            aws_session_token=session_token,
        )
    except Exception:
        log.warning("Could not load AWS credentials from connection %s; using default chain", conn_id)
        return boto3.client("omics", region_name=region)


def _s3_client():
    """Return a boto3 S3 client using the same credentials."""
    conn_id = _aws_conn_id()
    region = _aws_region()
    try:
        conn = BaseHook.get_connection(conn_id)
        extra = json.loads(conn.extra or "{}")
        key = extra.get("aws_access_key_id") or conn.login or None
        secret = extra.get("aws_secret_access_key") or conn.password or None
        session_token = extra.get("aws_session_token") or None
        return boto3.client(
            "s3",
            region_name=region,
            aws_access_key_id=key,
            aws_secret_access_key=secret,
            aws_session_token=session_token,
        )
    except Exception:
        return boto3.client("s3", region_name=region)


# ── Remote helpers ────────────────────────────────────────────────────────────


def _ssh_hook() -> SSHHook:
    return SSHHook(ssh_conn_id=DATATRANSFER_CONN_ID)


def _remote(cmd: str, timeout: int | None = None) -> tuple[str, int]:
    """Run a command on the datatransfer server."""
    return run_remote(_ssh_hook(), cmd, timeout=timeout or _ssh_timeout())


def _remote_ok(cmd: str, timeout: int | None = None) -> str:
    """Run command; raise if exit status != 0. Returns stdout."""
    out, status = _remote(cmd, timeout=timeout)
    if status != 0:
        raise RuntimeError(f"Remote command failed (exit {status}): {cmd}\n{out}")
    return out


def _mapped_xcom(ti: Any, task_id: str, map_index: int) -> Any:
    """Pull XCom from an upstream (possibly mapped) task; return the value for this map_index."""
    data = ti.xcom_pull(task_ids=task_id)
    if data is None:
        return None
    if isinstance(data, list):
        return data[map_index] if map_index < len(data) else None
    return data


# ── Default args ──────────────────────────────────────────────────────────────


def _default_args() -> dict:
    out = dict(DAG_DEFAULT_ARGS)
    if send_task_failure_to_gchat:
        out["on_failure_callback"] = list(out.get("on_failure_callback") or []) + [
            send_task_failure_to_gchat
        ]
    return out


# ══════════════════════════════════════════════════════════════════════════════
#  Analysis task callables
# ══════════════════════════════════════════════════════════════════════════════


def _parse_order_info(**context: Any) -> dict:
    """Discover runs and samples for the order.

    Returns::

        {
          "order_number": "AN00000001",
          "samples": {
            "384_RY": [
              "/shared/Analysis/Project/AN00000001/439306-20260213_1348_1/384_RY",
              ...
            ],
            ...
          }
        }
    """
    conf = context["dag_run"].conf or {}
    order_number = conf.get("order_number", "").strip()

    # Newest event first to skip stale events from previous failed runs
    if not order_number:
        for event_list in (context.get("triggering_asset_events") or {}).values():
            for event in reversed(event_list):
                order_number = ((event.extra or {}).get("order_number") or "").strip()
                if order_number:
                    break
            if order_number:
                break

    if not order_number:
        raise ValueError("conf must contain 'order_number'")

    order_base = f"{_project_base()}/{order_number}"
    log.info("Scanning order directory: %s", order_base)

    out = _remote_ok(
        f"ls -1d {order_base}/*/ 2>/dev/null || true",
        timeout=_ssh_timeout(),
    )
    _RUN_DIR_RE = re.compile(r"/\d{6}-\d{8}_\d{4}_\d+$")
    run_dirs = [
        d.rstrip("/") for d in out.splitlines()
        if d.strip() and _RUN_DIR_RE.search(d.rstrip("/"))
    ]
    log.info("Found %d run directories for order %s", len(run_dirs), order_number)

    samples: dict[str, list[str]] = {}
    for run_dir in run_dirs:
        out2, _ = _remote(
            f"ls -1d {run_dir}/*/ 2>/dev/null || true",
            timeout=_ssh_timeout(),
        )
        for sample_dir in out2.splitlines():
            sample_dir = sample_dir.rstrip("/")
            if not sample_dir.strip():
                continue
            sample_name = os.path.basename(sample_dir)
            samples.setdefault(sample_name, []).append(sample_dir)

    if not samples:
        raise ValueError(f"No samples found under {order_base}")

    log.info("Order %s: %d samples: %s", order_number, len(samples), list(samples.keys()))
    return {"order_number": order_number, "samples": samples}


def _get_sample_list(**context: Any) -> list[dict[str, Any]]:
    """Build list of per-sample kwargs for dynamic task mapping.

    Returns [{"order_number": str, "sample_name": str, "sample_dirs": list[str]}, ...]
    """
    ti = context["ti"]
    order_info: dict = ti.xcom_pull(task_ids="parse_order_info")
    order_number: str = order_info["order_number"]
    samples: dict[str, list[str]] = order_info["samples"]
    return [
        {"order_number": order_number, "sample_name": s, "sample_dirs": sample_dirs}
        for s, sample_dirs in sorted(samples.items())
    ]


def _deploy_cap_script(**context: Any) -> str:
    """Deploy plugins/subsample_cap_per_region.py to the remote datatransfer server via SFTP.

    Returns the expanded absolute remote path of the deployed script.
    """
    local_script = os.path.join(_ROOT_DIR, "plugins", "subsample_cap_per_region.py")
    if not os.path.isfile(local_script):
        raise FileNotFoundError(f"Cap script not found locally: {local_script}")

    remote_path_template = _cap_script_remote_path()
    remote_path = _remote_ok(f"echo {remote_path_template}").strip()
    remote_dir = os.path.dirname(remote_path)

    _remote_ok(f"mkdir -p '{remote_dir}'")

    hook = _ssh_hook()
    with hook.get_conn() as ssh_client:
        with ssh_client.open_sftp() as sftp:
            sftp.put(local_script, remote_path)

    _remote_ok(f"chmod +x '{remote_path}'")
    _remote_ok(f"test -f '{remote_path}' && test -s '{remote_path}'")
    log.info("Deployed cap script → %s", remote_path)
    return remote_path


def _samtools_pipeline_one(
    order_number: str,
    sample_name: str,
    sample_dirs: list[str],
    **context: Any,
) -> dict:
    """Run the full samtools pipeline for one sample.

    Steps:
        1. Discover CRAM files.
        2. Merge CRAMs (skip if single CRAM).
        3. Cap reads per region (subsample_cap_per_region.py).
        4. Conditional subsampling if capped CRAM > max_cram_gb.
        5. Verify final CRAM + CRAI.
    """
    _SKIP_NAMES = {"merged", "dv_analysis_results"}
    if sample_name in _SKIP_NAMES:
        log.warning("Sample %s: skipping — pipeline artifact directory", sample_name)
        raise AirflowSkipException(f"'{sample_name}' is not a real sample — skipping")

    project_base = _project_base()
    reference = _reference_fasta()
    threads = _samtools_threads()
    target_size = _subsample_target_gb()
    max_gb = _max_cram_gb()
    cap_window = _cap_window()
    cap_max_reads = _cap_max_reads()

    merge_dir = f"{project_base}/{order_number}/merged"
    merged_cram = f"{merge_dir}/{sample_name}.merged.cram"
    cap_cram = f"{merge_dir}/{sample_name}.cap.cram"
    out_cram = f"{merge_dir}/{sample_name}.cram"
    out_crai = f"{out_cram}.crai"

    already, _ = _remote(
        f"test -f '{out_cram}' && test -f '{out_crai}' && echo YES || echo NO"
    )
    if already.strip() == "YES":
        log.info("Sample %s: CRAM already exists, skipping pipeline", sample_name)
        return {"cram": out_cram, "crai": out_crai}

    ti = context["ti"]
    cap_script_remote = (
        ti.xcom_pull(task_ids="deploy_cap_script")
        or _remote_ok(f"echo {_cap_script_remote_path()}").strip()
    )

    _remote_ok(f"mkdir -p '{merge_dir}'")

    cram_glob = f"{project_base}/{order_number}/??????-????????_????_*/{sample_name}/{sample_name}.cram"
    out_ls = _remote_ok(
        f"for f in {cram_glob}; do [ -e \"$f\" ] && readlink -f \"$f\"; done 2>/dev/null | sort -u",
        timeout=_ssh_timeout(),
    )
    cram_list = [line.strip() for line in out_ls.splitlines() if line.strip()]
    if not cram_list:
        raise RuntimeError(
            f"No CRAM files found for sample {sample_name} under {project_base}/{order_number}"
        )
    log.info("Sample %s: found %d unique CRAM file(s)", sample_name, len(cram_list))

    if len(cram_list) == 1:
        cap_input = cram_list[0]
    else:
        log.info("Sample %s: merging %d CRAMs → %s", sample_name, len(cram_list), merged_cram)
        cram_args = " ".join(f"'{c}'" for c in cram_list)
        merge_cmd = (
            f"samtools merge --verbosity 3 --reference '{reference}' "
            f"-@ {threads} -O BAM - {cram_args} "
            f"| samtools view -O cram,version=3.0 -C -T '{reference}' "
            f"-o '{merged_cram}' -@ {threads}"
        )
        _remote_ok(_remote_cmd_s3_transfer(merge_cmd), timeout=_ssh_timeout_long())
        _remote_ok(
            _remote_cmd_s3_transfer(f"samtools index '{merged_cram}'"),
            timeout=_ssh_timeout_long(),
        )
        cap_input = merged_cram

    log.info("Sample %s: capping per region (window=%d bp, maxReads=%d)", sample_name, cap_window, cap_max_reads)
    cap_cmd = (
        f"python3 '{cap_script_remote}' '{cap_input}' "
        f"-o '{cap_cram}' -T '{reference}' "
        f"--window {cap_window} --max-reads {cap_max_reads} --threads {threads}"
    )
    _remote_ok(_remote_cmd_s3_transfer(cap_cmd), timeout=_ssh_timeout_long())
    _remote_ok(
        _remote_cmd_s3_transfer(f"samtools index '{cap_cram}'"),
        timeout=_ssh_timeout_long(),
    )

    size_out = _remote_ok(f"stat -c%s '{cap_cram}'")
    cap_gb = int(size_out.strip()) / (1024 ** 3)
    log.info("Sample %s: capped CRAM %.4f GB (limit: %.1f GB)", sample_name, cap_gb, max_gb)

    if cap_gb > max_gb:
        rate = target_size / cap_gb
        log.info("Sample %s: subsampling at rate %.4f → %s", sample_name, rate, out_cram)
        sub_cmd = (
            f"samtools view -s {rate:.4f} '{cap_cram}' "
            f"-O cram,version=3.0 -C -T '{reference}' "
            f"-o '{out_cram}' -@ {threads}"
        )
        _remote_ok(_remote_cmd_s3_transfer(sub_cmd), timeout=_ssh_timeout_long())
        _remote_ok(
            _remote_cmd_s3_transfer(f"samtools index '{out_cram}'"),
            timeout=_ssh_timeout_long(),
        )
        _remote(f"rm -f '{cap_cram}' '{cap_cram}.crai'")
    else:
        _remote_ok(f"mv '{cap_cram}' '{out_cram}'")
        _remote_ok(f"mv '{cap_cram}.crai' '{out_crai}'")

    _remote(f"[ -f '{merged_cram}' ] && rm -f '{merged_cram}' '{merged_cram}.crai' || true")
    _remote_ok(f"test -f '{out_cram}' && test -f '{out_crai}'")
    log.info("Sample %s: pipeline complete → %s", sample_name, out_cram)
    return {"cram": out_cram, "crai": out_crai}


def _upload_one_sample(
    order_number: str,
    sample_name: str,
    sample_dirs: list[str],
    **context: Any,
) -> dict:
    """Upload final CRAM + CRAI for one sample to S3."""
    ti = context["ti"]
    map_index = getattr(ti, "map_index", 0)
    final_info = _mapped_xcom(ti, "samtools_pipeline_one", map_index)
    if not final_info:
        raise RuntimeError(f"No final CRAM for sample {sample_name}")

    cram = final_info["cram"]
    crai = final_info["crai"]
    output_base = _output_uri_base()
    s3_prefix = f"{output_base}/{order_number}/{sample_name}/input"
    s3_cram = f"{s3_prefix}/{os.path.basename(cram)}"
    s3_crai = f"{s3_prefix}/{os.path.basename(crai)}"

    cmd = _remote_cmd_s3_transfer(
        f"aws s3 cp '{cram}' '{s3_cram}' && aws s3 cp '{crai}' '{s3_crai}'"
    )
    _remote_ok(cmd, timeout=_ssh_timeout_long())
    check_cmd = _remote_cmd_s3_transfer(
        f"aws s3 ls '{s3_cram}' > /dev/null && echo OK && aws s3 ls '{s3_crai}' > /dev/null && echo OK"
    )
    out, status = _remote(check_cmd)
    if status != 0 or out.count("OK") < 2:
        raise RuntimeError(f"S3 upload verification failed for sample {sample_name}")
    log.info("Sample %s: upload complete → %s", sample_name, s3_prefix)
    return {
        "sample_name": sample_name,
        "s3_cram": s3_cram,
        "s3_crai": s3_crai,
        "s3_input_prefix": s3_prefix,
    }


def _start_dv_one(
    order_number: str,
    sample_name: str,
    sample_dirs: list[str],
    **context: Any,
) -> dict:
    """Start one HealthOmics DeepVariant run for one sample."""
    ti = context["ti"]
    map_index = getattr(ti, "map_index", 0)
    upload = _mapped_xcom(ti, "upload_one_sample", map_index)
    if not upload:
        raise RuntimeError(f"No upload info for sample {sample_name}")

    workflow_id = _workflow_id()
    workflow_type = _workflow_type()
    output_base = _output_uri_base()
    role_arn = _role_arn()
    if not (role_arn and role_arn.strip()):
        raise ValueError(
            "role_arn is required for HealthOmics start_run. "
            "Set LIFT_AWS_HEALTHOMICS_ULTIMA_DV_ROLE_ARN or [ultima_dv] role_arn in config."
        )
    output_uri = f"{output_base}/{order_number}/{sample_name}/output/"
    base_file_name = f"{order_number}_{sample_name}"
    parameters = {
        "base_file_name": base_file_name,
        "cram_files": [upload["s3_cram"]],
        "cram_index_files": [upload["s3_crai"]],
        "make_gvcf": True,
    }
    client = _omics_client()
    response = client.start_run(
        workflowId=workflow_id,
        workflowType=workflow_type,
        name=f"{order_number}_{sample_name}",
        roleArn=role_arn,
        parameters=parameters,
        outputUri=output_uri,
        retentionMode=_retention_mode(),
    )
    run_id = response["id"]
    log.info("Sample %s: HealthOmics run started, id=%s", sample_name, run_id)
    return {
        "sample_name": sample_name,
        "run_id": run_id,
        "output_uri": output_uri,
        "base_file_name": base_file_name,
    }


def _collect_run_info(**context: Any) -> dict:
    """Build run_info dict from expanded start_dv_one outputs for monitor_dv_runs."""
    ti = context["ti"]
    data = ti.xcom_pull(task_ids="start_dv_one")
    if not data:
        return {}
    if isinstance(data, list):
        return {item["sample_name"]: {k: v for k, v in item.items() if k != "sample_name"} for item in data}
    return {data["sample_name"]: {k: v for k, v in data.items() if k != "sample_name"}}


def _monitor_dv_runs(**context: Any) -> dict:
    """Poll all HealthOmics run IDs until every sample reaches a terminal state.

    Poll interval: 5 minutes. Hard timeout: 24 hours.
    """
    ti = context["ti"]
    run_info: dict = ti.xcom_pull(task_ids="collect_run_info")

    client = _omics_client()
    poll_interval = int(get_config_optional("ultima_dv", "poll_interval_sec", "300"))
    max_wait = int(get_config_optional("ultima_dv", "monitor_timeout_sec", str(24 * 3600)))

    TERMINAL = {"COMPLETED", "FAILED", "CANCELLED", "DELETED"}
    pending: dict[str, dict] = dict(run_info)
    completed: dict[str, dict] = {}
    elapsed = 0

    while pending:
        if elapsed >= max_wait:
            raise TimeoutError(
                f"HealthOmics monitoring timed out after {elapsed}s for samples: {list(pending.keys())}"
            )

        for sample_name in list(pending.keys()):
            run_id = pending[sample_name]["run_id"]
            response = client.get_run(id=run_id)
            status = response.get("status", "UNKNOWN")
            log.info("Sample %s: HealthOmics run %s → %s", sample_name, run_id, status)

            if status == "COMPLETED":
                completed[sample_name] = {**pending[sample_name], "status": status}
                del pending[sample_name]
            elif status in TERMINAL:
                raise RuntimeError(
                    f"HealthOmics run {run_id} for sample {sample_name} ended with status {status}"
                )

        if pending:
            log.info("Waiting %ds before next poll (%d samples still running)…", poll_interval, len(pending))
            time.sleep(poll_interval)
            elapsed += poll_interval

    log.info("All HealthOmics runs completed: %s", list(completed.keys()))
    return completed


def _check_deliverables(**context: Any) -> dict:
    """Verify expected output files exist on S3 for each sample.

    Returns {sample_name: {"output_uri": str, "files": [s3_key, ...], "gvcf_keys": [...]}}
    """
    ti = context["ti"]
    run_info: dict = ti.xcom_pull(task_ids="monitor_dv_runs")

    s3 = _s3_client()
    deliverables: dict[str, dict] = {}

    for sample_name, info in run_info.items():
        output_uri = info["output_uri"]
        base_file_name = info["base_file_name"]

        without_scheme = output_uri.removeprefix("s3://")
        bucket, _, prefix = without_scheme.partition("/")
        prefix = prefix.rstrip("/") + "/"

        paginator = s3.get_paginator("list_objects_v2")
        all_keys: list[str] = []
        for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
            for obj in page.get("Contents", []):
                all_keys.append(obj["Key"])

        gvcf_keys = [k for k in all_keys if k.endswith(".g.vcf.gz")]
        if not gvcf_keys:
            raise ValueError(
                f"No gVCF output found for sample {sample_name} at {output_uri}. "
                f"Found keys: {all_keys[:20]}"
            )

        log.info("Sample %s: found %d output files (gVCF: %d)", sample_name, len(all_keys), len(gvcf_keys))
        deliverables[sample_name] = {
            "output_uri": output_uri,
            "files": all_keys,
            "gvcf_keys": gvcf_keys,
        }

    return deliverables


def _download_results(**context: Any) -> dict:
    """Download all HealthOmics output files to local dv_analysis_results directory.

    Download path: {project_base}/{order_number}/dv_analysis_results/{sample_name}/

    Returns {sample_name: {"local_path": str, "output_uri": str}}
    """
    ti = context["ti"]
    order_info: dict = ti.xcom_pull(task_ids="parse_order_info")
    deliverables: dict = ti.xcom_pull(task_ids="check_deliverables")
    order_number: str = order_info["order_number"]
    project_base = _project_base()

    downloads: dict[str, dict] = {}

    for sample_name, info in deliverables.items():
        output_uri = info["output_uri"]
        local_path = f"{project_base}/{order_number}/dv_analysis_results/{sample_name}"

        cmd = _remote_cmd_s3_transfer(
            f"mkdir -p '{local_path}' && aws s3 sync '{output_uri}' '{local_path}/'"
        )
        log.info("Sample %s: downloading %s → %s", sample_name, output_uri, local_path)
        _remote_ok(cmd, timeout=_ssh_timeout_long())

        downloads[sample_name] = {"local_path": local_path, "output_uri": output_uri}
        log.info("Sample %s: download complete → %s", sample_name, local_path)

    return downloads


def _verify_file_sizes(**context: Any) -> dict:
    """Compare S3 file sizes vs local for each sample.

    Returns {"verified": True, "samples": {sample_name: {"ok": int, "mismatch": int}}}
    """
    ti = context["ti"]
    deliverables: dict = ti.xcom_pull(task_ids="check_deliverables")
    downloads: dict = ti.xcom_pull(task_ids="download_results")

    s3 = _s3_client()
    summary: dict[str, dict] = {}
    mismatches: list[str] = []

    for sample_name in downloads:
        local_path = downloads[sample_name]["local_path"]
        output_uri = deliverables[sample_name]["output_uri"]

        without_scheme = output_uri.removeprefix("s3://")
        bucket, _, prefix = without_scheme.partition("/")
        prefix = prefix.rstrip("/") + "/"

        paginator = s3.get_paginator("list_objects_v2")
        s3_sizes: dict[str, int] = {}
        for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
            for obj in page.get("Contents", []):
                s3_sizes[os.path.basename(obj["Key"])] = obj["Size"]

        local_ok = 0
        local_mismatch = 0

        for filename, s3_size in s3_sizes.items():
            local_file = f"{local_path}/{filename}"
            out, status = _remote(f"stat -c%s '{local_file}' 2>/dev/null || echo MISSING")
            if status != 0 or out.strip() == "MISSING":
                mismatches.append(f"{sample_name}/{filename}: MISSING locally")
                local_mismatch += 1
                continue

            local_size = int(out.strip())
            if local_size != s3_size:
                mismatches.append(f"{sample_name}/{filename}: S3={s3_size} local={local_size}")
                local_mismatch += 1
            else:
                local_ok += 1

        summary[sample_name] = {"ok": local_ok, "mismatch": local_mismatch}
        log.info("Sample %s: %d files OK, %d mismatches", sample_name, local_ok, local_mismatch)

    if mismatches:
        raise ValueError("File size verification failed:\n" + "\n".join(mismatches))

    log.info("File size verification passed for all samples.")
    return {"verified": True, "samples": summary}


def _delete_s3_data(**context: Any) -> dict:
    """Delete all S3 data for this order (raw inputs + analysis outputs)."""
    ti = context["ti"]
    order_info: dict = ti.xcom_pull(task_ids="parse_order_info")
    order_number: str = order_info["order_number"]
    sample_names = list(order_info.get("samples", {}).keys())
    output_base = _output_uri_base()

    s3 = _s3_client()
    deleted: dict[str, list[str]] = {}

    for sample_name in sample_names:
        to_delete = [
            f"{output_base}/{order_number}/{sample_name}/input/",
            f"{output_base}/{order_number}/{sample_name}/output/",
        ]
        deleted[sample_name] = []

        for s3_prefix in to_delete:
            without_scheme = s3_prefix.removeprefix("s3://")
            bucket, _, prefix = without_scheme.partition("/")
            prefix = prefix.rstrip("/") + "/"

            paginator = s3.get_paginator("list_objects_v2")
            keys_to_delete: list[dict] = []

            for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
                for obj in page.get("Contents", []):
                    keys_to_delete.append({"Key": obj["Key"]})

            if not keys_to_delete:
                log.info("Sample %s: nothing to delete at %s", sample_name, s3_prefix)
                continue

            for i in range(0, len(keys_to_delete), 1000):
                batch = keys_to_delete[i: i + 1000]
                s3.delete_objects(Bucket=bucket, Delete={"Objects": batch})

            deleted[sample_name].extend([k["Key"] for k in keys_to_delete])
            log.info("Sample %s: deleted %d objects from %s", sample_name, len(keys_to_delete), s3_prefix)

    return {"deleted": deleted}


# ══════════════════════════════════════════════════════════════════════════════
#  Delivery helpers
# ══════════════════════════════════════════════════════════════════════════════


def _get_ultima_dv_delivery_context(ti: Any) -> tuple[str, str, str, str]:
    """Return (order_number, email, delivery_info, lib_resl_rsn_nm) from XCom + DB."""
    order_info = ti.xcom_pull(task_ids="parse_order_info") or {}
    order_number = (order_info.get("order_number") or "").strip()
    if not order_number:
        raise ValueError("_get_ultima_dv_delivery_context: no order_number from parse_order_info XCom")

    hook = PostgresHook(postgres_conn_id=_get_db_conn_id())
    conn = hook.get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                f'SELECT cstmrId, delivery_info, lib_resl_rsn_nm '
                f'FROM "{ORDER_LEVEL_DELIVERABLES_INFO_TABLE}" WHERE order_id = %s',
                (order_number,),
            )
            row = cur.fetchone()
    finally:
        conn.close()

    email = (row[0] or "").strip() if row else ""
    delivery_info = (row[1] or "").strip() if row else ""
    lib_resl_rsn_nm = (row[2] or "").strip() if row else ""
    return order_number, email, delivery_info, lib_resl_rsn_nm


def _list_dv_result_files(order_number: str, download_results: dict) -> list[dict[str, Any]]:
    """List all downloaded result files for FTP/Globus delivery.

    Returns [{"path": str, "size": int, "name": str, "sample_name": str}, ...]
    """
    deliverables = []
    for sample_name, info in download_results.items():
        local_path = info["local_path"]
        out, _ = _remote(
            f"find '{local_path}' -type f 2>/dev/null || true",
            timeout=_ssh_timeout(),
        )
        for line in out.splitlines():
            f = line.strip()
            if not f:
                continue
            size_out, _ = _remote(f"stat -c%s '{f}' 2>/dev/null || echo 0")
            try:
                size = int(size_out.strip())
            except ValueError:
                size = 0
            deliverables.append({
                "path": f,
                "size": size,
                "name": os.path.basename(f),
                "sample_name": sample_name,
            })
    return deliverables


# ══════════════════════════════════════════════════════════════════════════════
#  Delivery task callables
# ══════════════════════════════════════════════════════════════════════════════


def resolve_ultima_dv_delivery_method(**context: Any) -> str:
    """Read lib_resl_rsn_nm from DB and return delivery method (ftp/aws/gcp/globus)."""
    ti = context["ti"]
    order_number, _, _, lib_resl_rsn_nm = _get_ultima_dv_delivery_context(ti)
    key = lib_resl_rsn_nm.lower().strip()

    if key == "cloud":
        raise AirflowSkipException(
            f"resolve_ultima_dv_delivery_method: order_id={order_number} "
            f"lib_resl_rsn_nm='Cloud' — skipping delivery"
        )

    task_id = _LIB_RESL_RSN_NM_TO_TASK.get(key)
    if not task_id:
        raise ValueError(
            f"resolve_ultima_dv_delivery_method: order_id={order_number} "
            f"lib_resl_rsn_nm={lib_resl_rsn_nm!r} not recognized. "
            f"Expected one of: sFTP, Google, AWS, Globus"
        )
    log.info(
        "resolve_ultima_dv_delivery_method: order_id=%s lib_resl_rsn_nm=%s → %s",
        order_number, lib_resl_rsn_nm, task_id,
    )
    return task_id


def validate_ultima_dv_delivery_info(**context: Any) -> dict[str, Any]:
    """Validate delivery_info syntax for the resolved delivery method."""
    ti = context["ti"]
    order_number, _, delivery_info, _ = _get_ultima_dv_delivery_context(ti)
    delivery_method = (
        ti.xcom_pull(task_ids="resolve_ultima_dv_delivery_method") or ""
    ).strip().lower()

    if delivery_method == "ftp":
        return {"order_id": order_number, "method": "ftp", "valid": True}

    from aws_delivery import parse_aws_delivery_info, validate_aws_delivery_info, send_gchat_delivery_info_alert
    from gcp_delivery import parse_gcp_delivery_info, validate_gcp_delivery_info
    from globus_delivery import parse_endpoint_from_delivery_info, validate_endpoint_uuid

    errors: list[str] = []

    if delivery_method == "aws":
        parsed = parse_aws_delivery_info(delivery_info)
        errors = validate_aws_delivery_info(parsed)
    elif delivery_method == "gcp":
        parsed = parse_gcp_delivery_info(delivery_info)
        errors = validate_gcp_delivery_info(parsed)
    elif delivery_method == "globus":
        raw_endpoint = parse_endpoint_from_delivery_info(delivery_info) or ""
        if not raw_endpoint:
            errors = ["delivery_info must contain a Globus endpoint UUID"]
        elif not validate_endpoint_uuid(raw_endpoint):
            errors = [f"Invalid Globus endpoint UUID: {raw_endpoint!r}"]

    if errors:
        send_gchat_delivery_info_alert(order_number, delivery_method, delivery_info, errors)
        raise ValueError(
            f"validate_ultima_dv_delivery_info: order_id={order_number} "
            f"{delivery_method} validation failed: {'; '.join(errors)}"
        )

    return {"order_id": order_number, "method": delivery_method, "valid": True}


def deliver_ultima_dv_ftp(**context: Any) -> dict[str, Any]:
    """FTP delivery for Ultima DV analysis results (dv_analysis_results/)."""
    ti = context["ti"]
    order_number, email, _, _ = _get_ultima_dv_delivery_context(ti)
    download_results: dict = ti.xcom_pull(task_ids="download_results") or {}

    deliverables = _list_dv_result_files(order_number, download_results)
    if not deliverables:
        raise ValueError(f"deliver_ultima_dv_ftp: no result files found for order {order_number}")

    from ftp_delivery import deliver_ftp_for_order, _get_ftp_conn_id
    ssh_hook = SSHHook(ssh_conn_id=_get_ftp_conn_id())
    return deliver_ftp_for_order(
        order_id=order_number,
        email=email,
        fastq_deliverables=deliverables,
        ssh_hook=ssh_hook,
    )


def deliver_ultima_dv_aws(**context: Any) -> dict[str, Any]:
    """AWS S3 delivery for Ultima DV analysis results (dv_analysis_results/)."""
    ti = context["ti"]
    order_number, _, delivery_info, _ = _get_ultima_dv_delivery_context(ti)
    source_path = f"{_project_base()}/{order_number}/dv_analysis_results"

    from aws_delivery import deliver_aws_for_order
    ssh_hook = SSHHook(ssh_conn_id=DATATRANSFER_CONN_ID)
    return deliver_aws_for_order(
        order_id=order_number,
        ssh_hook=ssh_hook,
        source_path=source_path,
        delivery_info=delivery_info,
    )


def deliver_ultima_dv_gcp(**context: Any) -> dict[str, Any]:
    """GCP delivery for Ultima DV analysis results (dv_analysis_results/)."""
    ti = context["ti"]
    order_number, _, delivery_info, _ = _get_ultima_dv_delivery_context(ti)
    source_path = f"{_project_base()}/{order_number}/dv_analysis_results"

    from gcp_delivery import deliver_gcp_for_order
    ssh_hook = SSHHook(ssh_conn_id=DATATRANSFER_CONN_ID)
    return deliver_gcp_for_order(
        order_id=order_number,
        ssh_hook=ssh_hook,
        source_path=source_path,
        delivery_info=delivery_info,
    )


def deliver_ultima_dv_globus(**context: Any) -> dict[str, Any]:
    """Globus delivery for Ultima DV analysis results (dv_analysis_results/)."""
    ti = context["ti"]
    order_number, _, delivery_info, _ = _get_ultima_dv_delivery_context(ti)
    download_results: dict = ti.xcom_pull(task_ids="download_results") or {}

    deliverables = _list_dv_result_files(order_number, download_results)
    if not deliverables:
        raise ValueError(f"deliver_ultima_dv_globus: no result files found for order {order_number}")

    from globus_delivery import deliver_globus_for_order, resolve_globus_endpoints
    dest_prefix = get_config_optional("globus", "dest_prefix", "/acme_data").strip()
    file_mappings = [
        {
            "source": d["path"],
            "dest": f"{dest_prefix}/{order_number}/{d['sample_name']}/{d['name']}",
        }
        for d in deliverables
    ]

    src_endpoint, dst_endpoint = resolve_globus_endpoints(order_number, delivery_info)
    ssh_hook = SSHHook(ssh_conn_id=DATATRANSFER_CONN_ID)
    return deliver_globus_for_order(
        order_id=order_number,
        ssh_hook=ssh_hook,
        file_mappings=file_mappings,
        src_endpoint=src_endpoint,
        dst_endpoint=dst_endpoint,
        label=f"ultima_dv_{order_number}",
    )


def verify_ultima_dv_delivery(**context: Any) -> dict[str, Any]:
    """Check the delivery result from whichever transfer branch ran."""
    ti = context["ti"]
    for task_id in ("ftp", "aws", "gcp", "globus"):
        result = ti.xcom_pull(task_ids=task_id)
        if result:
            verified = result.get("verified", False)
            log.info("verify_ultima_dv_delivery: %s result verified=%s", task_id, verified)
            return {"delivery_type": task_id, "verified": verified, "result": result}
    log.warning("verify_ultima_dv_delivery: no delivery result found in XCom")
    return {"verified": False}


def notify_ultima_dv_complete(**context: Any) -> None:
    """Send a Google Chat card with analysis + delivery summary."""
    ti = context["ti"]
    dag_run = context.get("dag_run")

    order_info: dict = ti.xcom_pull(task_ids="parse_order_info") or {}
    verify_analysis: dict = ti.xcom_pull(task_ids="verify_file_sizes") or {}
    delivery_verify: dict = ti.xcom_pull(task_ids="verify_ultima_dv_delivery") or {}

    order_number = order_info.get("order_number", "?")
    samples = order_info.get("samples", {})
    analysis_verified = verify_analysis.get("verified", False)
    delivery_verified = delivery_verify.get("verified", False)
    delivery_type = delivery_verify.get("delivery_type", "—")
    delivery_result = delivery_verify.get("result") or {}
    run_id = dag_run.run_id if dag_run else "?"
    state = dag_run.state if dag_run else "?"

    widgets = [
        {"decoratedText": {"topLabel": "Order", "text": str(order_number)}},
        {"decoratedText": {"topLabel": "Samples", "text": ", ".join(samples.keys()) or "—"}},
        {"decoratedText": {"topLabel": "DAG Run ID", "text": str(run_id)}},
        {"decoratedText": {"topLabel": "State", "text": str(state)}},
        {"decoratedText": {"topLabel": "Analysis file verification", "text": "✓ Passed" if analysis_verified else "⚠ Not verified"}},
        {"decoratedText": {"topLabel": "Delivery method", "text": str(delivery_type)}},
        {"decoratedText": {"topLabel": "Delivery verified", "text": "✓ Passed" if delivery_verified else "⚠ Not verified"}},
    ]

    dest_path = delivery_result.get("path", "")
    if dest_path:
        widgets.append({"decoratedText": {"topLabel": "Delivery path", "text": str(dest_path)}})

    airflow_base = _airflow_base_url()
    if airflow_base:
        run_url = f"{airflow_base}/dags/ultima_dv_analysis_delivery/runs/{run_id}"
        widgets.append({
            "buttonList": {
                "buttons": [{"text": "View in Airflow", "onClick": {"openLink": {"url": run_url}}}],
            },
        })

    payload = {
        "cardsV2": [{
            "cardId": "ultima-dv-delivery-result",
            "card": {
                "header": {
                    "title": "LIFT · Ultima Genomics DeepVariant",
                    "subtitle": f"Analysis & Delivery complete — {order_number}",
                },
                "sections": [{"widgets": widgets}],
            },
        }],
    }

    try:
        conn = BaseHook.get_connection(_gchat_webhook_conn_id())
        if conn.host and conn.host.strip().lower().startswith("http"):
            url = conn.host.strip()
        else:
            scheme = (conn.schema or "https").strip() or "https"
            host = (conn.host or "").strip()
            url = f"{scheme}://{host}"
    except Exception:
        log.warning("notify_ultima_dv_complete: could not get gchat_webhook connection; skipping")
        return

    body = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        url, data=body, headers={"Content-Type": "application/json"}, method="POST"
    )
    for attempt in range(3):
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                if resp.status not in (200, 204):
                    log.warning("notify_ultima_dv_complete: unexpected HTTP %s", resp.status)
            log.info("notify_ultima_dv_complete: sent card for order %s", order_number)
            return
        except HTTPError as e:
            if e.code == 429 and attempt < 2:
                time.sleep(4 * (2 ** attempt))
                continue
            log.exception("notify_ultima_dv_complete: failed: %s", e)
            raise
        except Exception as e:
            log.exception("notify_ultima_dv_complete: failed: %s", e)
            raise
