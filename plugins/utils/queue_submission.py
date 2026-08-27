"""
Reusable SGE queue submission: transfer bash script to remote workspace, qsub it,
push workspace to XCom, and provide clean_up to remove workspace when done.
Config: env LIFT_QUEUE_SUBMISSION_* (sge_conn_id, queue_name, remote_tmp_base, sge_airflow_tmp_base_var,
setup_timeout, chmod_timeout, qsub_timeout).
"""
import base64
import hashlib
import os
import re
import time
from airflow.sdk import Variable
from airflow.providers.ssh.hooks.ssh import SSHHook
from airflow.providers.standard.operators.python import PythonOperator

from utils.config import get_config_optional

# Public config values (from env LIFT_QUEUE_SUBMISSION_*)
SGE_CONN_ID = get_config_optional("queue_submission", "sge_conn_id", "ssh_remote_server").strip() or "ssh_remote_server"
QUEUE_NAME = get_config_optional("queue_submission", "queue_name", "all.q").strip() or "all.q"
REMOTE_TMP_BASE = get_config_optional("queue_submission", "remote_tmp_base", "/data/shared/Analysis/BI/tmp").strip() or "/data/shared/Analysis/BI/tmp"
SGE_AIRFLOW_TMP_BASE_VAR = get_config_optional("queue_submission", "sge_airflow_tmp_base_var", "sge_airflow_tmp_base").strip() or "sge_airflow_tmp_base"

# Remote setup/qsub SSH timeouts (seconds). Defaults doubled from prior hardcoded values.
SETUP_TIMEOUT = int(get_config_optional("queue_submission", "setup_timeout", "240"))
CHMOD_TIMEOUT = int(get_config_optional("queue_submission", "chmod_timeout", "120"))
QSUB_TIMEOUT = int(get_config_optional("queue_submission", "qsub_timeout", "240"))

# SSH connect tuning (seconds). lims02 is the loaded SGE login host; a fresh
# paramiko handshake (TCP + banner + password auth) there can take several seconds,
# and long monitor loops (e.g. the nf-core head) previously paid that cost on EVERY
# poll by reconnecting per call. make_ssh_hook() sets bounded handshake timeouts and a
# TCP keepalive so a SINGLE client can be reused across a whole polling loop instead
# (see run_remote(..., client=...)). All overridable via LIFT_QUEUE_SUBMISSION_*.
CONNECT_TIMEOUT = int(get_config_optional("queue_submission", "connect_timeout", "30"))
KEEPALIVE_INTERVAL = int(get_config_optional("queue_submission", "keepalive_interval", "30"))
BANNER_TIMEOUT = int(get_config_optional("queue_submission", "banner_timeout", "30"))
AUTH_TIMEOUT = int(get_config_optional("queue_submission", "auth_timeout", "30"))

# A job in an SGE error ('E'/Eqw) or unreachable-execd ('u', e.g. 'au') state is a ZOMBIE:
# qstat still lists it, so a naive "is it in the queue?" monitor loops forever while the job's
# process is already dead (e.g. its compute node went unreachable). We treat such a state as
# terminal once it persists past this grace window, reap the job (qdel -f), and fail so the task
# retries on a healthy node instead of hanging. Override via LIFT_QUEUE_SUBMISSION_STUCK_GRACE_SECONDS.
SGE_STUCK_GRACE_SECONDS = int(get_config_optional("queue_submission", "stuck_grace_seconds", "600"))

# Wall-clock backstop for watch_sge_job. A job that HANGS while still in SGE state 'r' (e.g. a
# FastQC process blocked on a Lustre read of a huge fastq.gz) is NOT a zombie — qstat reports it
# healthy — so the zombie/stuck-state logic never fires and the monitor polls forever (this is
# exactly how fastqc_watch sat for a day). Once a job stays in the queue past this many seconds,
# watch reaps it (qdel -f) and fails so the task retries. Default 0 = disabled (unbounded, the
# historical behaviour) so long-running callers (nf-core heads, SAV) are unaffected; opt in per
# call (fastqc_watch does) or globally via LIFT_QUEUE_SUBMISSION_MAX_WATCH_SECONDS.
MAX_WATCH_SECONDS = int(get_config_optional("queue_submission", "max_watch_seconds", "0"))


def _watch_deadline_exceeded(elapsed_seconds, max_watch_seconds) -> bool:
    """True once a positive wall-clock budget is exhausted. 0/None/negative disables the cap."""
    if not max_watch_seconds or max_watch_seconds <= 0:
        return False
    return elapsed_seconds >= max_watch_seconds


def make_ssh_hook(conn_id: str = SGE_CONN_ID) -> SSHHook:
    """SSHHook tuned for the loaded lims02 login host.

    Bounds the handshake (conn/banner/auth timeouts) so a slow login host fails fast
    into paramiko's built-in retry instead of hanging, and enables a TCP keepalive so
    ONE client returned by ``hook.get_conn()`` survives a multi-hour monitor loop. Pass
    that client to ``run_remote(..., client=...)`` to avoid a full reconnect per poll.
    """
    return SSHHook(
        ssh_conn_id=conn_id,
        conn_timeout=CONNECT_TIMEOUT,
        keepalive_interval=KEEPALIVE_INTERVAL,
        banner_timeout=BANNER_TIMEOUT,
        auth_timeout=AUTH_TIMEOUT,
    )


def get_remote_tmp_base() -> str:
    """Base path on remote; use Variable for shared fs (e.g. Lustre)."""
    return Variable.get(SGE_AIRFLOW_TMP_BASE_VAR, default=REMOTE_TMP_BASE)


def _sanitize_run_id(run_id: str) -> str:
    """Safe path segment from run_id."""
    return re.sub(r"[\s:/\\]+", "_", run_id).strip("_") or "default"


def get_workspace_path(
    dag_id: str,
    run_id: str,
    base: str | None = None,
    task_id: str | None = None,
) -> str:
    """Remote workspace dir: <base>/workspace/<short_hash>. Short path avoids SGE/path length limits.

    Default (task_id omitted) is one workspace per DAG run, shared across the
    run's tasks — required by the stage-then-submit pattern where one task
    pre-stages inputs (e.g. SAV's copy_interop_and_xml) and another runs the SGE
    job in the same dir. queue_submission uses this default and isolates parallel
    submits via per-task stdout/stderr log names instead of separate dirs.
    task_id is still honored for callers that want a distinct per-task dir.
    """
    if base is None:
        base = get_remote_tmp_base()
    key = f"{dag_id}_{_sanitize_run_id(run_id)}"
    if task_id:
        key = f"{key}_{task_id}"
    short = hashlib.sha256(key.encode()).hexdigest()[:16]
    return f"{base}/workspace/{short}"


def _exec_on_client(client, command: str, timeout: int) -> tuple[str, int]:
    """Run one command on an already-open paramiko client; returns (stdout, exit_status)."""
    stdin, stdout, stderr = client.exec_command(command, timeout=timeout)
    # Apply timeout to channel so read() respects it (Paramiko default can be 10s)
    stdout.channel.settimeout(timeout)
    stderr.channel.settimeout(timeout)
    out = stdout.read().decode().strip()
    err = stderr.read().decode().strip()
    exit_status = stdout.channel.recv_exit_status()
    if err:
        print("stderr:", err)
    return out, exit_status


def run_remote(
    hook: SSHHook, command: str, timeout: int = 60, client=None
) -> tuple[str, int]:
    """Run command over SSH; returns (stdout, exit_status).

    Pass an already-open ``client`` (from ``hook.get_conn()``, ideally via
    ``make_ssh_hook``) to REUSE one SSH connection across many calls — e.g. a polling
    loop — instead of paying a full TCP + banner + auth handshake to the (loaded)
    login host on every call. When ``client`` is None (default) a fresh connection is
    opened and closed per call, preserving the original one-shot behaviour.
    """
    if client is not None:
        return _exec_on_client(client, command, timeout)
    with hook.get_conn() as conn:
        return _exec_on_client(conn, command, timeout)


# SGE state letters that mean a job will NOT self-recover on its own:
#   'E' -> error (Eqw): SGE gave up scheduling / the job errored.
#   'u' -> execd unreachable/unknown (e.g. 'au'): the node running the job is down, so the job
#          is a zombie held in the queue while its process is already dead.
_SGE_STUCK_STATE_LETTERS = frozenset("Eu")


def sge_job_state(hook: SSHHook, job_id, timeout: int = 60, client=None) -> tuple[str, str]:
    """Query SGE for one job's state. Returns (status, states):

      ("present", "<states>")  job is listed; <states> is a comma-joined list of the state
                               code(s) from qstat's state column (e.g. 'r', 'qw', 'au', 'Eqw';
                               an array job can contribute several).
      ("gone", "")             qstat ran but the job is no longer listed (finished/reaped).
      ("error", "")            qstat itself failed (qmaster transiently unreachable) — the caller
                               should treat this as a transient glitch and KEEP polling, never as
                               an authoritative 'gone'.

    Raises only on SSH transport failure (the caller already tolerates that as transient).
    """
    # Capture qstat's own exit code first so a qmaster hiccup is distinguishable from a truly
    # absent job. Then print the state column ($5) of every line matching the job id, comma-joined,
    # or __GONE__ if the id isn't listed at all.
    cmd = (
        "out=$(qstat -u '*' 2>/dev/null); rc=$?; "
        "if [ \"$rc\" -ne 0 ]; then echo __QSTAT_ERR__; else "
        f"echo \"$out\" | awk -v j={job_id} "
        "'BEGIN{s=\"\"} $1==j{s=s (s==\"\"?\"\":\",\") $5} "
        "END{if(s==\"\")print \"__GONE__\"; else print s}'; fi"
    )
    out, _ = run_remote(hook, cmd, timeout=timeout, client=client)
    val = out.strip().splitlines()[-1].strip() if out.strip() else "__GONE__"
    if val == "__QSTAT_ERR__":
        return ("error", "")
    if val == "__GONE__":
        return ("gone", "")
    return ("present", val)


def sge_state_is_stuck(states: str) -> bool:
    """True if the SGE state(s) mark a job that will not self-recover — an error ('E') or an
    unreachable execd ('u', e.g. 'au') — and NO slot is actively running ('r'/'t'). The running
    check keeps a partially-progressing array job from being flagged as a zombie."""
    codes = [c for c in re.split(r"[,\s]+", states or "") if c]
    if not codes:
        return False
    has_stuck = any(ch in _SGE_STUCK_STATE_LETTERS for c in codes for ch in c)
    has_running = any(("r" in c) or ("t" in c) for c in codes)
    return has_stuck and not has_running


def queue_submission(
    bash_path: str,
    conn_id: str = SGE_CONN_ID,
    qname: str = QUEUE_NAME,
    num_slots: int = 1,
    job_name: str | None = None,
    workspace: str | None = None,
    **context,
) -> str:
    """
    Transfer bash_path to remote workspace, qsub it, push workspace to XCom, return job_id.
    Call this from a PythonOperator; then use watch_sge_job(job_id); then queue_submission_clean_up(upstream_task_id).

    ``workspace`` lets a caller pass the exact dir an upstream staging task already
    prepared (explicit XCom hand-off), so the job runs where the inputs were staged
    instead of relying on both tasks recomputing the same deterministic path.
    """
    ti = context["ti"]
    dag = context["dag"]
    dag_run = context["dag_run"]
    # Use the workspace an upstream staging task handed off (e.g. SAV's
    # copy_interop_and_xml passes its dir so MultiQC runs where InterOp was
    # symlinked). Otherwise fall back to the deterministic per-run path — shared
    # across the run's tasks; parallel submits are isolated by per-task SGE log
    # names below, not by separate workspaces.
    if workspace is None:
        workspace = get_workspace_path(dag.dag_id, dag_run.run_id)
    task_job_name = job_name or ti.task_id
    script_basename = os.path.basename(bash_path)
    stdout_log = f"{workspace}/{ti.task_id}.stdout.log"
    stderr_log = f"{workspace}/{ti.task_id}.stderr.log"

    with open(bash_path, "rb") as f:
        content = f.read()
    payload = base64.b64encode(content).decode()

    script_remote = f"{workspace}/{script_basename}"
    # Qsub a thin wrapper instead of the user script directly, so the job records its
    # own exit code to <tmp_base>/.sge_rc/<job_id>.rc via SGE's $JOB_ID env var.
    # watch_sge_job reads that file instead of qacct, whose accounting DB hangs for
    # minutes on this cluster. `exit $rc` preserves the job's real exit for SGE, so the
    # qacct fallback still sees the correct status if the rc file is ever missing.
    rc_dir = f"{get_remote_tmp_base()}/.sge_rc"
    wrapper_remote = f"{workspace}/{ti.task_id}.wrap.sh"
    wrapper = (
        "#!/bin/bash\n"
        f"/bin/bash {script_remote}\n"
        "rc=$?\n"
        f"mkdir -p {rc_dir}\n"
        f'echo "$rc" > {rc_dir}/"$JOB_ID".rc\n'
        "exit $rc\n"
    )
    wrapper_payload = base64.b64encode(wrapper.encode()).decode()

    hook = make_ssh_hook(conn_id)
    # Lustre/remote fs can be slow; use a generous timeout. Do the whole setup in ONE
    # SSH round-trip instead of many (each a fresh handshake to the loaded login host):
    # mkdir → best-effort group chmod → write script → chmod script → write rc wrapper →
    # chmod wrapper → back-compat log symlinks. The trailing symlinks give readers that
    # still assume the legacy fixed log names a pointer; unambiguous when a workspace
    # hosts one job (SAV, nf-core head).
    setup = (
        f"mkdir -p {workspace} && "
        f"{{ chmod g+rwx {workspace} 2>/dev/null || true; }} && "
        f"echo {payload} | base64 -d > {script_remote} && "
        f"chmod a+rx {script_remote} && "
        f"echo {wrapper_payload} | base64 -d > {wrapper_remote} && "
        f"chmod a+rx {wrapper_remote} && "
        f"ln -sf {ti.task_id}.stdout.log {workspace}/stdout.log && "
        f"ln -sf {ti.task_id}.stderr.log {workspace}/stderr.log"
    )
    run_remote(hook, setup, timeout=SETUP_TIMEOUT)

    qsub_cmd = (
        f"qsub -N {task_job_name} -l qname={qname} -pe peXMAS {num_slots} "
        f"-wd {workspace} -o {stdout_log} -e {stderr_log} "
        f"-S /bin/bash {wrapper_remote}"
    )
    out, _ = run_remote(hook, qsub_cmd, timeout=QSUB_TIMEOUT)
    match = re.search(r"job[-\s]+(\d+)", out, re.I)
    if not match:
        raise ValueError(f"Could not parse job id from qsub output: {out}")
    job_id = match.group(1)

    ti.xcom_push(key="workspace", value=workspace)
    ti.xcom_push(key="stdout_log", value=stdout_log)
    ti.xcom_push(key="stderr_log", value=stderr_log)
    print(f"Submitted job_id={job_id}, workspace={workspace}")
    return job_id


def watch_sge_job(
    job_id: str,
    conn_id: str = SGE_CONN_ID,
    poll_interval: int = 30,
    max_watch_seconds: int | None = None,
    **context,
) -> str:
    """Poll until the job leaves the queue, then check its exit code.

    Polling is STATE-AWARE (via sge_job_state): a job stuck in an error/unreachable state
    ('Eqw', 'au', ...) is a zombie that qstat lists forever, so once that state persists past
    SGE_STUCK_GRACE_SECONDS it is reaped (qdel -f) and RuntimeError is raised instead of looping
    on a dead job. Once the job is gone, reads the exit code the queue_submission wrapper recorded
    to <tmp_base>/.sge_rc/<job_id>.rc; falls back to the qacct accounting record only when that
    file is missing (e.g. an SGE-killed job). Raises RuntimeError on a non-zero exit status, so a
    script that exits non-zero (e.g. set -e tripped, command not found) is surfaced instead of
    being silently swallowed by downstream tasks. Does not remove the workspace; use
    queue_submission_clean_up after.
    """
    if not job_id:
        raise ValueError("job_id is required (e.g. from queue_submission return_value)")
    if max_watch_seconds is None:
        max_watch_seconds = MAX_WATCH_SECONDS
    # Timeout for each qstat SSH call: proportional to poll_interval so we don't timeout while waiting for stdout
    run_timeout = max(60, poll_interval + 60)
    hook = make_ssh_hook(conn_id)
    watch_start = time.monotonic()
    # A job stuck in an error/unreachable SGE state ('Eqw', 'au', ...) is a zombie: qstat keeps
    # listing it though its process is dead, so a plain "gone from queue?" loop would hang forever.
    # Tolerate a brief blip, then reap it and fail once it persists past the grace window.
    zombie_limit = max(1, SGE_STUCK_GRACE_SECONDS // max(1, poll_interval))
    consec_stuck = 0
    while True:
        try:
            status, state = sge_job_state(hook, job_id, timeout=run_timeout)
        except Exception as exc:  # transient SSH glitch — keep waiting (job may still be alive)
            print(f"SGE job {job_id}: qstat poke failed ({exc!r}); retrying.")
            time.sleep(poll_interval)
            continue
        if status == "gone":
            break
        if status == "present" and sge_state_is_stuck(state):
            consec_stuck += 1
            print(f"SGE job {job_id}: abnormal SGE state {state!r} ({consec_stuck}/{zombie_limit}).")
            if consec_stuck >= zombie_limit:
                try:  # force-reap the zombie so the queue clears and any workspace lock releases
                    run_remote(hook, f"qdel -f {job_id} 2>/dev/null || true", timeout=run_timeout)
                except Exception:
                    pass
                raise RuntimeError(
                    f"SGE job {job_id} stuck in state {state!r} for ~{SGE_STUCK_GRACE_SECONDS}s "
                    f"(errored/unreachable node); reaped and failing so the task can retry"
                )
        else:  # 'error' (transient qmaster hiccup) or a healthy running/pending state
            consec_stuck = 0
        # Wall-clock backstop: a job HANGING in a healthy-looking state ('r') is invisible to the
        # zombie logic above, so without this it would poll forever. Once the budget is spent,
        # reap and fail so the task retries instead of the monitor sitting for a day.
        if _watch_deadline_exceeded(time.monotonic() - watch_start, max_watch_seconds):
            try:  # force-reap so the queue clears and any workspace lock releases
                run_remote(hook, f"qdel -f {job_id} 2>/dev/null || true", timeout=run_timeout)
            except Exception:
                pass
            raise RuntimeError(
                f"SGE job {job_id} exceeded max watch time (~{max_watch_seconds}s) while still "
                f"in state {state!r}; reaped and failing so the task can retry"
            )
        time.sleep(poll_interval)
    print(f"SGE job {job_id} finished.")

    # The queue_submission wrapper made the job record its own exit code to
    # <tmp_base>/.sge_rc/<job_id>.rc (via SGE's $JOB_ID). Read that single file
    # first — instant — instead of qacct, whose accounting DB hangs for minutes
    # on this cluster. A short poll covers the fs flush after queue-exit.
    rc_file = f"{get_remote_tmp_base()}/.sge_rc/{job_id}.rc"
    rc_value = ""
    for _ in range(6):
        try:
            out, rc_exit = run_remote(hook, f"cat {rc_file} 2>/dev/null", timeout=run_timeout)
        except Exception as exc:
            print(f"SGE job {job_id}: rc-file read failed ({exc!r}); retrying.")
            time.sleep(5)
            continue
        if rc_exit == 0 and out.strip():
            rc_value = out.strip()
            break
        time.sleep(5)

    if rc_value:
        try:
            run_remote(hook, f"rm -f {rc_file}", timeout=CHMOD_TIMEOUT)
        except Exception:
            pass
        if rc_value != "0":
            raise RuntimeError(f"SGE job {job_id} reported failure: exit_status={rc_value} (rc file)")
        print(f"SGE job {job_id}: exit_status={rc_value} (rc file)")
        return job_id

    # rc file absent (job SGE-killed before the wrapper trailer ran, or an older
    # submit without the wrapper) — fall back to the qacct accounting record.
    print(f"SGE job {job_id}: rc file not found; falling back to qacct.")

    # qacct populates with a small lag after qstat clears; retry briefly.
    # qacct itself can hang on a busy SGE accounting DB; treat a timeout/SSH
    # error as a transient miss rather than failing the task — the SGE job
    # already finished cleanly by the time we get here.
    qacct_out = ""
    for _ in range(6):
        try:
            out, qacct_exit = run_remote(
                hook, f"qacct -j {job_id} 2>/dev/null", timeout=run_timeout
            )
        except Exception as exc:
            print(f"SGE job {job_id}: qacct call failed ({exc!r}); retrying.")
            time.sleep(5)
            continue
        if qacct_exit == 0 and out.strip():
            qacct_out = out
            break
        time.sleep(5)

    if not qacct_out:
        print(f"SGE job {job_id}: qacct record not found or unavailable; skipping exit-status check.")
        return job_id

    job_exit_status = None
    job_failed = None
    for line in qacct_out.splitlines():
        parts = line.split(None, 1)
        if len(parts) != 2:
            continue
        k, v = parts[0].strip(), parts[1].strip()
        if k == "exit_status":
            job_exit_status = v
        elif k == "failed":
            job_failed = v

    if (job_exit_status not in (None, "0")) or (job_failed and not job_failed.startswith("0")):
        raise RuntimeError(
            f"SGE job {job_id} reported failure: exit_status={job_exit_status} "
            f"failed={job_failed!r}. qacct:\n{qacct_out.strip()}"
        )
    print(f"SGE job {job_id}: exit_status={job_exit_status} failed={job_failed!r}")
    return job_id


def queue_submission_clean_up(
    upstream_task_id: str,
    conn_id: str = SGE_CONN_ID,
    **context,
) -> None:
    """Remove remote workspace from XCom (key='workspace') pushed by upstream_task_id."""
    ti = context["ti"]
    workspace = ti.xcom_pull(task_ids=upstream_task_id, key="workspace")
    if not workspace:
        print(f"No workspace in XCom for task {upstream_task_id}; skip cleanup.")
        return
    hook = make_ssh_hook(conn_id)
    run_remote(hook, f"rm -rf {workspace}", timeout=240)
    print(f"Cleaned up workspace: {workspace}")


class QueueSubmissionTasks:
    """
    Encapsulates submit, watch, and clean_up Airflow tasks for SGE queue submission.
    Instantiate inside a DAG context and use .submit, .watch, .clean_up; dependencies are set.
    """

    def __init__(
        self,
        dag,
        bash_path: str,
        submit_task_id: str = "queue_submit",
        watch_task_id: str = "queue_watch",
        clean_up_task_id: str = "queue_clean_up",
    ):
        self.dag = dag
        self.bash_path = bash_path
        self.submit_task_id = submit_task_id
        self.watch_task_id = watch_task_id
        self.clean_up_task_id = clean_up_task_id

        self.submit = PythonOperator(
            task_id=submit_task_id,
            python_callable=queue_submission,
            op_kwargs={"bash_path": bash_path},
            dag=dag,
        )
        self.watch = PythonOperator(
            task_id=watch_task_id,
            python_callable=watch_sge_job,
            op_kwargs={
                "job_id": "{{ ti.xcom_pull(task_ids='" + submit_task_id + "') }}",
            },
            dag=dag,
        )
        self.clean_up = PythonOperator(
            task_id=clean_up_task_id,
            python_callable=queue_submission_clean_up,
            op_kwargs={"upstream_task_id": submit_task_id},
            dag=dag,
        )
        self.submit >> self.watch >> self.clean_up
