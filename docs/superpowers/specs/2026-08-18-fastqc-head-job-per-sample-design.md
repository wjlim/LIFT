# FastQC head job with per-sample child jobs — design

**Date:** 2026-08-18
**Branch:** `feat/fastqc-parallel-head-job`
**Status:** Approved design — pending spec review

## Goal

Make FastQC fast. Today `fastqc_submit` (`plugins/order_delivery_qc.py`) builds **one** SGE job
that reserves 8 slots (`-pe peXMAS 8`) but runs the per-file `fastqc --extract` commands
**sequentially**, so 7 slots sit idle and an order's files process one at a time.

Replace that with the nf-core-style **head-job** pattern already used in LIFT: one lightweight
head job on a compute node that splits the work **per sample** and `qsub`s one FastQC child job
per sample, running them in parallel across the cluster.

## Non-goals

- No change to `fastqc_watch` / `fastqc_clean_up` (they watch/clean the single head job/workspace).
- No change to what FastQC produces or where (`--extract -o {dirname(fq)}` is preserved exactly).
- Not per-file granularity — one child job per sample (reads run in parallel inside the child).

## Current flow (for reference)

`cat_merge_fastq` → `fastqc_submit` → `fastqc_watch` → `fastqc_clean_up`.
`fastqc_submit` reads `prepared_fastq_files` (list of `{sample_id, read, path, size, ...}`) from the
`cat_merge_fastq` XCom, writes a sequential bash script, and calls
`queue_submission(bash_path, num_slots=8)` which stages+wraps+qsubs it and returns a `job_id`.
`queue_submission` already: stages the script to a per-run workspace, wraps it to record the exit
code to `<tmp_base>/.sge_rc/<JOB_ID>.rc`, qsubs with `-pe peXMAS {num_slots} -wd {workspace}`, and
pushes `workspace` to XCom. `watch_sge_job` polls the job and raises on non-zero exit.

## Architecture

`fastqc_submit` submits **one head job** via the existing `queue_submission` (so staging, the
exit-code wrapper, watch, and cleanup all keep working unchanged). The head job's script — run on a
compute node with `cwd = workspace` (`-wd`) — does the fan-out itself:

1. Writes one child script per sample into the workspace.
2. For each sample, backgrounds a `run_child` shell function that `qsub`s the child with `-sync y`
   and **retries on failure** (see Retry strategy), so the cluster runs the samples **concurrently**
   and each is independently retried.
3. `wait`s on all background `run_child` processes, aggregating exit codes; exits non-zero if any
   sample failed after exhausting its retries.

`qsub -sync y` returns the child's real exit status to the head, so child failures need no `.rc`
plumbing — the head sees them directly, retries, and (only if a sample still fails after all
attempts) exits non-zero, which `queue_submission`'s wrapper records for `watch_sge_job`, which
raises. Fail-loud is preserved end-to-end — but a single transient node/SGE hiccup on one sample
no longer fails the whole order.

### Retry strategy

Retries happen at the **per-sample child** level, inside the head script — the granular, efficient
place: a flaky node or transient FS/SGE error on one sample re-runs only that sample, not the whole
order. `run_child` loops up to `1 + max_retries` attempts; each attempt re-`qsub -sync y`s the same
sample child script (FastQC `--extract` overwrites its outputs, so a re-run is idempotent), sleeping
`retry_backoff` seconds between attempts and writing per-attempt logs
(`fastqc_child_{sid}.attempt{N}.{out,err}`) so failures stay diagnosable. A sample that still fails
after the last attempt makes `run_child` return non-zero → the head exits non-zero → the task fails.

This sits **below** the existing Airflow task-retry policy (DAG `default_args`), which is unchanged
and remains the outer fallback (it would resubmit the whole head job). The per-sample retry is the
primary mechanism because it avoids re-running already-passed samples on a single flaky one.

Because children run with `-wd {workspace}` (the head's workspace) and write their scripts/logs
there, `fastqc_clean_up(upstream_task_id="fastqc_submit")` removes everything in one shot — no change.

### Generated scripts

**Child script** — `build_fastqc_child_script(fastqc_path, fq_paths) -> str`:
```bash
#!/bin/bash
set -e
{fastqc} --extract -o "$(dirname '{fq1}')" '{fq1}' &
{fastqc} --extract -o "$(dirname '{fq2}')" '{fq2}' &
wait
```
(One backgrounded `fastqc` per fq for that sample — typically read1+read2; `wait` joins them.
`-o "$(dirname '{fq}')"` reproduces the current `out_dir = fq.rsplit('/',1)[0]` exactly.)

**Head script** — `build_fastqc_head_script(fastqc_path, order_id, per_sample, workspace, qname, child_slots, max_retries, retry_backoff) -> str`
where `per_sample` is `{sample_id: [fq_path, ...]}`:
```bash
#!/bin/bash
set -u
WS='{workspace}'
QNAME='{qname}'
MAX_ATTEMPTS={max_retries_plus_1}   # 1 + max_retries
BACKOFF={retry_backoff}

run_child() {           # $1=sanitized sid, $2=child script path, $3=job name
  sid="$1"; script="$2"; jobname="$3"; attempt=1
  while :; do
    qsub -sync y -N "$jobname" -l qname="$QNAME" -pe peXMAS {child_slots} \
      -wd "$WS" -o "$WS/fastqc_child_${sid}.attempt${attempt}.out" \
      -e "$WS/fastqc_child_${sid}.attempt${attempt}.err" \
      -S /bin/bash "$script"
    rc=$?
    [ "$rc" -eq 0 ] && return 0
    if [ "$attempt" -ge "$MAX_ATTEMPTS" ]; then
      echo "fastqc head: sample $sid FAILED after $attempt attempt(s) (last rc=$rc)" >&2
      return 1
    fi
    echo "fastqc head: sample $sid attempt $attempt failed (rc=$rc); retrying in ${BACKOFF}s" >&2
    sleep "$BACKOFF"; attempt=$((attempt + 1))
  done
}

# --- write child scripts ---
cat > "$WS/fastqc_child_{sid}.sh" <<'LIFT_FQC_EOF'
{child_script_for_sid}
LIFT_FQC_EOF
chmod a+rx "$WS/fastqc_child_{sid}.sh"
# ... one block per sample ...

# --- fan out: one retrying child per sample, run in parallel ---
pids=""
run_child '{sid}' "$WS/fastqc_child_{sid}.sh" 'fastqc_{order_id}_{sid}' & pids="$pids $!"
# ... one run_child line per sample ...

# --- wait for all; fail if any sample failed after its retries ---
fail=0
for p in $pids; do wait "$p" || fail=1; done
exit $fail
```

Sample IDs are sanitized for the `-N` job name and filenames (alnum/`_`/`-` only) to keep qsub and
paths safe. `qname` value is read from config (same key `queue_submission` uses) and embedded.

### `fastqc_submit` (rewritten)

1. Pull `prepared_fastq_files`; skip (`AirflowSkipException`) if empty (unchanged).
2. Group into `per_sample = {sample_id: [path, ...]}` (skip entries with no `sample_id`/`path`).
3. Resolve the workspace up front via `get_workspace_path(dag.dag_id, dag_run.run_id)` so the head
   script can reference it and the qsub `-wd` matches.
4. Read config (`child_slots`, `head_slots`, `qname`, `max_retries`, `retry_backoff`) via
   `get_config_optional`, `build_fastqc_head_script(...)` → temp file →
   `queue_submission(bash_path, num_slots=head_slots, workspace=workspace)` → return the head `job_id`.

`fastqc_watch` and `fastqc_clean_up`: unchanged.

## Components (all in `plugins/order_delivery_qc.py`)

| Unit | Responsibility | Pure? |
| --- | --- | --- |
| `build_fastqc_child_script(fastqc_path, fq_paths)` | one sample's FastQC, reads in parallel | yes |
| `build_fastqc_head_script(fastqc_path, order_id, per_sample, workspace, qname, child_slots, max_retries, retry_backoff)` | write children + fan-out retrying qsub + wait | yes |
| `fastqc_submit(**context)` | group by sample, build head script, submit head job | no (Airflow/SSH) |
| `fastqc_watch`, `fastqc_clean_up` | unchanged | — |

## Config

| `.env` key | Default | Meaning |
| --- | --- | --- |
| `LIFT_FASTQC_CHILD_SLOTS` | `2` | `-pe peXMAS` slots per per-sample child job (≈ one per read) |
| `LIFT_FASTQC_HEAD_SLOTS` | `1` | slots for the head job (it only fans out and waits) |
| `LIFT_FASTQC_QNAME` | (reuse `queue_submission.queue_name`, default `all.q`) | SGE queue for child jobs |
| `LIFT_FASTQC_CHILD_MAX_RETRIES` | `2` | per-sample child retry attempts on failure (0 = no retry; total attempts = 1 + this) |
| `LIFT_FASTQC_CHILD_RETRY_BACKOFF` | `60` | seconds the head sleeps between a sample's child retries |
| `LIFT_FASTQC_PATH` | current default | fastqc binary (existing `fastqc.path`) |

## Error handling

- A child job exit non-zero (or a `qsub` submit error, which also returns non-zero from the
  backgrounded `qsub -sync y`) is **retried** up to `max_retries` more times with `retry_backoff`
  between attempts. Only a sample that still fails after the last attempt makes `run_child` return
  non-zero → `wait` sets `fail=1` → head `exit 1` → `queue_submission` wrapper records rc →
  `watch_sge_job` raises `RuntimeError`. Same fail-loud contract, now resilient to transient hiccups.
- Per-attempt child logs (`fastqc_child_{sid}.attempt{N}.{out,err}`) are kept so a retried/failed
  sample is diagnosable.
- Empty `prepared_fastq_files` → `AirflowSkipException` (unchanged).
- Head job zombie/stuck states are already handled by `watch_sge_job` (qdel + raise); the DAG
  `default_args` task-retry policy remains the outer fallback (resubmits the whole head job).

## Testing

Pure unit tests (no SSH), in `tests/test_fastqc_head_job.py`:
- `build_fastqc_child_script`: one `fastqc --extract` per fq, backgrounded with a trailing `wait`,
  `-o "$(dirname '{fq}')"` present, `set -e`.
- `build_fastqc_head_script`: exactly one child heredoc + one `run_child '{sid}' … &` per sample;
  the `run_child` retry loop present with `MAX_ATTEMPTS = 1 + max_retries`, `sleep {retry_backoff}`,
  `qsub -sync y … -pe peXMAS {child_slots}`, and per-attempt log names; the `pids`/`wait`/`exit $fail`
  aggregation present; sample-id sanitization applied to `-N` and filenames; `qname` embedded.
  Assert `max_retries=0` yields a single attempt (no `sleep`), and a larger value raises `MAX_ATTEMPTS`.
- `fastqc_submit`: groups `prepared_fastq_files` by `sample_id` and passes the right `per_sample`
  + `num_slots=head_slots` to `queue_submission` (mock `queue_submission`/`get_workspace_path`,
  capture args); empty input raises `AirflowSkipException`.

## Rollout / verification

- Deploy on a dev order and confirm: head job appears, N per-sample child jobs run concurrently
  (`qstat`), all FastQC outputs land next to the fastqs as before, head completes green, cleanup
  removes the workspace. Since integration runs against the live dev stack, deploy the branch to
  `/home/airflow/LIFT_dev` and restart Airflow to exercise it.
