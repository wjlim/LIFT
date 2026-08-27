# FastQC head job with per-sample child jobs — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Replace the single sequential FastQC SGE job with a lightweight head job that fans out one **retrying** FastQC child job per sample, running samples in parallel across the cluster.

**Architecture:** A new pure module `plugins/fastqc_head_job.py` builds the head + child bash scripts; `order_delivery_qc.py::fastqc_submit` groups `prepared_fastq_files` by sample and submits the head via the existing `queue_submission`. The head writes one child script per sample and backgrounds a `run_child` retry loop (`qsub -sync y`) per sample, then waits on all and fails only if a sample fails after its retries. `fastqc_watch`/`fastqc_clean_up` are unchanged.

**Tech Stack:** Python 3, Apache Airflow 3 (PythonOperator/SGE over SSH), bash/SGE (`qsub`), pytest.

**Spec:** `docs/superpowers/specs/2026-08-18-fastqc-head-job-per-sample-design.md`

**Branch:** `feat/fastqc-parallel-head-job` (off `main`).

> **Refinement vs spec:** the spec put the builders in `order_delivery_qc.py`. That module imports Airflow at top, so its tests would need `importorskip`. Instead the two pure builders live in a new **airflow-free** `plugins/fastqc_head_job.py` (same pattern as `order_info_sync`/`sqs_file_validation`), so their unit tests run everywhere. Only `fastqc_submit` (already Airflow-coupled) changes in `order_delivery_qc.py`.

---

## File Structure
- **Create** `plugins/fastqc_head_job.py` — `sanitize_job_token`, `build_fastqc_child_script`, `build_fastqc_head_script` (pure, no Airflow).
- **Create** `tests/test_fastqc_head_job.py` — unit tests for the builders (pure) + `fastqc_submit` wiring (importorskip).
- **Modify** `plugins/order_delivery_qc.py` — rewrite `fastqc_submit` (group by sample + build head + submit); `fastqc_watch`/`fastqc_clean_up` untouched.

---

## Task 1: `fastqc_head_job` module — `sanitize_job_token` + `build_fastqc_child_script`

**Files:**
- Create: `plugins/fastqc_head_job.py`
- Test: `tests/test_fastqc_head_job.py`

- [ ] **Step 1: Write the failing test**

```python
# tests/test_fastqc_head_job.py
import fastqc_head_job as fq


def test_sanitize_job_token():
    assert fq.sanitize_job_token("LIB_SAM 24/x") == "LIB_SAM_24_x"
    assert fq.sanitize_job_token("  ok-1_2  ") == "ok-1_2"
    assert fq.sanitize_job_token("") == "sample"


def test_child_script_runs_each_fastq_in_parallel_then_waits():
    s = fq.build_fastqc_child_script("/tools/fastqc", ["/d/S1_1.fastq.gz", "/d/S1_2.fastq.gz"])
    assert s.startswith("#!/bin/bash\nset -e\n")
    assert s.count("/tools/fastqc --extract") == 2
    # each fastq: extract into its own dirname, backgrounded
    assert "--extract -o \"$(dirname '/d/S1_1.fastq.gz')\" '/d/S1_1.fastq.gz' &" in s
    assert "--extract -o \"$(dirname '/d/S1_2.fastq.gz')\" '/d/S1_2.fastq.gz' &" in s
    assert s.rstrip().endswith("wait")


def test_child_script_single_quote_safe():
    s = fq.build_fastqc_child_script("/fq", ["/d/O'Brien_1.fastq.gz"])
    assert "'/d/O'\"'\"'Brien_1.fastq.gz'" in s
```

- [ ] **Step 2: Run the test to verify it fails**

Run: `python3 -m pytest tests/test_fastqc_head_job.py -k "sanitize or child_script" -v`
Expected: FAIL — `ModuleNotFoundError: No module named 'fastqc_head_job'`

- [ ] **Step 3: Create the module with the two helpers**

```python
# plugins/fastqc_head_job.py
"""fastqc_head_job — pure builders for the parallel FastQC head/child SGE scripts.

No Airflow imports. The head job writes one child script per sample and fans out one retrying
`qsub -sync y` per sample. See docs/superpowers/specs/2026-08-18-fastqc-head-job-per-sample-design.md.
"""
from __future__ import annotations

import re


def _sq(value: str) -> str:
    """Single-quote a value for bash, escaping embedded single quotes."""
    return "'" + value.replace("'", "'\"'\"'") + "'"


def sanitize_job_token(value: str) -> str:
    """Reduce a sample id to a safe SGE -N / filename token (alnum, underscore, hyphen)."""
    token = re.sub(r"[^A-Za-z0-9_-]+", "_", (value or "").strip()).strip("_")
    return token or "sample"


def build_fastqc_child_script(fastqc_path: str, fq_paths: list[str]) -> str:
    """One sample's FastQC: run --extract on each fastq in parallel, join with wait.

    `-o "$(dirname '{fq}')"` reproduces the previous out_dir = fq.rsplit('/',1)[0] exactly.
    """
    lines = ["#!/bin/bash", "set -e"]
    for fq in fq_paths:
        q = _sq(fq)
        lines.append(f'{fastqc_path} --extract -o "$(dirname {q})" {q} &')
    lines.append("wait")
    return "\n".join(lines) + "\n"
```

- [ ] **Step 4: Run the test to verify it passes**

Run: `python3 -m pytest tests/test_fastqc_head_job.py -k "sanitize or child_script" -v`
Expected: PASS (3 passed)

- [ ] **Step 5: Commit**

```bash
git add plugins/fastqc_head_job.py tests/test_fastqc_head_job.py
git commit -m "feat(fastqc): add fastqc_head_job module (sanitize + child script builder)

Co-Authored-By: Claude Opus 4.8 (1M context) <noreply@anthropic.com>"
```

---

## Task 2: `build_fastqc_head_script` (fan-out + per-sample retry)

**Files:**
- Modify: `plugins/fastqc_head_job.py`
- Test: `tests/test_fastqc_head_job.py`

- [ ] **Step 1: Write the failing test**

```python
# append to tests/test_fastqc_head_job.py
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
    assert "MAX_ATTEMPTS=3" in s          # 1 + max_retries
    assert "BACKOFF=30" in s
    assert "QNAME='all.q'" in s
    assert "-pe peXMAS 4" in s
    assert 'qsub -sync y -N "$jobname" -l qname="$QNAME"' in s
    assert 'sleep "$BACKOFF"' in s
    assert 'attempt${attempt}.out' in s and 'attempt${attempt}.err' in s


def test_head_max_retries_zero_is_single_attempt():
    assert "MAX_ATTEMPTS=1" in _head(max_retries=0)
```

- [ ] **Step 2: Run the test to verify it fails**

Run: `python3 -m pytest tests/test_fastqc_head_job.py -k head -v`
Expected: FAIL — `AttributeError: module 'fastqc_head_job' has no attribute 'build_fastqc_head_script'`

- [ ] **Step 3: Add `build_fastqc_head_script`**

```python
# add to plugins/fastqc_head_job.py

def build_fastqc_head_script(
    fastqc_path: str,
    order_id: str,
    per_sample: dict[str, list[str]],
    workspace: str,
    qname: str,
    child_slots: int = 2,
    max_retries: int = 2,
    retry_backoff: int = 60,
) -> str:
    """Head script: write per-sample child scripts, fan out one retrying qsub per sample, wait all.

    Each sample runs via run_child, which re-`qsub -sync y`s the child up to 1 + max_retries times
    (sleeping retry_backoff between attempts, per-attempt logs), so a transient node/SGE failure on
    one sample retries only that sample. Samples run in parallel (each run_child is backgrounded);
    the head exits non-zero only if a sample fails after its retries.
    """
    max_attempts = max_retries + 1
    order_tok = sanitize_job_token(order_id)
    parts: list[str] = [
        "#!/bin/bash",
        "set -u",
        f"WS={_sq(workspace)}",
        f"QNAME={_sq(qname)}",
        f"MAX_ATTEMPTS={max_attempts}",
        f"BACKOFF={retry_backoff}",
        "",
        "run_child() {",
        '  sid="$1"; script="$2"; jobname="$3"; attempt=1',
        "  while :; do",
        f'    qsub -sync y -N "$jobname" -l qname="$QNAME" -pe peXMAS {child_slots} \\',
        '      -wd "$WS" -o "$WS/fastqc_child_${sid}.attempt${attempt}.out" \\',
        '      -e "$WS/fastqc_child_${sid}.attempt${attempt}.err" \\',
        '      -S /bin/bash "$script"',
        "    rc=$?",
        '    [ "$rc" -eq 0 ] && return 0',
        '    if [ "$attempt" -ge "$MAX_ATTEMPTS" ]; then',
        '      echo "fastqc head: sample $sid FAILED after $attempt attempt(s) (last rc=$rc)" >&2',
        "      return 1",
        "    fi",
        '    echo "fastqc head: sample $sid attempt $attempt failed (rc=$rc); retrying in ${BACKOFF}s" >&2',
        '    sleep "$BACKOFF"; attempt=$((attempt + 1))',
        "  done",
        "}",
        "",
    ]
    tokens: list[str] = []
    for sid in sorted(per_sample):
        tok = sanitize_job_token(sid)
        tokens.append(tok)
        child = build_fastqc_child_script(fastqc_path, per_sample[sid]).rstrip("\n")
        parts.append(f'cat > "$WS/fastqc_child_{tok}.sh" <<\'LIFT_FQC_EOF\'')
        parts.append(child)
        parts.append("LIFT_FQC_EOF")
        parts.append(f'chmod a+rx "$WS/fastqc_child_{tok}.sh"')
    parts.append("")
    parts.append('pids=""')
    for tok in tokens:
        jobname = f"fastqc_{order_tok}_{tok}"
        parts.append(
            f"run_child '{tok}' \"$WS/fastqc_child_{tok}.sh\" '{jobname}' & pids=\"$pids $!\""
        )
    parts.append("")
    parts.append("fail=0")
    parts.append('for p in $pids; do wait "$p" || fail=1; done')
    parts.append("exit $fail")
    return "\n".join(parts) + "\n"
```

- [ ] **Step 4: Run the test to verify it passes**

Run: `python3 -m pytest tests/test_fastqc_head_job.py -v`
Expected: PASS (all)

- [ ] **Step 5: Commit**

```bash
git add plugins/fastqc_head_job.py tests/test_fastqc_head_job.py
git commit -m "feat(fastqc): add build_fastqc_head_script with per-sample retry fan-out

Co-Authored-By: Claude Opus 4.8 (1M context) <noreply@anthropic.com>"
```

---

## Task 3: rewrite `fastqc_submit` to submit the head job

**Files:**
- Modify: `plugins/order_delivery_qc.py` (`fastqc_submit`, ~lines 402-429; `fastqc_watch`/`fastqc_clean_up` unchanged)
- Test: `tests/test_fastqc_head_job.py`

- [ ] **Step 1: Write the failing test**

```python
# append to tests/test_fastqc_head_job.py
import types
import pytest

qc = pytest.importorskip("order_delivery_qc")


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


def test_fastqc_submit_groups_by_sample_and_submits_head(monkeypatch):
    captured = {}

    def fake_queue_submission(bash_path, num_slots=1, workspace=None, **ctx):
        with open(bash_path) as fh:
            captured["script"] = fh.read()
        captured["num_slots"] = num_slots
        captured["workspace"] = workspace
        return "12345"

    monkeypatch.setattr("utils.queue_submission.queue_submission", fake_queue_submission)
    monkeypatch.setattr("utils.queue_submission.get_workspace_path", lambda *a, **k: "/ws")

    dag = types.SimpleNamespace(dag_id="WGS_raw_data_delivery")
    dag_run = types.SimpleNamespace(run_id="AN1_2026-08-18")
    job_id = qc.fastqc_submit(ti=_TI(), dag=dag, dag_run=dag_run)

    assert job_id == "12345"
    assert captured["num_slots"] == 1          # head_slots default
    assert captured["workspace"] == "/ws"
    s = captured["script"]
    # both samples fanned out from one head script
    assert 'fastqc_child_S1.sh' in s and 'fastqc_child_S2.sh' in s
    assert "run_child 'S1'" in s and "run_child 'S2'" in s
    # S1 has two fastqs (both reads) in its child; S2 has one
    assert s.count("/d/S1_1.fastq.gz") >= 1 and s.count("/d/S1_2.fastq.gz") >= 1


def test_fastqc_submit_skips_when_no_prepared(monkeypatch):
    from airflow.exceptions import AirflowSkipException

    class _Empty:
        def xcom_pull(self, task_ids=None, key=None):
            return {"order_id": "AN1"} if task_ids == "prepare" else []

    with pytest.raises(AirflowSkipException):
        qc.fastqc_submit(ti=_Empty(), dag=types.SimpleNamespace(dag_id="d"),
                         dag_run=types.SimpleNamespace(run_id="r"))
```

- [ ] **Step 2: Run the test to verify it fails**

Run: `python3 -m pytest tests/test_fastqc_head_job.py -k fastqc_submit -v`
Expected: FAIL — the current `fastqc_submit` builds a sequential script and calls `queue_submission` without `workspace`, so `captured["workspace"]` is `None` and `run_child` is absent. (If Airflow isn't installed locally, this test is skipped by `importorskip`; it runs in CI `unit:plugins`.)

- [ ] **Step 3: Rewrite `fastqc_submit`**

Replace the entire current `fastqc_submit` function in `plugins/order_delivery_qc.py` with:

```python
def fastqc_submit(**context: Any) -> str:
    """Submit a FastQC head job that fans out one retrying child job per sample."""
    from utils.queue_submission import queue_submission, get_workspace_path, QUEUE_NAME
    from fastqc_head_job import build_fastqc_head_script

    ti = context["ti"]
    dag = context["dag"]
    dag_run = context["dag_run"]
    data = ti.xcom_pull(task_ids="prepare")
    order_id = (data.get("order_id") or "").strip()

    prepared_files = ti.xcom_pull(task_ids="cat_merge_fastq", key="prepared_fastq_files") or []
    if not prepared_files:
        raise AirflowSkipException("fastqc_submit: no prepared_fastq_files")

    per_sample: dict[str, list[str]] = {}
    for f in prepared_files:
        sid = (f.get("sample_id") or "").strip()
        path = (f.get("path") or "").strip()
        if not sid or not path:
            continue
        per_sample.setdefault(sid, []).append(path)
    if not per_sample:
        raise AirflowSkipException("fastqc_submit: no sample_id/path in prepared_fastq_files")

    fastqc_path = get_config_optional(
        "fastqc", "path", "/shared/Tools/bcl2fastq/demulti_v3/FastQC/FastQC_v0.11.7/fastqc"
    ).strip()
    qname = get_config_optional("fastqc", "qname", "").strip() or QUEUE_NAME
    child_slots = int(get_config_optional("fastqc", "child_slots", "2").strip() or "2")
    head_slots = int(get_config_optional("fastqc", "head_slots", "1").strip() or "1")
    max_retries = int(get_config_optional("fastqc", "child_max_retries", "2").strip() or "2")
    retry_backoff = int(get_config_optional("fastqc", "child_retry_backoff", "60").strip() or "60")

    workspace = get_workspace_path(dag.dag_id, dag_run.run_id)
    script_content = build_fastqc_head_script(
        fastqc_path, order_id, per_sample, workspace, qname,
        child_slots=child_slots, max_retries=max_retries, retry_backoff=retry_backoff,
    )
    fd, script_path = tempfile.mkstemp(prefix=f"fastqc_head_{order_id}_", suffix=".sh")
    with os.fdopen(fd, "w") as f:
        f.write(script_content)

    job_id = queue_submission(bash_path=script_path, num_slots=head_slots, workspace=workspace, **context)
    os.unlink(script_path)
    return job_id
```

Leave `fastqc_watch` and `fastqc_clean_up` (immediately below) unchanged. `os`, `tempfile`, `Any`, `AirflowSkipException`, `get_config_optional` are already imported at the top of the module.

- [ ] **Step 4: Run the tests**

Run: `python3 -m pytest tests/test_fastqc_head_job.py -v` (in CI or where Airflow is installed) → PASS.
`python3 -m py_compile plugins/order_delivery_qc.py plugins/fastqc_head_job.py` → no output.
Full suite: `python3 -m pytest -q tests/ --ignore=tests/test_lift_nfcore_module.py` → all pass (fastqc_submit tests skip locally if Airflow absent; the builder tests run everywhere).

- [ ] **Step 5: Commit**

```bash
git add plugins/order_delivery_qc.py tests/test_fastqc_head_job.py
git commit -m "feat(fastqc): fastqc_submit fans out per-sample child jobs via head job

Co-Authored-By: Claude Opus 4.8 (1M context) <noreply@anthropic.com>"
```

---

## Task 4: DAG validation, full suite, deploy note

**Files:** none (verification only)

- [ ] **Step 1: Full plugin unit suite**

Run: `python3 -m pytest -q tests/ --ignore=tests/test_lift_nfcore_module.py`
Expected: all pass (new `tests/test_fastqc_head_job.py` builder tests run; `fastqc_submit` tests run under CI's installed Airflow).

- [ ] **Step 2: DAG import sanity**

Run: `python3 -c "import ast; ast.parse(open('dags/WGS_raw_data_delivery_dag.py').read()); print('parse OK')"`
Expected: `parse OK` (the DAG wiring — `fastqc_submit >> fastqc_watch >> fastqc_clean_up` — is unchanged; only the callable body changed). CI `validate:dags` provides the full dagbag check.

- [ ] **Step 3: Push + open MR into `main`**

```bash
git push -u origin feat/fastqc-parallel-head-job \
  -o merge_request.create -o merge_request.target=main \
  -o merge_request.title="feat(fastqc): parallel per-sample FastQC via head job with retry"
```
Babysit `unit:plugins` + `validate:dags` to green.

- [ ] **Step 4: Live verification (checkpoint with the user first — shared dev stack)**

Per the "CI runs against the live dev stack" rule, deploy the branch to `/home/airflow/LIFT_dev` and restart Airflow, then run a WGS/fast order and confirm on the HPC: the head job appears, N per-sample child jobs run concurrently (`qstat`), `*_fastqc.html/.zip` land next to each fastq as before, the head completes green, and `fastqc_clean_up` removes the workspace. Try one induced child failure to confirm the retry loop re-runs only that sample and that a permanent failure surfaces (task fails).

---

## Self-Review

- **Spec coverage:** head-job + per-sample child fan-out (Task 2), child script `--extract -o dirname` (Task 1), `qsub -sync y` + background + wait aggregation (Task 2), per-sample retry with backoff + per-attempt logs + `MAX_ATTEMPTS=1+max_retries` (Task 2), `fastqc_submit` grouping + config + head submit (Task 3), `fastqc_watch`/`fastqc_clean_up` unchanged (stated), config keys `child_slots`/`head_slots`/`qname`/`child_max_retries`/`child_retry_backoff` (Task 3), tests for all builders + wiring (Tasks 1-3), deploy/verify + induced-failure retry check (Task 4).
- **Placeholder scan:** none — every code step is complete.
- **Type consistency:** `build_fastqc_child_script(fastqc_path, fq_paths)` and `build_fastqc_head_script(fastqc_path, order_id, per_sample, workspace, qname, child_slots, max_retries, retry_backoff)` used identically in the module and in `fastqc_submit`; `per_sample` is `{sample_id: [path]}` throughout; `sanitize_job_token` output feeds both `-N` and `fastqc_child_{tok}.sh` consistently.
- **Refinement noted:** builders in a new pure module `fastqc_head_job.py` (not `order_delivery_qc.py`) for airflow-free tests — documented at the top.
