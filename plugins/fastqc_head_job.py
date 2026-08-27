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
    """One sample's FastQC: run --extract on each fastq in parallel, aggregating exit codes.

    A bare `wait` returns 0 even when a backgrounded job failed, which would silently pass a
    broken FastQC on customer data. Instead each job's pid is waited individually and any
    non-zero exit fails the child (fail-loud), so the head's retry/failure handling sees real
    FastQC failures. `-o "$(dirname '{fq}')"` reproduces the previous out_dir exactly.
    """
    lines = ["#!/bin/bash", "set -e", 'pids=""']
    for fq in fq_paths:
        q = _sq(fq)
        lines.append(f'{fastqc_path} --extract -o "$(dirname {q})" {q} & pids="$pids $!"')
    lines.append("rc=0")
    lines.append('for p in $pids; do wait "$p" || rc=1; done')
    lines.append("exit $rc")
    return "\n".join(lines) + "\n"


def build_fastqc_head_script(
    fastqc_path: str,
    order_id: str,
    per_sample: dict[str, list[str]],
    workspace: str,
    qname: str,
    child_slots: int = 2,
    max_retries: int = 2,
    retry_backoff: int = 60,
    child_h_rt_seconds: int = 0,
) -> str:
    """Head script: write per-sample child scripts, fan out one retrying qsub per sample, wait all.

    Each sample runs via run_child, which re-`qsub -sync y`s the child up to 1 + max_retries times
    (sleeping retry_backoff between attempts, per-attempt logs), so a transient node/SGE failure on
    one sample retries only that sample. Samples run in parallel (each run_child is backgrounded);
    the head exits non-zero only if a sample fails after its retries.

    ``child_h_rt_seconds`` (when > 0) requests an SGE hard wall-clock limit (``-l h_rt``) on each
    child attempt, so a FastQC that blocks on I/O (e.g. a Lustre stall on a huge fastq.gz) is
    SIGKILLed by the execd and leaves the queue instead of sitting in 'r' forever. run_child then
    counts that as a failed attempt and retries the sample; a persistently hung sample fails the
    head after its retries rather than hanging the whole watch task indefinitely.
    """
    max_attempts = max_retries + 1
    order_tok = sanitize_job_token(order_id)
    # Extra `-l h_rt=<seconds>` on the child qsub when a positive cap is configured (SGE reads a
    # bare integer as seconds). Empty string keeps the previous flags byte-for-byte when disabled.
    hrt_flag = f" -l h_rt={int(child_h_rt_seconds)}" if int(child_h_rt_seconds) > 0 else ""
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
        f'    qsub -sync y -N "$jobname" -l qname="$QNAME"{hrt_flag} -pe peXMAS {child_slots} \\',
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
    seen_tokens: dict[str, str] = {}
    for sid in sorted(per_sample):
        tok = sanitize_job_token(sid)
        if tok in seen_tokens:
            raise ValueError(
                f"fastqc head: sample-id token collision: {sid!r} and {seen_tokens[tok]!r} both "
                f"map to '{tok}' — their child scripts would overwrite. Rename to distinct tokens."
            )
        seen_tokens[tok] = sid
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
