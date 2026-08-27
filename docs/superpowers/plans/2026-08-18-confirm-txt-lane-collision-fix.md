# confirm.txt lane-collision fail-open fix — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Stop the delivery pipeline from ever merging/shipping a QC-**failed** lane by resolving `confirm.txt` PASS/FAIL per physical `(demulti_path, lane)` unit instead of by bare lane number.

**Architecture:** `parse_confirm_lanes` currently collapses lane verdicts to bare lane numbers per sample; because lane numbers are per-flowcell, the same number recurs across run folders with independent PASS/FAIL, and both merge paths (`cat_merge_fastq_for_order`, `deliver_ftp_fast_lanes`) then merge `pass_lanes` from only `demulti_paths[0]` — delivering a lane that failed on that flowcell. The fix: emit per-`(demulti_path, lane)` verdicts (`pass_units`, fail-closed) from the parser and drive both merges off `pass_units`, merging every passing physical lane from its own flowcell and never a failing one. Symmetric change for the WGS-QC parser.

**Tech Stack:** Python 3, Apache Airflow 3, psycopg2, paramiko/SSHHook, pytest.

**Background / evidence:** An adversarial review + a read-only HPC scan confirmed this is live: **340** `(order, sample, lane)` combinations in a 15k-file sample carry both PASS and FAIL across different run folders (e.g. order `AN00000017`, sample `LIB6336974_SAM24612098`, lane `07`: FAIL in `20260608_23TG3KLT4_1`, PASS in `20260608_23TG3KLT4_4`). `demulti_paths[0]` is the lexicographically-first folder — often the failed one. The DB-side gate `_write_lane_confirm_status` (`order_delivery_prepare.py:296`) already resolves this fail-closed and its docstring points at "the plan's open items"; the merge paths bypass it. This plan closes that gap.

**Branch:** `fix/confirm-txt-lane-collision` (off `main`).

---

## File Structure

- **Modify** `plugins/sqs_file_validation.py`
  - `parse_confirm_lanes` — extract a pure aggregation helper `build_confirm_samples(entries)` that emits `pass_units`/`fail_units` per sample (Task 1).
  - `cat_merge_fastq_for_order` — drive the merge off `pass_units` via a pure path helper `unit_lane_fastq_path(...)` (Task 2).
- **Modify** `plugins/ftp_delivery.py` — `deliver_ftp_fast_lanes` drives its merge off `pass_units` (Task 3).
- **Modify** `plugins/wgs_qc.py` — symmetric `pass_units` for `parse_wgs_qc_lanes` (Task 4).
- **Create** `tests/test_confirm_lane_units.py` — unit tests for the pure helpers (Tasks 1–4).
- **Verify** re-run the real-data scan; the collisions must no longer reach the merge (Task 5).

Interfaces (used across tasks):
- `build_confirm_samples(entries: list[dict]) -> dict[str, dict]` — entry keys: `sample_id, demulti_path, region, result`. Returns `{sid: {confirm_status, pass_units, fail_units, pass_lanes, fail_lanes, demulti_paths}}`. `pass_units`/`fail_units` are lists of `[demulti_path, lane]`.
- `unit_lane_fastq_path(root_dir: str, demulti_path: str, sample_id: str, lane: str, read: str) -> str` — builds one LaneFastq path.

---

## Task 1: `parse_confirm_lanes` emits per-`(demulti_path, lane)` verdicts

**Files:**
- Modify: `plugins/sqs_file_validation.py` (`parse_confirm_lanes` aggregation block ~346–374; add helper near it)
- Test: `tests/test_confirm_lane_units.py`

- [ ] **Step 1: Write the failing test**

```python
# tests/test_confirm_lane_units.py
import sqs_file_validation as sv


def _e(sid, dp, region, result):
    return {"project": "AN", "sample_id": sid, "demulti_path": dp, "region": region, "result": result}


def test_build_confirm_samples_resolves_units_per_demulti_path():
    # Same bare lane "01" passes on flowcell B, fails on flowcell A.
    entries = [
        _e("S1", "FCA_1", "R01", "FAIL"),
        _e("S1", "FCB_2", "R01", "PASS"),
        _e("S1", "FCB_2", "R02", "PASS"),
    ]
    out = sv.build_confirm_samples(entries)["S1"]
    assert out["confirm_status"] == "PARTIAL"
    # the passing unit is (FCB_2, 01) and (FCB_2, 02); the failing one is (FCA_1, 01)
    assert ["FCB_2", "01"] in out["pass_units"]
    assert ["FCB_2", "02"] in out["pass_units"]
    assert ["FCA_1", "01"] in out["fail_units"]
    # the FAILED (FCA_1,01) must NOT appear in pass_units
    assert ["FCA_1", "01"] not in out["pass_units"]


def test_build_confirm_samples_unit_is_fail_closed_on_mixed_rows():
    # A single (dp,lane) with both PASS and FAIL rows resolves to FAIL (fail-closed).
    entries = [_e("S1", "FCA_1", "R03", "PASS"), _e("S1", "FCA_1", "R03", "FAIL")]
    out = sv.build_confirm_samples(entries)["S1"]
    assert out["pass_units"] == []
    assert ["FCA_1", "03"] in out["fail_units"]
    assert out["confirm_status"] == "FAIL"


def test_build_confirm_samples_all_pass_and_all_fail_status():
    assert sv.build_confirm_samples([_e("S1", "FCA_1", "R01", "PASS")])["S1"]["confirm_status"] == "PASS"
    assert sv.build_confirm_samples([_e("S1", "FCA_1", "R01", "FAIL")])["S1"]["confirm_status"] == "FAIL"


def test_build_confirm_samples_backward_compat_bare_lane_lists():
    entries = [_e("S1", "FCA_1", "R01", "FAIL"), _e("S1", "FCB_2", "R01", "PASS")]
    out = sv.build_confirm_samples(entries)["S1"]
    # bare-lane lists kept for the DB gate: "01" both passes (FCB) and fails (FCA)
    assert out["pass_lanes"] == ["01"]
    assert out["fail_lanes"] == ["01"]
```

- [ ] **Step 2: Run the test to verify it fails**

Run: `python3 -m pytest tests/test_confirm_lane_units.py -k build_confirm_samples -v`
Expected: FAIL — `AttributeError: module 'sqs_file_validation' has no attribute 'build_confirm_samples'`

- [ ] **Step 3: Add `build_confirm_samples` and call it from `parse_confirm_lanes`**

In `plugins/sqs_file_validation.py`, add this pure helper immediately **above** `parse_confirm_lanes` (it needs `from collections import defaultdict`, already imported at module top):

```python
def build_confirm_samples(entries: list[dict[str, str]]) -> dict[str, dict[str, Any]]:
    """Aggregate parsed confirm.txt entries into per-sample verdicts.

    Lane numbers are per-flowcell, so the same bare number recurs across run folders with
    independent PASS/FAIL. We resolve each physical (demulti_path, lane) unit fail-closed
    (PASS only if every row for it is PASS) and expose:
      - pass_units / fail_units: [[demulti_path, lane], ...] — drive the merge off these.
      - pass_lanes / fail_lanes: bare lane numbers, kept for the fail-closed DB gate
        (_write_lane_confirm_status), which marks a lane FAIL when it is in both.
    """
    unit_verdicts: dict[str, dict[tuple[str, str], set]] = defaultdict(lambda: defaultdict(set))
    demulti_paths: dict[str, set] = defaultdict(set)
    for e in entries:
        sid = (e.get("sample_id") or "").strip()
        lane = (e.get("region") or "").strip().lstrip("Rr")
        dp = (e.get("demulti_path") or "").strip()
        verdict = "PASS" if (e.get("result") or "").strip().upper() == "PASS" else "FAIL"
        unit_verdicts[sid][(dp, lane)].add(verdict)
        demulti_paths[sid].add(dp)

    samples: dict[str, dict[str, Any]] = {}
    for sid, units in unit_verdicts.items():
        pass_units = sorted([dp, lane] for (dp, lane), v in units.items() if v == {"PASS"})
        fail_units = sorted([dp, lane] for (dp, lane), v in units.items() if v != {"PASS"})
        if not fail_units:
            status = "PASS"
        elif not pass_units:
            status = "FAIL"
        else:
            status = "PARTIAL"
        samples[sid] = {
            "confirm_status": status,
            "pass_units": pass_units,
            "fail_units": fail_units,
            "pass_lanes": sorted({lane for _dp, lane in pass_units}),
            "fail_lanes": sorted({lane for _dp, lane in fail_units}),
            "demulti_paths": sorted(demulti_paths[sid]),
        }
    return samples
```

Then in `parse_confirm_lanes`, **replace the whole aggregation block** (the `sample_info = defaultdict(...)` loop and the `samples = {}` loop that follows, currently ~lines 346–371, ending just before the `logger.info("parse_confirm_lanes: ...")` line) with:

```python
    samples = build_confirm_samples(all_entries)
```

Leave the surrounding SSH/find/cat code, the `logger.info(...)` line, and the `return {"order_id": order_id, "samples": samples, "message": "OK"}` untouched.

- [ ] **Step 4: Run the test to verify it passes**

Run: `python3 -m pytest tests/test_confirm_lane_units.py -k build_confirm_samples -v`
Expected: PASS (4 passed)

- [ ] **Step 5: Commit**

```bash
git add plugins/sqs_file_validation.py tests/test_confirm_lane_units.py
git commit -m "fix(confirm): resolve confirm.txt PASS/FAIL per (demulti_path, lane) unit

Co-Authored-By: Claude Opus 4.8 (1M context) <noreply@anthropic.com>"
```

---

## Task 2: `cat_merge_fastq_for_order` merges only passing units, across all flowcells

**Files:**
- Modify: `plugins/sqs_file_validation.py` (`cat_merge_fastq_for_order`, the per-sample loop ~416–491)
- Test: `tests/test_confirm_lane_units.py`

- [ ] **Step 1: Write the failing test (pure path helper + unit selection)**

```python
# append to tests/test_confirm_lane_units.py
def test_unit_lane_fastq_path_uses_each_units_own_demulti_prefix():
    p = sv.unit_lane_fastq_path("/root/AN", "20260608_23TG3KLT4_4", "S1", "07", "1")
    assert p == "/root/AN/20260608_23TG3KLT4_4/S1/LaneFastq/20260608_23TG3KLT4_S1_L007_1.fastq.gz"


def test_merge_file_list_excludes_failed_unit_and_spans_flowcells():
    # S1: (FCB_2, 01) PASS, (FCB_2, 02) PASS, (FCA_1, 01) FAIL
    info = sv.build_confirm_samples([
        {"sample_id": "S1", "demulti_path": "FCA_1", "region": "R01", "result": "FAIL"},
        {"sample_id": "S1", "demulti_path": "FCB_2", "region": "R01", "result": "PASS"},
        {"sample_id": "S1", "demulti_path": "FCB_2", "region": "R02", "result": "PASS"},
    ])["S1"]
    files = [
        sv.unit_lane_fastq_path("/root/AN", dp, "S1", lane, "1")
        for dp, lane in sorted(info["pass_units"])
    ]
    assert files == [
        "/root/AN/FCB_2/S1/LaneFastq/FCB_S1_L001_1.fastq.gz",
        "/root/AN/FCB_2/S1/LaneFastq/FCB_S1_L002_1.fastq.gz",
    ]
    # the failed FCA_1 lane 01 is absent
    assert not any("FCA_1" in f for f in files)
```

- [ ] **Step 2: Run to verify it fails**

Run: `python3 -m pytest tests/test_confirm_lane_units.py -k "unit_lane or merge_file_list" -v`
Expected: FAIL — `AttributeError: ... has no attribute 'unit_lane_fastq_path'`

- [ ] **Step 3: Add the path helper and drive the merge off `pass_units`**

In `plugins/sqs_file_validation.py`, add this pure helper next to `build_confirm_samples`:

```python
def unit_lane_fastq_path(root_dir: str, demulti_path: str, sample_id: str, lane: str, read: str) -> str:
    """LaneFastq path for one (demulti_path, lane, read). Prefix is derived from the unit's OWN
    demulti_path, so multi-flowcell samples read each lane from the flowcell it belongs to."""
    prefix = "_".join(demulti_path.rsplit("_", 1)[:-1]) if "_" in demulti_path else demulti_path
    lane_str = f"L{int(lane):03d}"
    return f"{root_dir}/{demulti_path}/{sample_id}/LaneFastq/{prefix}_{sample_id}_{lane_str}_{read}.fastq.gz"
```

Then in `cat_merge_fastq_for_order`, inside `with hook.get_conn() as client:` `for sid, info in confirm_lane_info.items():`, **replace** the block that reads:

```python
            pass_lanes = info.get("pass_lanes", [])
            if not pass_lanes:
                logger.warning("cat_merge_fastq: sample %s has no PASS lanes, skip", sid)
                continue

            demulti_paths = info.get("demulti_paths", [])
            if not demulti_paths:
                logger.warning("cat_merge_fastq: sample %s has no demulti_paths, skip", sid)
                continue
            demulti_path = demulti_paths[0]
            lane_fastq_dir = f"{base_path}/{demulti_path}/{sid}/LaneFastq"
            fname_prefix = "_".join(demulti_path.rsplit("_", 1)[:-1]) if "_" in demulti_path else demulti_path
```

with:

```python
            # Merge only PASSING physical units, each from its own flowcell. A lane that
            # failed on any flowcell is never merged (fail-closed); a sample's data that
            # spans multiple flowcells is fully delivered (no demulti_paths[0]-only loss).
            pass_units = info.get("pass_units") or []
            if not pass_units:
                logger.warning("cat_merge_fastq: sample %s has no PASS units, skip", sid)
                continue
```

Then, in the **per-lane branch** (`if per_lane:`), replace the loop:

```python
                for lane in sorted(pass_lanes):
                    lane_str = f"L{int(lane):03d}"
                    for read_num in ["1", "2"]:
                        lane_file = f"{lane_fastq_dir}/{fname_prefix}_{sid}_{lane_str}_{read_num}.fastq.gz"
```

with:

```python
                for dp, lane in sorted(pass_units):
                    lane_str = f"L{int(lane):03d}"
                    for read_num in ["1", "2"]:
                        lane_file = unit_lane_fastq_path(base_path, dp, sid, lane, read_num)
```

And in the **merge branch** (`else:`), replace the inner lane-collection loop:

```python
                for read_num in ["1", "2"]:
                    lane_files = []
                    for lane in sorted(pass_lanes):
                        lane_str = f"L{int(lane):03d}"
                        lane_files.append(
                            f"{lane_fastq_dir}/{fname_prefix}_{sid}_{lane_str}_{read_num}.fastq.gz"
                        )
```

with:

```python
                for read_num in ["1", "2"]:
                    lane_files = [
                        unit_lane_fastq_path(base_path, dp, sid, lane, read_num)
                        for dp, lane in sorted(pass_units)
                    ]
```

(No other lines in `cat_merge_fastq_for_order` change; `lane_str` is still referenced only where kept.)

- [ ] **Step 4: Run to verify it passes**

Run: `python3 -m pytest tests/test_confirm_lane_units.py -v`
Expected: PASS (all)
Then byte-compile: `python3 -m py_compile plugins/sqs_file_validation.py` → no output.

- [ ] **Step 5: Commit**

```bash
git add plugins/sqs_file_validation.py tests/test_confirm_lane_units.py
git commit -m "fix(merge): cat_merge_fastq merges passing units per flowcell, never a failed lane

Co-Authored-By: Claude Opus 4.8 (1M context) <noreply@anthropic.com>"
```

---

## Task 3: `deliver_ftp_fast_lanes` merges only passing units

**Files:**
- Modify: `plugins/ftp_delivery.py` (`deliver_ftp_fast_lanes`, block ~379–400)
- Test: `tests/test_confirm_lane_units.py`

- [ ] **Step 1: Write the failing test**

```python
# append to tests/test_confirm_lane_units.py
def test_ftp_uses_shared_unit_path_helper():
    # deliver_ftp_fast_lanes must build LaneFastq paths the same way (via unit_lane_fastq_path),
    # so a failed unit is excluded. This pins the shared helper the FTP path will use.
    root = "/data/shared/Analysis/Project/AN"
    p = sv.unit_lane_fastq_path(root, "20260611_23TL3MLT4_5", "S1", "08", "2")
    assert p.endswith("/20260611_23TL3MLT4_5/S1/LaneFastq/20260611_23TL3MLT4_S1_L008_2.fastq.gz")
```

- [ ] **Step 2: Run to verify it passes already** (helper exists from Task 2)

Run: `python3 -m pytest tests/test_confirm_lane_units.py -k ftp_uses_shared -v`
Expected: PASS. (This test guards the path format the FTP change must match; if it fails, the format drifted.)

- [ ] **Step 3: Rewrite the FTP lane-collection loop to use `pass_units`**

In `plugins/ftp_delivery.py`, add the import near the top of `deliver_ftp_fast_lanes` (or module level, matching existing import style) so the shared helper is reused:

```python
    from sqs_file_validation import unit_lane_fastq_path
```

Then **replace** the loop (currently ~lines 379–400):

```python
    for sample_id, info in confirm_lane_info.items():
        pass_lanes = info.get("pass_lanes") or []
        if not pass_lanes:
            logger.warning("deliver_ftp_fast_lanes: sample_id=%s has no PASS lanes, skipping", sample_id)
            continue

        demulti_paths = info.get("demulti_paths") or []
        if not demulti_paths:
            logger.warning("deliver_ftp_fast_lanes: sample_id=%s has no demulti_paths, skipping", sample_id)
            continue
        demulti_path = demulti_paths[0]
        fname_prefix = "_".join(demulti_path.rsplit("_", 1)[:-1]) if "_" in demulti_path else demulti_path
        lane_fastq_dir = f"{project_root}/{order_id}/{demulti_path}/{sample_id}/LaneFastq"

        if sample_id not in sample_lanes:
            sample_lanes[sample_id] = {"1": [], "2": []}

        for lane in sorted(pass_lanes):
            lane_str = f"L{int(lane):03d}"
            for read_num in ("1", "2"):
                lane_file = f"{lane_fastq_dir}/{fname_prefix}_{sample_id}_{lane_str}_{read_num}.fastq.gz"
                sample_lanes[sample_id][read_num].append(lane_file)
```

with:

```python
    root_dir = f"{project_root}/{order_id}"
    for sample_id, info in confirm_lane_info.items():
        pass_units = info.get("pass_units") or []
        if not pass_units:
            logger.warning("deliver_ftp_fast_lanes: sample_id=%s has no PASS units, skipping", sample_id)
            continue

        if sample_id not in sample_lanes:
            sample_lanes[sample_id] = {"1": [], "2": []}

        # One passing (demulti_path, lane) at a time, each from its own flowcell; a failed
        # unit is absent from pass_units so its FASTQ is never delivered.
        for dp, lane in sorted(pass_units):
            for read_num in ("1", "2"):
                sample_lanes[sample_id][read_num].append(
                    unit_lane_fastq_path(root_dir, dp, sample_id, lane, read_num)
                )
```

- [ ] **Step 4: Verify**

Run: `python3 -m pytest tests/test_confirm_lane_units.py -v` → PASS.
`python3 -m py_compile plugins/ftp_delivery.py` → no output.

- [ ] **Step 5: Commit**

```bash
git add plugins/ftp_delivery.py tests/test_confirm_lane_units.py
git commit -m "fix(ftp): deliver_ftp_fast_lanes merges passing units per flowcell, never a failed lane

Co-Authored-By: Claude Opus 4.8 (1M context) <noreply@anthropic.com>"
```

---

## Task 4: Symmetric fix for the WGS-QC parser

**Files:**
- Modify: `plugins/wgs_qc.py` (`parse_wgs_qc_lanes` aggregation ~125–150)
- Test: `tests/test_confirm_lane_units.py`

**Why:** `parse_wgs_qc_lanes` has the same bare-lane collapse. Today the WGS delivery filter requires strict `qc_confirm_status='PASS'` so a PARTIAL sample is excluded (fail-closed) — but a colliding lane wrongly flips a would-be-PASS sample to PARTIAL and drops it. Emitting per-unit verdicts makes the status correct and keeps the two parsers consistent.

- [ ] **Step 1: Write the failing test**

```python
# append to tests/test_confirm_lane_units.py
import wgs_qc


def _we(sid, ap, lane, result):
    return {"project": "AN", "sample_id": sid, "analysis_path": ap, "lane": lane, "index_seq": "ACGT", "result": result}


def test_wgs_build_qc_samples_resolves_units():
    entries = [_we("S1", "APA", "L01", "PASS"), _we("S1", "APB", "L01", "PASS"), _we("S1", "APA", "L02", "PASS")]
    out = wgs_qc.build_qc_samples(entries)["S1"]
    assert out["qc_confirm_status"] == "PASS"
    assert ["APA", "01"] in out["pass_units"] and ["APB", "01"] in out["pass_units"]


def test_wgs_build_qc_samples_partial_and_fail_closed():
    entries = [_we("S1", "APA", "L01", "FAIL"), _we("S1", "APB", "L01", "PASS")]
    out = wgs_qc.build_qc_samples(entries)["S1"]
    assert out["qc_confirm_status"] == "PARTIAL"
    assert ["APA", "01"] in out["fail_units"]
    assert ["APA", "01"] not in out["pass_units"]
```

- [ ] **Step 2: Run to verify it fails**

Run: `python3 -m pytest tests/test_confirm_lane_units.py -k build_qc_samples -v`
Expected: FAIL — `AttributeError: module 'wgs_qc' has no attribute 'build_qc_samples'`

- [ ] **Step 3: Add `build_qc_samples` and call it from `parse_wgs_qc_lanes`**

In `plugins/wgs_qc.py`, add (after the imports; `defaultdict` and `Any` are already imported):

```python
def build_qc_samples(entries: list[dict[str, str]]) -> dict[str, dict[str, Any]]:
    """Aggregate WGS-QC confirm.txt entries per sample, resolving each (analysis_path, lane)
    unit fail-closed. Mirrors sqs_file_validation.build_confirm_samples."""
    unit_verdicts: dict[str, dict[tuple[str, str], set]] = defaultdict(lambda: defaultdict(set))
    analysis_paths: dict[str, set] = defaultdict(set)
    for e in entries:
        sid = (e.get("sample_id") or "").strip()
        lane = (e.get("lane") or "").strip().lstrip("Ll")
        ap = (e.get("analysis_path") or "").strip()
        verdict = "PASS" if (e.get("result") or "").strip().upper() == "PASS" else "FAIL"
        unit_verdicts[sid][(ap, lane)].add(verdict)
        analysis_paths[sid].add(ap)

    samples: dict[str, dict[str, Any]] = {}
    for sid, units in unit_verdicts.items():
        pass_units = sorted([ap, lane] for (ap, lane), v in units.items() if v == {"PASS"})
        fail_units = sorted([ap, lane] for (ap, lane), v in units.items() if v != {"PASS"})
        if not fail_units:
            status = "PASS"
        elif not pass_units:
            status = "FAIL"
        else:
            status = "PARTIAL"
        samples[sid] = {
            "qc_confirm_status": status,
            "pass_units": pass_units,
            "fail_units": fail_units,
            "pass_lanes": sorted({lane for _ap, lane in pass_units}),
            "fail_lanes": sorted({lane for _ap, lane in fail_units}),
            "analysis_paths": sorted(analysis_paths[sid]),
        }
    return samples
```

Then in `parse_wgs_qc_lanes`, **replace** the aggregation block (the `sample_info = defaultdict(...)` loop and the `samples = {}` loop, ~lines 125–150, ending just before the `logger.info("parse_wgs_qc_lanes: ...")` line) with:

```python
    samples = build_qc_samples(all_entries)
```

Leave the SSH/find/cat code, the `logger.info(...)`, and the `return {...}` untouched.

- [ ] **Step 4: Run to verify it passes**

Run: `python3 -m pytest tests/test_confirm_lane_units.py -v` → PASS (all).
`python3 -m py_compile plugins/wgs_qc.py` → no output.

- [ ] **Step 5: Commit**

```bash
git add plugins/wgs_qc.py tests/test_confirm_lane_units.py
git commit -m "fix(wgs-qc): resolve WGS confirm.txt PASS/FAIL per (analysis_path, lane) unit

Co-Authored-By: Claude Opus 4.8 (1M context) <noreply@anthropic.com>"
```

---

## Task 5: Full-suite + real-data verification

**Files:** none (verification only)

- [ ] **Step 1: Full plugin unit suite**

Run: `python3 -m pytest -q tests/ --ignore=tests/test_lift_nfcore_module.py`
Expected: all pass (new `tests/test_confirm_lane_units.py` included; existing `tests/test_lane_completeness.py`, `tests/test_wgs_qc.py` still green — if either pins the OLD collapsed-lane behavior, update those assertions to the per-unit output and note it in the commit).

- [ ] **Step 2: Re-run the real-data reachability scan (read-only, via the dev stack SSH)**

Confirm that for the known collision order `AN00000017`, `build_confirm_samples` now routes the failed `(demulti_path, lane)` to `fail_units` and it is absent from `pass_units` (so the merge can no longer pick it). Use the stack's `ssh_remote_server` connection to `cat` that order's `confirm.txt` files, feed the parsed entries through `build_confirm_samples`, and assert no `(demulti_path, lane)` appears in both `pass_units` and `fail_units`.
Expected: 0 units in both buckets for every sample.

- [ ] **Step 3: Push + open MR into `main`**

```bash
git push -u origin fix/confirm-txt-lane-collision \
  -o merge_request.create -o merge_request.target=main \
  -o merge_request.title="fix(confirm): resolve confirm.txt PASS/FAIL per (demulti_path, lane) — stop delivering failed lanes"
```
Then babysit `unit:plugins` + `validate:dags` to green.

---

## Task 6 (added during execution): per-lane basename-collision guard

The per-unit fix surfaced an edge in **Per Lane** delivery: a sample with passing units from two
reruns of the same flowcell (same bare lane) resolves to the same delivered basename (the prefix
strips the run-number suffix), and the rsync delivery would silently overwrite one. Fixed
**fail-closed** (chosen over a filename/structure change): a pure helper `per_lane_lane_files(...)`
builds the per-lane file list and **raises** on a duplicate basename so the order holds for manual
attention. `cat_merge_fastq_for_order`'s per-lane branch iterates it (guard runs before any SSH).
Committed `baa3b12`.

## Out of scope (documented, not fixed here)

- **D2 (fixed-index result column).** Both parsers read the result at a fixed index (`parts[4]`/`parts[5]`), not the last/header-named column. A read-only scan found **0** drifted rows in ~6,000 sampled demux rows (all clean 5-col, `col5 == last`), so this is latent, not live. If hardening later: resolve the result column by header name (as the WGR/OrderInfo.txt Service-Group code already does), never by index.
- **W1 (per-sample QC verdict never asserted).** A sample absent from the WGS confirm.txt is dropped fail-closed by the `='PASS'` delivery filter, backstopped only by `validate_qc_lib_count`'s count equality. Adding an explicit "every delivered sample carries a QC verdict" assertion is a separate hardening.

## Self-Review

- **Spec coverage:** D1 live fail-open → Tasks 1–3 (parser units + both merge paths). WGS symmetric → Task 4. Verification incl. real-data → Task 5. D2/W1 explicitly scoped out with rationale.
- **Type consistency:** `build_confirm_samples`/`build_qc_samples` return `pass_units`/`fail_units` as `[[str, str]]`; `unit_lane_fastq_path(root_dir, demulti_path, sample_id, lane, read)` consumed identically in Tasks 2 and 3; `pass_units` entries are `[demulti_path, lane]` everywhere.
- **Backward-compat:** `pass_lanes`/`fail_lanes` retained for `_write_lane_confirm_status` (still fail-closed: a lane in both → FAIL). Merge paths now require `pass_units` (always emitted by the updated parser in the same DAG run); a sample without `pass_units` is skipped (fail-closed), never merged from a guessed flowcell.
- **No placeholders:** every code step contains complete code; commands have expected output.
