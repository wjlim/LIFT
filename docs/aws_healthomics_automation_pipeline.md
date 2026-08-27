# AWS HealthOmics Ultima Genomics DeepVariant Analysis — DAG Plan

This document describes the design for an Airflow DAG that runs the **Ultima Genomics DeepVariant for up to 40x** Ready2Run workflow on AWS HealthOmics, driven by order/sample data on a remote server (datatransfer).

---

## 0. Access and connectivity

- **All file and command operations** on the analysis server (paths under `/shared/Analysis/Project/...`) **MUST go through `datatransfer_conn`** (SSH). No direct filesystem access from the Airflow worker.
- Use existing helpers (e.g. `run_remote`, `SSHHook(ssh_conn_id=datatransfer_conn)`) for remote execution and file checks.
- **samtools / conda:** Commands that need `samtools` (merge CRAMs, subsample, index) are run on the remote host with the **dv_healthomics_preprocess conda environment activated** (e.g. `source <conda_sh> && conda activate dv_healthomics_preprocess` before the command). The DAG **defaults** to `conda_env=dv_healthomics_preprocess` and `conda_sh=~/apps/miniconda3/etc/profile.d/conda.sh`, so with the standard `environment.yaml` and miniconda at `~/apps/miniconda3` on the datatransfer server, no extra config is needed. Override via `LIFT_ULTIMA_DV_CONDA_SH` / `LIFT_ULTIMA_DV_CONDA_ENV` if your paths differ.

---

## 1. Configuration from environment

Use the following env vars (see `.env` lines 118–124):

| Variable                                          | Purpose                                                                  |
| ------------------------------------------------- | ------------------------------------------------------------------------ |
| `LIFT_AWS_HEALTHOMICS_ULTIMA_DV_WORKFLOW_ID`    | Ready2Run workflow ID (e.g.`1617262`)                                  |
| `LIFT_AWS_HEALTHOMICS_ULTIMA_DV_WORKFLOW_TYPE`  | `READY2RUN`                                                            |
| `LIFT_AWS_HEALTHOMICS_ULTIMA_DV_OUTPUT_URI`     | S3 base for outputs (e.g.`s3://acme-analysis-bucket/projects`)         |
| `LIFT_AWS_HEALTHOMICS_ULTIMA_DV_CONN`           | Airflow connection ID for AWS HealthOmics (e.g.`aws_healthomics_conn`) |
| `LIFT_AWS_HEALTHOMICS_ULTIMA_DV_REGION`         | AWS region (e.g.`us-east-1`)                                           |
| `LIFT_AWS_HEALTHOMICS_ULTIMA_DV_ROLE_ARN`       | IAM role/user ARN for the workflow run                                   |
| `LIFT_AWS_HEALTHOMICS_ULTIMA_DV_RETENTION_MODE` | e.g.`REMOVE`                                                           |

DAG code should read these via `get_config` / `get_config_optional` (or equivalent) and pass them into the HealthOmics operator / API calls.

Optional (override defaults): `ultima_dv.conda_sh` — path to `conda.sh` on the datatransfer server (default: `~/apps/miniconda3/etc/profile.d/conda.sh`). `ultima_dv.conda_env` — conda environment name (default: `dv_healthomics_preprocess`). If you set `conda_env` to empty, no conda activation is done and the remote shell uses its default PATH; you can then set `ultima_dv.remote_path` to a directory to prepend to PATH so that `samtools` and `aws` are found.

Optional: `ultima_dv.samtools_ld_library_path` — path (or `:`-separated paths) to prepend to `LD_LIBRARY_PATH` when running samtools on the remote host. Use this if samtools fails with “libncurses.so.5: cannot open shared object file” (e.g. set to the `lib` directory of a conda env or system install that provides libncurses.so.5).

---

## 2. Trigger: Asset-based / file-driven run

- **Requirement:** The DAG run must be **triggered when “order number included” data is available** as a **file at a specific location**.
- **Mechanism:** Use **Airflow Assets** so that when a **request file** is created at a defined path (on the datatransfer server or a path that the DAG can watch), a run is started.
  - **Manual trigger:** Operator creates a file at that location with the request payload; a **sensor or a small “discovery” DAG** detects the file and triggers this DAG with the appropriate **conf**.
  - **Request file format (config):** Exactly two fields:
    - `order_number` — e.g. `"AN00000001"`
    - `order_info_path` — e.g. `"/shared/Analysis/Project/AN00000001/OrderInfo.txt"`
  - Example: `{"order_number":"AN00000001", "order_info_path":"/shared/Analysis/Project/AN00000001/OrderInfo.txt"}`
- **Implementation options:**
  - **Option A:** A scheduled “discovery” DAG that (via `datatransfer_conn`) lists a fixed directory (e.g. `.../ultima_dv_requests/`); for each new request file, read JSON, trigger this DAG with `conf = { order_number, order_info_path }`, then move/archive the file so it is not processed again.
  - **Option B:** Expose a **manual trigger** only; the user provides the same config (e.g. via Trigger DAG w/ JSON conf). The “asset” is then the logical “request” implied by that conf.
- All operations that read `OrderInfo.txt` or any path under `/shared/Analysis/Project/${order_number}/` must be performed **via SSH (datatransfer_conn)**.

---

## 3. Project layout and sample aggregation

### 3.1 Run configuration

- Each run is configured only with:
  - `order_number`
  - `order_info_path`
- No other keys are required in the initial config.

### 3.2 Directory structure (on server, via datatransfer_conn)

- Base path: `/shared/Analysis/Project/${order_number}/`
- Contents (conceptually):
  - `OrderInfo.txt` — order/sample metadata (referred to by `order_info_path`).
  - Multiple **run** directories, e.g.:
    - `439306-20260213_1348_1`
    - `439306-20260213_1348_2`
  - So the same order can have **multiple Ultima runs** (e.g. when target yield is not met in one run).

### 3.3 Samples and merge/index

- Under each run: `/shared/Analysis/Project/${order_number}/${run_id}/${sample_name}/` (e.g. `384_RY`, `384_TA`, …).
- **Sample names can repeat across runs** (e.g. `384_RY` in both `..._1348_1` and `..._1348_2`). The DAG must:
  - Discover all unique `sample_name` values across all runs for that `order_number`.
  - **For each sample (in parallel):** merge CRAMs from all run dirs -> run `bin/subsample_cap_per_region.py` to subsample with certain limitation (window 500, max reads 1500) (if size > 91 GB) subsample to 90 GB and re-index. Produce **one final CRAM (+ .crai) per sample** (e.g. under a dedicated merge/subsampled output dir for that order/sample).
- Merge, subsample, and index logic (samtools merge, view -s, index) must run **on the remote server via datatransfer_conn**, with the **dv_healthomics_preprocess conda env activated** so `samtools` is available.
- Processing is **parallel per sample**: each sample is processed by its own chain of tasks (merge → cap per region → subsample-if-needed → index).

### 3.4 File size cap and subsampling

- **Per-sample CRAM can be up to ~91 GB.** HealthOmics / pipeline may have limits, so the DAG must **enforce a maximum file size** (e.g. 91 GB).
- **After merge and sort:**
  - If the merged and capped CRAM size **exceeds the cap** (91 GB), run a **subsampling** step to reduce size to **90 GB** (see `bin/aws_healthomics_ultima_dv.subsampling.sh`).
  - **If the sorted CRAM size is ≤ 91 GB, do not subsample**; use the sorted CRAM as the final input.
  - Subsampling should:

    - Use a target size of **90 GB** and compute a sampling rate.
    - Produce a subsampled CRAM and index (`.crai`).

### 3.5 Index requirement

- **Every CRAM used for upload and workflow input MUST have an accompanying .crai index.** Validation task(s) should check presence of `.crai` before upload and before starting the workflow.

---

## 4. Reference scripts (no CNV)

- **`bin/aws_healthomics_ultima_dv.run.sh`** — reference for:
  - Building DeepVariant parameters JSON (`base_file_name`, `cram_files`, `cram_index_files`, `make_gvcf`).
  - Calling `aws omics start-run` (workflow ID, type, output URI, role, retention mode).
  - **Do not** implement CNV parameter generation or CNV workflow; only DeepVariant (DV) path.
- **`bin/aws_healthomics_ultima_dv.subsampling.sh`** — reference for:
  - Input CRAM + `.crai`, output dir, reference, target size (**90 GB**).
  - Subsampling with `samtools view -s`, then indexing.
  - **Do not** add bedGraph or other CNV-specific outputs in this DAG.

All remote steps (merge, subsample, index) must be executed via **datatransfer_conn** (e.g. invoke scripts or commands over SSH).

---

## 5. End-to-end pipeline (task sequence)

1. **Trigger (Asset / manual file)**

   - Run is started when the request file appears (or manual trigger with conf).
   - Designated path: /shared/Analysis/Project/${order_number}/${order_number}.aws_healthomics.dv.json
   - Develop the test dag with /shared/Analysis/Project/AN00000001/AN00000001.aws_healthomics.dv.json file only. /home/airflow/LIFT/dags/order_info_scheduler_dag.py will generate trigger file in the future ( not now ).
   - Conf: `order_number`.
2. **Process order info**

   - Via `datatransfer_conn`: read order_info file (/shared/Analysis/Project/${order_number}/OrderInfo.txt):
     - Number of samples, sample names.
     - run dir is /shared/Analysis/Project/${order_number}/`439306-20260213_1348_1`. Regular Expression is needed to grep the run_dir. 6digit-YYYYMMDD_4digit_1digit.
   - Emit a clear list of `(order_number, sample_name)` (and paths) for downstream.
3. **Merge (per sample, parallel)**

   - For each sample: merge CRAMs from all run dirs → output merged CRAM + index under `merged/{sample_name}/`.
4. **Subsampling per region (window 1K, maxReads 1000)**

   - For each merged CRAM: run `bin/subsample_cap_per_region.py` to limit the maxReads.
5. **Subsampling (conditional, per sample)**

   - For each capped CRAM: if size **> 91 GB**, run subsampling (and re-index) to bring it to **90 GB**.
   - Refer to /home/airflow/LIFT/bin/aws_healthomics_ultima_dv.subsampling.sh
   - **If size ≤ 91 GB, skip subsampling** and use the capped CRAM as the final input.
   - Ensure every final CRAM has a `.crai`.
6. **Upload to S3**

   - Upload path: `{LIFT_AWS_HEALTHOMICS_ULTIMA_DV_OUTPUT_URI}/${order_number}/${sample_name}/`
   - Upload the (possibly subsampled) CRAM and its `.crai` for each sample.
7. **Run Ultima Genomics DeepVariant (Ready2Run)**

   - For each sample (or in a single workflow run that accepts multiple inputs, if the workflow supports it): start the **Ultima Genomics DeepVariant for up to 40x** Ready2Run workflow with:
     - Workflow ID / type / output URI / role / region / retention from §1.
     - Parameters: `base_file_name`, `cram_files`, `cram_index_files`, `make_gvcf` (S3 URIs to the uploaded CRAMs).
   - No CNV workflow.
   - Refer to /home/airflow/LIFT/bin/aws_healthomics_ultima_dv.run.sh
8. **Monitor progress**

   - Poll HealthOmics run status until completion (or failure). Handle failures and retries per policy.
9. **Check deliverables**

   - Verify that expected outputs (e.g. GVCF, VCF) are present in the workflow output location (S3).
10. **Download results**

- Download all results to: `/shared/Analysis/Project/${order_number}/dv_analysis_results/${sample_name}/`
- All download operations via datatransfer_conn (e.g. S3 sync/copy executed on the remote host, or Airflow downloads then uploads via SSH/SFTP to that path).

11. **Verify file sizes**

    - Compare file sizes between S3 (workflow output) and local paths under `dv_analysis_results` to ensure integrity.
12. **Delete on S3**

    - Remove **all** files for this order from the S3 bucket: both **raw uploaded data** (CRAM/crai) and **analysis results** (workflow outputs), to avoid retention and cost.
13. **Notification**

    - Send completion (and, if desired, failure) notification (e.g. Google Chat, email, or existing LIFT notification mechanism).

---

## 6. References

- `.env` (lines 118–124): workflow ID, output URI, conn, region, role, retention.
- `bin/aws_healthomics_ultima_dv.run.sh`: DeepVariant parameters and `aws omics start-run` (DV only).
- `bin/aws_healthomics_ultima_dv.subsampling.sh`: subsampling and indexing (no bedGraph in DAG).
- /home/airflow/LIFT/.agents/skills/airflow-dag-patterns/SKILL.md for dag design
- /home/airflow/LIFT/.agents/skills/postgresql-table-design/SKILL.md for table design

## 7. Deliverables

- Actual AWS analysis results from test code ( fully implemented )
- Optimized AWS watcher ( do not check this frequently )
