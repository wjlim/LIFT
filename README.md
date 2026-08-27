# LIFT — an Apache Airflow control plane for Nextflow

**LIFT (LIMS Integration and Flow Transmitter) is an Airflow 3 system that drives Nextflow.**

Nextflow — and nf-core on top of it — is an excellent *execution* engine. Give it a samplesheet and
it will schedule tasks, containerise them, cache them, and resume them. What it does not do is decide
*when* a pipeline should run, *which* pipeline an incoming job needs, what happens to the results
afterwards, or who to tell when it breaks. In a production sequencing service those questions arrive
hundreds of times a week, one per customer order.

LIFT is the layer that answers them. Airflow watches the LIMS for completed orders, picks the right
nf-core pipeline for the order's application type, submits the Nextflow head job to an SGE cluster,
babysits it to completion, retries it with `-resume` when a node dies underneath it, and then
packages, verifies and ships the results to the customer over whichever channel that order was sold
with.

```
  LIMS order  ──▶  Airflow decides  ──▶  Nextflow executes  ──▶  Airflow delivers
                   what to run,          the pipeline           the result
                   when, and with        (offline, on SGE,
                   which inputs           in Singularity)
```

**Airflow is the control plane. Nextflow is the execution engine. Neither is doing the other's job.**

> This repository is a sanitised public copy of an internal production platform. Organisation names,
> hostnames, storage paths, customer identifiers and credentials have been replaced with
> placeholders — see [Anonymisation](#anonymisation).

---

## How Airflow drives Nextflow

The Nextflow integration lives in [`plugins/lift_nfcore_common.py`](plugins/lift_nfcore_common.py)
and is wired into the delivery DAGs as a single dynamically-mapped task chain:

```
nfcore_resolve → nfcore_samplesheet → nfcore_run → nfcore_zip → nfcore_clean_up
```

### 1. Pipeline selection is data-driven

The order's `applion_type_nm` field from LIMS selects the pipeline. No per-customer branching — just
a map:

```python
APPLION_TYPE_PIPELINE = {
    "Transcriptome Resequencing":    "rnaseq",
    "Metagenome Shotgun Sequencing": "taxprofiler",
}
```

Orders whose application type is not in the map skip analysis entirely and go straight to raw-data
delivery. Adding a pipeline is a map entry, a samplesheet header definition and a config — not a new
DAG.

### 2. Airflow builds the samplesheet

`nfcore_samplesheet` turns LIMS sample/library rows into the exact CSV each pipeline expects:

```python
SAMPLESHEET_HEADERS = {
    "rnaseq":      ["sample", "fastq_1", "fastq_2", "strandedness"],
    "taxprofiler": ["sample", "run_accession", "instrument_platform", "fastq_1", "fastq_2", "fasta"],
}
```

This is the seam where "an order in a LIMS" becomes "an input to a pipeline".

### 3. The head job *is* the task

`nfcore_run` `qsub`s a shell script to SGE, and **that script is the Nextflow head** — a foreground
`nextflow run`, never a launcher that re-submits itself. That single decision is what makes the rest
work: the SGE job's lifetime equals the pipeline's lifetime, so Airflow can treat *"is the head job
alive?"* as *"is the pipeline running?"*.

The cluster has no internet and no Docker, so everything is staged ahead of time and the run is
strictly offline:

```bash
export NXF_OFFLINE='true'                              # never reach for the network
export NXF_VER='25.10.6'                               # the staged framework, not whatever is on PATH
export NXF_SINGULARITY_CACHEDIR="<store>/singularity"  # pre-pulled images
export NXF_HOME="<store>/.nextflow_home"
export NXF_WORK="<store>/work/<order_id>"              # work dir scoped per order

nextflow run "<pipeline_dir>" -profile singularity -c <store>/conf/hpc_sge.config ...
```

Compute nodes run the tasks in Singularity; the submit host only ever holds the head.

### 4. Monitoring is stricter than an exit code

`nfcore_run` polls the SGE job and calls the run successful only when **both** hold:

- the head job exited `0`, **and**
- the head log contains Nextflow's own `Pipeline completed successfully`

A green exit code alone is not trusted. If the head is found zombied or unreachable — the node died
under it — Airflow reaps it with `qdel -f` and fails the task deliberately.

### 5. Recovery is `-resume`, driven by ordinary Airflow retries

Because the task *fails* rather than hangs, Airflow's normal `retries` mechanism resubmits the head.
The resubmission reuses the same `NXF_WORK`, so `nextflow run -resume` picks up every cached task and
recomputes only what is genuinely missing. Two details make this survive real clusters:

- **Stale head reaping.** Before resubmitting, any leftover head in that workspace is `qdel`'d —
  otherwise it still holds the Nextflow session lock and the new head's `-resume` exits 1.
- **Run-name collisions.** Nextflow refuses to reuse a `-name` already recorded in
  `.nextflow/history`, so the run name is regenerated on retry while the workspace stays put.

The work directory is deleted **only on success**. A failed run keeps it, so the next `-resume` — or
a human — still has everything.

### 6. Concurrency is bounded by an Airflow pool

Nextflow heads are long-lived and each spawns its own fleet of SGE tasks. A dedicated Airflow pool
caps how many pipelines are in flight at once, so a burst of orders queues instead of flooding the
cluster.

### Pipelines wired in

| Pipeline | `applion_type_nm` | Status |
|---|---|---|
| [`nf-core/rnaseq`](https://nf-co.re/rnaseq) | Transcriptome Resequencing | Validated end to end |
| [`nf-core/taxprofiler`](https://nf-co.re/taxprofiler) | Metagenome Shotgun Sequencing | Validated end to end |

---

## The surrounding platform

A pipeline nobody triggers, whose output nobody delivers, is not a service. LIFT is organised around
a **poller → delivery/analysis** pattern:

```
LIMS API
    │
    ▼
┌──────────────────────┐  every 30 min
│ order_info_scheduler │  ETL: poll API → upsert orders → sync sample sheets
└──────────┬───────────┘
           │  marks orders status='ready'
           ▼
┌──────────────────────┐  every 5 min, one per product line
│ poller DAGs          │  flex_seq_poller · rol_order_poller · wgs_order_poller
└──────────┬───────────┘
           │  triggers the matching DAG, run_id = {order_id}_{date}
           ▼
┌──────────────────────┐
│ delivery / analysis  │  resolve deliverables
│ DAGs                 │    → [ NEXTFLOW: nf-core pipeline on SGE ]
│                      │    → verify → deliver (ftp|aws|gcp|globus) → notify → report
└──────────────────────┘
```

### DAGs

Pollers are scheduled; delivery and analysis DAGs are trigger-only (`schedule=None`).

| DAG (`dag_id`) | Schedule | Role |
|---|---|---|
| `order_info_scheduler` | `*/30 * * * *` | Ingestion ETL: poll API → upsert orders → sync sample sheets |
| `flex_seq_poller` | `*/5 * * * *` | Routes FLEX-family `ready` orders → `flex_seq_delivery` |
| `rol_order_poller` | `*/5 * * * *` | Routes `app_code='ROL'` orders → `ILMN_raw_data_only_delivery` |
| `wgs_order_poller` | `*/5 * * * *` | Routes `app_code='WGR'` raw-data orders → `ILMN_raw_data_only_delivery` |
| `flex_seq_delivery` | trigger-only | **FASTQ + nf-core analysis delivery — the primary Nextflow path** |
| `ILMN_raw_data_only_delivery` | trigger-only | Illumina raw-data-only (FASTQ/BCL/SAV) delivery, multi-channel |
| `ultima_dv_analysis_delivery` | trigger-only | Ultima DeepVariant analysis on S3 + multi-channel delivery |
| `illumina_sav_run_discovery` | scheduled | Discovers NovaSeq runs, maintains the registry, triggers ShareTable |
| `illumina_sav_run_sharetable` | trigger-only | Runs SAV MultiQC, hosts the report, updates a Google Sheet |
| `ci_failure_probe` | trigger-only | CI only: an always-failing task that exercises the failure notifier |

### Delivery channels

One order, one channel, chosen from the order record at runtime by `branch_transfer_method`:
**FTP**, **AWS S3**, **GCP**, or **Globus**. Every channel ends in `verify_file_sizes` before the
order is marked delivered, then a Google Chat notification.

### Human in the loop

The raw-data delivery DAG pauses for operator approval before the report is uploaded to LIMS.
Airflow's task-level pause/approve is doing work Nextflow has no concept of.

---

## Stack

- **Apache Airflow 3** — CeleryExecutor, PostgreSQL metadata DB, Redis broker, fully Dockerised
- **Nextflow / nf-core** — executed offline on an **SGE** HPC cluster inside **Singularity**
- **PostgreSQL** — a second, separate production database for order and deliverable state
- **SSH remote execution** — Airflow never computes; it submits and watches
- **MultiQC** — reports rendered and served by an nginx sidecar

| Service | Port | Purpose |
|---|---|---|
| `airflow-apiserver` | 8080 | Web UI + REST API |
| `airflow-scheduler` / `-dag-processor` / `-triggerer` | — | Core Airflow services |
| `airflow-worker` | — | Default Celery worker |
| `airflow-worker-gsheet` | — | Dedicated `gsheet` queue worker |
| `postgres` | 5433 | Airflow metadata DB |
| `production-postgres` | 5434 | Order / deliverable state |
| `multiqc-reports` | 8082 | nginx serving HTML reports |

---

## Repository layout

```
dags/          Airflow DAG definitions (pollers, delivery, analysis)
plugins/       The real logic — delivery channels, nf-core integration, LIMS sync, notifications
  lift_nfcore_common.py           ← Nextflow head submission, monitoring, resume
  lift_nfcore_rnaseq_analysis.py
  lift_nfcore_taxprofiler_analysis.py
  nf-core_configs/                ← per-pipeline Nextflow configs
src/           Standalone analysis shell/Python run by SGE jobs
bin/           LIMS API helper scripts
config/        airflow.cfg, LIFT.cfg, webserver_config.py
docker/        Image build context
docs/          Architecture, workflow, development, project rules
resources/     Operational SOPs
tests/         Unit tests (mocked; no cluster required)
features/      Behaviour specs
```

Convention: **DAG files declare structure, plugins hold logic.** If a DAG file is growing business
rules, that logic belongs in `plugins/`.

---

## Getting started

### Prerequisites

- Docker + Docker Compose
- A `.env` file (gitignored — copy from [`.env.sample`](.env.sample) and fill it in)
- Airflow connections configured — see [docs/architecture.md](docs/architecture.md)
- For the Nextflow path: an SGE cluster reachable over SSH, plus an offline nf-core store
  (pipelines + Singularity images + genomes) staged on shared storage

### Run the stack

```bash
docker compose up -d
```

Then open the Web UI at `http://localhost:8081/LIFT`.

```bash
# Restart the dag-processor after DAG changes if it gets stuck
docker compose restart airflow-dag-processor

# Check DAG parse/import errors
docker compose exec airflow-apiserver airflow dags list-import-errors
```

### Trigger a delivery manually

```bash
docker compose exec airflow-apiserver \
  airflow dags trigger flex_seq_delivery \
  --conf '{"order_id":"AN00000001","deliverables":["fastq"],"email":"customer@example.com"}'
```

### Tests

```bash
pytest tests/
```

Unit tests are fully mocked — no cluster, no LIMS, no network.

---

## Configuration

All application config is read from `.env` using `LIFT_<SECTION>_<KEY>` naming:

```python
from utils.config import get_config_optional
value = get_config_optional("section", "key", "default")
```

Nextflow-related keys live under the `nfcore` section — framework version, offline store path, SGE
queue, and the per-pipeline profile.

Production and development stacks run side by side on one host from two clones of this repository.
The code is identical; only each clone's `.env` differs (ports, database, base URL).

---

## Documentation

| Topic | Link |
|---|---|
| Full platform reference (connections, DB tables, config matrix) | [docs/platform-reference.md](docs/platform-reference.md) |
| Architecture, DAGs, plugins | [docs/architecture.md](docs/architecture.md) |
| Branch workflow, commit conventions | [docs/workflow.md](docs/workflow.md) |
| Commands, development notes | [docs/development.md](docs/development.md) |
| SSH paths, remote server rules, code conventions | [docs/project-rules.md](docs/project-rules.md) |
| Platform SOP (operations) | [resources/LIFT Platform SOP.md](resources/LIFT%20Platform%20SOP.md) |

---

## Anonymisation

This is a sanitised export of an internal production system, published as an architecture reference.
Before publishing:

- **Credentials removed.** The Airflow `fernet_key`, `secret_key`, `jwt_secret` and the LIMS API key
  were replaced with `REPLACE_WITH_YOUR_*` placeholders. **All of them must be regenerated before
  this code is run anywhere.**
- **Organisation anonymised.** The operating company, its parent, internal platform names, hostnames,
  HPC storage paths and staff names were replaced with neutral placeholders (`Acme`, `example.com`,
  `/data/shared`, …). The service line referred to internally as a "FAST" order grade appears here as
  **FLEX**.
- **Customer data removed.** Real order, sample and library identifiers were replaced with synthetic
  sequential IDs, customer names with placeholders, and delivery endpoint UUIDs zeroed. A directory
  of real sequencing reads and a binary SOP document were dropped entirely.
- **Not included.** Agent tooling (`.claude/`), the internal `CLAUDE.md`, and branded MultiQC report
  mockups — all already gitignored upstream.

Surviving configuration values (paths, ports, queue names) are illustrative. Treat this repository as
a reference, not a drop-in deployment.
