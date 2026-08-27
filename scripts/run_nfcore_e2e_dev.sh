#!/usr/bin/env bash
# Full nf-core end-to-end integration test against the DEV stack (manual).
#
# This runs scripts/integration_test.py exactly like the CI job
# `integration:test:flexseq:nfcore:<pipeline>` — the flex_seq path, but with the
# FLEXSEQ order seeded with an applion_type_nm so flex_seq_delivery's nf-core branch
# actually RUNS the pipeline on the HPC (nfcore_resolve → samplesheet → run → zip)
# and delivers the zipped results (incl. MultiQC) to the datatransfer server (data271).
#
# It targets the DEV deployment ONLY (8091 / production_db 5443 / lift_dev-* containers).
# It NEVER touches production (8081/LIFT, lift-* containers, prod DB 5434).
#
# Usage: run_nfcore_e2e_dev.sh <rnaseq|taxprofiler> <pipeline_id_suffix>
set -euo pipefail

PIPELINE="${1:?usage: run_nfcore_e2e_dev.sh <rnaseq|taxprofiler> <pipeline_id_suffix>}"
PID_SUFFIX="${2:?usage: run_nfcore_e2e_dev.sh <rnaseq|taxprofiler> <pipeline_id_suffix>}"

case "$PIPELINE" in
  rnaseq|taxprofiler) ;;
  *) echo "unknown pipeline: $PIPELINE (want rnaseq|taxprofiler)" >&2; exit 2 ;;
esac

cd /home/airflow/LIFT_dev

# --- DEV stack access (matches .gitlab-ci.yml .integration_base) ---
export AIRFLOW_API_URL="http://localhost:8091"
export AIRFLOW_API_USER="airflow"
export AIRFLOW_API_PASSWORD="airflow"
export PRODUCTION_DB_HOST="localhost"
export PRODUCTION_DB_PORT="5443"
export PRODUCTION_DB_USER="prod_user"
export PRODUCTION_DB_PASSWORD='bi1202!'
export PRODUCTION_DB_NAME="production_db"

# --- flex-seq path + nf-core pipeline under test ---
export CI_ORDERS="flexseq"
export CI_NFCORE_PIPELINE="$PIPELINE"
# Unique, deterministic pipeline id so concurrent/previous CI runs never collide
# (mirrors the CI_FLEXSEQ_<id> run-id isolation the CI relies on).
export CI_PIPELINE_ID="nfcore_${PIPELINE}_${PID_SUFFIX}"

# Real Nextflow HPC run: give the monitor + qsub polling generous headroom
# (matches integration_test.py's 7800s nf-core default; the CI job allows 150m).
export CI_TIMEOUT_MONITOR="${CI_TIMEOUT_MONITOR:-7800}"
export CI_QSUB_TIMEOUT="${CI_QSUB_TIMEOUT:-600}"

echo "=== nf-core E2E (DEV) pipeline=$PIPELINE order=CI_FLEXSEQ_${CI_PIPELINE_ID} ==="
exec /usr/bin/python3 scripts/integration_test.py
