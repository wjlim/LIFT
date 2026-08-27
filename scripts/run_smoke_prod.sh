#!/usr/bin/env bash
# Integration smoke test against the PRODUCTION stack (manual only).
#
# The every-MR `integration:test` job runs scripts/integration_test.py against the DEV
# stack (8091 / production_db 5443 / lift_dev-* containers). This wrapper runs the SAME
# test against the live PRODUCTION deployment: 8081/LIFT, production_db on 5434, lift-*
# containers, and a distinct CI_PIPELINE_ID so it never collides with a concurrent dev
# run on the shared HPC (lims02).
#
# It is destructive to whatever stack it targets — restarts prod Airflow services, seeds
# CI_* rows into prod's production_db, and unpauses/triggers the real delivery DAGs. Run
# it ONLY as the manual `integration:test:prod` job (or by hand) when prod is idle.
#
# Prod DB credentials are loaded from /home/airflow/LIFT/.env (LITERAL KEY=VALUE via Python,
# NOT shell-sourced) so no secret is duplicated in .gitlab-ci.yml or on the CLI.
set -euo pipefail

exec /usr/bin/python3 - <<'PYEOF'
import os, runpy

envpath = "/home/airflow/LIFT/.env"
with open(envpath) as fh:
    for line in fh:
        s = line.strip()
        if not s or s.startswith("#") or "=" not in s:
            continue
        k, v = s.split("=", 1)
        k, v = k.strip(), v.strip()
        if len(v) >= 2 and v[0] == v[-1] and v[0] in ("'", '"'):
            v = v[1:-1]
        os.environ[k] = v

# Host-side access overrides for the PRODUCTION stack (non-secret)
os.environ.update({
    "AIRFLOW_API_URL": "http://localhost:8081/LIFT",  # prod served under /LIFT subpath
    "AIRFLOW_API_USER": "airflow",
    "AIRFLOW_API_PASSWORD": "airflow",
    "PRODUCTION_DB_HOST": "localhost",
    "PRODUCTION_DB_PORT": "5434",                      # lift-production-postgres-1
    "CI_PIPELINE_ID": os.environ.get("CI_PIPELINE_ID", "local_smoke_prod"),
    # Prod has far more real orders than dev → the poller run needs longer than the
    # 180s dev default before it finishes processing the backlog.
    "CI_TIMEOUT_TRIGGER": "600",
    # Only exercise the flex_seq path on prod. The ROL/WGS pollers would process all
    # real ready orders and fire real ILMN_raw_data_only_delivery runs.
    "CI_FLEX_SEQ_ONLY": "1",
    "CI_QSUB_TIMEOUT": "600",             # qstat/qacct polling headroom under cluster load
    "CI_AIRFLOW_CONTAINER": "lift-airflow-apiserver-1",
    "CI_WEBHOOK_CAPTURE_CONTAINER": "lift-webhook-capture-1",
    "CI_AIRFLOW_RESTART_SERVICES": (
        "lift-airflow-dag-processor-1,"
        "lift-airflow-scheduler-1,"
        "lift-airflow-worker-1"
    ),
})

os.chdir("/home/airflow/LIFT")
runpy.run_path("scripts/integration_test.py", run_name="__main__")
PYEOF
