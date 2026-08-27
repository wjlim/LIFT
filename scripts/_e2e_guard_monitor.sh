#!/usr/bin/env bash
# Monitor one nf-core E2E run + correctly detect a CONCURRENT GitLab-CI integration
# run (reads GITLAB_CI from each integration_test.py proc's /proc/<pid>/environ).
# Usage: _e2e_guard_monitor.sh <order_id> <log> <my_pipeline_id> <polls> <interval>
set -uo pipefail
ORDER="$1"; LOG="$2"; MYPID_ID="$3"; POLLS="${4:-15}"; INT="${5:-40}"
cd /home/airflow/LIFT_dev
for i in $(seq 1 "$POLLS"); do
  if ! pgrep -f "integration_test.py" >/dev/null 2>&1; then
    echo "[$i $(date +%H:%M:%S)] run process EXITED"; tail -4 "$LOG"; break
  fi
  # concurrent CI detection: any integration_test.py whose environ has GITLAB_CI=true
  for p in $(pgrep -f integration_test.py); do
    env_p=$(tr '\0' '\n' < /proc/$p/environ 2>/dev/null)
    if echo "$env_p" | grep -q '^GITLAB_CI=true'; then
      cid=$(echo "$env_p" | grep '^CI_PIPELINE_ID=' | cut -d= -f2)
      echo "[$i $(date +%H:%M:%S)] !!! CONCURRENT GITLAB CI RUN pid=$p pipeline=$cid"
    fi
  done
  st=$(/usr/bin/python3 scripts/_e2e_monitor.py "$ORDER" 2>&1)
  echo "[$i $(date +%H:%M:%S)] $(echo "$st" | grep -E '^\[DB\]|^\[RUN\]' | tr '\n' ' ')"
  echo "$st" | grep -E "running:|success:" | sed 's/^/    /' | head -2
  sleep "$INT"
done
