#!/usr/bin/env python3
"""Ad-hoc monitor for the nf-core E2E integration runs (dev stack).

Prints, for a given order_id, the delivery DAG run state + per-task states and
the DB order status. Read-only; safe to run alongside a live integration run.

Usage: _e2e_monitor.py <order_id>   e.g. _e2e_monitor.py CI_FLEXSEQ_386
"""
import sys, requests, psycopg2

API = "http://localhost:8091"
USER = PW = "airflow"
DB = dict(host="localhost", port=5443, user="prod_user", password="bi1202!", dbname="production_db")

order_id = sys.argv[1]

tok = requests.post(f"{API}/auth/token", json={"username": USER, "password": PW}, timeout=10).json()["access_token"]
H = {"Authorization": f"Bearer {tok}"}

# DB: order status + assigned delivery run
conn = psycopg2.connect(**DB, connect_timeout=10)
with conn.cursor() as cur:
    cur.execute('SELECT status, dag_run_id, triggered_dag_id, applion_type_nm '
                'FROM "order_level_deliverables_info" WHERE order_id=%s', (order_id,))
    row = cur.fetchone()
conn.close()
print(f"[DB] order={order_id} status={row[0] if row else None} "
      f"dag_run_id={row[1] if row else None} triggered_dag={row[2] if row else None} "
      f"applion={row[3] if row else None}" if row else f"[DB] order={order_id} NOT FOUND")

if not row or not row[1]:
    sys.exit(0)

dag_id, run_id = row[2] or "flex_seq_delivery", row[1]
r = requests.get(f"{API}/api/v2/dags/{dag_id}/dagRuns/{run_id}", headers=H, timeout=30)
if r.status_code != 200:
    print(f"[RUN] {dag_id}/{run_id} -> HTTP {r.status_code}")
    sys.exit(0)
d = r.json()
print(f"[RUN] {dag_id}/{run_id} state={d['state']} start={d.get('start_date')} end={d.get('end_date')}")

ti = requests.get(f"{API}/api/v2/dags/{dag_id}/dagRuns/{run_id}/taskInstances",
                  headers=H, params={"limit": 200}, timeout=30).json()
from collections import defaultdict
by_state = defaultdict(list)
for t in ti.get("task_instances", []):
    by_state[t.get("state")].append(f"{t['task_id']}[{t.get('map_index')}]")
for st in sorted(by_state, key=lambda x: str(x)):
    print(f"  {st}: {', '.join(sorted(by_state[st]))}")
