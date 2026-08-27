# Airflow Role Management (CLI)

How to manage FAB roles and permissions using **only the Airflow CLI**
(`airflow roles` / `airflow users`). Roles live in the Airflow metadata DB;
every change here is done through CLI subcommands, not the Web UI.

The CLI runs inside the Airflow containers, so each command is prefixed with
`docker compose exec <service> airflow ...`. Any `airflow-*` service works
(they share the same image); the examples use `airflow-scheduler`:

```bash
cd /home/airflow/LIFT              # prod clone (dev: /home/airflow/LIFT_dev — separate DB)
CONTAINER=airflow-scheduler
docker compose exec $CONTAINER airflow roles list
```

> Roles/users live in a **per-clone** metadata DB. A role created in prod does
> not exist in dev — re-run in each deployment you need it in.

## Permission model

A permission is an **action on a resource**:

- **Actions:** `can_read`, `can_edit`, `can_create`, `can_delete`, `menu_access`
- **Resources:** global (`DAGs`, `Task Instances`, `Website`, ...) or
  DAG-scoped (`DAG:<dag_id>`, `DAG Run:<dag_id>`).

A DAG-scoped role grants access to *specific* DAGs via `DAG:<dag_id>` /
`DAG Run:<dag_id>`, plus the shared read/menu resources that make the UI render.

Inspect anything with:

```bash
docker compose exec $CONTAINER airflow roles list                 # role names
docker compose exec $CONTAINER airflow roles list --permissions   # roles + their perms
```

## Existing roles (summary)

### Built-in FAB roles (apply across *all* DAGs)

| Role | Summary |
|------|---------|
| `Public` | No permissions. |
| `Viewer` | Read-only everything + menu access. No edit/create/delete. |
| `User` | Viewer **+** operate all DAGs: edit/delete DAGs, create/edit/delete DAG Runs & Task Instances, edit HITL Detail. |
| `Op` | User **+** Admin menu: manage Connections, Pools, Variables, XComs, Backfills. No user/role management. |
| `Admin` | Everything, incl. Users, Roles, Permissions, Audit Logs. |

`lift_user_sync.py` maps `.env` users to the built-in roles
(`admin→Admin`, `operator→User`, `viewer→Viewer`). The **custom scoped roles
below are created manually with the CLI** — nothing syncs them.

### Custom DAG-scoped roles

Each area has a `_viewer` (read-only) and `_operator` (read + trigger + task
control) pair, limited to that area's DAGs:

| Role pair | Scoped DAGs |
|-----------|-------------|
| `sav_{viewer,operator}` | `illumina_sav_run_sharetable`, `illumina_sav_run_discovery` |
| `lift_deliver_{viewer,operator}` | `order_info_scheduler`, `order_delivery_triggerer`, `flex_seq_poller`, `flex_seq_delivery`, `rol_order_poller`, `wgs_order_poller` |
| `wgs_{viewer,operator}` | `wgs_order_poller`, `WGS_raw_data_delivery` |
| `rol_{viewer,operator}` | `rol_order_poller`, `ILMN_raw_data_only_delivery` |

---

## Creating viewer + operator roles for a new DAG

When a new DAG is added and needs its own access group, create a matching
`<area>_viewer` and `<area>_operator` pair. Work through the five steps below,
or jump to the [full copy-paste script](#full-script).

Throughout, set these once:

```bash
CONTAINER=airflow-scheduler
AREA=myarea                       # role prefix, e.g. sav / wgs / rol
DAG_IDS=(my_new_dag my_other_dag) # every dag_id this area covers
VIEWER=${AREA}_viewer
OPERATOR=${AREA}_operator
```

### Step 1 — create the two roles

```bash
docker compose exec $CONTAINER airflow roles create "$VIEWER"
docker compose exec $CONTAINER airflow roles create "$OPERATOR"
```

### Step 2 — shared base permissions (both roles)

Every scoped role needs these read/menu permissions so the UI is usable.
Apply the identical base set to **both** roles:

```bash
for ROLE in "$VIEWER" "$OPERATOR"; do
  # Read permissions
  for res in Website "DAG Code" "Task Instances" "Task Logs" Browse \
             "Cluster Activity" Backfills "My Profile" "DAG Runs" DAGs \
             Pools ImportError "HITL Detail" "DAG Versions" "DAG Warnings" \
             XComs "Asset Aliases" Assets "DAG Dependencies" Jobs \
             "SLA Misses" "My Password" Docs; do
    docker compose exec $CONTAINER airflow roles add-perms "$ROLE" -a can_read -r "$res"
  done
  # Menu access
  for res in "Task Instances" Browse "Cluster Activity" Documentation \
             "DAG Runs" DAGs Assets "DAG Dependencies" Jobs "SLA Misses" Docs; do
    docker compose exec $CONTAINER airflow roles add-perms "$ROLE" -a menu_access -r "$res"
  done
  # Profile editing
  docker compose exec $CONTAINER airflow roles add-perms "$ROLE" -a can_edit -r "My Profile"
  docker compose exec $CONTAINER airflow roles add-perms "$ROLE" -a can_edit -r "My Password"
done
```

### Step 3 — viewer per-DAG permissions (read-only)

Grant read on each DAG and its runs:

```bash
for dag in "${DAG_IDS[@]}"; do
  docker compose exec $CONTAINER airflow roles add-perms "$VIEWER" -a can_read -r "DAG:${dag}"
  docker compose exec $CONTAINER airflow roles add-perms "$VIEWER" -a can_read -r "DAG Run:${dag}"
done
```

### Step 4 — operator per-DAG permissions (read + trigger + edit)

The operator adds edit-on-DAG, create-run (the trigger button), and task
instance control (clear / mark success·failed / delete):

```bash
for dag in "${DAG_IDS[@]}"; do
  docker compose exec $CONTAINER airflow roles add-perms "$OPERATOR" -a can_read   -r "DAG:${dag}"
  docker compose exec $CONTAINER airflow roles add-perms "$OPERATOR" -a can_edit   -r "DAG:${dag}"
  docker compose exec $CONTAINER airflow roles add-perms "$OPERATOR" -a can_read   -r "DAG Run:${dag}"
  docker compose exec $CONTAINER airflow roles add-perms "$OPERATOR" -a can_create -r "DAG Run:${dag}"
done

# Task Instance control — global resource, add once to the operator role
docker compose exec $CONTAINER airflow roles add-perms "$OPERATOR" -a can_edit   -r "Task Instances"
docker compose exec $CONTAINER airflow roles add-perms "$OPERATOR" -a can_create -r "Task Instances"
docker compose exec $CONTAINER airflow roles add-perms "$OPERATOR" -a can_delete -r "Task Instances"
```

> `Task Instances` is a **global** resource, not DAG-scoped, so its control
> permissions are granted once (not per DAG). An operator can therefore clear /
> mark task instances of any DAG it can already `can_read` — which for a scoped
> role is only the DAGs listed above.

### Step 5 — verify, then assign to users

```bash
# Confirm the two roles have the expected permissions
docker compose exec $CONTAINER airflow roles list --permissions | grep -E "$VIEWER|$OPERATOR"

# Assign to users (username or -e <email>)
docker compose exec $CONTAINER airflow users add-role -u <username> -r "$OPERATOR"
docker compose exec $CONTAINER airflow users add-role -u <username> -r "$VIEWER"
```

Changes take effect immediately — no restart needed.

### <a id="full-script"></a>Full script

Set `AREA` and `DAG_IDS`, then run top to bottom:

```bash
CONTAINER=airflow-scheduler
AREA=myarea
DAG_IDS=(my_new_dag my_other_dag)
VIEWER=${AREA}_viewer
OPERATOR=${AREA}_operator
add() { docker compose exec $CONTAINER airflow roles add-perms "$@"; }

# 1. create roles
docker compose exec $CONTAINER airflow roles create "$VIEWER"
docker compose exec $CONTAINER airflow roles create "$OPERATOR"

# 2. shared base perms on both
for ROLE in "$VIEWER" "$OPERATOR"; do
  for res in Website "DAG Code" "Task Instances" "Task Logs" Browse \
             "Cluster Activity" Backfills "My Profile" "DAG Runs" DAGs \
             Pools ImportError "HITL Detail" "DAG Versions" "DAG Warnings" \
             XComs "Asset Aliases" Assets "DAG Dependencies" Jobs \
             "SLA Misses" "My Password" Docs; do
    add "$ROLE" -a can_read -r "$res"
  done
  for res in "Task Instances" Browse "Cluster Activity" Documentation \
             "DAG Runs" DAGs Assets "DAG Dependencies" Jobs "SLA Misses" Docs; do
    add "$ROLE" -a menu_access -r "$res"
  done
  add "$ROLE" -a can_edit -r "My Profile"
  add "$ROLE" -a can_edit -r "My Password"
done

# 3. viewer per-DAG
for dag in "${DAG_IDS[@]}"; do
  add "$VIEWER" -a can_read -r "DAG:${dag}"
  add "$VIEWER" -a can_read -r "DAG Run:${dag}"
done

# 4. operator per-DAG + task control
for dag in "${DAG_IDS[@]}"; do
  add "$OPERATOR" -a can_read   -r "DAG:${dag}"
  add "$OPERATOR" -a can_edit   -r "DAG:${dag}"
  add "$OPERATOR" -a can_read   -r "DAG Run:${dag}"
  add "$OPERATOR" -a can_create -r "DAG Run:${dag}"
done
add "$OPERATOR" -a can_edit   -r "Task Instances"
add "$OPERATOR" -a can_create -r "Task Instances"
add "$OPERATOR" -a can_delete -r "Task Instances"

# 5. verify
docker compose exec $CONTAINER airflow roles list --permissions | grep -E "$VIEWER|$OPERATOR"
```

### Adding a DAG to an **existing** area

If the new DAG belongs to an area that already has roles (e.g. another WGS DAG),
do **not** create new roles — just grant the two DAG-scoped perms to the
existing pair:

```bash
DAG=another_wgs_dag
docker compose exec $CONTAINER airflow roles add-perms wgs_viewer   -a can_read   -r "DAG:${DAG}"
docker compose exec $CONTAINER airflow roles add-perms wgs_viewer   -a can_read   -r "DAG Run:${DAG}"
docker compose exec $CONTAINER airflow roles add-perms wgs_operator -a can_read   -r "DAG:${DAG}"
docker compose exec $CONTAINER airflow roles add-perms wgs_operator -a can_edit   -r "DAG:${DAG}"
docker compose exec $CONTAINER airflow roles add-perms wgs_operator -a can_read   -r "DAG Run:${DAG}"
docker compose exec $CONTAINER airflow roles add-perms wgs_operator -a can_create -r "DAG Run:${DAG}"
```

---

## Other role operations

Add or remove a single permission:

```bash
docker compose exec $CONTAINER airflow roles add-perms <role> -a can_edit -r "DAG:<dag_id>"
docker compose exec $CONTAINER airflow roles del-perms <role> -a can_edit -r "DAG:<dag_id>"
```

Assign / remove a role on a user:

```bash
docker compose exec $CONTAINER airflow users add-role    -u <username> -r <role>
docker compose exec $CONTAINER airflow users remove-role -u <username> -r <role>
```

Delete a role:

```bash
docker compose exec $CONTAINER airflow roles delete <role>
```

## Notes

- Each `add-perms` call takes ~5 seconds (Airflow re-initializes per invocation);
  a full viewer+operator setup runs a few minutes.
- Role/permission changes take effect immediately — no restart.
- DAG-level permissions use `DAG:<dag_id>` and `DAG Run:<dag_id>`.
- `add-perms` accepts multiple `-a`/`-r` flags; each action×resource pair is
  added as its own permission.
