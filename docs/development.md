# Development Guide

## Commands

```bash
# Start all services (Airflow + Postgres + Redis + workers)
docker compose up -d

# Restart after DAG changes (dag-processor auto-picks up, but restart if stuck)
docker compose restart airflow-dag-processor

# View dag_processor logs for parse errors
docker compose logs airflow-dag-processor --tail=200

# Run a DAG manually via CLI
docker compose exec airflow-apiserver airflow dags trigger <dag_id> --conf '{"order_id":"AN00000009"}'

# Check DAG parse errors
docker compose exec airflow-apiserver airflow dags list-import-errors

# Python syntax check (quick local validation)
python3 -c "import ast; ast.parse(open('dags/<dag_file>.py').read())"

# User management (Security UI broken under subpath /LIFT; use CLI)
docker compose exec airflow-apiserver airflow users list
docker compose exec airflow-apiserver airflow users create --username X --role Admin ...
```

## Development Notes

- Airflow 3 Asset/AssetAlias removed due to `TypeError: unhashable type: 'AssetAlias'` in 3.1.7. Use DB tables and XCom for dependency tracking.
- FAB Security UI patched under `/LIFT`: `bin/patch-security-iframe.sh` runs at apiserver startup. `static/index.html` has a `removeChild`/`insertBefore` monkey-patch. Use CLI for user/role management.
- Volume mounts: `dags/`, `plugins/`, `features/`, `bin/`, `config/`, `html/` — DAG/plugin changes picked up automatically.
- `static/` volume overrides Airflow React UI dist files and persists across container recreates.
