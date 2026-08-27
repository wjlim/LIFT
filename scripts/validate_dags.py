#!/usr/bin/env python3
"""Validate DAGs the same way the Airflow UI does — via DagBag import.

The Airflow webserver/scheduler uses DagBag to import every .py file under
the dags folder. If any file raises an exception during import, it appears
as an "import error" in the UI. This script replicates that exact mechanism
so CI catches the same errors.

Exit code 0 = all DAGs parsed OK.
Exit code 1 = import errors found (printed to stderr).
"""
from __future__ import annotations

import sys
from pathlib import Path

# Airflow adds both dags/ and plugins/ to sys.path at runtime.
# Replicate that here so CI sees the same imports (e.g. `from utils import ...`
# resolves to plugins/utils/).
_repo_root = Path(__file__).parent.parent
sys.path.insert(0, str(_repo_root / "plugins"))
sys.path.insert(0, str(_repo_root / "dags"))

from airflow.models.dagbag import DagBag


def main() -> int:
    dag_bag = DagBag(dag_folder="dags", include_examples=False)

    if dag_bag.import_errors:
        print("=" * 60, file=sys.stderr)
        print("DAG IMPORT ERRORS (same as Airflow UI errors)", file=sys.stderr)
        print("=" * 60, file=sys.stderr)
        for filepath, error in dag_bag.import_errors.items():
            print(f"\n--- {filepath} ---", file=sys.stderr)
            print(error, file=sys.stderr)
        print("=" * 60, file=sys.stderr)
        print(
            f"\n{len(dag_bag.import_errors)} file(s) with import errors.",
            file=sys.stderr,
        )
        return 1

    dag_ids = sorted(dag_bag.dag_ids)
    print(f"All DAGs parsed OK ({len(dag_ids)} found):")
    for dag_id in dag_ids:
        print(f"  - {dag_id}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
