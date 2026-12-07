"""Fails if any DAG doesn't import: a syntax error, a missing import, a cycle or a bad argument.

    airflow/.venv/bin/python airflow/check_dags.py

Run by CI (.github/workflows/ci.yml) with Airflow installed against its constraints file, as setup.sh does.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

DAGS = Path(__file__).resolve().parent / "dags"
# As the scheduler sets it up: the DAGs folder is on the path (for health_common), and no example DAGs.
os.environ["AIRFLOW__CORE__DAGS_FOLDER"] = str(DAGS)
os.environ["AIRFLOW__CORE__LOAD_EXAMPLES"] = "False"
sys.path.insert(0, str(DAGS))

from airflow.dag_processing.dagbag import DagBag  # noqa: E402  (reads the settings above)

bag = DagBag(dag_folder=str(DAGS))
for path, error in bag.import_errors.items():
    print(f"FAIL {path}:\n{error}")
print(f"{len(bag.dags)} DAGs: {', '.join(sorted(bag.dags))}")
sys.exit(1 if bag.import_errors or not bag.dags else 0)
