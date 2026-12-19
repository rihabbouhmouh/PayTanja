#!/usr/bin/env bash
# Source this in Ubuntu WSL, never in Windows PowerShell.
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export AIRFLOW_HOME="${PAYTANJA_AIRFLOW_HOME:-$HOME/.local/share/paytanja/airflow}"
export AIRFLOW__CORE__DAGS_FOLDER="$ROOT/airflow/dags"
export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="sqlite:///$AIRFLOW_HOME/airflow.db"
export AIRFLOW__CORE__EXECUTOR=LocalExecutor
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__CORE__PARALLELISM=1
export AIRFLOW__CORE__MAX_ACTIVE_TASKS_PER_DAG=1
export AIRFLOW__API__HOST=127.0.0.1
export AIRFLOW__API__PORT=8085
export AIRFLOW__API__BASE_URL=http://127.0.0.1:8085
export AIRFLOW__CORE__EXECUTION_API_SERVER_URL=http://127.0.0.1:8085/execution/
airflow_venv="${PAYTANJA_AIRFLOW_VENV:-$HOME/.local/share/paytanja/airflow-venv}"
if [[ ! -f "$airflow_venv/bin/activate" ]]; then
    echo "Airflow environment not found: $airflow_venv" >&2
    return 1 2>/dev/null || exit 1
fi
# Avoid importing packages from the separate Spark environment.
unset PYTHONPATH PYTHONHOME
source "$airflow_venv/bin/activate"
