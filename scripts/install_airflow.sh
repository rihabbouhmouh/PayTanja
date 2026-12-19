#!/usr/bin/env bash
# Separate environment: no changes to the validated Spark packages.
set -euo pipefail
version=3.1.8
python_bin="${PAYTANJA_AIRFLOW_PYTHON:-python3}"
python_version="$("$python_bin" -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')"
case "$python_version" in
    3.10|3.11|3.12|3.13) ;;
    *) echo "Use Python 3.10–3.13 (3.12 recommended)" >&2; exit 2 ;;
esac
venv="${PAYTANJA_AIRFLOW_VENV:-$HOME/.local/share/paytanja/airflow-venv}"
if [[ ! -x "$venv/bin/python" ]]; then
    "$python_bin" -m venv "$venv"
fi
actual="$("$venv/bin/python" -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')"
if [[ "$actual" != "$python_version" ]]; then
    echo "Existing Airflow venv Python version differs: $actual" >&2
    exit 2
fi
"$venv/bin/python" -m pip install --no-cache-dir "apache-airflow==$version" \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-$version/constraints-$actual.txt"
"$venv/bin/airflow" version
