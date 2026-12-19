#!/usr/bin/env bash
# Separate Airflow DB and warehouse per scenario; never use production Kafka.
set -eo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
base="$HOME/paytanja_data/airflow_tests"
mkdir -p "$base"
for mode in valid invalid; do
    fixture="$(mktemp -d "$base/${mode}_XXXXXXXX")"
    (
        source "${PAYTANJA_ACTIVATE:-$HOME/.local/share/paytanja/activate}"
        export PYTHONPATH="$ROOT${PYTHONPATH:+:$PYTHONPATH}"
        export PAYTANJA_WAREHOUSE="$fixture/warehouse"
        export PAYTANJA_SEED="$fixture/seed.json"
        export PYSPARK_SUBMIT_ARGS="${PYSPARK_SUBMIT_ARGS:---driver-memory 900m --conf spark.jars.ivy=${PAYTANJA_HOME:-$HOME/.local/share/paytanja}/ivy --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0 pyspark-shell}"
        python -u tests/airflow_fixture.py "$mode"
    )
    (
        export PAYTANJA_WAREHOUSE="$fixture/warehouse"
        export PAYTANJA_SEED="$fixture/seed.json"
        export PAYTANJA_AIRFLOW_HOME="$fixture/airflow"
        source scripts/activate_airflow.sh
        airflow db migrate
        python -u tests/airflow_run_check.py "$mode"
    )
    (
        source "${PAYTANJA_ACTIVATE:-$HOME/.local/share/paytanja/activate}"
        export PYTHONPATH="$ROOT${PYTHONPATH:+:$PYTHONPATH}"
        export PAYTANJA_WAREHOUSE="$fixture/warehouse"
        export PYSPARK_SUBMIT_ARGS="${PYSPARK_SUBMIT_ARGS:---driver-memory 900m --conf spark.jars.ivy=${PAYTANJA_HOME:-$HOME/.local/share/paytanja}/ivy --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0 pyspark-shell}"
        python -u tests/airflow_fixture.py "verify-$mode"
    )
    echo "Test artifacts: $fixture"
done
echo "PASS Airflow integration complete"
