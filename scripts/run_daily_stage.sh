#!/usr/bin/env bash
# Airflow runs in its own environment. Spark jobs use the existing TP venv.
set -eo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

stage="${1:-}"
case "$stage" in
    alerts|silver|quality|gold) ;;
    *) echo "Usage: bash scripts/run_daily_stage.sh {alerts|silver|quality|gold}" >&2; exit 2 ;;
esac

# Refuse an absent/malformed XCom before starting a Gold JVM.
if [[ "$stage" == "gold" ]]; then
    marker="${PAYTANJA_EXPECTED_SNAPSHOT_ID:-}"
    if [[ ! "$marker" =~ ^PAYTANJA_SNAPSHOT_ID=([1-9][0-9]{0,18})$ ]]; then
        echo "Gold requires the validated Silver snapshot from the quality task" >&2
        exit 2
    fi
    expected="${BASH_REMATCH[1]}"
fi

activation="${PAYTANJA_ACTIVATE:-$HOME/.local/share/paytanja/activate}"
if [[ ! -f "$activation" ]]; then
    echo "Missing Spark activation file: $activation" >&2
    exit 2
fi
# Explicit caller paths survive an activation file that sets its own defaults.
warehouse_override="${PAYTANJA_WAREHOUSE:-}"
seed_override="${PAYTANJA_SEED:-}"
submit_override="${PYSPARK_SUBMIT_ARGS:-}"
# Some activation files use optional variables; enable nounset after sourcing.
source "$activation"
set -u
export PYTHONPATH="$ROOT${PYTHONPATH:+:$PYTHONPATH}"
export PAYTANJA_WAREHOUSE="${warehouse_override:-${PAYTANJA_WAREHOUSE:-$HOME/paytanja_data/warehouse}}"
export PAYTANJA_SEED="${seed_override:-${PAYTANJA_SEED:-$HOME/paytanja_data/reference/card_means.json}}"
if [[ -n "$submit_override" ]]; then export PYSPARK_SUBMIT_ARGS="$submit_override"; fi
# Keep the validated versions; allow an explicit override for local tests.
export PYSPARK_SUBMIT_ARGS="${PYSPARK_SUBMIT_ARGS:---driver-memory 900m --conf spark.jars.ivy=${PAYTANJA_HOME:-$HOME/.local/share/paytanja}/ivy --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.4,org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0 pyspark-shell}"
case "$stage" in
    alerts) exec python -u -m batch.bronze_alerts ;;
    silver) exec python -u -m batch.silver ;;
    quality) exec python -u -m batch.daily_quality ;;
    gold) exec python -u -m batch.gold --seed "${PAYTANJA_SEED:-$HOME/paytanja_data/reference/card_means.json}" --expected-snapshot-id "$expected" ;;
esac
