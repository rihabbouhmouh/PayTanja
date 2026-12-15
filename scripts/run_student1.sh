#!/usr/bin/env bash

set -Eeuo pipefail


# ==========================================
# 1. Configuration
# ==========================================

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

cd "$ROOT_DIR"

DATA_DIR="$HOME/paytanja_data"

VENV_DIR="${PAYTANJA_VENV:-$HOME/venvs/paytanja}"

CHECKPOINT="$DATA_DIR/checkpoints/student1_demo_v1"

RATE=25

DURATION=60

SETUP_ONLY=false

SPARK_PID=""

KAFKA_PACKAGE="org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.4"


# ==========================================
# 2. Arguments
# ==========================================

usage() {

    echo "Usage : bash scripts/run_student1.sh [options]"
    echo
    echo "Options :"
    echo "  --rate NUMBER       Transactions par seconde"
    echo "  --duration NUMBER   Duree en secondes"
    echo "  --checkpoint PATH  Checkpoint Spark"
    echo "  --setup-only       Initialisation uniquement"
    echo "  --help             Afficher cette aide"
}

while [[ $# -gt 0 ]]; do

    case "$1" in

        --rate)
            RATE="$2"
            shift 2
            ;;

        --duration)
            DURATION="$2"
            shift 2
            ;;

        --checkpoint)
            CHECKPOINT="$2"
            shift 2
            ;;

        --setup-only)
            SETUP_ONLY=true
            shift
            ;;

        --help)
            usage
            exit 0
            ;;

        *)
            echo "Option inconnue : $1"
            usage
            exit 1
            ;;

    esac

done

if ! [[ "$RATE" =~ ^[0-9]+$ ]] || (( RATE < 20 )); then

    echo "Le debit doit etre un entier >= 20."

    exit 1

fi

if ! [[ "$DURATION" =~ ^[0-9]+$ ]]; then

    echo "Duree invalide."

    exit 1

fi

CHECKPOINT="$(realpath -m "$CHECKPOINT")"

mkdir -p \
    "$DATA_DIR/logs" \
    "$DATA_DIR/checkpoints"

LOG_FILE="$DATA_DIR/logs/student1_$(date +%Y%m%d_%H%M%S).log"


# ==========================================
# 3. Gestion de l'arret
# ==========================================

cleanup() {

    if [[ -n "$SPARK_PID" ]] \
        && kill -0 "$SPARK_PID" 2>/dev/null; then

        echo

        echo "Arret de Spark Streaming..."

        kill -INT "$SPARK_PID" 2>/dev/null || true

        for ((i=0; i<45; i++)); do

            if ! kill -0 "$SPARK_PID" 2>/dev/null; then

                break

            fi

            sleep 1

        done

        if kill -0 "$SPARK_PID" 2>/dev/null; then

            echo "Attention : arret gracieux non confirme."

            echo "Arret du processus Spark restant."

            kill -TERM "$SPARK_PID" 2>/dev/null || true

        fi

        wait "$SPARK_PID" 2>/dev/null || true

    fi

    echo "Les brokers Kafka restent actifs."

    echo "Aucun checkpoint ni volume n'a ete supprime."

}

trap cleanup EXIT

trap 'exit 130' INT

trap 'exit 143' TERM


# ==========================================
# 4. Verification des prerequis
# ==========================================

echo "======================================================"
echo "PAYTANJA - LANCEMENT STUDENT 1"
echo "======================================================"

for command in docker java python3 flock; do

    if ! command -v "$command" >/dev/null 2>&1; then

        echo "Commande manquante : $command"

        exit 1

    fi

done

docker compose version

docker info >/dev/null

java -version

# Empecher plusieurs lancements du meme script.

exec 9>"$DATA_DIR/student1.lock"

if ! flock -n 9; then

    echo "Une autre instance du script est active."

    exit 1

fi

# Eviter deux requetes de detection concurrentes.

if pgrep -f 'python[^ ]* .*[-]m streaming[.]main' \
    >/dev/null; then

    echo "Une instance Spark Streaming est deja active."

    echo "Arretez-la avant de lancer ce script."

    exit 1

fi

echo "Prerequis : OK"


# ==========================================
# 5. Environnement Python
# ==========================================

if [[ ! -d "$VENV_DIR" ]]; then

    echo "Creation de l'environnement virtuel..."

    python3 -m venv "$VENV_DIR"

fi

source "$VENV_DIR/bin/activate"

python --version

if ! python -c \
    "import pyspark, confluent_kafka, pandas, pyarrow" \
    >/dev/null 2>&1; then

    echo "Installation des dependances Python..."

    python -m pip install \
        -r requirements.txt

fi

python -m pip check

echo "Environnement Python : OK"


# ==========================================
# 6. Initialisation de Kafka
# ==========================================

RUNNING_SERVICES="$(
    docker compose --profile kafka ps \
        --status running \
        --services
)"

ALL_RUNNING=true

for broker in kafka-1 kafka-2 kafka-3; do

    if ! grep -qx "$broker" <<< "$RUNNING_SERVICES"; then

        ALL_RUNNING=false

    fi

done

if [[ "$ALL_RUNNING" == true ]]; then

    echo "Les trois brokers Kafka sont deja actifs."

else

    echo "Initialisation du cluster Kafka..."

    bash scripts/init_kafka.sh

fi


# ==========================================
# 7. Attendre les brokers Kafka
# ==========================================

echo "Attente de la disponibilite de Kafka..."

KAFKA_READY=false

for ((i=1; i<=40; i++)); do

    if python - <<'PY' >/dev/null 2>&1
from confluent_kafka.admin import AdminClient

from producer.config import KAFKA_BOOTSTRAP_SERVERS

admin = AdminClient({
    "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS
})

metadata = admin.list_topics(timeout=3)

assert len(metadata.brokers) == 3
PY
    then

        KAFKA_READY=true

        break

    fi

    echo "Attente Kafka : tentative $i/40"

    sleep 2

done

if [[ "$KAFKA_READY" != true ]]; then

    echo "Kafka n'est pas disponible."

    exit 1

fi

echo "Cluster Kafka : OK"


# ==========================================
# 8. Creation des topics
# ==========================================

bash scripts/create_topics.sh

echo "Verification des topics..."

python - <<'PY'
from confluent_kafka.admin import AdminClient

from producer.config import KAFKA_BOOTSTRAP_SERVERS

admin = AdminClient({
    "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS
})

metadata = admin.list_topics(timeout=10)

expected = {
    "transactions": 6,
    "alertes": 3,
}

for name, partition_count in expected.items():

    topic = metadata.topics[name]

    assert topic.error is None

    assert len(topic.partitions) == partition_count, (
        f"Nombre de partitions invalide : {name}"
    )

    for partition in topic.partitions.values():

        assert len(partition.replicas) == 3, (
            f"Replication incorrecte : {name}"
        )

        assert len(partition.isrs) >= 2, (
            f"ISR insuffisant : {name}"
        )

    print(f"Topic {name} : OK")
PY


# ==========================================
# 9. Initialisation des references
# ==========================================

python -m scripts.init_reference

if [[ "$SETUP_ONLY" == true ]]; then

    echo
    echo "INITIALISATION STUDENT 1 : OK"

    exit 0

fi


# ==========================================
# 10. Demarrage de Spark Streaming
# ==========================================

echo

echo "Demarrage de Spark Structured Streaming..."

echo "Checkpoint : $CHECKPOINT"

echo "Journal Spark : $LOG_FILE"

echo "Debit cible : $RATE tx/s"

echo "Duree : $DURATION secondes"

env \
    --default-signal=INT \
    --default-signal=TERM \
    PYSPARK_SUBMIT_ARGS="--packages $KAFKA_PACKAGE pyspark-shell" \
    python -u -m streaming.main \
        --starting-offsets latest \
        --checkpoint "$CHECKPOINT" \
        >"$LOG_FILE" 2>&1 &

SPARK_PID=$!

echo "Processus Spark : $SPARK_PID"


# ==========================================
# 11. Attendre l'initialisation de Spark
# ==========================================

SPARK_READY=false

for ((i=1; i<=90; i++)); do

    if ! kill -0 "$SPARK_PID" 2>/dev/null; then

        echo "Spark s'est arrete pendant le demarrage."

        tail -n 30 "$LOG_FILE"

        exit 1

    fi

    if grep -q \
        "PAYTANJA - FRAUD DETECTION STREAMING" \
        "$LOG_FILE" \
        && [[ -f "$CHECKPOINT/sources/0/0" ]]; then

        SPARK_READY=true

        break

    fi

    sleep 2

done

if [[ "$SPARK_READY" != true ]]; then

    echo "Initialisation Spark non confirmee."

    tail -n 30 "$LOG_FILE"

    exit 1

fi

echo "Source Kafka initialisee par Spark."

echo "Spark UI : http://localhost:4040"


# ==========================================
# 12. Lancement du producteur
# ==========================================

echo

echo "Demarrage du generateur PayTanja..."

python -m producer.producteur \
    --rate "$RATE" \
    --duration "$DURATION"


# ==========================================
# 13. Attendre la fin du traitement
# ==========================================

echo

echo "Verification de la consommation Spark..."

python - "$CHECKPOINT" <<'PY'
import json
import sys
import time
import uuid

from pathlib import Path

from confluent_kafka import Consumer, TopicPartition

from producer.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    TRANSACTIONS_TOPIC,
)

checkpoint = Path(sys.argv[1])

consumer = Consumer({
    "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
    "group.id": f"student1-drain-{uuid.uuid4()}",
    "enable.auto.commit": False,
})

try:

    expected = {
        p: consumer.get_watermark_offsets(
            TopicPartition(TRANSACTIONS_TOPIC, p),
            timeout=10,
        )[1]
        for p in range(6)
    }

    deadline = time.monotonic() + 120

    while time.monotonic() < deadline:

        commits = checkpoint / "commits"

        if commits.exists():

            batches = [
                int(p.name)
                for p in commits.iterdir()
                if p.name.isdigit()
            ]

            if batches:

                batch = max(batches)

                offset_file = (
                    checkpoint / "offsets" / str(batch)
                )

                if offset_file.exists():

                    offsets = json.loads(
                        offset_file.read_text()
                        .splitlines()[-1]
                    )[TRANSACTIONS_TOPIC]

                    if all(
                        int(offsets.get(str(p), -1))
                        >= end
                        for p, end in expected.items()
                    ):

                        print(
                            "Dernier batch valide :",
                            batch,
                        )

                        print(
                            "Offsets du producteur "
                            "entierement traites : OK"
                        )

                        break

        time.sleep(2)

    else:

        raise SystemExit(
            "Traitement Spark non termine dans le delai"
        )

finally:

    consumer.close()
PY


# ==========================================
# 14. Bilan final
# ==========================================

echo

echo "======================================================"
echo "PAYTANJA - EXECUTION STUDENT 1 TERMINEE"
echo "======================================================"

echo "Kafka : OK"

echo "Topics : OK"

echo "References : OK"

echo "Spark Streaming : OK"

echo "Generateur : OK"

echo "Traitement des offsets : OK"

echo

echo "Checkpoint conserve : $CHECKPOINT"

echo "Journal Spark : $LOG_FILE"

echo "======================================================"