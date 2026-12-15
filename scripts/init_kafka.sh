#!/usr/bin/env bash

set -euo pipefail

echo "Initialisation des volumes Kafka..."

docker compose --profile kafka stop kafka-1 kafka-2 kafka-3

for i in 1 2 3; do
    echo "Configuration du volume kafka-$i..."

    docker compose --profile kafka run \
        --rm --no-deps \
        --user 0:0 \
        --entrypoint /bin/sh \
        kafka-$i \
        -c "chown -R 1000:1000 /tmp/kraft-combined-logs"
done

echo "Demarrage du cluster Kafka..."

docker compose --profile kafka up -d \
    kafka-1 kafka-2 kafka-3

echo "Etat des brokers Kafka :"

docker compose --profile kafka ps