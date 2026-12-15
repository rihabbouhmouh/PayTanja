#!/usr/bin/env bash

set -euo pipefail

echo "Creation du topic transactions..."

docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server kafka-1:19092 \
    --create \
    --if-not-exists \
    --topic transactions \
    --partitions 6 \
    --replication-factor 3 \
    --config min.insync.replicas=2

echo "Creation du topic alertes..."

docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server kafka-1:19092 \
    --create \
    --if-not-exists \
    --topic alertes \
    --partitions 3 \
    --replication-factor 3 \
    --config min.insync.replicas=2

echo "Liste des topics :"

docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server kafka-1:19092 \
    --list

echo "Topics crees avec succes."