"""Configuration du producteur PayTanja."""

import os


# ==========================================
# Configuration Kafka
# ==========================================

KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "localhost:9092,localhost:9094,localhost:9095"
)

TRANSACTIONS_TOPIC = "transactions"
ALERTS_TOPIC = "alertes"

KAFKA_PRODUCER_CONFIG = {
    "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
    "client.id": "paytanja-producer",
    "acks": "all",
    "enable.idempotence": True,
    "retries": 10,
    "max.in.flight.requests.per.connection": 5,
}


# ==========================================
# Configuration du générateur
# ==========================================

TRANSACTIONS_PER_SECOND = 20

NUM_CARDS = 500
NUM_MERCHANTS = 100

RANDOM_SEED = 42


# ==========================================
# Paramètres des fraudes
# ==========================================

FRAUD_RATE = 0.05

AMOUNT_MULTIPLIER = 10

BURST_TRANSACTION_LIMIT = 5
BURST_WINDOW_SECONDS = 60


# ==========================================
# Paramètres des règles bonus
# ==========================================

IMPOSSIBLE_TRAVEL_DISTANCE_KM = 300
IMPOSSIBLE_TRAVEL_WINDOW_MINUTES = 30