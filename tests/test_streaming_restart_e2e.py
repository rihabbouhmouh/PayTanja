"""Test E2E de redemarrage de Spark Structured Streaming."""

import json
import os
import uuid

from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from confluent_kafka import Producer, Consumer

from producer.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_PRODUCER_CONFIG,
    TRANSACTIONS_TOPIC,
    ALERTS_TOPIC,
)

from producer.fraud_generator import CARDS

from test_streaming_e2e import (
    get_offsets,
    wait_initialization,
    wait_spark_commit,
    publish_transactions,
    read_alerts,
    make_transaction,
    merchant_in_city,
)


# ==========================================
# 1. Configuration
# ==========================================

CHECKPOINT = os.getenv("PAYTANJA_E2E_CHECKPOINT")

PHASE = os.getenv("PAYTANJA_RESTART_PHASE")


pytestmark = pytest.mark.skipif(
    not CHECKPOINT or not PHASE,
    reason="Test E2E de redemarrage a execution manuelle",
)


# ==========================================
# 2. Fonctions utilitaires
# ==========================================

def manifest_path():

    checkpoint = Path(CHECKPOINT)

    directory = (
        Path.home()
        / "paytanja_data"
        / "benchmarks"
    )

    directory.mkdir(
        parents=True,
        exist_ok=True,
    )

    return directory / (
        checkpoint.name + "_restart.json"
    )


def save_manifest(data):

    path = manifest_path()

    temporary = path.with_suffix(".tmp")

    temporary.write_text(
        json.dumps(
            data,
            indent=2,
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )

    temporary.replace(path)


def load_manifest():

    path = manifest_path()

    assert path.exists(), (
        "Executer la phase prepare en premier"
    )

    return json.loads(
        path.read_text(encoding="utf-8")
    )


def int_keys(data):

    return {
        int(key): value
        for key, value in data.items()
    }


def last_committed_batch():

    commits = (
        Path(CHECKPOINT)
        / "commits"
    )

    if not commits.exists():
        return -1

    batches = [
        int(p.name)
        for p in commits.iterdir()
        if p.name.isdigit()
    ]

    return max(batches, default=-1)


def verify_checkpoint(manifest):

    assert manifest["checkpoint"] == str(
        Path(CHECKPOINT).resolve()
    ), "Le checkpoint utilise a change"


# ==========================================
# 3. Phase PREPARE
# ==========================================
#
# Spark est actif.
# On envoie cinq transactions de la meme carte.
# Aucune alerte rafale ne doit etre produite.
# ==========================================

def prepare_restart(producer, consumer):

    wait_initialization()

    assert not manifest_path().exists(), (
        "Un test de redemarrage existe deja "
        "pour ce checkpoint"
    )

    # Utiliser une carte differente des six cartes
    # employees dans le premier test E2E.

    card = CARDS[6]

    merchant = merchant_in_city("Tanger")

    amount = card["montant_moyen_simule"]

    base = (
        datetime.now(timezone.utc)
        - timedelta(seconds=1)
    )

    alert_start = get_offsets(
        consumer,
        ALERTS_TOPIC,
        3,
    )

    tx_start = get_offsets(
        consumer,
        TRANSACTIONS_TOPIC,
        6,
    )

    transactions = []

    # Creation des cinq premieres transactions

    for i in range(5):

        transaction = make_transaction(
            card,
            merchant,
            amount,
            base + timedelta(
                milliseconds=i * 100
            ),
        )

        transactions.append(transaction)

    # Publication dans Kafka

    publish_transactions(
        producer,
        transactions,
    )

    tx_before_restart = get_offsets(
        consumer,
        TRANSACTIONS_TOPIC,
        6,
    )

    number_of_transactions = sum(
        tx_before_restart[p] - tx_start[p]
        for p in tx_start
    )

    assert number_of_transactions == 5

    # Attendre que Spark confirme le traitement

    wait_spark_commit(
        tx_before_restart
    )

    alert_before_restart = get_offsets(
        consumer,
        ALERTS_TOPIC,
        3,
    )

    alerts = read_alerts(
        consumer,
        alert_start,
        alert_before_restart,
    )

    assert len(alerts) == 0, (
        "Aucune alerte ne devrait etre produite "
        "pendant les cinq premieres transactions"
    )

    # Preparation de la sixieme transaction.
    #
    # Son timestamp evenementiel reste proche
    # de ceux des cinq premieres transactions,
    # independamment du temps reel necessaire
    # au redemarrage de Spark.

    sixth_transaction = make_transaction(
        card,
        merchant,
        amount,
        base + timedelta(milliseconds=600),
        "rafale",
    )

    # Sauvegarde des informations du test

    manifest = {
        "checkpoint": str(
            Path(CHECKPOINT).resolve()
        ),

        "carte_id": card["carte_id"],

        "first_five_ids": [
            tx["tx_id"]
            for tx in transactions
        ],

        "sixth_transaction": sixth_transaction,

        "transaction_offsets_before_restart": (
            tx_before_restart
        ),

        "alert_offsets_before_restart": (
            alert_before_restart
        ),

        "batch_before_restart": (
            last_committed_batch()
        ),
    }

    save_manifest(manifest)

    print("\n" + "=" * 60)
    print("PAYTANJA - RESTART PREPARE")
    print("=" * 60)

    print("Carte :", card["carte_id"])

    print("Transactions confirmees : 5")

    print("Alertes produites : 0")

    print(
        "Checkpoint valide :",
        manifest["batch_before_restart"],
    )

    print("Manifest :", manifest_path())

    print("PREPARE : OK")

    print(
        "Vous pouvez maintenant arreter Spark."
    )

    print("=" * 60)


# ==========================================
# 4. Phase OFFLINE
# ==========================================
#
# Spark doit etre completement arrete.
# Kafka reste actif.
# On publie la sixieme transaction.
# ==========================================

def offline_restart(producer, consumer):

    manifest = load_manifest()

    verify_checkpoint(manifest)

    assert (
        "transaction_offsets_after_offline"
        not in manifest
    ), (
        "La sixieme transaction a deja ete envoyee"
    )

    before = int_keys(
        manifest[
            "transaction_offsets_before_restart"
        ]
    )

    current = get_offsets(
        consumer,
        TRANSACTIONS_TOPIC,
        6,
    )

    assert current == before, (
        "Des transactions externes ont ete publiees"
    )

    batch_offline = last_committed_batch()

    sixth = manifest["sixth_transaction"]

    # Publication pendant l'arret de Spark

    publish_transactions(
        producer,
        [sixth],
    )

    after = get_offsets(
        consumer,
        TRANSACTIONS_TOPIC,
        6,
    )

    number_of_transactions = sum(
        after[p] - before[p]
        for p in before
    )

    assert number_of_transactions == 1

    assert last_committed_batch() == batch_offline, (
        "Le checkpoint a avance : "
        "verifier que Spark est bien arrete"
    )

    manifest[
        "transaction_offsets_after_offline"
    ] = after

    manifest[
        "batch_during_shutdown"
    ] = batch_offline

    save_manifest(manifest)

    print("\n" + "=" * 60)
    print("PAYTANJA - RESTART OFFLINE")
    print("=" * 60)

    print(
        "Sixieme transaction confirmee dans Kafka"
    )

    print(
        "Transaction :",
        sixth["tx_id"],
    )

    print(
        "Carte :",
        sixth["carte_id"],
    )

    print(
        "Batch Spark pendant l'arret :",
        batch_offline,
    )

    print("OFFLINE : OK")

    print(
        "Redemarrer Spark avec le meme checkpoint."
    )

    print("=" * 60)


# ==========================================
# 5. Phase VERIFY
# ==========================================
#
# Spark a redemarre avec le meme checkpoint.
# Une seule alerte rafale doit etre produite.
# ==========================================

def verify_restart(consumer):

    manifest = load_manifest()

    verify_checkpoint(manifest)

    assert (
        "transaction_offsets_after_offline"
        in manifest
    ), (
        "Executer d'abord la phase offline"
    )

    expected = int_keys(
        manifest[
            "transaction_offsets_after_offline"
        ]
    )

    # Attendre la consommation de la transaction
    # publiee pendant l'arret.

    wait_spark_commit(expected)

    current = get_offsets(
        consumer,
        TRANSACTIONS_TOPIC,
        6,
    )

    assert current == expected, (
        "Des transactions externes ont ete publiees"
    )

    batch_after_restart = last_committed_batch()

    assert batch_after_restart > manifest[
        "batch_during_shutdown"
    ], (
        "Le checkpoint n'a pas avance"
    )

    # Recuperation des nouvelles alertes

    alert_start = int_keys(
        manifest[
            "alert_offsets_before_restart"
        ]
    )

    alert_end = get_offsets(
        consumer,
        ALERTS_TOPIC,
        3,
    )

    alerts = read_alerts(
        consumer,
        alert_start,
        alert_end,
    )

    sixth = manifest["sixth_transaction"]

    # Verification de l'absence de doublons
    # et de la regle attendue.

    assert len(alerts) == 1, (
        f"Une alerte attendue, "
        f"{len(alerts)} obtenues"
    )

    alert = alerts[0]

    assert alert["tx_id"] == sixth["tx_id"], (
        "Identifiant de transaction incorrect"
    )

    assert alert["carte_id"] == manifest["carte_id"]

    assert alert["regle"] == "rafale"

    assert 0 <= float(alert["score"]) <= 1

    assert alert["tx_id"] not in (
        manifest["first_five_ids"]
    )

    # Sauvegarde des resultats

    manifest["verification"] = {
        "batch_after_restart": batch_after_restart,
        "alert": alert,
        "result": "PASS",
    }

    save_manifest(manifest)

    print("\n" + "=" * 60)
    print("PAYTANJA - RESTART VALIDATION")
    print("=" * 60)

    print(
        "Batch avant arret :",
        manifest["batch_before_restart"],
    )

    print(
        "Batch apres redemarrage :",
        batch_after_restart,
    )

    print("Historique conserve : OK")

    print(
        "Transaction hors ligne traitee : OK"
    )

    print("Lag final : 0")

    print("Alertes attendues : 1")

    print("Alertes obtenues : 1")

    print("Republications observees : 0")

    print("Regle :", alert["regle"])

    print("Score :", alert["score"])

    print("RESTART VALIDATION : OK")

    print("=" * 60)


# ==========================================
# 6. Execution du test pytest
# ==========================================

def test_streaming_restart():

    assert PHASE in {
        "prepare",
        "offline",
        "verify",
    }, (
        "Phase invalide"
    )

    producer = Producer(
        KAFKA_PRODUCER_CONFIG
    )

    consumer = Consumer({
        "bootstrap.servers":
            KAFKA_BOOTSTRAP_SERVERS,

        "group.id":
            f"paytanja-restart-{uuid.uuid4()}",

        "enable.auto.commit": False,
    })

    try:

        if PHASE == "prepare":

            prepare_restart(
                producer,
                consumer,
            )

        elif PHASE == "offline":

            offline_restart(
                producer,
                consumer,
            )

        elif PHASE == "verify":

            verify_restart(
                consumer,
            )

    finally:

        consumer.close()