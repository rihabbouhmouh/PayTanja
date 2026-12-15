"""Tests fonctionnels Kafka -> Spark -> Kafka."""

import json
import os
import time
import uuid

from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from confluent_kafka import (
    Producer,
    Consumer,
    TopicPartition,
)

from producer.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_PRODUCER_CONFIG,
    TRANSACTIONS_TOPIC,
    ALERTS_TOPIC,
)

from producer.fraud_generator import CARDS, MERCHANTS


CHECKPOINT = os.getenv("PAYTANJA_E2E_CHECKPOINT")


# Ne pas publier automatiquement des messages
# lorsqu'on execute tous les tests unitaires.

pytestmark = pytest.mark.skipif(
    not CHECKPOINT,
    reason="Test E2E : checkpoint de validation requis",
)


# ==========================================
# 1. Fonctions utilitaires
# ==========================================

def get_offsets(consumer, topic, partitions):

    return {
        p: consumer.get_watermark_offsets(
            TopicPartition(topic, p),
            timeout=10,
        )[1]
        for p in range(partitions)
    }


def wait_initialization(timeout=60):

    checkpoint = Path(CHECKPOINT)

    deadline = time.monotonic() + timeout

    while time.monotonic() < deadline:

        source = checkpoint / "sources" / "0" / "0"

        offsets = checkpoint / "offsets"

        if source.exists():
            return

        if offsets.exists():

            if any(
                p.name.isdigit()
                for p in offsets.iterdir()
            ):
                return

        time.sleep(1)

    pytest.fail("Spark n'a pas initialise le checkpoint")


def wait_spark_commit(expected_offsets, timeout=120):

    checkpoint = Path(CHECKPOINT)

    deadline = time.monotonic() + timeout

    while time.monotonic() < deadline:

        commits = checkpoint / "commits"

        if not commits.exists():
            time.sleep(1)
            continue

        batches = [
            int(p.name)
            for p in commits.iterdir()
            if p.name.isdigit()
        ]

        if not batches:
            time.sleep(1)
            continue

        last_batch = max(batches)

        offset_file = (
            checkpoint / "offsets" / str(last_batch)
        )

        if not offset_file.exists():
            time.sleep(1)
            continue

        offsets = json.loads(
            offset_file.read_text().splitlines()[-1]
        )[TRANSACTIONS_TOPIC]

        if all(
            int(offsets.get(str(p), -1)) >= expected
            for p, expected in expected_offsets.items()
        ):

            print(f"Batch {last_batch} valide")

            return

        time.sleep(1)

    pytest.fail("Spark n'a pas termine le traitement")


def publish_transactions(producer, transactions):

    errors = []

    def delivery_callback(error, message):

        if error is not None:
            errors.append(str(error))

    for tx in transactions:

        producer.produce(
            TRANSACTIONS_TOPIC,
            key=tx["carte_id"].encode("utf-8"),
            value=json.dumps(tx).encode("utf-8"),
            on_delivery=delivery_callback,
        )

        producer.poll(0)

    remaining = producer.flush(30)

    assert remaining == 0

    assert not errors, errors

    print(f"{len(transactions)} transactions publiees")


def read_alerts(consumer, starts, ends):

    expected = sum(
        ends[p] - starts[p]
        for p in starts
    )

    if expected == 0:
        return []

    consumer.assign([
        TopicPartition(ALERTS_TOPIC, p, starts[p])
        for p in starts
        if ends[p] > starts[p]
    ])

    records = {}

    deadline = time.monotonic() + 60

    while len(records) < expected:

        if time.monotonic() > deadline:
            pytest.fail("Lecture des alertes incomplete")

        message = consumer.poll(1)

        if message is None:
            continue

        assert not message.error(), message.error()

        p = message.partition()

        offset = message.offset()

        if starts[p] <= offset < ends[p]:

            records[(p, offset)] = json.loads(
                message.value().decode("utf-8")
            )

    return list(records.values())


# ==========================================
# 2. Transactions controlees
# ==========================================

def make_transaction(
    card,
    merchant,
    amount,
    timestamp,
    fraud_type=None,
):

    return {
        "tx_id": str(uuid.uuid4()),
        "carte_id": card["carte_id"],
        "commercant_id": merchant["commercant_id"],
        "timestamp": timestamp.isoformat(),
        "montant": amount,
        "devise": "MAD",
        "ville": merchant["ville"],
        "latitude": merchant["latitude"],
        "longitude": merchant["longitude"],
        "fraude_injectee": fraud_type is not None,
        "type_fraude_injectee": fraud_type,
    }


def merchant_in_city(city):

    return next(
        merchant
        for merchant in MERCHANTS
        if merchant["ville"] == city
        and not merchant["a_risque"]
    )


# ==========================================
# 3. Test fonctionnel complet
# ==========================================

def test_streaming_four_fraud_rules():

    wait_initialization()

    producer = Producer(KAFKA_PRODUCER_CONFIG)

    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "group.id": f"paytanja-e2e-{uuid.uuid4()}",
        "enable.auto.commit": False,
    })

    try:

        alert_start = get_offsets(
            consumer,
            ALERTS_TOPIC,
            3,
        )

        reference_file = (
            Path.home()
            / "paytanja_data/reference/card_means.json"
        )

        means = {}

        for line in reference_file.read_text().splitlines():

            if line.strip():

                record = json.loads(line)

                means[record["carte_id"]] = float(
                    record["montant_moyen"]
                )

        cards = CARDS[:6]

        tanger = merchant_in_city("Tanger")
        agadir = merchant_in_city("Agadir")

        risky_merchant = next(
            merchant
            for merchant in MERCHANTS
            if merchant["a_risque"]
        )

        base = (
            datetime.now(timezone.utc)
            - timedelta(seconds=1)
        )

        transactions = []
        expected = {}
        names = {}

        def add(
            name,
            card,
            merchant,
            amount,
            delay_ms,
            fraud_type=None,
        ):

            tx = make_transaction(
                card,
                merchant,
                amount,
                base + timedelta(
                    milliseconds=delay_ms
                ),
                fraud_type,
            )

            transactions.append(tx)

            names[tx["tx_id"]] = name

            expected[tx["tx_id"]] = (
                {fraud_type}
                if fraud_type
                else set()
            )

            return tx

        # T01 : montant normal

        add(
            "T01 - Transaction normale",
            cards[0],
            tanger,
            means[cards[0]["carte_id"]],
            10,
        )

        # T02 : montant exactement egal a 10x

        add(
            "T02 - Seuil exact 10x",
            cards[1],
            tanger,
            means[cards[1]["carte_id"]] * 10,
            20,
        )

        # T03 : montant superieur a 10x

        add(
            "T03 - Montant anormal",
            cards[2],
            tanger,
            means[cards[2]["carte_id"]] * 15,
            30,
            "montant_anormal",
        )

        # T04 : cinq transactions sans rafale

        for i in range(5):

            add(
                f"T04 - Rafale transaction {i + 1}",
                cards[3],
                tanger,
                means[cards[3]["carte_id"]],
                100 + i * 10,
            )

        # T06 : voyage impossible

        add(
            "T06 - Depart Tanger",
            cards[4],
            tanger,
            means[cards[4]["carte_id"]],
            200,
        )

        add(
            "T06 - Arrivee Agadir",
            cards[4],
            agadir,
            means[cards[4]["carte_id"]],
            300,
            "voyage_impossible",
        )

        # T07 : commercant a risque

        add(
            "T07 - Commercant surveille",
            cards[5],
            risky_merchant,
            means[cards[5]["carte_id"]],
            400,
            "commercant_risque",
        )

        # Publier les 11 premieres transactions

        publish_transactions(
            producer,
            transactions,
        )

        wait_spark_commit(
            get_offsets(
                consumer,
                TRANSACTIONS_TOPIC,
                6,
            )
        )

        # T05 : sixieme transaction dans un autre batch
        # pour verifier la conservation de l'etat.

        sixth = add(
            "T05 - Sixieme transaction",
            cards[3],
            tanger,
            means[cards[3]["carte_id"]],
            500,
            "rafale",
        )

        publish_transactions(producer, [sixth])

        wait_spark_commit(
            get_offsets(
                consumer,
                TRANSACTIONS_TOPIC,
                6,
            )
        )

        # Recuperation des alertes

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

        actual = {
            tx_id: set()
            for tx_id in expected
        }

        alert_ids = []

        rule_counts = Counter()

        for alert in alerts:

            tx_id = alert["tx_id"]

            if tx_id not in expected:
                continue

            assert 0 <= float(alert["score"]) <= 1

            actual[tx_id].add(alert["regle"])

            alert_ids.append(alert["alert_id"])

            rule_counts[alert["regle"]] += 1

        # Verification exacte des regles

        print("\n" + "=" * 60)
        print("PAYTANJA - VALIDATION E2E")
        print("=" * 60)

        errors = []

        for tx_id, expected_rules in expected.items():

            actual_rules = actual[tx_id]

            valid = actual_rules == expected_rules

            print(
                f"{names[tx_id]} : "
                f"{'OK' if valid else 'ECHEC'}"
            )

            print(
                f"  Attendu : {sorted(expected_rules)}"
            )

            print(
                f"  Obtenu  : {sorted(actual_rules)}"
            )

            if not valid:

                errors.append(
                    names[tx_id]
                )

        print("\nTransactions controlees :", len(expected))

        print("Alertes observees :", len(alert_ids))

        print("Alertes uniques :", len(set(alert_ids)))

        print(
            "Doublons :",
            len(alert_ids) - len(set(alert_ids)),
        )

        print("\nAlertes par regle :")

        for rule, count in sorted(rule_counts.items()):

            print(f"  {rule} : {count}")

        assert not errors, errors

        assert len(alert_ids) == len(set(alert_ids))

        assert len(alert_ids) == 4

        print("\nVALIDATION E2E : OK")
        print("=" * 60)

    finally:

        consumer.close()